// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Tests of Segment::SerializeChanges and Segment::ApplyCopiedChanges, which
// bring a sealed copy of a segment up to date without the whole segment.

#include <doctest/doctest.h>

#include <cstdint>
#include <filesystem>
#include <future>
#include <memory>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "absl/status/status.h"
#include "core/config.h"
#include "core/types.h"
#include "index/index_factory.h"
#include "storage/segment/segment.h"
#include "storage/segment/segment_log.h"
#include "support/segment_changes.h"
#include "support/temp_dir.h"
#include "support/waiting_index.h"

namespace gvdb::storage {
namespace {

std::unique_ptr<Segment> CopyOf(const Segment& source) {
  const auto bytes = source.SerializeToBytes();
  REQUIRE(bytes.ok());
  auto copy = Segment::DeserializeFromBytes(*bytes);
  REQUIRE(copy.ok());
  return std::move(*copy);
}

// Gives `copy` the changes that it misses. NotFound when `source` cannot tell
// them.
absl::Status Update(Segment& copy, const Segment& source) {
  auto changes = source.SerializeChanges(copy.GetVersion());
  if (!changes) return absl::NotFoundError("the source does not know the version");
  return copy.ApplyCopiedChanges(copy.GetVersion(), *std::move(changes));
}

absl::Status Delete(Segment& segment, uint64_t id) {
  return segment.DeleteVectors({core::MakeVectorId(id)}).status();
}

struct SegmentCopyTest {
  test::ScopedTempDir temp_dir{"gvdb_segment_copy"};
  index::IndexFactory factory;
  Segment segment{core::MakeSegmentId(1), core::MakeCollectionId(1), test::kChangesDimension,
                  core::MetricType::L2};

  SegmentCopyTest() {
    REQUIRE(test::AddSixVectors(segment).ok());
    Seal(segment);
  }

  void Seal(Segment& growing) {
    core::IndexConfig config;
    config.index_type = core::IndexType::FLAT;
    config.dimension = test::kChangesDimension;
    config.metric_type = core::MetricType::L2;
    auto index = factory.CreateIndex(config);
    REQUIRE(index.ok());
    REQUIRE(growing.Seal(std::move(*index)).ok());
  }

  void Flush(Segment& sealed) {
    std::filesystem::create_directories(temp_dir / "segment_1");
    REQUIRE(sealed.Flush(temp_dir.str()).ok());
  }

  std::unique_ptr<Segment> Load() {
    auto loaded = Segment::Load(temp_dir.str(), segment.GetId());
    INFO(loaded.status().message());
    REQUIRE(loaded.ok());
    return std::move(*loaded);
  }
};

TEST_CASE_FIXTURE(SegmentCopyTest, "A sealed copy gets only the changes that it misses") {
  const auto copy = CopyOf(segment);
  REQUIRE(test::ChangeFourVectors(segment).ok());
  REQUIRE(Update(*copy, segment).ok());
  test::CheckFourChanges(*copy);
  CHECK_EQ(copy->GetVersion(), segment.GetVersion());
  CHECK_EQ(copy->GetFirstVersion(), segment.GetFirstVersion());

  // The changes of the first time do not travel again.
  REQUIRE(Delete(segment, 6).ok());
  const auto bytes = segment.SerializeChanges(copy->GetVersion());
  REQUIRE(bytes.has_value());
  const auto changes = DecodeChanges(*bytes, test::kChangesDimension);
  REQUIRE(changes.ok());
  REQUIRE_EQ(changes->size(), 1);
  CHECK_EQ(changes->front().kind, SegmentChangeKind::kDelete);
  CHECK_EQ(changes->front().ids, std::vector{core::MakeVectorId(6)});
  REQUIRE(Update(*copy, segment).ok());
  CHECK_EQ(copy->GetVectorCount(), 4);
  CHECK_EQ(copy->GetVersion(), segment.GetVersion());
}

TEST_CASE_FIXTURE(SegmentCopyTest, "A segment gives changes only after a version that it knows") {
  const Segment* source = &segment;
  std::unique_ptr<Segment> other;
  uint64_t version = 0;
  bool known = false;
  SUBCASE("the version of a copy") {
    REQUIRE(Delete(segment, 1).ok());
    version = CopyOf(segment)->GetVersion();
    REQUIRE(Delete(segment, 2).ok());
    known = true;
  }
  SUBCASE("the version of the seal") {
    version = segment.GetVersion();
    REQUIRE(Delete(segment, 1).ok());
    known = true;
  }
  SUBCASE("the current version") { version = CopyOf(segment)->GetVersion(); }
  SUBCASE("a copy with a change that the segment never had") {
    const auto copy = CopyOf(segment);
    REQUIRE(Delete(*copy, 5).ok());
    version = copy->GetVersion();
    // Two versions from the same millisecond can have any order.
    const std::vector ids{core::MakeVectorId(1)};
    while (segment.GetVersion() <= version) {
      REQUIRE(segment.UpsertVectors({test::ChangesVector(1.0F)}, ids, {{}}).ok());
    }
  }
  SUBCASE("a version from before the seal") {
    other = std::make_unique<Segment>(core::MakeSegmentId(2), core::MakeCollectionId(1),
                                      test::kChangesDimension, core::MetricType::L2);
    REQUIRE(test::AddSixVectors(*other).ok());
    version = CopyOf(*other)->GetVersion();
    REQUIRE(other->AddVectors({test::ChangesVector(7.0F)}, {core::MakeVectorId(7)}).ok());
    Seal(*other);
    REQUIRE(Delete(*other, 1).ok());
    source = other.get();
  }
  SUBCASE("a growing segment") {
    other = std::make_unique<Segment>(core::MakeSegmentId(2), core::MakeCollectionId(1),
                                      test::kChangesDimension, core::MetricType::L2);
    REQUIRE(test::AddSixVectors(*other).ok());
    version = CopyOf(*other)->GetVersion();
    REQUIRE(Delete(*other, 1).ok());
    source = other.get();
  }
  CHECK_EQ(source->SerializeChanges(version).has_value(), known);
}

TEST_CASE_FIXTURE(SegmentCopyTest, "A copy from the time of an index build gets changes") {
  Segment source(core::MakeSegmentId(1), core::MakeCollectionId(1), test::kChangesDimension,
                 core::MetricType::L2);
  REQUIRE(test::AddSixVectors(source).ok());
  auto owned = std::make_unique<test::WaitingIndex>(test::kChangesDimension, core::MetricType::L2);
  auto* index = owned.get();
  auto seal = std::async(std::launch::async, [&] { return source.Seal(std::move(owned)); });
  index->started.wait();
  const auto copy = CopyOf(source);
  const auto changed = test::ChangeFourVectors(source);
  const auto updated = Update(*copy, source);
  SUBCASE("the build ends") {
    index->go_on.count_down();
    CHECK(seal.get().ok());
  }
  SUBCASE("the build fails, and the segment grows again") {
    index->result = absl::InternalError("no memory");
    index->go_on.count_down();
    CHECK_FALSE(seal.get().ok());
    REQUIRE(Delete(source, 6).ok());
    CHECK_FALSE(source.SerializeChanges(copy->GetVersion()).has_value());
  }
  CHECK(changed.ok());
  CHECK(updated.ok());
  test::CheckFourChanges(*copy);
}

TEST_CASE_FIXTURE(SegmentCopyTest, "A segment remembers the versions of the last 16 copies") {
  std::vector<uint64_t> versions;
  versions.reserve(17);
  const std::vector ids{core::MakeVectorId(2)};
  for (int i = 0; i < 17; ++i) {
    REQUIRE(segment.UpsertVectors({test::ChangesVector(static_cast<float>(i))}, ids, {{}}).ok());
    // The second copy with the same version takes no more room.
    for (int copy = 0; copy < 2; ++copy) versions.push_back(CopyOf(segment)->GetVersion());
  }
  REQUIRE(Delete(segment, 1).ok());
  CHECK_FALSE(segment.SerializeChanges(versions[0]).has_value());
  CHECK(segment.SerializeChanges(versions[2]).has_value());
  CHECK(segment.SerializeChanges(versions.back()).has_value());
}

TEST_CASE_FIXTURE(SegmentCopyTest, "A copy can bring another copy up to date") {
  // The primary fails, and one of its two replicas takes over.
  const auto new_primary = CopyOf(segment);
  const auto replica = CopyOf(segment);
  REQUIRE(test::ChangeFourVectors(segment).ok());
  SUBCASE("the other one missed the last changes") {}
  SUBCASE("the other one has them") { REQUIRE(Update(*replica, segment).ok()); }
  REQUIRE(Update(*new_primary, segment).ok());

  // A change that keeps the values, so that the check fits both.
  const core::Metadata name{{"name", core::MetadataValue(std::string("old"))}};
  REQUIRE(new_primary->UpdateMetadata(core::MakeVectorId(5), name, /*merge=*/true).ok());
  REQUIRE(Update(*replica, *new_primary).ok());
  for (const auto* copy : {new_primary.get(), replica.get()}) test::CheckFourChanges(*copy);
  CHECK_EQ(replica->GetVersion(), new_primary->GetVersion());
}

TEST_CASE_FIXTURE(SegmentCopyTest, "Changes that do not fit a copy change nothing") {
  auto copy = CopyOf(segment);
  auto version = copy->GetVersion();
  REQUIRE(test::ChangeFourVectors(segment).ok());
  auto bytes = segment.SerializeChanges(version).value();
  auto expected = absl::StatusCode::kFailedPrecondition;

  const std::vector ids{core::MakeVectorId(1)};
  const auto encode = [&](const std::vector<SegmentChange>& changes) {
    std::ostringstream out;
    for (const auto& change : changes) EncodeChange(change, out);
    expected = absl::StatusCode::kDataLoss;
    return std::move(out).str();
  };
  const SegmentChange good{
      .kind = SegmentChangeKind::kDelete, .ids = ids, .version = segment.GetVersion()};
  auto bad = good;
  SUBCASE("the copy has another version") { REQUIRE(Delete(*copy, 5).ok()); }
  SUBCASE("the copy has them already") { REQUIRE(copy->ApplyCopiedChanges(version, bytes).ok()); }
  SUBCASE("the copy is growing") {
    // It is from before the seal, and the seal does not change the version.
    Segment source(core::MakeSegmentId(1), core::MakeCollectionId(1), test::kChangesDimension,
                   core::MetricType::L2);
    REQUIRE(test::AddSixVectors(source).ok());
    copy = CopyOf(source);
    version = copy->GetVersion();
    Seal(source);
    REQUIRE(test::ChangeFourVectors(source).ok());
    bytes = source.SerializeChanges(version).value();
  }
  SUBCASE("the last byte is missing") {
    bytes.pop_back();
    expected = absl::StatusCode::kDataLoss;
  }
  SUBCASE("there are none") { bytes = encode({}); }
  SUBCASE("they are not later") {
    bad.version = version;
    bytes = encode({bad});
  }
  SUBCASE("they have two versions") {
    ++bad.version;
    bytes = encode({good, bad});
  }
  SUBCASE("a new value is missing") {
    SUBCASE("a vector") { bad.kind = SegmentChangeKind::kUpsert; }
    SUBCASE("the metadata") { bad.kind = SegmentChangeKind::kSetMetadata; }
    bytes = encode({good, bad});
  }

  const auto count = copy->GetVectorCount();
  const auto copy_version = copy->GetVersion();
  CHECK_EQ(copy->ApplyCopiedChanges(version, bytes).code(), expected);
  CHECK_EQ(copy->GetVectorCount(), count);
  CHECK_EQ(copy->GetVersion(), copy_version);
}

TEST_CASE_FIXTURE(SegmentCopyTest, "After a crash, a copy has all copied changes or none") {
  const auto copy = CopyOf(segment);
  const auto version = copy->GetVersion();
  Flush(*copy);
  CHECK(copy->IsFlushed());
  CHECK_FALSE(segment.IsFlushed());
  REQUIRE(test::ChangeFourVectors(segment).ok());
  REQUIRE(Update(*copy, segment).ok());
  auto loaded = Load();
  test::CheckFourChanges(*loaded);
  CHECK_EQ(loaded->GetVersion(), segment.GetVersion());

  const auto log = temp_dir / "segment_1" / "changes.log";
  std::filesystem::resize_file(log, std::filesystem::file_size(log) - 1);
  loaded = Load();
  CHECK_EQ(loaded->GetVectorCount(), 6);
  CHECK_EQ(loaded->ReadVectors({core::MakeVectorId(2)}).value()[0][0], 2.0F);
  CHECK_EQ(loaded->GetVersion(), version);
  // The source still knows this version.
  REQUIRE(Update(*loaded, segment).ok());
  test::CheckFourChanges(*loaded);
}

TEST_CASE_FIXTURE(SegmentCopyTest, "A segment knows its copy after a restart") {
  Flush(segment);
  REQUIRE(Delete(segment, 6).ok());
  const auto copy = CopyOf(segment);
  const auto loaded = Load();
  REQUIRE(Delete(*loaded, 5).ok());
  REQUIRE(Update(*copy, *loaded).ok());
  CHECK_EQ(copy->GetVectorCount(), 4);
}

}  // namespace
}  // namespace gvdb::storage
