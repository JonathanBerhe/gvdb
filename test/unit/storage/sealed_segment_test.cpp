// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Tests of the changes that a segment takes when it is not GROWING.

#include <doctest/doctest.h>

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "absl/status/status.h"
#include "core/types.h"
#include "core/vector.h"
#include "index/index_factory.h"
#include "storage/segment/segment.h"
#include "support/segment_changes.h"
#include "support/temp_dir.h"
#include "support/vectors.h"
#include "support/waiting_index.h"

namespace gvdb::storage {
namespace {

struct SealedSegmentTest {
  test::ScopedTempDir temp_dir{"gvdb_sealed_segment"};
  index::IndexFactory factory;
  Segment segment{core::MakeSegmentId(1), core::MakeCollectionId(1), test::kChangesDimension,
                  core::MetricType::L2};
  const std::string folder = (temp_dir / "segment_1").string();
  const std::string changes_path = folder + "/changes.log";

  SealedSegmentTest() {
    REQUIRE(test::AddSixVectors(segment).ok());
    std::filesystem::create_directories(folder);
  }

  std::unique_ptr<core::IVectorIndex> NewIndex(
      core::IndexType type = core::IndexType::FLAT,
      core::Dimension dimension = test::kChangesDimension) {
    core::IndexConfig config;
    config.index_type = type;
    config.dimension = dimension;
    config.metric_type = core::MetricType::L2;
    auto index = factory.CreateIndex(config);
    REQUIRE(index.ok());
    return std::move(*index);
  }

  void Seal() { REQUIRE(segment.Seal(NewIndex()).ok()); }
  void Flush() { REQUIRE(segment.Flush(temp_dir.str()).ok()); }

  std::unique_ptr<Segment> Reload() {
    auto loaded = Segment::Load(temp_dir.str(), segment.GetId());
    INFO(loaded.status().message());
    REQUIRE(loaded.ok());
    CHECK_EQ((*loaded)->GetVersion(), segment.GetVersion());
    return std::move(*loaded);
  }
};

TEST_CASE_FIXTURE(SealedSegmentTest, "Every read of a sealed segment sees its changes") {
  Seal();
  const auto version = segment.GetVersion();
  REQUIRE(test::ChangeFourVectors(segment).ok());
  test::CheckFourChanges(segment);
  CHECK_EQ(segment.GetState(), core::SegmentState::SEALED);
  CHECK(segment.HasIndex());
  CHECK_GT(segment.GetVersion(), version);

  // A copy for another node has the changes, and the replaced vectors are gone.
  const auto bytes = segment.SerializeToBytes();
  REQUIRE(bytes.ok());
  const auto copy = Segment::DeserializeFromBytes(*bytes);
  REQUIRE(copy.ok());
  test::CheckFourChanges(**copy);
  CHECK_EQ((*copy)->GetIndexedCount(), 5);
  CHECK_EQ((*copy)->GetVersion(), segment.GetVersion());
}

TEST_CASE_FIXTURE(SealedSegmentTest, "A sealed segment takes changes of its own vectors only") {
  Seal();
  const auto version = segment.GetVersion();
  const auto vector = test::ChangesVector(9.0F);
  CHECK(absl::IsFailedPrecondition(segment.AddVectors({vector}, {core::MakeVectorId(9)})));
  // One new vector refuses the whole upsert.
  CHECK(absl::IsFailedPrecondition(
      segment
          .UpsertVectors({vector, vector}, {core::MakeVectorId(2), core::MakeVectorId(9)}, {{}, {}})
          .status()));
  CHECK(absl::IsNotFound(segment.UpdateMetadata(core::MakeVectorId(9), {}, false)));
  const auto deleted = segment.DeleteVectors({core::MakeVectorId(9)});
  REQUIRE(deleted.ok());
  CHECK_EQ(deleted->not_found_ids, std::vector{core::MakeVectorId(9)});
  CHECK_EQ(segment.GetVectorCount(), 6);
  CHECK_EQ(segment.GetVersion(), version);
}

TEST_CASE_FIXTURE(SealedSegmentTest, "A sealed segment takes changes of a changed vector") {
  Seal();
  const std::vector ids{core::MakeVectorId(2)};
  for (const float x : {10.0F, 20.0F}) {
    REQUIRE(segment.UpsertVectors({test::ChangesVector(x)}, ids, {{}}).ok());
    CHECK_EQ(segment.GetVectorCount(), 6);
    CHECK_EQ(segment.ReadVectors(ids).value()[0][0], x);
  }
  const auto deleted = segment.DeleteVectors(ids);
  REQUIRE(deleted.ok());
  CHECK_EQ(deleted->deleted_count, 1);
  CHECK_EQ(segment.GetVectorCount(), 5);
  CHECK(segment.GetVectors(ids, false).found_ids.empty());
  CHECK_EQ(segment.DeleteVectors(ids)->not_found_ids, ids);

  // Without its last vector, the segment gives no results.
  REQUIRE(segment.DeleteVectors(segment.GetAllVectorIds()).ok());
  CHECK_EQ(segment.GetVectorCount(), 0);
  CHECK(segment.Search(test::ChangesVector(1.0F), 10)->entries.empty());
}

TEST_CASE_FIXTURE(SealedSegmentTest, "A new value of a sealed vector can expire") {
  Seal();
  const std::vector ids{core::MakeVectorId(2)};
  REQUIRE(segment.UpsertVectors({test::ChangesVector(2.0F)}, ids, {{}}, {}, {{2, 1}}).ok());
  CHECK_EQ(segment.GetVectors(ids, false).not_found_ids, ids);
  CHECK_EQ(test::IdsOf(segment.Search(test::ChangesVector(1.0F), 2)->entries),
           std::vector<uint64_t>{1, 3});
}

TEST_CASE_FIXTURE(SealedSegmentTest, "An index search does not stop at deleted vectors") {
  constexpr core::Dimension kDimension = 16;
  constexpr size_t kCount = 300;
  for (const auto type : {core::IndexType::FLAT, core::IndexType::HNSW}) {
    CAPTURE(type);
    Segment large(core::MakeSegmentId(2), core::MakeCollectionId(1), kDimension,
                  core::MetricType::L2);
    const auto vectors = test::RandomVectors(kCount, kDimension, 42);
    REQUIRE(large.AddVectors(vectors, test::SequentialIds(kCount)).ok());
    REQUIRE(large.Seal(NewIndex(type, kDimension)).ok());

    // The 200 nearest vectors go away.
    const auto near = large.Search(vectors[0], 200);
    REQUIRE(near.ok());
    std::vector<core::VectorId> ids;
    ids.reserve(near->entries.size());
    for (const auto& entry : near->entries) ids.push_back(entry.id);
    REQUIRE(large.DeleteVectors(ids).ok());

    const auto found = large.Search(vectors[0], 10);
    REQUIRE(found.ok());
    CHECK_EQ(found->entries.size(), 10);
    CHECK(large.GetVectors(ids, false).found_ids.empty());
    for (const auto& entry : found->entries) CHECK_FALSE(std::ranges::contains(ids, entry.id));
  }
}

TEST_CASE_FIXTURE(SealedSegmentTest, "A segment takes changes during its index build") {
  auto owned = std::make_unique<test::WaitingIndex>(test::kChangesDimension, core::MetricType::L2);
  auto* index = owned.get();
  bool sealed = false;
  SUBCASE("the build succeeds") { sealed = true; }
  SUBCASE("the build fails") { index->result = absl::InternalError("no memory"); }

  absl::Status status;
  std::thread seal([&] { status = segment.Seal(std::move(owned)); });
  index->started.wait();
  const auto changed = test::ChangeFourVectors(segment);
  CHECK_EQ(segment.GetState(), core::SegmentState::SEALING);
  if (changed.ok()) test::CheckFourChanges(segment);
  index->go_on.count_down();
  seal.join();
  INFO(changed.message());
  REQUIRE(changed.ok());

  CHECK_EQ(status.ok(), sealed);
  CHECK_EQ(segment.GetState(), sealed ? core::SegmentState::SEALED : core::SegmentState::GROWING);
  test::CheckFourChanges(segment);
  if (sealed) {
    CHECK_EQ(segment.GetIndexedCount(), 6);
    return;
  }

  // The growing segment has the changes only, and a later build works.
  CHECK_EQ(segment.GetIndexedCount(), 5);
  REQUIRE(segment.AddVectors({test::ChangesVector(9.0F)}, {core::MakeVectorId(9)}).ok());
  REQUIRE(segment.DeleteVectors({core::MakeVectorId(9)}).ok());
  Seal();
  test::CheckFourChanges(segment);
}

TEST_CASE_FIXTURE(SealedSegmentTest, "A flush keeps the changes of a sealed segment") {
  Seal();
  SUBCASE("changes before the flush") {
    REQUIRE(test::ChangeFourVectors(segment).ok());
    Flush();
  }
  SUBCASE("changes after the flush") {
    Flush();
    CHECK_FALSE(std::filesystem::exists(changes_path));
    REQUIRE(test::ChangeFourVectors(segment).ok());
  }
  SUBCASE("changes before and after the flush") {
    REQUIRE(segment.DeleteVectors({core::MakeVectorId(1)}).ok());
    Flush();
    REQUIRE(segment
                .UpsertVectors({test::ChangesVector(200.0F)}, {core::MakeVectorId(2)},
                               {test::ChangesMetadata("new", "pear")})
                .ok());
    const core::Metadata name{{"name", core::MetadataValue(std::string("new"))}};
    REQUIRE(segment.UpdateMetadata(core::MakeVectorId(3), name, true).ok());
    REQUIRE(segment.UpdateMetadata(core::MakeVectorId(4), name, true).ok());
  }
  SUBCASE("a second flush after the changes") {
    Flush();
    REQUIRE(test::ChangeFourVectors(segment).ok());
    Flush();
  }
  CHECK(std::filesystem::exists(changes_path));
  test::CheckFourChanges(segment);

  // The loaded segment takes more changes, which the next load has too.
  auto loaded = Reload();
  test::CheckFourChanges(*loaded);
  CHECK_EQ(loaded->GetIndexedCount(), 6);
  REQUIRE(loaded->DeleteVectors({core::MakeVectorId(6)}).ok());
  const auto again = Segment::Load(temp_dir.str(), segment.GetId());
  REQUIRE(again.ok());
  CHECK_EQ((*again)->GetVectorCount(), 4);
  CHECK_EQ((*again)->GetVersion(), loaded->GetVersion());
}

TEST_CASE_FIXTURE(SealedSegmentTest, "A load does not use the changes of another segment") {
  Seal();
  Flush();
  REQUIRE(test::ChangeFourVectors(segment).ok());

  SUBCASE("an older copy of the segment left its changes") {
    // The new copy has the changes in its own files.
    const auto bytes = segment.SerializeToBytes();
    REQUIRE(bytes.ok());
    const auto copy = Segment::DeserializeFromBytes(*bytes);
    REQUIRE(copy.ok());
    test::ScopedTempDir other{"gvdb_sealed_segment_copy"};
    std::filesystem::create_directories(other / "segment_1");
    REQUIRE((*copy)->Flush(other.str()).ok());
    std::filesystem::copy(changes_path, other / "segment_1" / "changes.log");
    const auto loaded = Segment::Load(other.str(), segment.GetId());
    REQUIRE(loaded.ok());
    test::CheckFourChanges(**loaded);
    CHECK_EQ((*loaded)->GetVersion(), segment.GetVersion());
    CHECK_FALSE(std::filesystem::exists(other / "segment_1" / "changes.log"));
  }
  SUBCASE("the files belong to a segment with another ID") {
    const auto other = temp_dir / "segment_2";
    Segment second(core::MakeSegmentId(2), core::MakeCollectionId(1), test::kChangesDimension,
                   core::MetricType::L2);
    REQUIRE(test::AddSixVectors(second).ok());
    REQUIRE(second.Seal(NewIndex()).ok());
    std::filesystem::create_directories(other);
    REQUIRE(second.Flush(temp_dir.str()).ok());
    std::filesystem::copy(changes_path, other / "changes.log");
    CHECK(absl::IsDataLoss(Segment::Load(temp_dir.str(), second.GetId()).status()));
  }
}

}  // namespace
}  // namespace gvdb::storage
