// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Tests of SegmentManager::RebuildSegment, which gives a segment with many old
// vectors a new base.

#include <doctest/doctest.h>

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <future>
#include <iterator>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "absl/status/status.h"
#include "core/config.h"
#include "core/types.h"
#include "storage/segment/segment.h"
#include "storage/segment/segment_manager.h"
#include "support/next_index_factory.h"
#include "support/segment_changes.h"
#include "support/temp_dir.h"
#include "support/vectors.h"
#include "support/waiting_index.h"

namespace gvdb::storage {
namespace {

struct SegmentRebuildTest {
  test::ScopedTempDir temp_dir{"gvdb_segment_rebuild"};
  test::NextIndexFactory factory;
  std::unique_ptr<SegmentManager> store;
  core::SegmentId id{};

  SegmentRebuildTest() { Restart(); }

  void Restart() {
    store.reset();
    store = std::make_unique<SegmentManager>(temp_dir.str(), &factory);
    REQUIRE(store->LoadAllSegments().ok());
  }

  // A flushed segment with six vectors, and with the vectors from 7 on, which
  // have the expiry time `expiry` if it is not 0.
  void MakeSegment(size_t more_vectors, int64_t expiry = 0) {
    const auto collection = core::MakeCollectionId(1);
    id = store->CreateSegment(collection, test::kChangesDimension, core::MetricType::L2).value();
    const auto segment = Get();
    REQUIRE(test::AddSixVectors(*segment).ok());
    for (uint64_t i = 7; i < 7 + more_vectors; ++i) {
      std::unordered_map<uint64_t, int64_t> expiry_entries;
      if (expiry != 0) expiry_entries.emplace(i, expiry);
      REQUIRE(segment
                  ->AddVectors({test::ChangesVector(static_cast<float>(i))},
                               {core::MakeVectorId(i)}, expiry_entries)
                  .ok());
    }
    core::IndexConfig config;
    config.index_type = core::IndexType::FLAT;
    config.dimension = test::kChangesDimension;
    config.metric_type = core::MetricType::L2;
    REQUIRE(store->SealSegment(id, config).ok());
    REQUIRE(store->FlushSegment(id).ok());
  }

  std::shared_ptr<Segment> Get() { return store->GetSegment(id).value(); }

  absl::Status Delete(std::vector<core::VectorId> ids) {
    return store->ChangeSegment(
        id, [&](Segment& segment) { return segment.DeleteVectors(ids).status(); });
  }

  absl::Status ChangeFour() { return store->ChangeSegment(id, test::ChangeFourVectors); }

  std::filesystem::path File(const std::string& name) {
    return temp_dir / ("segment_" + std::to_string(core::ToUInt64(id))) / name;
  }
};

TEST_CASE_FIXTURE(SegmentRebuildTest, "A rebuild removes the old vectors of a segment") {
  MakeSegment(0);
  CHECK(store->SegmentsToRebuild().empty());
  CHECK(absl::IsFailedPrecondition(store->RebuildSegment(id)));
  REQUIRE(ChangeFour().ok());
  CHECK_EQ(store->SegmentsToRebuild(), std::vector{id});

  const auto old = Get();
  REQUIRE(store->RebuildSegment(id).ok());
  // A search that began before the rebuild can go on.
  test::CheckFourChanges(*old);
  // The files belong to the new segment only.
  CHECK(absl::IsNotFound(old->KeepFiles((temp_dir / "copy.log").string()).status()));
  std::ifstream metadata(File("metadata.txt"));
  const std::string text(std::istreambuf_iterator<char>(metadata), {});
  CHECK(text.contains("vector_count=5\n"));
  for (const bool restarted : {false, true}) {
    CAPTURE(restarted);
    if (restarted) Restart();
    const auto segment = Get();
    CHECK_NE(segment, old);
    test::CheckFourChanges(*segment);
    CHECK(segment->HasIndex());
    CHECK_EQ(segment->GetIndexedCount(), 5);
    // For the replicas, nothing changed.
    CHECK_EQ(segment->GetVersion(), old->GetVersion());
    CHECK_EQ(segment->GetFirstVersion(), old->GetFirstVersion());
    CHECK_FALSE(std::filesystem::exists(File("changes.log")));
    CHECK(store->SegmentsToRebuild().empty());
  }

  // The new segment takes changes, and it saves them.
  REQUIRE(Delete({core::MakeVectorId(6)}).ok());
  Restart();
  CHECK_EQ(Get()->GetVectorCount(), 4);
}

TEST_CASE_FIXTURE(SegmentRebuildTest, "A segment needs a rebuild when more than 20% is old") {
  SUBCASE("deleted vectors") {
    MakeSegment(4);
    REQUIRE(Delete({core::MakeVectorId(7), core::MakeVectorId(8)}).ok());
    CHECK(store->SegmentsToRebuild().empty());
    REQUIRE(Delete({core::MakeVectorId(9)}).ok());
  }
  SUBCASE("expired vectors") { MakeSegment(3, /*expiry=*/1); }
  SUBCASE("deleted vectors that are expired count once") {
    MakeSegment(1, /*expiry=*/1);
    REQUIRE(Delete({core::MakeVectorId(7)}).ok());
    CHECK(store->SegmentsToRebuild().empty());
    REQUIRE(Delete({core::MakeVectorId(5)}).ok());
  }
  REQUIRE_EQ(store->SegmentsToRebuild(), std::vector{id});
  const auto live = Get()->HeldIds({1, 2, 3, 4, 5, 6, 7, 8, 9, 10}).size();
  REQUIRE(store->RebuildSegment(id).ok());
  CHECK_EQ(Get()->GetVectorCount(), live);
  CHECK_EQ(Get()->GetIndexedCount(), live);
  CHECK(store->SegmentsToRebuild().empty());
}

TEST_CASE_FIXTURE(SegmentRebuildTest, "A segment without current vectors can be rebuilt") {
  MakeSegment(0);
  REQUIRE(Delete(test::SequentialIds(6)).ok());
  REQUIRE(store->RebuildSegment(id).ok());
  CHECK(store->SegmentsToRebuild().empty());
  Restart();
  CHECK_EQ(Get()->GetIndexedCount(), 0);
  const auto found = Get()->Search(test::ChangesVector(1.0F), 3);
  REQUIRE(found.ok());
  CHECK(found->entries.empty());
}

TEST_CASE_FIXTURE(SegmentRebuildTest, "A segment takes changes during its rebuild") {
  MakeSegment(2);
  REQUIRE(Delete({core::MakeVectorId(7), core::MakeVectorId(8)}).ok());
  // Vector 2 changes before the rebuild and during it.
  REQUIRE(store
              ->ChangeSegment(id,
                              [](Segment& segment) {
                                return segment
                                    .UpsertVectors({test::ChangesVector(100.0F)},
                                                   {core::MakeVectorId(2)},
                                                   {test::ChangesMetadata("old", "apple")})
                                    .status();
                              })
              .ok());
  auto owned = std::make_unique<test::WaitingIndex>(test::kChangesDimension, core::MetricType::L2);
  auto* index = owned.get();
  factory.next = std::move(owned);
  const auto old = Get();
  auto rebuild = std::async(std::launch::async, [&] { return store->RebuildSegment(id); });
  index->started.wait();
  const auto changed = ChangeFour();

  SUBCASE("the rebuild ends") {
    index->go_on.count_down();
    REQUIRE(changed.ok());
    REQUIRE(rebuild.get().ok());
    CHECK_NE(Get(), old);
    CHECK_EQ(Get()->GetVersion(), old->GetVersion());
    // The new index does not have vectors 7 and 8.
    CHECK_EQ(Get()->GetIndexedCount(), 6);
  }
  SUBCASE("the rebuild cannot write the new base") {
    std::filesystem::create_directories(File("vectors.bin.tmp"));
    index->go_on.count_down();
    REQUIRE(changed.ok());
    CHECK_FALSE(rebuild.get().ok());
    CHECK_EQ(Get(), old);
    // An index and the vectors of another base must not be there together.
    CHECK_FALSE(std::filesystem::exists(File("index.faiss")));
  }
  SUBCASE("the rebuild cannot write the last changes") {
    // The files then have the new base and the changes of the old one.
    std::filesystem::create_directories(File("changes.log.tmp"));
    index->go_on.count_down();
    REQUIRE(changed.ok());
    CHECK_FALSE(rebuild.get().ok());
    CHECK_EQ(Get(), old);
  }
  SUBCASE("the build of the index fails") {
    index->result = absl::InternalError("no memory");
    index->go_on.count_down();
    REQUIRE(changed.ok());
    CHECK_FALSE(rebuild.get().ok());
    CHECK_EQ(Get(), old);
  }
  test::CheckFourChanges(*Get());

  // Nothing is lost, also not a change after a rebuild that failed.
  const core::Metadata name{{"name", core::MetadataValue(std::string("new"))}};
  REQUIRE(store
              ->ChangeSegment(id,
                              [&](Segment& segment) {
                                return segment.UpdateMetadata(core::MakeVectorId(4), name, true);
                              })
              .ok());
  const auto version = Get()->GetVersion();
  Restart();
  test::CheckFourChanges(*Get());
  CHECK_EQ(Get()->GetVersion(), version);
}

TEST_CASE_FIXTURE(SegmentRebuildTest, "A segment knows its copies after a rebuild") {
  MakeSegment(2);
  const auto copy = [&] {
    REQUIRE(Get()->SerializeToBytes().ok());
    return Get()->GetVersion();
  };
  const auto before_the_new_base = copy();
  REQUIRE(Delete({core::MakeVectorId(1), core::MakeVectorId(2)}).ok());
  const auto of_the_new_base = copy();
  auto owned = std::make_unique<test::WaitingIndex>(test::kChangesDimension, core::MetricType::L2);
  auto* index = owned.get();
  factory.next = std::move(owned);
  auto rebuild = std::async(std::launch::async, [&] { return store->RebuildSegment(id); });
  index->started.wait();
  const auto changed = Delete({core::MakeVectorId(3)});
  const auto during_the_rebuild = copy();
  const auto changed_again = Delete({core::MakeVectorId(4)});
  index->go_on.count_down();
  REQUIRE(changed.ok());
  REQUIRE(changed_again.ok());
  REQUIRE(rebuild.get().ok());

  // The new base does not say what changed before it.
  CHECK_FALSE(Get()->SerializeChanges(before_the_new_base).has_value());
  CHECK(Get()->SerializeChanges(of_the_new_base).has_value());
  CHECK(Get()->SerializeChanges(during_the_rebuild).has_value());
}

TEST_CASE_FIXTURE(SegmentRebuildTest, "A rebuild does not bring a dropped segment back") {
  MakeSegment(0);
  REQUIRE(ChangeFour().ok());
  auto owned = std::make_unique<test::WaitingIndex>(test::kChangesDimension, core::MetricType::L2);
  auto* index = owned.get();
  factory.next = std::move(owned);
  auto rebuild = std::async(std::launch::async, [&] { return store->RebuildSegment(id); });
  index->started.wait();
  // The drop does not wait for the build.
  const auto dropped = store->DropSegment(id, /*delete_files=*/true);
  index->go_on.count_down();
  REQUIRE(dropped.ok());
  CHECK(absl::IsAborted(rebuild.get()));
  CHECK_FALSE(std::filesystem::exists(File("")));
  CHECK(absl::IsNotFound(store->GetSegment(id).status()));
}

TEST_CASE_FIXTURE(SegmentRebuildTest, "A rebuild does not replace files that someone reads") {
  MakeSegment(0);
  REQUIRE(ChangeFour().ok());
  const auto copy = (temp_dir / "changes_copy.log").string();
  {
    const auto files = Get()->KeepFiles(copy);
    REQUIRE(files.ok());
    CHECK(files->has_changes);
    CHECK(std::filesystem::exists(copy));
    CHECK(absl::IsUnavailable(store->RebuildSegment(id)));
    // The files are already there, so this does not wait for them.
    CHECK(store->FlushSegment(id).ok());
  }
  REQUIRE(store->RebuildSegment(id).ok());
  const auto files = Get()->KeepFiles(copy);
  REQUIRE(files.ok());
  CHECK_FALSE(files->has_changes);
}

}  // namespace
}  // namespace gvdb::storage
