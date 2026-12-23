// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Contract tests for ISegmentStore. Each case runs against SegmentManager
// (local disk only) and TieredSegmentManager (local disk with an object
// store behind it), so the two stores cannot drift apart. Behavior that only
// one store has stays in storage_test.cpp and tiered_segment_manager_test.cpp.

#include <doctest/doctest.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "index/index_factory.h"
#include "storage/objstore/object_store.h"
#include "storage/segment/segment.h"
#include "storage/segment/segment_cache.h"
#include "storage/segment/segment_manager.h"
#include "storage/segment/segment_store.h"
#include "storage/segment/tiered_segment_manager.h"
#include "support/segment_changes.h"
#include "support/temp_dir.h"
#include "support/vectors.h"

namespace gvdb::storage {
namespace {

// Each fixture owns its directories and can reopen the store on them, which
// is what a process restart does.
struct SegmentManagerFixture {
  SegmentManagerFixture() { Reopen(); }

  ISegmentStore& store() { return *store_; }

  void Reopen() {
    store_.reset();
    store_ = std::make_unique<SegmentManager>(local_dir_, index_factory_.get());
  }

  test::ScopedTempDir temp_dir_{"gvdb_segment_store_contract"};
  const std::string local_dir_ = temp_dir_.str();
  std::unique_ptr<index::IndexFactory> index_factory_ = std::make_unique<index::IndexFactory>();
  std::unique_ptr<ISegmentStore> store_;
};

// The object store is a fresh in-memory store on each open, so a reopened
// store finds its segments on local disk.
struct TieredSegmentManagerFixture {
  TieredSegmentManagerFixture() {
    std::filesystem::create_directories(local_dir_);
    Reopen();
  }

  ISegmentStore& store() { return *store_; }

  void Reopen() {
    store_.reset();
    auto local = std::make_unique<SegmentManager>(local_dir_, index_factory_.get());
    auto cache = std::make_unique<SegmentCache>(cache_dir_, 256 * 1024 * 1024);
    // A healthy in-memory store never fails an upload, so no retry runs and
    // the retry delay does not matter.
    store_ = std::make_unique<TieredSegmentManager>(
        std::move(local), std::make_unique<InMemoryObjectStore>(), std::move(cache), "test-prefix",
        /*upload_threads=*/1, std::chrono::seconds(3));
  }

  test::ScopedTempDir temp_dir_{"gvdb_tiered_segment_store_contract"};
  const std::string local_dir_ = (temp_dir_ / "local").string();
  const std::string cache_dir_ = (temp_dir_ / "cache").string();
  std::unique_ptr<index::IndexFactory> index_factory_ = std::make_unique<index::IndexFactory>();
  std::unique_ptr<ISegmentStore> store_;
};

constexpr core::Dimension kDimension = 128;
constexpr core::MetricType kMetric = core::MetricType::L2;
const core::CollectionId kCollection{1};

core::IndexConfig FlatIndexConfig(core::Dimension dimension = kDimension) {
  core::IndexConfig config;
  config.index_type = core::IndexType::FLAT;
  config.dimension = dimension;
  config.metric_type = kMetric;
  return config;
}

}  // namespace
}  // namespace gvdb::storage

TYPE_TO_STRING_AS("SegmentManager", gvdb::storage::SegmentManagerFixture);
TYPE_TO_STRING_AS("TieredSegmentManager", gvdb::storage::TieredSegmentManagerFixture);

namespace gvdb::storage {
namespace {

#define SEGMENT_STORE_FIXTURES SegmentManagerFixture, TieredSegmentManagerFixture

TEST_CASE_TEMPLATE("SegmentStore contract: CreateSegment adds a growing segment", F,
                   SEGMENT_STORE_FIXTURES) {
  F f;
  auto segment_id = f.store().CreateSegment(kCollection, kDimension, kMetric);
  REQUIRE(segment_id.ok());
  CHECK_EQ(f.store().GetSegmentCount(), 1);

  auto segment = f.store().GetSegment(*segment_id).value_or(nullptr);
  REQUIRE_NE(segment, nullptr);
  CHECK_EQ(segment->GetState(), core::SegmentState::GROWING);
}

TEST_CASE_TEMPLATE("SegmentStore contract: WriteVectors then ReadVectors", F,
                   SEGMENT_STORE_FIXTURES) {
  F f;
  auto segment_id = *f.store().CreateSegment(kCollection, kDimension, kMetric);
  auto vectors = test::RandomVectors(50, kDimension, 42);
  auto ids = test::SequentialIds(50);
  REQUIRE(f.store().WriteVectors(segment_id, vectors, ids).ok());

  auto segment = f.store().GetSegment(segment_id).value_or(nullptr);
  REQUIRE_NE(segment, nullptr);
  auto read =
      segment->ReadVectors({core::MakeVectorId(1), core::MakeVectorId(25), core::MakeVectorId(50)});
  REQUIRE(read.ok());
  CHECK_EQ(read->size(), 3);
}

TEST_CASE_TEMPLATE("SegmentStore contract: SealSegment makes the segment sealed and searchable", F,
                   SEGMENT_STORE_FIXTURES) {
  F f;
  auto segment_id = *f.store().CreateSegment(kCollection, kDimension, kMetric);
  auto vectors = test::RandomVectors(100, kDimension, 42);
  REQUIRE(f.store().WriteVectors(segment_id, vectors, test::SequentialIds(100)).ok());
  REQUIRE(f.store().SealSegment(segment_id, FlatIndexConfig()).ok());

  auto segment = f.store().GetSegment(segment_id).value_or(nullptr);
  REQUIRE_NE(segment, nullptr);
  CHECK_EQ(segment->GetState(), core::SegmentState::SEALED);

  auto result = segment->Search(vectors[0], 5);
  REQUIRE(result.ok());
  REQUIRE_FALSE(result->entries.empty());
  CHECK_EQ(result->entries[0].id, core::MakeVectorId(1));
}

TEST_CASE_TEMPLATE("SegmentStore contract: SearchCollection finds a vector of the collection", F,
                   SEGMENT_STORE_FIXTURES) {
  F f;
  auto segment_id = *f.store().CreateSegment(kCollection, kDimension, kMetric);
  auto vectors = test::RandomVectors(50, kDimension, 42);
  REQUIRE(f.store().WriteVectors(segment_id, vectors, test::SequentialIds(50)).ok());
  REQUIRE(f.store().SealSegment(segment_id, FlatIndexConfig()).ok());

  auto result = f.store().SearchCollection(kCollection, vectors[0], 5);
  REQUIRE(result.ok());
  REQUIRE_FALSE(result->entries.empty());
  CHECK_EQ(result->entries[0].id, core::MakeVectorId(1));
}

TEST_CASE_TEMPLATE("SegmentStore contract: GetCollectionSegments lists each collection", F,
                   SEGMENT_STORE_FIXTURES) {
  F f;
  const core::CollectionId other{2};
  for (int i = 0; i < 3; ++i) {
    REQUIRE(f.store().CreateSegment(kCollection, kDimension, kMetric).ok());
  }
  REQUIRE(f.store().CreateSegment(other, kDimension, kMetric).ok());

  CHECK_EQ(f.store().GetSegmentCount(), 4);
  CHECK_EQ(f.store().GetCollectionSegments(kCollection).size(), 3);
  CHECK_EQ(f.store().GetCollectionSegments(other).size(), 1);
}

TEST_CASE_TEMPLATE("SegmentStore contract: DropSegment removes the segment", F,
                   SEGMENT_STORE_FIXTURES) {
  F f;
  auto segment_id = *f.store().CreateSegment(kCollection, kDimension, kMetric);
  CHECK_EQ(f.store().GetSegmentCount(), 1);

  REQUIRE(f.store().DropSegment(segment_id).ok());
  CHECK_EQ(f.store().GetSegmentCount(), 0);
  CHECK(absl::IsNotFound(f.store().GetSegment(segment_id).status()));
}

// A request uses a segment without the lock of the store, and a drop of the
// collection can come at the same time.
TEST_CASE_TEMPLATE("SegmentStore contract: a dropped segment stays valid for its reader", F,
                   SEGMENT_STORE_FIXTURES) {
  F f;
  const auto segment_id = *f.store().CreateSegment(kCollection, kDimension, kMetric);
  const auto vectors = test::RandomVectors(100, kDimension, 42);
  REQUIRE(f.store().WriteVectors(segment_id, vectors, test::SequentialIds(100)).ok());

  std::shared_ptr<Segment> segment;
  SUBCASE("from GetSegment") { segment = f.store().GetSegment(segment_id).value(); }
  SUBCASE("from GetWritableSegment") {
    segment = f.store().GetWritableSegment(kCollection, /*shard_index=*/0, /*required_bytes=*/0);
  }
  REQUIRE_NE(segment, nullptr);
  REQUIRE(f.store().DropSegment(segment_id, /*delete_files=*/true).ok());
  CHECK(absl::IsNotFound(f.store().GetSegment(segment_id).status()));

  CHECK_EQ(segment->GetVectorCount(), 100);
  auto found = segment->Search(vectors[7], 1);
  REQUIRE(found.ok());
  REQUIRE_EQ(found->entries.size(), 1);
  CHECK_EQ(core::ToUInt64(found->entries[0].id), 8);

  // A write that comes after the drop leaves nothing on the disk.
  CHECK(
      segment->AddVectors(test::RandomVectors(1, kDimension, 43), {core::MakeVectorId(101)}).ok());
  segment.reset();
  f.Reopen();
  REQUIRE(f.store().LoadAllSegments().ok());
  CHECK_EQ(f.store().GetSegmentCount(), 0);
}

// A repair gives a replica the segment of the primary again and again.
TEST_CASE_TEMPLATE("SegmentStore contract: ReplaceSegment installs a copy", F,
                   SEGMENT_STORE_FIXTURES) {
  F f;
  const auto vectors = test::RandomVectors(5, kDimension, 42);
  const auto ids = test::SequentialIds(5);
  const auto segment_id = *f.store().CreateSegment(kCollection, kDimension, kMetric);
  REQUIRE(f.store().WriteVectors(segment_id, {vectors[0]}, {ids[0]}).ok());
  SUBCASE("in place of a growing segment") {}
  SUBCASE("in place of a flushed segment") {
    REQUIRE(f.store().SealSegment(segment_id, FlatIndexConfig()).ok());
    REQUIRE(f.store().FlushSegment(segment_id).ok());
  }
  SUBCASE("without an old segment") {
    REQUIRE(f.store().DropSegment(segment_id, /*delete_files=*/true).ok());
  }
  const std::shared_ptr<Segment> old = f.store().GetSegment(segment_id).value_or(nullptr);

  Segment source(segment_id, kCollection, kDimension, kMetric);
  REQUIRE(source.AddVectors(vectors, ids).ok());
  const auto copy_of_source = [&] {
    auto copy = Segment::DeserializeFromBytes(*source.SerializeToBytes());
    REQUIRE(copy.ok());
    return std::move(*copy);
  };

  // The check decides, and a refused copy changes nothing.
  const auto refused = f.store().ReplaceSegment(
      copy_of_source(), [] { return absl::FailedPreconditionError("not now"); });
  CHECK_EQ(refused.message(), "not now");
  CHECK_EQ(f.store().GetSegment(segment_id).value_or(nullptr), old);

  REQUIRE(f.store().ReplaceSegment(copy_of_source(), [] { return absl::OkStatus(); }).ok());
  // A search that started before the install goes on with the old segment.
  if (old != nullptr) CHECK_EQ(old->GetVectorCount(), 1);

  const auto check_copy = [&] {
    const auto copy = f.store().GetSegment(segment_id).value_or(nullptr);
    REQUIRE_NE(copy, nullptr);
    CHECK_EQ(copy->GetVectorCount(), 5);
    CHECK_EQ(copy->GetVersion(), source.GetVersion());
    CHECK_EQ(f.store().GetCollectionSegments(kCollection), std::vector{segment_id});
  };
  check_copy();
  // The old files must not come back.
  f.Reopen();
  REQUIRE(f.store().LoadAllSegments().ok());
  check_copy();
}

TEST_CASE_TEMPLATE("SegmentStore contract: AddSegments adds segments that the caller filled", F,
                   SEGMENT_STORE_FIXTURES) {
  F f;
  const auto old_id = core::ShardSegmentId(kCollection, 0);
  REQUIRE(f.store()
              .CreateSegmentWithId(old_id, kCollection, kDimension, kMetric, core::IndexType::HNSW)
              .ok());
  std::vector<core::SegmentId> sealed;
  f.store().SetSealCallback([&](core::SegmentId id, core::IndexType type) {
    CHECK_EQ(type, core::IndexType::HNSW);
    sealed.push_back(id);
  });
  CHECK(absl::IsNotFound(f.store().MakeSegment(core::CollectionId(77), 0).status()));

  // Two segments of shard 1, and one of shard 2.
  std::vector<std::unique_ptr<Segment>> segments;
  std::vector<core::SegmentId> ids;
  for (const uint32_t shard : {1U, 1U, 2U}) {
    auto segment = f.store().MakeSegment(kCollection, shard);
    REQUIRE(segment.ok());
    CHECK_EQ((*segment)->GetShardIndex(), shard);
    CHECK_EQ((*segment)->GetIndexType(), core::IndexType::HNSW);
    CHECK_EQ((*segment)->GetMetric(), kMetric);
    REQUIRE((*segment)
                ->AddVectors(test::RandomVectors(5, kDimension, 42),
                             test::SequentialIds(5, 1 + 5 * ids.size()))
                .ok());
    ids.push_back((*segment)->GetId());
    segments.push_back(std::move(*segment));
  }
  CHECK_EQ(f.store().GetCollectionSegments(kCollection), std::vector{old_id});

  SUBCASE("the collection is gone") {
    REQUIRE(f.store().DropSegment(old_id, /*delete_files=*/true).ok());
    CHECK(absl::IsNotFound(f.store().AddSegments(std::move(segments))));
    CHECK(sealed.empty());
    CHECK_EQ(f.store().GetSegmentCount(), 0);
    f.Reopen();
    REQUIRE(f.store().LoadAllSegments().ok());
    CHECK_EQ(f.store().GetSegmentCount(), 0);
    return;
  }
  SUBCASE("the collection is there") {
    REQUIRE(f.store().AddSegments(std::move(segments)).ok());
    CHECK_EQ(sealed, std::vector{ids[0]});
    CHECK_EQ(f.store().GetShardSegments(kCollection, 1), std::vector{ids[0], ids[1]});
    CHECK_EQ(f.store().GetShardSegments(kCollection, 2), std::vector{ids[2]});
    f.Reopen();
    REQUIRE(f.store().LoadAllSegments().ok());
    CHECK_EQ(f.store().GetSegmentCount(), 4);
    for (const auto id : ids) {
      const auto segment = f.store().GetSegment(id).value_or(nullptr);
      REQUIRE_NE(segment, nullptr);
      CHECK_EQ(segment->GetVectorCount(), 5);
    }
  }
}

TEST_CASE_TEMPLATE("SegmentStore contract: ListSegments lists each segment", F,
                   SEGMENT_STORE_FIXTURES) {
  F f;
  CHECK(f.store().ListSegments().empty());
  const auto other = core::CollectionId(2);
  const auto first = *f.store().CreateSegment(kCollection, kDimension, kMetric);
  const auto second = *f.store().CreateSegment(other, kDimension, kMetric);
  REQUIRE(f.store()
              .WriteVectors(first, test::RandomVectors(5, kDimension, 42), test::SequentialIds(5))
              .ok());

  std::map<core::SegmentId, ISegmentStore::SegmentSummary> segments;
  for (const auto& segment : f.store().ListSegments()) segments[segment.segment_id] = segment;
  REQUIRE_EQ(segments.size(), 2);
  CHECK_EQ(segments[first].collection_id, kCollection);
  CHECK_EQ(segments[first].vectors, 5);
  CHECK_NE(segments[first].version, 0);
  CHECK_EQ(segments[first].version, f.store().GetSegment(first).value()->GetVersion());
  CHECK_EQ(segments[first].first_version, segments[first].version);
  CHECK_EQ(segments[second].collection_id, other);
  CHECK_EQ(segments[second].vectors, 0);
  CHECK_EQ(segments[second].version, 0);
  CHECK(segments[first].growing);
  REQUIRE(f.store().SealSegment(first, FlatIndexConfig()).ok());
  for (const auto& segment : f.store().ListSegments()) {
    CHECK_EQ(segment.growing, segment.segment_id == second);
  }
}

TEST_CASE_TEMPLATE("SegmentStore contract: Clear removes every segment", F,
                   SEGMENT_STORE_FIXTURES) {
  F f;
  REQUIRE(f.store().CreateSegment(kCollection, kDimension, kMetric).ok());
  REQUIRE(f.store().CreateSegment(core::CollectionId(2), kDimension, kMetric).ok());
  CHECK_EQ(f.store().GetSegmentCount(), 2);

  f.store().Clear();
  CHECK_EQ(f.store().GetSegmentCount(), 0);
}

TEST_CASE_TEMPLATE("SegmentStore contract: LoadAllSegments recovers a flushed segment", F,
                   SEGMENT_STORE_FIXTURES) {
  F f;
  constexpr core::Dimension kSmall = 4;
  auto segment_id = *f.store().CreateSegment(kCollection, kSmall, kMetric);

  std::vector<core::Vector> vectors;
  std::vector<core::VectorId> ids;
  for (int i = 1; i <= 3; ++i) {
    vectors.emplace_back(std::vector<float>{static_cast<float>(i), 1.0F, 2.0F, 3.0F});
    ids.push_back(core::MakeVectorId(i));
  }
  REQUIRE(f.store().WriteVectors(segment_id, vectors, ids).ok());
  REQUIRE(f.store().SealSegment(segment_id, FlatIndexConfig(kSmall)).ok());
  REQUIRE(f.store().FlushSegment(segment_id).ok());

  // A restart: a new store on the same directories loads nothing until
  // LoadAllSegments runs.
  f.Reopen();
  CHECK_EQ(f.store().GetSegmentCount(), 0);
  REQUIRE(f.store().LoadAllSegments().ok());
  CHECK_EQ(f.store().GetSegmentCount(), 1);

  auto segment = f.store().GetSegment(segment_id).value_or(nullptr);
  REQUIRE_NE(segment, nullptr);
  CHECK_EQ(segment->GetVectorCount(), 3);
  CHECK_EQ(segment->GetVectors(ids, false).found_ids.size(), 3);

  // The index is rebuilt, so search works after the load.
  auto result = segment->Search(core::Vector(std::vector<float>{1.0F, 1.0F, 2.0F, 3.0F}), 2);
  REQUIRE(result.ok());
  REQUIRE_EQ(result->entries.size(), 2);
  CHECK_EQ(result->entries[0].id, core::MakeVectorId(1));
}

TEST_CASE_TEMPLATE("SegmentStore contract: a restart keeps the changes of a sealed segment", F,
                   SEGMENT_STORE_FIXTURES) {
  F f;
  const auto id = *f.store().CreateSegment(kCollection, test::kChangesDimension, kMetric);
  REQUIRE(test::AddSixVectors(**f.store().GetSegment(id)).ok());
  REQUIRE(f.store().SealSegment(id, FlatIndexConfig(test::kChangesDimension)).ok());

  SUBCASE("no flush") { REQUIRE(f.store().ChangeSegment(id, test::ChangeFourVectors).ok()); }
  SUBCASE("changes before the flush") {
    REQUIRE(f.store().ChangeSegment(id, test::ChangeFourVectors).ok());
    REQUIRE(f.store().FlushSegment(id).ok());
  }
  SUBCASE("changes after the flush") {
    REQUIRE(f.store().FlushSegment(id).ok());
    REQUIRE(f.store().ChangeSegment(id, test::ChangeFourVectors).ok());
  }
  test::CheckFourChanges(**f.store().GetSegment(id));
  const auto version = (*f.store().GetSegment(id))->GetVersion();

  for (int restart = 0; restart < 2; ++restart) {
    f.Reopen();
    REQUIRE(f.store().LoadAllSegments().ok());
    const auto segment = f.store().GetSegment(id);
    REQUIRE(segment.ok());
    test::CheckFourChanges(**segment);
    CHECK_EQ((*segment)->GetVersion(), version);
  }
}

TEST_CASE_TEMPLATE("SegmentStore contract: a new copy does not get the old changes", F,
                   SEGMENT_STORE_FIXTURES) {
  F f;
  const auto id = *f.store().CreateSegment(kCollection, test::kChangesDimension, kMetric);
  REQUIRE(test::AddSixVectors(**f.store().GetSegment(id)).ok());
  const auto bytes = (*f.store().GetSegment(id))->SerializeToBytes();
  REQUIRE(bytes.ok());
  REQUIRE(f.store().SealSegment(id, FlatIndexConfig(test::kChangesDimension)).ok());
  REQUIRE(f.store().FlushSegment(id).ok());
  REQUIRE(f.store().ChangeSegment(id, test::ChangeFourVectors).ok());

  auto copy = Segment::DeserializeFromBytes(*bytes);
  REQUIRE(copy.ok());
  REQUIRE(f.store().ReplaceSegment(std::move(*copy), [] { return absl::OkStatus(); }).ok());
  const auto restart = [&] {
    CHECK_EQ((*f.store().GetSegment(id))->GetVectorCount(), 6);
    f.Reopen();
    REQUIRE(f.store().LoadAllSegments().ok());
    CHECK_EQ((*f.store().GetSegment(id))->GetVectorCount(), 6);
  };
  restart();
  REQUIRE(f.store().SealSegment(id, FlatIndexConfig(test::kChangesDimension)).ok());
  REQUIRE(f.store().FlushSegment(id).ok());
  restart();
}

TEST_CASE_TEMPLATE("SegmentStore contract: ChangeSegment gives the error of the change", F,
                   SEGMENT_STORE_FIXTURES) {
  F f;
  const auto fail = [](Segment&) { return absl::AbortedError("no change"); };
  CHECK(absl::IsNotFound(f.store().ChangeSegment(core::MakeSegmentId(99), fail)));
  const auto id = *f.store().CreateSegment(kCollection, kDimension, kMetric);
  CHECK(absl::IsAborted(f.store().ChangeSegment(id, fail)));
}

#undef SEGMENT_STORE_FIXTURES

}  // namespace
}  // namespace gvdb::storage
