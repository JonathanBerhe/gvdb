// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "storage/segment/index_builder.h"

#include <doctest/doctest.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <functional>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <utility>

#include "core/types.h"
#include "index/index_factory.h"
#include "storage/objstore/object_store.h"
#include "storage/segment/segment_cache.h"
#include "storage/segment/segment_manager.h"
#include "storage/segment/tiered_segment_manager.h"
#include "support/held_index_builder.h"
#include "support/metrics.h"
#include "support/temp_dir.h"
#include "support/vectors.h"
#include "support/wait.h"

namespace {

using namespace gvdb;
using core::SegmentState;
using storage::IndexBuilder;

// Calls `on_seal` before each index build.
class WatchedStore : public storage::SegmentManager {
 public:
  using SegmentManager::SegmentManager;

  std::function<void()> on_seal;

  absl::Status SealSegment(core::SegmentId id, const core::IndexConfig& config) override {
    if (on_seal) on_seal();
    return SegmentManager::SealSegment(id, config);
  }
};

class IndexBuilderTest {
 public:
  static constexpr core::Dimension kDimension = 32;
  static constexpr size_t kVectorBytes = kDimension * sizeof(float);
  static constexpr size_t kSegmentBytes = size_t{1024} * 1024;
  // A segment with this many vectors has room for one more.
  static constexpr size_t kAlmostFull = kSegmentBytes / kVectorBytes - 1;

  IndexBuilderTest() { Open(); }

  // Starts with the segments on the disk, as a program does.
  void Open() {
    builder_.reset();
    store_.reset();
    store_ = std::make_shared<WatchedStore>(test_dir_.str(), &index_factory_, kSegmentBytes);
    REQUIRE(store_->LoadAllSegments().ok());
    builder_ = IndexBuilder::Create(store_);
  }

  void Fill(core::SegmentId id, size_t count, core::Dimension dimension = kDimension) {
    REQUIRE(store_
                ->WriteVectors(id, test::RandomVectors(count, dimension),
                               test::SequentialIds(count, next_id_))
                .ok());
    next_id_ += count;
  }

  // A new growing segment. The first one of the test is the first one of the
  // collection.
  core::SegmentId Growing(size_t count, core::Dimension dimension = kDimension) {
    const auto id = store_->CreateSegment(collection_, dimension, core::MetricType::L2);
    REQUIRE(id.ok());
    if (count > 0) Fill(*id, count, dimension);
    return *id;
  }

  // The segment for a write that needs more room than an almost full segment
  // has.
  core::SegmentId Rotate() {
    const auto segment = store_->GetWritableSegment(collection_, 0, 8 * kVectorBytes);
    REQUIRE(segment != nullptr);
    return segment->GetId();
  }

  SegmentState StateOf(core::SegmentId id) { return store_->GetSegment(id).value()->GetState(); }

  // True when the segment has its index and its files are on the disk.
  bool IsBuilt(core::SegmentId id) {
    const std::string folder = "segment_" + std::to_string(core::ToUInt64(id));
    return StateOf(id) == SegmentState::SEALED && store_->GetSegment(id).value()->HasIndex() &&
           std::filesystem::exists(test_dir_ / folder / "metadata.txt");
  }

  // Declared first, so the folder is removed after every other member is gone.
  test::ScopedTempDir test_dir_{"gvdb_index_builder_test"};
  index::IndexFactory index_factory_;
  std::shared_ptr<WatchedStore> store_;
  std::shared_ptr<IndexBuilder> builder_;
  core::CollectionId collection_ = core::MakeCollectionId(1);
  uint64_t next_id_ = 1;
};

TEST_CASE_FIXTURE(IndexBuilderTest, "A build seals and flushes a growing segment") {
  for (const auto type : {core::IndexType::FLAT, core::IndexType::HNSW}) {
    CAPTURE(std::to_underlying(type));
    const auto id = Growing(100);
    REQUIRE(builder_->Build(id, type).ok());

    const auto segment = store_->GetSegment(id).value();
    CHECK(IsBuilt(id));
    CHECK_EQ(segment->GetVectorCount(), 100);
    const auto found = segment->Search(test::RandomVectors(1, kDimension, /*seed=*/7).front(), 5);
    REQUIRE(found.ok());
    CHECK_EQ(found->entries.size(), 5);
    // The segment does not change again.
    CHECK(absl::IsFailedPrecondition(builder_->Build(id, type)));
  }
}

TEST_CASE_FIXTURE(IndexBuilderTest, "A build needs a segment with vectors") {
  CHECK(absl::IsFailedPrecondition(builder_->Build(Growing(0), core::IndexType::FLAT)));
  CHECK(absl::IsNotFound(builder_->Build(core::MakeSegmentId(999), core::IndexType::FLAT)));
}

// Regression: sealing alone leaves the segment in memory only, and the object
// store stays empty.
TEST_CASE("A build uploads the segment of a tiered store") {
  // Declared first, so the folder is removed after the builder and the tiered
  // store are gone.
  test::ScopedTempDir tmp("gvdb_index_builder_tiered_test");
  const std::string dir = (tmp / "segments").string();
  std::filesystem::create_directories(dir);

  index::IndexFactory factory;
  auto objects = std::make_unique<storage::InMemoryObjectStore>();
  auto* uploaded = objects.get();
  const auto store = std::make_shared<storage::TieredSegmentManager>(
      std::make_unique<storage::SegmentManager>(dir, &factory), std::move(objects),
      std::make_unique<storage::SegmentCache>((tmp / "cache").string(), 256 * 1024 * 1024),
      "test-prefix", /*upload_threads=*/1);
  const auto builder = IndexBuilder::Create(store);

  constexpr core::Dimension kDimension = 32;
  const auto id =
      *store->CreateSegment(core::MakeCollectionId(1), kDimension, core::MetricType::L2);
  REQUIRE(
      store->WriteVectors(id, test::RandomVectors(50, kDimension), test::SequentialIds(50)).ok());
  CHECK_EQ(uploaded->ObjectCount(), 0);

  REQUIRE(builder->Build(id, core::IndexType::FLAT).ok());
  CHECK(test::WaitFor([&] { return uploaded->GetObject("test-prefix/manifest.json").ok(); }));
}

TEST_CASE_FIXTURE(IndexBuilderTest, "A write that fills a segment does not wait for the build") {
  const auto first = Growing(kAlmostFull);
  const auto second = Rotate();
  CHECK_NE(second, first);
  CHECK_EQ(StateOf(first), SegmentState::GROWING);
  CHECK_EQ(builder_->PendingCount(), 1);

  // The next rotation finds both segments full, and the first one waits
  // already.
  Fill(second, kAlmostFull);
  const auto third = Rotate();
  CHECK_NE(third, second);
  CHECK_EQ(builder_->PendingCount(), 2);

  // The first one that became full is the first one with an index.
  CHECK(builder_->BuildNext());
  CHECK(IsBuilt(first));
  CHECK_EQ(StateOf(second), SegmentState::GROWING);
  CHECK(builder_->BuildNext());
  CHECK(IsBuilt(second));
  CHECK_FALSE(builder_->BuildNext());
  CHECK_EQ(StateOf(third), SegmentState::GROWING);
}

// PQ cannot cut 100 dimensions into 8 equal parts. CreateCollection refuses
// such a collection, but the disk can have an older one.
TEST_CASE_FIXTURE(IndexBuilderTest, "A failed build does not stop the next one") {
  const auto bad = Growing(50, /*dimension=*/100);
  const auto good = Growing(50);
  const auto dropped = Growing(50);
  builder_->Schedule(core::MakeSegmentId(999), core::IndexType::FLAT);
  CHECK_EQ(builder_->PendingCount(), 0);
  builder_->Schedule(dropped, core::IndexType::FLAT);
  builder_->Schedule(bad, core::IndexType::IVF_PQ);
  builder_->Schedule(good, core::IndexType::FLAT);
  REQUIRE(store_->DropSegment(dropped, true).ok());
  while (builder_->BuildNext()) {
  }
  CHECK_EQ(builder_->PendingCount(), 0);
  CHECK(IsBuilt(good));

  const auto segment = store_->GetSegment(bad).value();
  CHECK_EQ(segment->GetState(), SegmentState::GROWING);
  const auto found = segment->Search(test::RandomVectors(1, 100).front(), 5);
  REQUIRE(found.ok());
  CHECK_EQ(found->entries.size(), 5);
}

TEST_CASE_FIXTURE(IndexBuilderTest, "A stop ends after the build that runs") {
  const auto first = Growing(50);
  const auto second = Growing(50);
  builder_->Schedule(first, core::IndexType::FLAT);
  builder_->Schedule(second, core::IndexType::FLAT);
  std::atomic<bool> stop{false};
  store_->on_seal = [&] { stop = true; };
  builder_->Run(stop);
  CHECK(IsBuilt(first));
  CHECK_EQ(StateOf(second), SegmentState::GROWING);
}

TEST_CASE_FIXTURE(IndexBuilderTest, "A restart schedules the full segments without an index") {
  const auto built = Growing(kAlmostFull);
  const auto full = Rotate();
  CHECK(builder_->BuildNext());
  Fill(full, kAlmostFull);
  const auto writable = Rotate();
  Fill(writable, 3);
  // Another collection has one growing segment, so that one stays.
  collection_ = core::MakeCollectionId(2);
  const auto other = Growing(5);

  Open();
  CHECK_EQ(builder_->PendingCount(), 1);
  while (builder_->BuildNext()) {
  }
  CHECK_NE(StateOf(built), SegmentState::GROWING);
  CHECK(IsBuilt(full));
  CHECK_EQ(StateOf(writable), SegmentState::GROWING);
  CHECK_EQ(StateOf(other), SegmentState::GROWING);
}

TEST_CASE_FIXTURE(IndexBuilderTest, "The builder and the store can end in any order") {
  Growing(kAlmostFull);
  const std::weak_ptr<IndexBuilder> weak_builder = builder_;
  builder_.reset();
  CHECK(weak_builder.expired());
  // The store works without its builder.
  Fill(Rotate(), kAlmostFull);
  Rotate();

  // The end of the store syncs the logs and waits for the uploads that run.
  const std::weak_ptr<storage::ISegmentStore> weak_store = store_;
  store_.reset();
  CHECK(weak_store.expired());
}

bool EndsSoon(const std::future<void>& write) {
  return write.wait_for(std::chrono::seconds(2)) == std::future_status::ready;
}

bool StillWaits(const std::future<void>& write) {
  return write.wait_for(std::chrono::milliseconds(100)) == std::future_status::timeout;
}

TEST_CASE("Writes wait when many segments of their collection wait for an index") {
  const auto collection = core::MakeCollectionId(1);
  const auto write = [](const test::HeldIndexBuilder& builder, core::CollectionId id) {
    return std::async(std::launch::async, [&builder, id] {
      // The first write has no turn before it.
      builder.Get()->PaceWrite(id, test::kHugeWrite);
      builder.Get()->PaceWrite(id, test::kHugeWrite);
    });
  };

  test::HeldIndexBuilder few(collection, IndexBuilder::kSlowWritesFrom - 1);
  CHECK(EndsSoon(write(few, collection)));

  test::HeldIndexBuilder many(collection);
  const auto waiting = write(many, collection);
  CHECK(StillWaits(waiting));
  CHECK(EndsSoon(write(many, core::MakeCollectionId(2))));
  // The end of one build leaves fewer segments than the limit.
  many.Release();
  CHECK(EndsSoon(waiting));
}

TEST_CASE("No write waits for a builder that stopped") {
  const auto collection = core::MakeCollectionId(1);
  test::HeldIndexBuilder builder(collection, IndexBuilder::kSlowWritesFrom + 1);
  builder.Get()->PaceWrite(collection, test::kHugeWrite);
  const auto waiting = std::async(std::launch::async,
                                  [&] { builder.Get()->PaceWrite(collection, test::kHugeWrite); });
  CHECK(StillWaits(waiting));
  builder.Stop();
  CHECK(EndsSoon(waiting));
  CHECK_EQ(builder.Get()->PendingCount(), IndexBuilder::kSlowWritesFrom);
  CHECK(EndsSoon(std::async(std::launch::async,
                            [&] { builder.Get()->PaceWrite(collection, test::kHugeWrite); })));
}

// The program joins the loops after the shutdown flag is set. Each loop ends
// within one step of common::kStopCheckInterval, not after its interval:
// 5 s for the build loop and 30 s for the TTL sweep before the fix.
TEST_CASE_FIXTURE(IndexBuilderTest, "The build loop and the TTL sweep end soon after shutdown") {
  std::atomic<bool> stop{false};
  std::thread build([&] { builder_->Run(stop); });
  std::thread sweep([&] { store_->RunTTLSweepLoop(stop); });
  const auto id = Growing(50);
  builder_->Schedule(id, core::IndexType::FLAT);
  CHECK(test::WaitFor([&] { return IsBuilt(id); }));

  const auto start = std::chrono::steady_clock::now();
  stop = true;
  build.join();
  sweep.join();
  CHECK(std::chrono::steady_clock::now() - start < std::chrono::seconds(2));
}

TEST_CASE_FIXTURE(IndexBuilderTest, "The metrics show how many segments wait for their index") {
  const auto exported = [] {
    const auto metric = test::FindMetric("gvdb_index_builds_pending");
    REQUIRE(metric.has_value());
    return metric->gauge.value;
  };
  CHECK_EQ(exported(), 0);
  builder_->Schedule(Growing(10), core::IndexType::FLAT);
  builder_->Schedule(Growing(10), core::IndexType::FLAT);
  CHECK_EQ(exported(), 2);
  REQUIRE(builder_->BuildNext());
  CHECK_EQ(exported(), 1);
  REQUIRE(builder_->BuildNext());
  CHECK_EQ(exported(), 0);

  // A new builder does not keep the number of the last one.
  builder_->Schedule(Growing(10), core::IndexType::FLAT);
  CHECK_EQ(exported(), 1);
  const auto empty = std::make_shared<storage::SegmentManager>((test_dir_ / "other").string(),
                                                               &index_factory_, kSegmentBytes);
  const auto other = IndexBuilder::Create(empty);
  CHECK_EQ(exported(), 0);
}

TEST_CASE_FIXTURE(IndexBuilderTest, "The builder rebuilds segments with many old vectors") {
  // The segment has 10 vectors, and `deleted` of them are deleted.
  const auto changed_segment = [&](size_t deleted) {
    const auto first_id = next_id_;
    const auto id = Growing(10);
    core::IndexConfig flat;
    flat.index_type = core::IndexType::FLAT;
    flat.dimension = kDimension;
    REQUIRE(store_->SealSegment(id, flat).ok());
    REQUIRE(store_->FlushSegment(id).ok());
    REQUIRE(
        store_->GetSegment(id).value()->DeleteVectors(test::SequentialIds(deleted, first_id)).ok());
    return id;
  };
  const auto indexed = [&](core::SegmentId id) {
    return store_->GetSegment(id).value()->GetIndexedCount();
  };
  const auto few = changed_segment(2);
  const auto many = changed_segment(3);
  const auto more = changed_segment(5);
  std::atomic<bool> stop{false};

  SUBCASE("when it has time") {
    CHECK(builder_->RebuildSegments(stop));
    CHECK_EQ(indexed(few), 10);
    CHECK_EQ(indexed(many), 7);
    CHECK_EQ(indexed(more), 5);
  }
  SUBCASE("not when a segment waits for its index") {
    builder_->Schedule(Growing(10), core::IndexType::FLAT);
    CHECK(builder_->RebuildSegments(stop));
    CHECK_EQ(indexed(many), 10);
    CHECK_EQ(indexed(more), 10);
  }
  SUBCASE("not when the program stops") {
    stop = true;
    CHECK(builder_->RebuildSegments(stop));
    CHECK_EQ(indexed(many), 10);
    CHECK_EQ(indexed(more), 10);
  }
  SUBCASE("a segment that is in use does not count as an error") {
    const auto files =
        store_->GetSegment(many).value()->KeepFiles((test_dir_ / "changes_copy.log").string());
    REQUIRE(files.ok());
    CHECK(builder_->RebuildSegments(stop));
    CHECK_EQ(indexed(many), 10);
    CHECK_EQ(indexed(more), 5);
  }
  SUBCASE("a segment that fails does not stop the others") {
    std::filesystem::create_directories(
        test_dir_ / ("segment_" + std::to_string(core::ToUInt64(many))) / "vectors.bin.tmp");
    CHECK_FALSE(builder_->RebuildSegments(stop));
    CHECK_EQ(indexed(many), 10);
    CHECK_EQ(indexed(more), 5);
  }
  SUBCASE("without a call") {
    std::thread run([&] { builder_->Run(stop, std::chrono::milliseconds(1)); });
    CHECK(test::WaitFor([&] { return indexed(many) == 7 && indexed(more) == 5; }));
    stop = true;
    run.join();
  }
}

}  // namespace
