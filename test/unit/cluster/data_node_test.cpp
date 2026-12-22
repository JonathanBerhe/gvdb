// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include <doctest/doctest.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <thread>

#include "cluster/datanode/data_node.h"
#include "core/types.h"
#include "core/vector.h"
#include "index/index_factory.h"
#include "storage/objstore/object_store.h"
#include "storage/segment/segment_cache.h"
#include "storage/segment/segment_manager.h"
#include "storage/segment/tiered_segment_manager.h"
#include "support/temp_dir.h"
#include "support/vectors.h"
#include "support/wait.h"

namespace {

using namespace gvdb;
using namespace gvdb::cluster;

// ============================================================================
// DataNode Tests
// ============================================================================

class DataNodeTest {
 public:
  static constexpr size_t kSegmentMaxBytes = size_t{1024} * 1024;

  DataNodeTest() {
    segment_store_ = std::make_shared<storage::SegmentManager>(test_dir_.str(), &index_factory_,
                                                               kSegmentMaxBytes);
    data_node_ = DataNode::Create(segment_store_);

    collection_id_ = core::MakeCollectionId(1);
    dimension_ = 32;
    metric_ = core::MetricType::L2;
  }

  // Create a GROWING segment with vectors
  core::SegmentId CreateSegmentWithVectors(size_t count) {
    auto seg_result = segment_store_->CreateSegment(collection_id_, dimension_, metric_);
    auto seg_id = *seg_result;

    auto vectors = gvdb::test::RandomVectors(count, dimension_);
    auto ids = gvdb::test::SequentialIds(count, next_id_);
    next_id_ += count;

    auto segment = segment_store_->GetSegment(seg_id).value();
    REQUIRE(segment->AddVectors(vectors, ids).ok());
    return seg_id;
  }

  // Declared first, so the folder is removed after every other member is gone.
  gvdb::test::ScopedTempDir test_dir_{"gvdb_data_node_test"};
  index::IndexFactory index_factory_;
  std::shared_ptr<storage::ISegmentStore> segment_store_;
  std::shared_ptr<DataNode> data_node_;
  core::CollectionId collection_id_;
  core::Dimension dimension_;
  core::MetricType metric_;
  uint64_t next_id_ = 1;
};

// ============================================================================
// Task Queue Tests
// ============================================================================

TEST_CASE_FIXTURE(DataNodeTest, "HasPendingTasks true after scheduling") {
  BuildTask task{core::MakeSegmentId(1), core::IndexType::FLAT, 5};
  REQUIRE(data_node_->ScheduleBuildTask(task).ok());
  CHECK(data_node_->HasPendingTasks());
}

TEST_CASE_FIXTURE(DataNodeTest, "MultipleTasks accumulate") {
  for (uint32_t i = 1; i <= 5; ++i) {
    BuildTask task{core::MakeSegmentId(i), core::IndexType::HNSW, uint64_t{i} * 10};
    REQUIRE(data_node_->ScheduleBuildTask(task).ok());
  }
  CHECK_EQ(data_node_->GetPendingTaskCount(), 5);
}

TEST_CASE_FIXTURE(DataNodeTest, "BuildTask priority ordering") {
  BuildTask low{core::MakeSegmentId(1), core::IndexType::FLAT, 1};
  BuildTask high{core::MakeSegmentId(3), core::IndexType::FLAT, 100};
  CHECK(low < high);
  CHECK_FALSE(high < low);
}

// ============================================================================
// BuildIndex Tests
// ============================================================================

TEST_CASE_FIXTURE(DataNodeTest, "BuildIndex seals growing segment") {
  auto seg_id = CreateSegmentWithVectors(50);
  auto segment = segment_store_->GetSegment(seg_id).value();
  CHECK_EQ(segment->GetState(), core::SegmentState::GROWING);

  auto status = data_node_->BuildIndex(seg_id, core::IndexType::FLAT);
  INFO("BuildIndex failed: " << status.message());
  REQUIRE(status.ok());

  CHECK_EQ(segment->GetState(), core::SegmentState::SEALED);
  CHECK_EQ(segment->GetVectorCount(), 50);
}

TEST_CASE_FIXTURE(DataNodeTest, "BuildIndex with HNSW") {
  auto seg_id = CreateSegmentWithVectors(100);

  auto status = data_node_->BuildIndex(seg_id, core::IndexType::HNSW);
  REQUIRE(status.ok());

  auto segment = segment_store_->GetSegment(seg_id).value();
  CHECK_EQ(segment->GetState(), core::SegmentState::SEALED);

  // Verify search works on sealed segment
  auto query = gvdb::test::RandomVectors(1, dimension_, /*seed=*/7).front();
  auto result = segment->Search(query, 5);
  REQUIRE(result.ok());
  CHECK_EQ(result->entries.size(), 5);
}

TEST_CASE_FIXTURE(DataNodeTest, "BuildIndex rejects empty segment") {
  auto seg_result = segment_store_->CreateSegment(collection_id_, dimension_, metric_);
  auto seg_id = *seg_result;

  auto status = data_node_->BuildIndex(seg_id, core::IndexType::FLAT);
  CHECK_FALSE(status.ok());
  CHECK(absl::IsFailedPrecondition(status));
}

TEST_CASE_FIXTURE(DataNodeTest, "BuildIndex rejects already sealed") {
  auto seg_id = CreateSegmentWithVectors(50);
  REQUIRE(data_node_->BuildIndex(seg_id, core::IndexType::FLAT).ok());

  // Try to build again
  auto status = data_node_->BuildIndex(seg_id, core::IndexType::FLAT);
  CHECK_FALSE(status.ok());
  CHECK(absl::IsFailedPrecondition(status));
}

TEST_CASE_FIXTURE(DataNodeTest, "BuildIndex rejects nonexistent segment") {
  auto status = data_node_->BuildIndex(core::MakeSegmentId(999), core::IndexType::FLAT);
  CHECK_FALSE(status.ok());
  CHECK(absl::IsNotFound(status));
}

// Regression: BuildIndex must flush the sealed segment so tiered storage
// uploads it to the object store. Sealing alone leaves the segment memory-only;
// the cold tier stays empty (segments never reach S3/GCS/filesystem).
TEST_CASE("BuildIndex flushes sealed segment to the tiered object store") {
  // Declared first, so the folder is removed after the data node and the
  // tiered store are gone.
  gvdb::test::ScopedTempDir tmp("gvdb_data_node_tiered_test");
  const std::string dir = (tmp / "segments").string();
  const std::string cache_dir = (tmp / "cache").string();
  std::filesystem::create_directories(dir);

  index::IndexFactory factory;
  auto local = std::make_unique<storage::SegmentManager>(dir, &factory);
  auto object_store = std::make_unique<storage::InMemoryObjectStore>();
  auto* store = object_store.get();  // non-owning, for inspection
  auto cache = std::make_unique<storage::SegmentCache>(cache_dir, 256 * 1024 * 1024);
  std::shared_ptr<storage::ISegmentStore> tiered = std::make_shared<storage::TieredSegmentManager>(
      std::move(local), std::move(object_store), std::move(cache), "test-prefix",
      /*upload_threads=*/1);

  const auto data_node = cluster::DataNode::Create(tiered);

  auto collection_id = core::MakeCollectionId(1);
  auto dimension = static_cast<core::Dimension>(32);
  auto seg_id = *tiered->CreateSegment(collection_id, dimension, core::MetricType::L2);
  auto vectors = gvdb::test::RandomVectors(50, dimension);
  auto ids = gvdb::test::SequentialIds(50);
  REQUIRE(tiered->WriteVectors(seg_id, vectors, ids).ok());

  // Before BuildIndex, nothing has been uploaded.
  CHECK_EQ(store->ObjectCount(), 0);

  REQUIRE(data_node->BuildIndex(seg_id, core::IndexType::FLAT).ok());

  // BuildIndex seals + flushes; the flush schedules an async upload. Wait
  // until the upload has written the segment files and the manifest.
  REQUIRE(gvdb::test::WaitFor([store] {
    return store->ObjectCount() > 0 && store->GetObject("test-prefix/manifest.json").ok();
  }));

  CHECK(store->ObjectCount() > 0);
  CHECK(store->GetObject("test-prefix/manifest.json").ok());
}

// ============================================================================
// ProcessBuildQueue Tests
// ============================================================================

TEST_CASE_FIXTURE(DataNodeTest, "ProcessBuildQueue processes all tasks") {
  auto seg1 = CreateSegmentWithVectors(50);
  auto seg2 = CreateSegmentWithVectors(50);

  REQUIRE(data_node_->ScheduleBuildTask({seg1, core::IndexType::FLAT, 10}).ok());
  REQUIRE(data_node_->ScheduleBuildTask({seg2, core::IndexType::FLAT, 20}).ok());

  size_t processed = data_node_->ProcessBuildQueue();
  CHECK_EQ(processed, 2);
  CHECK_FALSE(data_node_->HasPendingTasks());

  // Both segments should be SEALED
  CHECK_EQ(segment_store_->GetSegment(seg1).value()->GetState(), core::SegmentState::SEALED);
  CHECK_EQ(segment_store_->GetSegment(seg2).value()->GetState(), core::SegmentState::SEALED);
}

TEST_CASE_FIXTURE(DataNodeTest, "ProcessBuildQueue handles failed tasks") {
  // Schedule a task for a nonexistent segment
  REQUIRE(
      data_node_->ScheduleBuildTask({core::MakeSegmentId(999), core::IndexType::FLAT, 10}).ok());

  // Also schedule a valid one
  auto seg = CreateSegmentWithVectors(50);
  REQUIRE(data_node_->ScheduleBuildTask({seg, core::IndexType::FLAT, 5}).ok());

  size_t processed = data_node_->ProcessBuildQueue();
  CHECK_EQ(processed, 1);  // Only the valid one succeeds
}

// PQ cannot cut 100 dimensions into 8 equal parts. CreateCollection refuses
// such a collection, but the disk can have an older one.
TEST_CASE_FIXTURE(DataNodeTest, "A segment that no index can hold does not stop the build queue") {
  dimension_ = 100;
  const auto id = CreateSegmentWithVectors(50);
  REQUIRE(data_node_->ScheduleBuildTask({id, core::IndexType::IVF_PQ, 1}).ok());
  CHECK_EQ(data_node_->ProcessBuildQueue(), 0);

  const auto segment = segment_store_->GetSegment(id).value();
  CHECK_EQ(segment->GetState(), core::SegmentState::GROWING);
  const auto query = gvdb::test::RandomVectors(1, dimension_);
  const auto found = segment->Search(query[0], 5);
  REQUIRE(found.ok());
  CHECK_EQ(found->entries.size(), 5);
}

TEST_CASE_FIXTURE(DataNodeTest, "The store schedules a build task for a full segment") {
  // 8191 vectors of 128 bytes leave room for one more.
  const auto full = CreateSegmentWithVectors(kSegmentMaxBytes / 128 - 1);
  auto next = segment_store_->GetWritableSegment(collection_id_, 0, 1024);
  REQUIRE(next != nullptr);
  CHECK(next->GetId() != full);
  CHECK_EQ(data_node_->GetPendingTaskCount(), 1);

  // The store works without its data node, and it does not keep it alive.
  const std::weak_ptr<DataNode> weak_node = data_node_;
  data_node_.reset();
  CHECK(weak_node.expired());
  REQUIRE(next->AddVectors(gvdb::test::RandomVectors(kSegmentMaxBytes / 128 - 1, dimension_),
                           gvdb::test::SequentialIds(kSegmentMaxBytes / 128 - 1, next_id_))
              .ok());
  CHECK(segment_store_->GetWritableSegment(collection_id_, 0, 1024) != nullptr);

  // The end of the store syncs the logs and waits for the uploads that run.
  const std::weak_ptr<storage::ISegmentStore> weak_store = segment_store_;
  segment_store_.reset();
  CHECK(weak_store.expired());
}

// The program joins the loops after the shutdown flag is set. Each loop ends
// within one step of common::kStopCheckInterval, not after its interval:
// 5 s for the build loop and 30 s for the TTL sweep before the fix.
TEST_CASE_FIXTURE(DataNodeTest, "The build loop and the TTL sweep end soon after shutdown") {
  std::atomic<bool> shutdown{false};
  std::thread build([&] { data_node_->RunBuildLoop(shutdown); });
  std::thread sweep([&] { data_node_->RunTTLSweepLoop(shutdown); });
  // Let both loops reach their wait.
  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  const auto start = std::chrono::steady_clock::now();
  shutdown = true;
  build.join();
  sweep.join();
  CHECK(std::chrono::steady_clock::now() - start < std::chrono::seconds(2));
}

}  // namespace
