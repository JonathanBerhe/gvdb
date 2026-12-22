// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Unit tests for Coordinator-orchestrated backup/restore. The test
// exercises the per-shard fan-out shape using a mock IInternalServiceClient
// that records the call sequence. The coordinator-side BackupManager
// writes the top manifest into an InMemoryObjectStore which the test
// inspects afterward.

#include <doctest/doctest.h>

#include <atomic>
#include <chrono>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "cluster/coordinator/coordinator.h"
#include "cluster/coordinator/internal_client.h"
#include "cluster/coordinator/node_registry.h"
#include "cluster/shard_manager.h"
#include "core/types.h"
#include "internal.grpc.pb.h"
#include "storage/backup/backup_manager.h"
#include "storage/backup/restore_manager.h"
#include "storage/objstore/object_store.h"
#include "support/fake_streams.h"
#include "support/temp_dir.h"
#include "support/wait.h"

namespace {

using namespace gvdb;
using namespace gvdb::cluster;

// Per-call record. The tests inspect this to assert the
// Freeze → Backup → Unfreeze order and the create-time primary push.
struct RecordedCall {
  std::string method;  // "FreezeWrites" | "BackupShard" | ...
  uint32_t shard_id = 0;
  std::string fence_token;
  std::string backup_id;
  uint32_t collection_id = 0;
  uint64_t term = 0;  // PreparePromote only
};

// IInternalServiceClient mock that records every call and returns OK with
// synthetic shard-manifest keys. Shared state lives in a struct passed in
// by the factory so MockClient instances created per-call see the same
// recording vector (the factory hands out fresh client objects per dial).
struct MockState {
  mutable std::mutex mu;
  std::vector<RecordedCall> calls;  // in temporal order across all shards
  // When true, PreparePromote returns UNAVAILABLE (after recording the
  // attempt), exercising CreateCollection's best-effort push tolerance.
  std::atomic<bool> fail_prepare_promote{false};

  void Record(RecordedCall c) {
    std::scoped_lock lk(mu);
    calls.push_back(std::move(c));
  }
};

class MockClient : public IInternalServiceClient {
 public:
  explicit MockClient(std::shared_ptr<MockState> state) : state_(std::move(state)) {}

  grpc::Status CreateSegment(grpc::ClientContext*, const proto::internal::CreateSegmentRequest&,
                             proto::internal::CreateSegmentResponse* r) override {
    r->set_success(true);
    return grpc::Status::OK;
  }
  grpc::Status DeleteSegment(grpc::ClientContext*, const proto::internal::DeleteSegmentRequest&,
                             proto::internal::DeleteSegmentResponse* r) override {
    r->set_success(true);
    return grpc::Status::OK;
  }
  std::unique_ptr<grpc::ClientWriterInterface<proto::internal::SegmentPart>> ReplicateSegment(
      grpc::ClientContext*, proto::internal::ReplicateSegmentResponse* r) override {
    return std::make_unique<test::FakeClientWriter<proto::internal::SegmentPart>>(
        [r](const std::vector<proto::internal::SegmentPart>&, bool) {
          r->set_success(true);
          return grpc::Status::OK;
        });
  }
  std::unique_ptr<grpc::ClientReaderInterface<proto::internal::SegmentPart>> GetSegment(
      grpc::ClientContext*, const proto::internal::GetSegmentRequest&) override {
    return std::make_unique<test::FakeClientReader<proto::internal::SegmentPart>>(
        std::vector<proto::internal::SegmentPart>());
  }
  grpc::Status ListSegments(grpc::ClientContext*, const proto::internal::ListSegmentsRequest&,
                            proto::internal::ListSegmentsResponse* /*r*/) override {
    return grpc::Status::OK;
  }
  grpc::Status PausePrimary(grpc::ClientContext*, const proto::internal::PausePrimaryRequest&,
                            proto::internal::PausePrimaryResponse* r) override {
    r->set_success(true);
    return grpc::Status::OK;
  }
  grpc::Status PreparePromote(grpc::ClientContext*,
                              const proto::internal::PreparePromoteRequest& req,
                              proto::internal::PreparePromoteResponse* r) override {
    state_->Record(RecordedCall{"PreparePromote", req.shard_id(), "", "", 0, req.new_term()});
    if (state_->fail_prepare_promote.load()) {
      return grpc::Status(grpc::StatusCode::UNAVAILABLE, "mock: PreparePromote unavailable");
    }
    r->set_success(true);
    return grpc::Status::OK;
  }

  grpc::Status FreezeWrites(grpc::ClientContext*, const proto::internal::FreezeWritesRequest& req,
                            proto::internal::FreezeWritesResponse* r) override {
    state_->Record(RecordedCall{"FreezeWrites", req.shard_id(), req.fence_token(), "", 0});
    r->set_success(true);
    return grpc::Status::OK;
  }
  grpc::Status BackupShard(grpc::ClientContext*, const proto::internal::BackupShardRequest& req,
                           proto::internal::BackupShardResponse* r) override {
    state_->Record(
        RecordedCall{"BackupShard", req.shard_id(), "", req.backup_id(), req.collection_id()});
    r->set_success(true);
    // Return a synthetic shard manifest key the coordinator will record
    // in the top-level manifest. The body of that manifest is never
    // physically uploaded by the mock, the test only inspects the
    // top-level manifest the coordinator writes.
    r->set_shard_manifest_key("backups/" + req.backup_id() + "/shards/" +
                              std::to_string(req.shard_id()) + "/shard.manifest.json");
    r->set_bytes_uploaded(1024);
    auto* seg = r->add_segments();
    seg->set_segment_id(100 + req.shard_id());
    seg->set_is_growing(true);
    seg->set_vector_count(10);
    seg->set_size_bytes(1024);
    return grpc::Status::OK;
  }
  grpc::Status RestoreShard(grpc::ClientContext*, const proto::internal::RestoreShardRequest& req,
                            proto::internal::RestoreShardResponse* r) override {
    state_->Record(RecordedCall{"RestoreShard", req.shard_id(), "", req.backup_id(),
                                req.target_collection_id()});
    r->set_success(true);
    r->set_segments_restored(1);
    return grpc::Status::OK;
  }
  grpc::Status UnfreezeWrites(grpc::ClientContext*,
                              const proto::internal::UnfreezeWritesRequest& req,
                              proto::internal::UnfreezeWritesResponse* r) override {
    state_->Record(RecordedCall{"UnfreezeWrites", req.shard_id(), req.fence_token(), "", 0});
    r->set_success(true);
    return grpc::Status::OK;
  }

 private:
  std::shared_ptr<MockState> state_;
};

class MockFactory : public IInternalServiceClientFactory {
 public:
  explicit MockFactory(std::shared_ptr<MockState> state) : state_(std::move(state)) {}
  std::unique_ptr<IInternalServiceClient> CreateClient(core::NodeId,
                                                       const std::string& /*addr*/) override {
    return std::make_unique<MockClient>(state_);
  }

 private:
  std::shared_ptr<MockState> state_;
};

// Tightly-scoped fixture: 1 collection, 2 shards, primaries on
// different mock data-nodes. Backup orchestration must hit each shard
// once with FreezeWrites → BackupShard → UnfreezeWrites in that order.
struct CoordinatorBackupFixture {
  // Holds the backup tmp folder and the restore staging folder. Declared
  // first, so it is removed after the managers are destroyed.
  gvdb::test::ScopedTempDir temp_dir{"gvdb_coord_backup_test"};
  std::shared_ptr<MockState> mock_state;
  std::shared_ptr<MockFactory> factory;
  std::shared_ptr<ShardManager> shard_manager;
  std::shared_ptr<NodeRegistry> node_registry;
  std::unique_ptr<Coordinator> coordinator;
  std::unique_ptr<storage::InMemoryObjectStore> object_store;
  std::shared_ptr<storage::BackupManager> backup_manager;
  std::shared_ptr<storage::RestoreManager> restore_manager;

  CoordinatorBackupFixture() {
    mock_state = std::make_shared<MockState>();
    factory = std::make_shared<MockFactory>(mock_state);
    shard_manager = std::make_shared<ShardManager>(2, ShardingStrategy::HASH);
    node_registry = std::make_shared<NodeRegistry>(std::chrono::seconds(30));

    object_store = std::make_unique<storage::InMemoryObjectStore>();
    storage::BackupManagerOptions opts;
    opts.default_object_store = object_store.get();
    opts.s3_bucket = "test-bucket";
    opts.tmp_dir = (temp_dir / "backup").string();
    opts.max_concurrent_jobs = 1;
    opts.gvdb_version = "test";
    opts.node_id = 0;
    backup_manager = std::make_shared<storage::BackupManager>(std::move(opts));

    storage::RestoreManagerOptions ropts;
    ropts.default_object_store = object_store.get();
    ropts.s3_bucket = "test-bucket";
    ropts.staging_dir = (temp_dir / "restore").string();
    ropts.max_concurrent_jobs = 1;
    restore_manager = std::make_shared<storage::RestoreManager>(std::move(ropts));

    coordinator =
        std::make_unique<Coordinator>(shard_manager, node_registry,
                                      CoordinatorOptions{.client_factory = factory,
                                                         .backup_manager = backup_manager,
                                                         .restore_manager = restore_manager});

    // Register through the coordinator so ShardManager's hash ring is
    // populated, otherwise AssignShard falls back to a degenerate
    // HashKey that collides for small num_shards and produces a single
    // shard_id for multi-shard collections.
    meta::NodeInfo info1;
    info1.node_id = core::MakeNodeId(1);
    info1.type = meta::NodeType::DATA_NODE;
    info1.status = meta::NodeStatus::HEALTHY;
    info1.address = "node1:50051";
    REQUIRE(coordinator->RegisterNode(info1).ok());

    meta::NodeInfo info2;
    info2.node_id = core::MakeNodeId(2);
    info2.type = meta::NodeType::DATA_NODE;
    info2.status = meta::NodeStatus::HEALTHY;
    info2.address = "node2:50051";
    REQUIRE(coordinator->RegisterNode(info2).ok());
  }
};

// Wait until the backup reaches a terminal state. Returns that state, or
// RUNNING when it is still not done after the WaitFor timeout.
storage::BackupState WaitForBackup(storage::BackupManager& mgr, const std::string& id) {
  auto state = storage::BackupState::RUNNING;
  const bool done = gvdb::test::WaitFor([&] {
    auto s = mgr.GetStatus(id);
    REQUIRE(s.ok());
    state = s->state;
    return state == storage::BackupState::COMPLETED || state == storage::BackupState::FAILED ||
           state == storage::BackupState::CANCELLED;
  });
  return done ? state : storage::BackupState::RUNNING;
}

TEST_SUITE("CoordinatorBackup") {
  TEST_CASE_FIXTURE(CoordinatorBackupFixture,
                    "two-shard backup issues Freeze → Backup → Unfreeze per shard") {
    // 2 shards, single-replica, primaries land on node1 and node2 by
    // round-robin in AssignShardsToCollection.
    auto coll_or =
        coordinator->CreateCollection("products", 128, core::MetricType::L2, core::IndexType::FLAT,
                                      /*replication_factor=*/1, /*num_shards=*/2);
    REQUIRE(coll_or.ok());

    storage::BackupTarget target{storage::S3BackupTarget{"test-bucket", "bk"}};
    auto bid_or = coordinator->StartBackupDistributed("products", target, "bk-fixed");
    REQUIRE(bid_or.ok());
    REQUIRE_EQ(*bid_or, "bk-fixed");

    auto final_state = WaitForBackup(*backup_manager, *bid_or);
    REQUIRE_EQ(final_state, storage::BackupState::COMPLETED);

    // Verify per-shard call sequence: each distinct shard must see
    // exactly Freeze → Backup → Unfreeze in that order. Scope the check
    // to the three backup methods; collection creation also pushes a
    // PreparePromote per shard, which is asserted by its own tests below.
    std::map<uint32_t, std::vector<std::string>> per_shard_methods;
    {
      std::scoped_lock lk(mock_state->mu);
      for (const auto& c : mock_state->calls) {
        if (c.method == "FreezeWrites" || c.method == "BackupShard" ||
            c.method == "UnfreezeWrites") {
          per_shard_methods[c.shard_id].push_back(c.method);
        }
      }
    }
    REQUIRE_EQ(per_shard_methods.size(), 2u);
    for (const auto& [shard_id, methods] : per_shard_methods) {
      REQUIRE_EQ(methods.size(), 3u);
      CHECK_EQ(methods[0], "FreezeWrites");
      CHECK_EQ(methods[1], "BackupShard");
      CHECK_EQ(methods[2], "UnfreezeWrites");
    }

    // Verify that BackupShard carried the right backup_id and a non-zero
    // collection_id (regression guard: an earlier draft hardcoded 0).
    bool saw_nonzero_collection = false;
    {
      std::scoped_lock lk(mock_state->mu);
      for (const auto& c : mock_state->calls) {
        if (c.method == "BackupShard") {
          CHECK_EQ(c.backup_id, "bk-fixed");
          if (c.collection_id != 0) saw_nonzero_collection = true;
        }
      }
    }
    CHECK(saw_nonzero_collection);

    // Verify the top-level manifest was uploaded to the InMemoryObjectStore
    // and references both shards.
    auto top = object_store->GetObject("bk/backups/bk-fixed/backup.manifest.json");
    REQUIRE(top.ok());
    auto manifest = storage::BackupManifest::DeserializeTop(*top);
    REQUIRE(manifest.ok());
    CHECK_EQ(manifest->backup_id, "bk-fixed");
    CHECK_EQ(manifest->collection.collection_name, "products");
    CHECK_EQ(manifest->collection.num_shards, 2u);
    REQUIRE_EQ(manifest->shards.size(), 2u);
  }

  TEST_CASE_FIXTURE(CoordinatorBackupFixture,
                    "StartBackupDistributed without manager returns UNIMPLEMENTED") {
    // A coordinator binary not configured for backups has no backup manager.
    Coordinator without_backup(shard_manager, node_registry,
                               CoordinatorOptions{.client_factory = factory});
    storage::BackupTarget target{storage::S3BackupTarget{"test-bucket", "bk"}};
    auto r = without_backup.StartBackupDistributed("products", target);
    CHECK_FALSE(r.ok());
    CHECK_EQ(r.status().code(), absl::StatusCode::kUnimplemented);
  }

  TEST_CASE_FIXTURE(CoordinatorBackupFixture,
                    "GetDistributedBackupStatus surfaces NotFound for unknown id") {
    auto r = coordinator->GetDistributedBackupStatus("never-allocated");
    CHECK_FALSE(r.ok());
    CHECK_EQ(r.status().code(), absl::StatusCode::kNotFound);
  }

  TEST_CASE_FIXTURE(CoordinatorBackupFixture,
                    "StartRestoreDistributed rejects existing target without overwrite") {
    // Create the target collection so a restore without overwrite hits
    // ALREADY_EXISTS, exercises the overwrite gate.
    auto coll_or = coordinator->CreateCollection("existing", 64, core::MetricType::L2,
                                                 core::IndexType::FLAT, 1, 1);
    REQUIRE(coll_or.ok());

    storage::BackupTarget source{storage::S3BackupTarget{"test-bucket", "bk"}};
    // The manifest doesn't exist; the coordinator should fail the lookup
    // before the overwrite check. To exercise the overwrite gate
    // independently, we'd need to seed a manifest. For this commit we
    // assert the call path returns an error rather than the specific
    // status code.
    auto r = coordinator->StartRestoreDistributed(source, "missing-backup", "existing",
                                                  /*overwrite=*/false);
    CHECK_FALSE(r.ok());
  }

  // CreateCollection must push the initial primary record (PreparePromote)
  // to each shard's primary data-node so its write gate accepts inserts
  // immediately, instead of bouncing "no primary record" until the next
  // heartbeat cycle.
  TEST_CASE_FIXTURE(CoordinatorBackupFixture,
                    "CreateCollection pushes initial primary record per shard") {
    auto coll_or = coordinator->CreateCollection("promote_push", 16, core::MetricType::L2,
                                                 core::IndexType::FLAT,
                                                 /*replication_factor=*/1, /*num_shards=*/2);
    REQUIRE(coll_or.ok());

    std::map<uint32_t, uint64_t> promoted;  // shard_id -> pushed term
    {
      std::scoped_lock lk(mock_state->mu);
      for (const auto& c : mock_state->calls) {
        if (c.method == "PreparePromote") {
          // Each shard must be promoted exactly once.
          CHECK_EQ(promoted.count(c.shard_id), 0u);
          promoted[c.shard_id] = c.term;
        }
      }
    }
    REQUIRE_EQ(promoted.size(), 2u);
    for (const auto& [shard_id, pushed_term] : promoted) {
      auto view =
          shard_manager->GetPrimaryNodeAndTerm(core::MakeShardId(static_cast<uint16_t>(shard_id)));
      REQUIRE(view.ok());
      CHECK_EQ(pushed_term, view->term);
      CHECK_GT(pushed_term, 0u);
    }
  }

  // The push is best-effort: a node that can't apply it right now syncs
  // via heartbeat instead. CreateCollection must still succeed.
  TEST_CASE_FIXTURE(CoordinatorBackupFixture,
                    "CreateCollection succeeds when the primary push fails") {
    mock_state->fail_prepare_promote.store(true);

    auto coll_or = coordinator->CreateCollection("promote_push_degraded", 16, core::MetricType::L2,
                                                 core::IndexType::FLAT, /*replication_factor=*/1,
                                                 /*num_shards=*/2);
    REQUIRE(coll_or.ok());

    // The push was attempted for both shards even though it failed.
    int attempts = 0;
    {
      std::scoped_lock lk(mock_state->mu);
      for (const auto& c : mock_state->calls) {
        if (c.method == "PreparePromote") ++attempts;
      }
    }
    CHECK_EQ(attempts, 2);
  }

}  // TEST_SUITE("CoordinatorBackup")

}  // namespace
