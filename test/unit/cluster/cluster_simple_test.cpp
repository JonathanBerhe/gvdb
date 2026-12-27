// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include <doctest/doctest.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>
#include "cluster/coordinator/coordinator.h"
#include "cluster/coordinator/node_registry.h"
#include "cluster/coordinator/registry.h"
#include "cluster/shard_manager.h"
#include "core/types.h"
#include "internal.grpc.pb.h"
#include "storage/segment/segment.h"
#include "support/fake_streams.h"
#include "support/node_info.h"
#include "support/shared_document.h"
#include "support/wait.h"

namespace {

using namespace gvdb;
using namespace gvdb::cluster;

// ============================================================================
// Shard Manager Tests
// ============================================================================

class ShardManagerTest {
 public:
  ShardManagerTest() { shard_manager_ = std::make_unique<ShardManager>(16); }

  std::unique_ptr<ShardManager> shard_manager_;
};

TEST_CASE_FIXTURE(ShardManagerTest, "ShardToNodeMapping") {
  core::NodeId node1 = core::MakeNodeId(1);
  core::NodeId node2 = core::MakeNodeId(2);

  core::ShardId shard = core::MakeShardId(0);

  // Set primary node
  auto status = shard_manager_->SetPrimaryNode(shard, node1);
  CHECK(status.ok());

  // Get primary node
  auto primary_result = shard_manager_->GetPrimaryNode(shard);
  REQUIRE(primary_result.ok());
  CHECK_EQ(*primary_result, node1);

  // Add replica
  auto replica_status = shard_manager_->AddReplica(shard, node2);
  CHECK(replica_status.ok());

  // Get replicas
  auto replicas_result = shard_manager_->GetReplicaNodes(shard);
  REQUIRE(replicas_result.ok());
  CHECK_EQ(replicas_result->size(), 1);
  CHECK_EQ((*replicas_result)[0], node2);
}

// ============================================================================
// Coordinator Tests
// ============================================================================

class CoordinatorTest {
 public:
  CoordinatorTest() {
    auto shard_manager = std::make_shared<ShardManager>(16);
    node_registry_ = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
    coordinator_ = std::make_unique<Coordinator>(shard_manager, node_registry_);
  }

  std::shared_ptr<NodeRegistry> node_registry_;
  std::unique_ptr<Coordinator> coordinator_;
};

TEST_CASE_FIXTURE(CoordinatorTest, "CreateCollection") {
  // Register a data node via NodeRegistry (production flow)
  proto::internal::NodeInfo proto_node;
  proto_node.set_node_id(1);
  proto_node.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  proto_node.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  proto_node.set_grpc_address("localhost:50051");
  node_registry_->UpdateNode(proto_node);

  auto result = coordinator_->CreateCollection("test_collection",
                                               128,  // dimension
                                               core::MetricType::L2, core::IndexType::FLAT,
                                               1);  // replication_factor

  REQUIRE(result.ok());
  CHECK_NE(*result, core::kInvalidCollectionId);

  // Verify collection was created
  auto metadata_result = coordinator_->GetCollectionMetadata("test_collection");
  REQUIRE(metadata_result.ok());
  CHECK_EQ(metadata_result->collection_name, "test_collection");
  CHECK_EQ(metadata_result->dimension, 128);
}

TEST_CASE_FIXTURE(CoordinatorTest, "DuplicateCollectionName") {
  // Register a data node via NodeRegistry (production flow)
  proto::internal::NodeInfo proto_node;
  proto_node.set_node_id(1);
  proto_node.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  proto_node.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  proto_node.set_grpc_address("localhost:50051");
  node_registry_->UpdateNode(proto_node);

  // Create first collection
  auto result1 = coordinator_->CreateCollection("test_collection", 128, core::MetricType::L2,
                                                core::IndexType::FLAT, 1);
  REQUIRE(result1.ok());

  // Try to create duplicate
  auto result2 = coordinator_->CreateCollection("test_collection", 64, core::MetricType::COSINE,
                                                core::IndexType::HNSW, 1);
  CHECK_FALSE(result2.ok());
}

TEST_CASE_FIXTURE(CoordinatorTest, "ListCollections") {
  // Register a data node via NodeRegistry (production flow)
  proto::internal::NodeInfo proto_node;
  proto_node.set_node_id(1);
  proto_node.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  proto_node.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  proto_node.set_grpc_address("localhost:50051");
  node_registry_->UpdateNode(proto_node);

  // Create multiple collections
  (void)coordinator_->CreateCollection("coll1", 64, core::MetricType::L2, core::IndexType::FLAT, 1);
  (void)coordinator_->CreateCollection("coll2", 128, core::MetricType::COSINE,
                                       core::IndexType::HNSW, 1);
  (void)coordinator_->CreateCollection("coll3", 256, core::MetricType::INNER_PRODUCT,
                                       core::IndexType::IVF_FLAT, 1);

  auto collections = coordinator_->ListCollections();
  CHECK_EQ(collections.size(), 3);
}

TEST_CASE_FIXTURE(CoordinatorTest, "ListCollections adds the vector counts of the data nodes") {
  const auto heartbeat = [&](uint32_t node_id, const std::map<uint32_t, uint64_t>& counts) {
    proto::internal::NodeInfo node;
    node.set_node_id(node_id);
    node.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
    node.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
    node.set_grpc_address("localhost:50051");
    node.mutable_vector_counts()->mutable_by_collection()->insert(counts.begin(), counts.end());
    node_registry_->UpdateNode(node);
  };
  heartbeat(1, {});
  const auto docs =
      coordinator_->CreateCollection("docs", 64, core::MetricType::L2, core::IndexType::FLAT, 1);
  const auto images =
      coordinator_->CreateCollection("images", 64, core::MetricType::L2, core::IndexType::FLAT, 1);
  REQUIRE(docs.ok());
  REQUIRE(images.ok());

  heartbeat(1, {{core::ToUInt32(*docs), 10}, {core::ToUInt32(*images), 5}});
  heartbeat(2, {{core::ToUInt32(*docs), 20}});
  std::map<std::string, uint64_t> totals;
  for (const auto& collection : coordinator_->ListCollections()) {
    totals[collection.collection_name] = collection.total_vectors;
  }
  CHECK_EQ(totals, std::map<std::string, uint64_t>{{"docs", 30}, {"images", 5}});
}

TEST_CASE_FIXTURE(CoordinatorTest, "DropCollection") {
  proto::internal::NodeInfo proto_node;
  proto_node.set_node_id(1);
  proto_node.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  proto_node.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  proto_node.set_grpc_address("localhost:50051");
  node_registry_->UpdateNode(proto_node);

  auto create_result = coordinator_->CreateCollection("test_collection", 128, core::MetricType::L2,
                                                      core::IndexType::FLAT, 1);
  REQUIRE(create_result.ok());

  auto drop_status = coordinator_->DropCollection("test_collection");
  CHECK(drop_status.ok());

  auto metadata_after_drop = coordinator_->GetCollectionMetadata("test_collection");
  CHECK_FALSE(metadata_after_drop.ok());

  auto collections = coordinator_->ListCollections();
  CHECK_EQ(collections.size(), 0);
}

TEST_CASE_FIXTURE(CoordinatorTest, "DropNonexistentCollection") {
  auto status = coordinator_->DropCollection("nonexistent");
  CHECK_FALSE(status.ok());
}

TEST_CASE_FIXTURE(CoordinatorTest, "DropAndRecreateCollection") {
  proto::internal::NodeInfo proto_node;
  proto_node.set_node_id(1);
  proto_node.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  proto_node.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  proto_node.set_grpc_address("localhost:50051");
  node_registry_->UpdateNode(proto_node);

  auto create_result1 = coordinator_->CreateCollection("test_collection", 128, core::MetricType::L2,
                                                       core::IndexType::FLAT, 1);
  REQUIRE(create_result1.ok());
  auto collection_id1 = *create_result1;

  auto drop_status = coordinator_->DropCollection("test_collection");
  REQUIRE(drop_status.ok());

  auto create_result2 = coordinator_->CreateCollection(
      "test_collection", 256, core::MetricType::COSINE, core::IndexType::HNSW, 1);
  REQUIRE(create_result2.ok());
  auto collection_id2 = *create_result2;

  CHECK_NE(collection_id1, collection_id2);

  auto metadata = coordinator_->GetCollectionMetadata("test_collection");
  REQUIRE(metadata.ok());
  CHECK_EQ(metadata->dimension, 256);
  CHECK_EQ(metadata->metric_type, core::MetricType::COSINE);
}

// ============================================================================
// Additional Coordinator Tests
// ============================================================================

TEST_CASE_FIXTURE(CoordinatorTest, "GetHealthyNodesFiltersByType") {
  // Register a data node via NodeRegistry
  proto::internal::NodeInfo data_node;
  data_node.set_node_id(1);
  data_node.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  data_node.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  data_node.set_grpc_address("localhost:50051");
  node_registry_->UpdateNode(data_node);

  // Register a query node via NodeRegistry
  proto::internal::NodeInfo query_node;
  query_node.set_node_id(2);
  query_node.set_node_type(proto::internal::NodeType::NODE_TYPE_QUERY_NODE);
  query_node.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  query_node.set_grpc_address("localhost:50052");
  node_registry_->UpdateNode(query_node);

  auto data_nodes = coordinator_->GetHealthyNodes(meta::NodeType::DATA_NODE);
  CHECK_EQ(data_nodes.size(), 1);
  CHECK_EQ(data_nodes[0].type, meta::NodeType::DATA_NODE);

  auto query_nodes = coordinator_->GetHealthyNodes(meta::NodeType::QUERY_NODE);
  CHECK_EQ(query_nodes.size(), 1);
  CHECK_EQ(query_nodes[0].type, meta::NodeType::QUERY_NODE);

  // No proxy nodes registered
  auto proxy_nodes = coordinator_->GetHealthyNodes(meta::NodeType::PROXY);
  CHECK_EQ(proxy_nodes.size(), 0);
}

TEST_CASE_FIXTURE(CoordinatorTest, "AssignShardsFailsWithoutDataNodes") {
  // Create a collection manually (bypass AssignShards inside CreateCollection)
  // We need a collection_id in the map for AssignShardsToCollection to find it.
  // Use CreateCollection which will itself fail at AssignShards with no data nodes.
  auto result = coordinator_->CreateCollection("orphan_collection", 64, core::MetricType::L2,
                                               core::IndexType::FLAT, 1);
  CHECK_FALSE(result.ok());
  CHECK(absl::IsFailedPrecondition(result.status()));
}

TEST_CASE_FIXTURE(CoordinatorTest, "HandleFailedNodePromotesReplica") {
  core::NodeId primary_id = core::MakeNodeId(1);
  core::NodeId replica_id = core::MakeNodeId(2);

  auto shard_manager = std::make_shared<ShardManager>(16);
  auto node_registry = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
  auto coord = std::make_unique<Coordinator>(shard_manager, node_registry);

  proto::internal::NodeInfo proto_primary;
  proto_primary.set_node_id(1);
  proto_primary.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  proto_primary.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  proto_primary.set_grpc_address("localhost:50051");
  node_registry->UpdateNode(proto_primary);

  proto::internal::NodeInfo proto_replica;
  proto_replica.set_node_id(2);
  proto_replica.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  proto_replica.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  proto_replica.set_grpc_address("localhost:50052");
  node_registry->UpdateNode(proto_replica);

  // Set up shard with primary and replica
  core::ShardId test_shard = core::MakeShardId(0);
  REQUIRE(shard_manager->SetPrimaryNode(test_shard, primary_id).ok());
  REQUIRE(shard_manager->AddReplica(test_shard, replica_id).ok());

  // Verify primary is node 1
  auto primary_before = shard_manager->GetPrimaryNode(test_shard);
  REQUIRE(primary_before.ok());
  CHECK_EQ(*primary_before, primary_id);

  // Handle failure of the primary node
  coord->HandleFailedNode(primary_id);

  // Replica should have been promoted to primary
  auto primary_after = shard_manager->GetPrimaryNode(test_shard);
  REQUIRE(primary_after.ok());
  CHECK_EQ(*primary_after, replica_id);
}

TEST_CASE_FIXTURE(CoordinatorTest, "HandleFailedNodeNoReplicaLeavesOrphan") {
  // Set up a coordinator with a shard that has no replicas
  auto shard_manager = std::make_shared<ShardManager>(16);
  auto node_registry = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
  auto coord = std::make_unique<Coordinator>(shard_manager, node_registry);

  core::NodeId primary_id = core::MakeNodeId(1);

  proto::internal::NodeInfo proto_node;
  proto_node.set_node_id(1);
  proto_node.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  proto_node.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  proto_node.set_grpc_address("localhost:50051");
  node_registry->UpdateNode(proto_node);

  // Set up shard with primary only (no replicas)
  core::ShardId test_shard = core::MakeShardId(0);
  REQUIRE(shard_manager->SetPrimaryNode(test_shard, primary_id).ok());

  // Verify primary is set
  auto primary_before = shard_manager->GetPrimaryNode(test_shard);
  REQUIRE(primary_before.ok());
  CHECK_EQ(*primary_before, primary_id);

  // Handle failure - no replicas available to promote
  coord->HandleFailedNode(primary_id);

  // There was no replica to promote, so the primary remains node 1.
  auto primary_after = shard_manager->GetPrimaryNode(test_shard);
  REQUIRE(primary_after.ok());
  CHECK_EQ(*primary_after, primary_id);
}

// ---------------------------------------------------------------------------
// Graceful drain: Coordinator::HandleDrainingNode
// ---------------------------------------------------------------------------

// A draining primary with a routable replica: replica is promoted,
// draining node is unregistered from ShardManager.
TEST_CASE_FIXTURE(CoordinatorTest, "HandleDrainingNodePromotesReplica") {
  auto shard_manager = std::make_shared<ShardManager>(16);
  auto node_registry = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
  auto coord = std::make_unique<Coordinator>(shard_manager, node_registry);

  core::NodeId primary_id = core::MakeNodeId(1);
  core::NodeId replica_id = core::MakeNodeId(2);

  proto::internal::NodeInfo proto_primary;
  proto_primary.set_node_id(1);
  proto_primary.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  proto_primary.set_status(proto::internal::NodeStatus::NODE_STATUS_DRAINING);
  proto_primary.set_grpc_address("localhost:50051");
  node_registry->UpdateNode(proto_primary);

  proto::internal::NodeInfo proto_replica;
  proto_replica.set_node_id(2);
  proto_replica.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  proto_replica.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  proto_replica.set_grpc_address("localhost:50052");
  node_registry->UpdateNode(proto_replica);

  core::ShardId shard = core::MakeShardId(0);
  REQUIRE(shard_manager->SetPrimaryNode(shard, primary_id).ok());
  REQUIRE(shard_manager->AddReplica(shard, replica_id).ok());

  coord->HandleDrainingNode(primary_id);

  auto primary_after = shard_manager->GetPrimaryNode(shard);
  REQUIRE(primary_after.ok());
  CHECK_EQ(*primary_after, replica_id);

  // Draining node should be fully unregistered from the shard manager.
  auto remaining = shard_manager->GetShardsForNode(primary_id);
  CHECK(remaining.empty());
}

// A draining REPLICA (primary is healthy): the replica entry is simply
// dropped, no data movement needed.
TEST_CASE_FIXTURE(CoordinatorTest, "HandleDrainingNodeDropsReplicaEntry") {
  auto shard_manager = std::make_shared<ShardManager>(16);
  auto node_registry = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
  auto coord = std::make_unique<Coordinator>(shard_manager, node_registry);

  core::NodeId primary_id = core::MakeNodeId(1);
  core::NodeId replica_id = core::MakeNodeId(2);

  proto::internal::NodeInfo proto_primary;
  proto_primary.set_node_id(1);
  proto_primary.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  proto_primary.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  proto_primary.set_grpc_address("localhost:50051");
  node_registry->UpdateNode(proto_primary);

  proto::internal::NodeInfo proto_replica;
  proto_replica.set_node_id(2);
  proto_replica.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  proto_replica.set_status(proto::internal::NodeStatus::NODE_STATUS_DRAINING);
  proto_replica.set_grpc_address("localhost:50052");
  node_registry->UpdateNode(proto_replica);

  core::ShardId shard = core::MakeShardId(0);
  REQUIRE(shard_manager->SetPrimaryNode(shard, primary_id).ok());
  REQUIRE(shard_manager->AddReplica(shard, replica_id).ok());

  coord->HandleDrainingNode(replica_id);

  // Primary unchanged.
  auto primary_after = shard_manager->GetPrimaryNode(shard);
  REQUIRE(primary_after.ok());
  CHECK_EQ(*primary_after, primary_id);

  // Replica dropped.
  auto replicas_after = shard_manager->GetReplicaNodes(shard);
  REQUIRE(replicas_after.ok());
  CHECK(std::find(replicas_after->begin(), replicas_after->end(), replica_id) ==
        replicas_after->end());

  // Draining node fully unregistered.
  auto remaining = shard_manager->GetShardsForNode(replica_id);
  CHECK(remaining.empty());
}

// Draining primary with NO routable replica: we leave the shard on the
// draining node (best-effort) and log. This is safer than silently
// dropping data; the heartbeat-timeout failure path takes over once the
// pod exits.
TEST_CASE_FIXTURE(CoordinatorTest, "HandleDrainingNodeNoReplicaLeavesShardInPlace") {
  auto shard_manager = std::make_shared<ShardManager>(16);
  auto node_registry = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
  auto coord = std::make_unique<Coordinator>(shard_manager, node_registry);

  core::NodeId primary_id = core::MakeNodeId(1);

  proto::internal::NodeInfo proto_primary;
  proto_primary.set_node_id(1);
  proto_primary.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  proto_primary.set_status(proto::internal::NodeStatus::NODE_STATUS_DRAINING);
  proto_primary.set_grpc_address("localhost:50051");
  node_registry->UpdateNode(proto_primary);

  core::ShardId shard = core::MakeShardId(0);
  REQUIRE(shard_manager->SetPrimaryNode(shard, primary_id).ok());

  coord->HandleDrainingNode(primary_id);

  auto primary_after = shard_manager->GetPrimaryNode(shard);
  REQUIRE(primary_after.ok());
  CHECK_EQ(*primary_after, primary_id);

  // Node must remain registered so the next cycle (or the eventual
  // heartbeat-timeout path) can act on it.
  auto remaining = shard_manager->GetShardsForNode(primary_id);
  CHECK(!remaining.empty());
}

// Idempotency: calling HandleDrainingNode twice after full migration is a
// no-op (the second call finds no shards).
TEST_CASE_FIXTURE(CoordinatorTest, "HandleDrainingNodeIsIdempotent") {
  auto shard_manager = std::make_shared<ShardManager>(16);
  auto node_registry = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
  auto coord = std::make_unique<Coordinator>(shard_manager, node_registry);

  core::NodeId primary_id = core::MakeNodeId(1);
  core::NodeId replica_id = core::MakeNodeId(2);

  proto::internal::NodeInfo proto_replica;
  proto_replica.set_node_id(2);
  proto_replica.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  proto_replica.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  proto_replica.set_grpc_address("localhost:50052");
  node_registry->UpdateNode(proto_replica);

  proto::internal::NodeInfo proto_primary;
  proto_primary.set_node_id(1);
  proto_primary.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  proto_primary.set_status(proto::internal::NodeStatus::NODE_STATUS_DRAINING);
  proto_primary.set_grpc_address("localhost:50051");
  node_registry->UpdateNode(proto_primary);

  core::ShardId shard = core::MakeShardId(0);
  REQUIRE(shard_manager->SetPrimaryNode(shard, primary_id).ok());
  REQUIRE(shard_manager->AddReplica(shard, replica_id).ok());

  coord->HandleDrainingNode(primary_id);
  // Second call is a no-op and must not crash or resurrect the node.
  coord->HandleDrainingNode(primary_id);

  auto primary_after = shard_manager->GetPrimaryNode(shard);
  REQUIRE(primary_after.ok());
  CHECK_EQ(*primary_after, replica_id);
  auto remaining = shard_manager->GetShardsForNode(primary_id);
  CHECK(remaining.empty());
}

TEST_CASE_FIXTURE(CoordinatorTest, "CreateCollectionMultiShard") {
  // Register two data nodes
  proto::internal::NodeInfo node1;
  node1.set_node_id(1);
  node1.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  node1.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  node1.set_grpc_address("localhost:50051");
  node_registry_->UpdateNode(node1);

  proto::internal::NodeInfo node2;
  node2.set_node_id(2);
  node2.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  node2.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  node2.set_grpc_address("localhost:50052");
  node_registry_->UpdateNode(node2);

  // Create a collection with 4 shards
  auto result = coordinator_->CreateCollection("multi_shard_collection", 256,
                                               core::MetricType::COSINE, core::IndexType::HNSW,
                                               1,   // replication_factor
                                               4);  // num_shards

  REQUIRE(result.ok());

  auto metadata = coordinator_->GetCollectionMetadata("multi_shard_collection");
  REQUIRE(metadata.ok());
  CHECK_EQ(metadata->num_shards, 4);
  CHECK_EQ(metadata->shard_ids.size(), 4);
  CHECK_EQ(metadata->dimension, 256);
  CHECK_EQ(metadata->metric_type, core::MetricType::COSINE);
  CHECK_EQ(metadata->index_type, core::IndexType::HNSW);
}

TEST_CASE_FIXTURE(CoordinatorTest, "CreateCollectionReplicationFactorExceedsNodes") {
  // Register only one data node
  proto::internal::NodeInfo node1;
  node1.set_node_id(1);
  node1.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  node1.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  node1.set_grpc_address("localhost:50051");
  node_registry_->UpdateNode(node1);

  // Try to create collection with replication_factor=3 but only 1 node
  auto result = coordinator_->CreateCollection("over_replicated", 128, core::MetricType::L2,
                                               core::IndexType::FLAT,
                                               3);  // replication_factor > available nodes

  CHECK_FALSE(result.ok());
  CHECK(absl::IsFailedPrecondition(result.status()));
}

// ============================================================================
// Read Repair Tests
// ============================================================================

class MockClient : public IInternalServiceClient {
 public:
  // The version of the only segment, and whether it is growing.
  uint64_t version = 1;
  bool growing = false;
  bool segment_missing = false;
  // GetSegment sends this many of its three parts, then the status.
  size_t sent_parts = 3;
  grpc::Status get_status;
  // ReplicateSegment accepts this many parts and answers with the status.
  size_t accepted_parts = 3;
  // What a call of ReplicateSegment got: the bytes, and whether the sender
  // ended the stream after its last part.
  struct Copy {
    std::string data;
    bool complete = false;
    uint64_t changes_after = 0;
    std::chrono::system_clock::time_point deadline{};
  };
  // The factory hands out copies of a mock, and the coordinator keeps the
  // copy that it got first. The members below are shared, so they reach the
  // test through every copy. The hooks run inside CreateSegment,
  // ReplicateSegment and PausePrimary, as a change that happens at that time.
  std::shared_ptr<std::vector<Copy>> copies = std::make_shared<std::vector<Copy>>();
  // The IDs and the known versions that GetSegment got. It sends the changes
  // after a known version.
  std::shared_ptr<std::vector<uint64_t>> sent = std::make_shared<std::vector<uint64_t>>();
  std::shared_ptr<std::vector<uint64_t>> known_versions = std::make_shared<std::vector<uint64_t>>();
  // GetSegment sends the whole segment also for a known version.
  bool sends_no_changes = false;
  // ReplicateSegment refuses changes, or every copy.
  bool refuses_changes = false;
  bool refuses_copies = false;
  std::shared_ptr<std::atomic<int>> delete_segment_calls = std::make_shared<std::atomic<int>>(0);
  std::shared_ptr<std::function<void()>> on_create = std::make_shared<std::function<void()>>();
  std::shared_ptr<std::function<void()>> on_replicate = std::make_shared<std::function<void()>>();
  std::shared_ptr<std::function<void()>> on_pause = std::make_shared<std::function<void()>>();
  std::shared_ptr<bool> list_fails = std::make_shared<bool>(false);
  std::shared_ptr<grpc::Status> replicate_status = std::make_shared<grpc::Status>();
  std::shared_ptr<grpc::Status> pause_status = std::make_shared<grpc::Status>();
  std::shared_ptr<grpc::Status> promote_status = std::make_shared<grpc::Status>();
  // How far the clock of the node is behind, for the reply to PreparePromote.
  std::shared_ptr<std::chrono::seconds> clock_delay = std::make_shared<std::chrono::seconds>(0);
  // The terms that PreparePromote got.
  std::shared_ptr<std::vector<uint64_t>> promoted_terms = std::make_shared<std::vector<uint64_t>>();

  // The segments of the node by id, with their collection. ListSegments
  // reports them when `list_stored` is set. A segment without an entry in
  // `versions` has the version in `version`, and one without an entry in
  // `first_versions` has the first version 0. One without an entry in
  // `vector_counts` has no vectors. A create or a delete fails with
  // the status in the shared `create_status` and `delete_status`.
  bool list_stored = false;
  std::shared_ptr<std::map<uint64_t, uint32_t>> stored =
      std::make_shared<std::map<uint64_t, uint32_t>>();
  std::shared_ptr<std::map<uint64_t, uint64_t>> versions =
      std::make_shared<std::map<uint64_t, uint64_t>>();
  std::shared_ptr<std::map<uint64_t, uint64_t>> first_versions =
      std::make_shared<std::map<uint64_t, uint64_t>>();
  std::shared_ptr<std::map<uint64_t, uint64_t>> vector_counts =
      std::make_shared<std::map<uint64_t, uint64_t>>();
  std::shared_ptr<grpc::Status> create_status = std::make_shared<grpc::Status>();
  std::shared_ptr<grpc::Status> delete_status = std::make_shared<grpc::Status>();

  grpc::Status CreateSegment(grpc::ClientContext*, const proto::internal::CreateSegmentRequest& req,
                             proto::internal::CreateSegmentResponse* resp) override {
    if (*on_create) (*on_create)();
    if (!create_status->ok()) return *create_status;
    if (!stored->emplace(req.segment_id(), req.collection_id()).second) {
      return grpc::Status(grpc::StatusCode::ALREADY_EXISTS, "the node has this segment");
    }
    (*versions)[req.segment_id()] = 0;
    resp->set_success(true);
    return grpc::Status::OK;
  }
  grpc::Status DeleteSegment(grpc::ClientContext*, const proto::internal::DeleteSegmentRequest& req,
                             proto::internal::DeleteSegmentResponse* resp) override {
    ++*delete_segment_calls;
    if (!delete_status->ok()) return *delete_status;
    stored->erase(req.segment_id());
    resp->set_success(true);
    return grpc::Status::OK;
  }
  std::unique_ptr<grpc::ClientWriterInterface<proto::internal::SegmentPart>> ReplicateSegment(
      grpc::ClientContext* context, proto::internal::ReplicateSegmentResponse* resp) override {
    return std::make_unique<test::FakeClientWriter<proto::internal::SegmentPart>>(
        [this, context, resp](const std::vector<proto::internal::SegmentPart>& parts,
                              bool complete) {
          std::string data;
          for (const auto& part : parts) data += part.data();
          const uint64_t changes_after = parts.empty() ? 0 : parts.front().changes_after();
          copies->push_back({.data = data,
                             .complete = complete,
                             .changes_after = changes_after,
                             .deadline = context->deadline()});
          if (*on_replicate) (*on_replicate)();
          resp->set_success(!refuses_copies && (!refuses_changes || changes_after == 0));
          if (!resp->success()) resp->set_message("this copy cannot take it");
          return *replicate_status;
        },
        accepted_parts);
  }
  std::unique_ptr<grpc::ClientReaderInterface<proto::internal::SegmentPart>> GetSegment(
      grpc::ClientContext*, const proto::internal::GetSegmentRequest& request) override {
    sent->push_back(request.segment_id());
    known_versions->push_back(request.known_version());
    std::vector<proto::internal::SegmentPart> parts;
    for (const auto* data : {"one ", "two ", "three"}) {
      if (parts.size() == sent_parts) break;
      parts.emplace_back().set_data(data);
    }
    if (!parts.empty() && !sends_no_changes) {
      parts.front().set_changes_after(request.known_version());
    }
    return std::make_unique<test::FakeClientReader<proto::internal::SegmentPart>>(std::move(parts),
                                                                                  get_status);
  }
  grpc::Status ListSegments(grpc::ClientContext*, const proto::internal::ListSegmentsRequest& req,
                            proto::internal::ListSegmentsResponse* resp) override {
    if (*list_fails) {
      return grpc::Status(grpc::StatusCode::UNAVAILABLE, "down");
    }
    if (list_stored) {
      for (const auto& [segment_id, collection_id] : *stored) {
        if (req.collection_id() != 0 && collection_id != req.collection_id()) continue;
        const uint32_t shard = core::ShardIndexOfSegment(core::MakeCollectionId(collection_id),
                                                         core::MakeSegmentId(segment_id));
        if (req.has_shard_id() && shard != req.shard_id()) continue;
        const auto own_version = versions->find(segment_id);
        auto* info = resp->add_segments();
        info->set_segment_id(segment_id);
        info->set_collection_id(collection_id);
        info->set_shard_id(shard);
        info->set_version(own_version == versions->end() ? version : own_version->second);
        const auto first = first_versions->find(segment_id);
        if (first != first_versions->end()) info->set_first_version(first->second);
        const auto vectors = vector_counts->find(segment_id);
        if (vectors != vector_counts->end()) info->set_vector_count(vectors->second);
      }
      return grpc::Status::OK;
    }
    if (!segment_missing) {
      auto* info = resp->add_segments();
      info->set_segment_id(uint64_t{req.collection_id()} * 65536);
      info->set_collection_id(req.collection_id());
      info->set_version(version);
      info->set_growing(growing);
    }
    return grpc::Status::OK;
  }
  grpc::Status PausePrimary(grpc::ClientContext*, const proto::internal::PausePrimaryRequest&,
                            proto::internal::PausePrimaryResponse* resp) override {
    if (*on_pause) (*on_pause)();
    resp->set_success(true);
    return *pause_status;
  }
  grpc::Status PreparePromote(grpc::ClientContext*,
                              const proto::internal::PreparePromoteRequest& request,
                              proto::internal::PreparePromoteResponse* resp) override {
    promoted_terms->push_back(request.new_term());
    resp->set_success(true);
    resp->set_first_version(
        storage::Segment::VersionAt(std::chrono::system_clock::now() - *clock_delay));
    return *promote_status;
  }
  // Read-repair tests don't drive a backup; default the backup-orchestration
  // RPCs to OK so the abstract base contract is satisfied. A dedicated
  // backup harness exercises them with assertions.
  grpc::Status BackupShard(grpc::ClientContext*, const proto::internal::BackupShardRequest&,
                           proto::internal::BackupShardResponse* resp) override {
    resp->set_success(true);
    return grpc::Status::OK;
  }
  grpc::Status RestoreShard(grpc::ClientContext*, const proto::internal::RestoreShardRequest&,
                            proto::internal::RestoreShardResponse* resp) override {
    resp->set_success(true);
    return grpc::Status::OK;
  }
};

// Factory that returns copies of pre-configured mock clients
class MockClientFactory : public IInternalServiceClientFactory {
 public:
  std::map<std::string, MockClient*> client_map;

  std::unique_ptr<IInternalServiceClient> CreateClient(core::NodeId,
                                                       const std::string& address) override {
    auto it = client_map.find(address);
    if (it == client_map.end()) return nullptr;
    return std::make_unique<MockClient>(*it->second);
  }
};

class ReadRepairTest {
 public:
  ReadRepairTest() {
    shard_manager_ = std::make_shared<ShardManager>(16);
    node_registry_ = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
    factory_ = std::make_shared<MockClientFactory>();

    // Register two data nodes
    proto::internal::NodeInfo node1;
    node1.set_node_id(1);
    node1.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
    node1.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
    node1.set_grpc_address("node1:50051");
    node_registry_->UpdateNode(node1);

    proto::internal::NodeInfo node2;
    node2.set_node_id(2);
    node2.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
    node2.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
    node2.set_grpc_address("node2:50051");
    node_registry_->UpdateNode(node2);

    factory_->client_map["node1:50051"] = &primary_mock_;
    factory_->client_map["node2:50051"] = &replica_mock_;

    coordinator_ = std::make_unique<Coordinator>(shard_manager_, node_registry_,
                                                 CoordinatorOptions{.client_factory = factory_});
  }

  // A collection of one shard. Node 1 is the primary, and node 2 the replica.
  core::CollectionId CreateReplicatedCollection(const std::string& name) {
    REQUIRE(
        coordinator_->CreateCollection(name, 128, core::MetricType::L2, core::IndexType::FLAT, 2)
            .ok());
    const auto metadata = coordinator_->GetCollectionMetadata(name);
    REQUIRE(metadata.ok());
    REQUIRE_EQ(metadata->shard_ids.size(), 1);
    const auto shard = metadata->shard_ids[0];
    const auto replicas = shard_manager_->GetReplicaNodes(shard);
    REQUIRE(replicas.ok());
    for (const auto& replica : *replicas)
      REQUIRE(shard_manager_->RemoveReplica(shard, replica).ok());
    REQUIRE(shard_manager_->SetPrimaryNode(shard, core::MakeNodeId(1)).ok());
    REQUIRE(shard_manager_->AddReplica(shard, core::MakeNodeId(2)).ok());
    return metadata->collection_id;
  }

  std::shared_ptr<ShardManager> shard_manager_;
  std::shared_ptr<NodeRegistry> node_registry_;
  std::shared_ptr<MockClientFactory> factory_;
  std::unique_ptr<Coordinator> coordinator_;
  MockClient primary_mock_;
  MockClient replica_mock_;
};

TEST_CASE_FIXTURE(ReadRepairTest, "The repair copies a segment that the replica needs") {
  size_t expected_copies = 0;
  primary_mock_.version = 7;
  SUBCASE("the replica has another version") {
    replica_mock_.version = 6;
    expected_copies = 1;
  }
  SUBCASE("the replica does not have the segment") {
    replica_mock_.segment_missing = true;
    expected_copies = 1;
  }
  SUBCASE("the replica has the same version") {
    replica_mock_.version = 7;
    SUBCASE("and both segments have an index") {}
    SUBCASE("and no segment has an index") { primary_mock_.growing = replica_mock_.growing = true; }
    SUBCASE("and only the replica has an index") { primary_mock_.growing = true; }
    SUBCASE("and only the primary has an index") {
      replica_mock_.growing = true;
      expected_copies = 1;
    }
  }
  SUBCASE("the primary has a new, empty segment") {
    // It lost its data, and the replica has the only copy.
    primary_mock_.version = 0;
    replica_mock_.version = 6;
  }
  SUBCASE("the primary has no segment") { primary_mock_.segment_missing = true; }
  SUBCASE("the replica does not answer") { *replica_mock_.list_fails = true; }

  CreateReplicatedCollection("docs");
  coordinator_->RunConsistencyCheck();
  CHECK_EQ(replica_mock_.copies->size(), expected_copies);
  CHECK(primary_mock_.copies->empty());
}

TEST_CASE_FIXTURE(ReadRepairTest,
                  "The repair asks only for the changes that a sealed copy misses") {
  primary_mock_.version = 7;
  replica_mock_.version = 6;
  // The first value of each copy that the replica gets.
  std::vector<uint64_t> changes_after{6};
  SUBCASE("a sealed copy") {}
  SUBCASE("a growing copy") {
    replica_mock_.growing = true;
    changes_after = {0};
  }
  SUBCASE("no copy") {
    replica_mock_.segment_missing = true;
    changes_after = {0};
  }
  SUBCASE("a copy that cannot take the changes") {
    replica_mock_.refuses_changes = true;
    changes_after = {6, 0};
  }
  SUBCASE("a copy that the primary does not know") {
    primary_mock_.sends_no_changes = true;
    changes_after = {0};
    SUBCASE("") {}
    // The whole segment does not travel twice.
    SUBCASE("and a node that refuses the segment") { replica_mock_.refuses_copies = true; }
  }
  SUBCASE("a node that takes nothing") {
    replica_mock_.refuses_copies = true;
    changes_after = {6, 0};
  }
  CreateReplicatedCollection("docs");
  coordinator_->RunConsistencyCheck();
  std::vector<uint64_t> got;
  got.reserve(replica_mock_.copies->size());
  for (const auto& copy : *replica_mock_.copies) got.push_back(copy.changes_after);
  CHECK_EQ(got, changes_after);
}

TEST_CASE_FIXTURE(ReadRepairTest, "A check that has no time left goes on at the next check") {
  // The copies never become equal, as with a primary that gets writes all the
  // time.
  primary_mock_.version = 7;
  replica_mock_.version = 6;
  coordinator_ = std::make_unique<Coordinator>(
      shard_manager_, node_registry_,
      CoordinatorOptions{.client_factory = factory_, .repair_time = std::chrono::milliseconds(0)});
  std::vector<uint64_t> shard_segments;
  for (const char* name : {"first", "second", "third"}) {
    shard_segments.push_back(core::ToUInt32(CreateReplicatedCollection(name)) * uint64_t{65536});
  }

  std::vector<uint64_t> expected;
  for (int round = 0; round < 2; ++round) {
    for (const auto segment : shard_segments) {
      coordinator_->RunConsistencyCheck();
      expected.push_back(segment);
      CHECK_EQ(*primary_mock_.sent, expected);
    }
  }
}

// A copy of a segment goes from node 1 to node 2 through the coordinator.
TEST_CASE_FIXTURE(ReadRepairTest, "The coordinator passes on every part of a segment") {
  const auto status = coordinator_->ReplicateSegmentData(core::MakeSegmentId(5),
                                                         core::MakeNodeId(1), core::MakeNodeId(2));
  INFO(status.message());
  CHECK(status.ok());
  REQUIRE_EQ(replica_mock_.copies->size(), 1);
  CHECK_EQ(replica_mock_.copies->front().data, "one two three");
  CHECK(replica_mock_.copies->front().complete);
}

TEST_CASE_FIXTURE(ReadRepairTest, "A copy of a segment reports the node that failed") {
  std::string expected;
  size_t calls_to_target = 1;
  SUBCASE("The source has no such segment") {
    primary_mock_.sent_parts = 0;
    primary_mock_.get_status = {grpc::StatusCode::NOT_FOUND, "Segment 5 not found"};
    expected = "GetSegment from node 1 failed: Segment 5 not found";
    calls_to_target = 0;
  }
  SUBCASE("The source fails between two parts") {
    primary_mock_.sent_parts = 1;
    primary_mock_.get_status = {grpc::StatusCode::UNAVAILABLE, "Connection reset"};
    expected = "GetSegment from node 1 failed: Connection reset";
  }
  SUBCASE("The target ends the call between two parts") {
    replica_mock_.accepted_parts = 1;
    *replica_mock_.replicate_status = {grpc::StatusCode::INTERNAL, "No memory"};
    expected = "ReplicateSegment to node 2 failed: No memory";
  }

  const auto status = coordinator_->ReplicateSegmentData(core::MakeSegmentId(5),
                                                         core::MakeNodeId(1), core::MakeNodeId(2));
  CHECK_EQ(status.message(), expected);
  REQUIRE_EQ(replica_mock_.copies->size(), calls_to_target);
  // The target must not take the first part for the whole segment.
  if (calls_to_target > 0) CHECK_FALSE(replica_mock_.copies->front().complete);
}

// ============================================================================
// Create and drop on the data nodes
// ============================================================================

// The part of a heartbeat that tells the coordinator which IDs are in use.
void SetHighestCollectionId(proto::internal::NodeInfo& info, const MockClient& node) {
  uint32_t highest = 0;
  for (const auto& [segment, collection] : *node.stored) highest = std::max(highest, collection);
  info.mutable_vector_counts()->set_highest_collection_id(highest);
}

// Two data nodes that keep the segments that the coordinator creates.
class CollectionSegmentsTest {
 public:
  CollectionSegmentsTest() {
    shard_manager_ = std::make_shared<ShardManager>(16);
    node_registry_ = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
    factory_ = std::make_shared<MockClientFactory>();
    coordinator_ = std::make_unique<Coordinator>(
        shard_manager_, node_registry_,
        CoordinatorOptions{.client_factory = factory_, .document = document_});
    group_.Elect(document_);
    for (uint32_t id = 1; id <= 2; ++id) {
      const auto info = test::DataNodeInfo(id, "node" + std::to_string(id) + ":50051");
      nodes_[id - 1].list_stored = true;
      factory_->client_map[info.grpc_address()] = &nodes_[id - 1];
      node_registry_->UpdateNode(info);
    }
  }

  absl::Status Create(const std::string& name, size_t replication_factor = 1,
                      size_t num_shards = 1) {
    return coordinator_
        ->CreateCollection(name, 4, core::MetricType::L2, core::IndexType::FLAT, replication_factor,
                           num_shards)
        .status();
  }

  // A collection of one shard, and the health check that makes its replica.
  void CreateReplicated(const std::string& name) {
    REQUIRE(Create(name, 2).ok());
    coordinator_->RunHealthCheckCycle();
    REQUIRE_EQ(ReplicasOf(0), 1);
  }

  size_t ReplicasOf(uint16_t shard) const {
    return shard_manager_->GetReplicaNodes(core::MakeShardId(shard)).value().size();
  }

  MockClient& NodeOf(core::NodeId id) { return nodes_.at(core::ToUInt32(id) - 1); }

  // The segment ids on both nodes together.
  size_t StoredSegments() const { return nodes_[0].stored->size() + nodes_[1].stored->size(); }

  // The invalid node id when the shard has no primary.
  core::NodeId PrimaryOf(uint16_t shard) const {
    return shard_manager_->GetPrimaryNode(core::MakeShardId(shard)).value_or(core::kInvalidNodeId);
  }

  const grpc::Status down_{grpc::StatusCode::UNAVAILABLE, "node down"};
  test::SharedDocument group_;
  std::shared_ptr<test::SharedDocument::Member> document_ = group_.AddMember();
  std::shared_ptr<ShardManager> shard_manager_;
  std::shared_ptr<NodeRegistry> node_registry_;
  std::shared_ptr<MockClientFactory> factory_;
  std::array<MockClient, 2> nodes_;
  std::unique_ptr<Coordinator> coordinator_;
};

TEST_CASE_FIXTURE(CollectionSegmentsTest,
                  "A create fails when a data node cannot create a segment") {
  *nodes_[1].create_status = down_;
  auto status = Create("half", 1, 2);
  CHECK_EQ(status.code(), absl::StatusCode::kUnavailable);

  // Nothing of the collection stays, so a second try can succeed.
  CHECK_FALSE(coordinator_->GetCollectionMetadata("half").ok());
  CHECK_EQ(StoredSegments(), 0);
  *nodes_[1].create_status = grpc::Status::OK;
  status = Create("half", 1, 2);
  INFO(status.message());
  CHECK(status.ok());
  CHECK_EQ(StoredSegments(), 2);
}

TEST_CASE_FIXTURE(CollectionSegmentsTest, "A create that the other coordinators do not take") {
  SUBCASE("before the segments exist") {
    group_.SetNextWrite(test::SharedDocument::NextWrite::kRefused);
    CHECK_EQ(Create("docs").code(), absl::StatusCode::kUnavailable);
  }
  SUBCASE("after the segments exist") {
    // The first write takes the collection ID, and the second one the
    // collection.
    *nodes_[0].on_create = *nodes_[1].on_create = [&] {
      group_.SetNextWrite(test::SharedDocument::NextWrite::kRefused);
    };
    CHECK_EQ(Create("docs").code(), absl::StatusCode::kUnavailable);
    *nodes_[0].on_create = *nodes_[1].on_create = nullptr;
  }
  CHECK_EQ(StoredSegments(), 0);
  CHECK_FALSE(coordinator_->GetCollectionMetadata("docs").ok());
  const auto status = Create("docs");
  INFO(status.message());
  CHECK(status.ok());
}

// The coordinator lost its registry, so it starts again with collection ID 1.
TEST_CASE_FIXTURE(CollectionSegmentsTest,
                  "A create keeps the data of a collection that is unknown") {
  const auto segment = [](uint32_t collection) {
    return core::ToUInt64(core::ShardSegmentId(core::MakeCollectionId(collection), 0));
  };
  for (auto& node : nodes_) *node.stored = {{segment(1), 1}, {900, 1}, {segment(3), 3}};

  SUBCASE("a node tells the coordinator about it") {
    auto info = test::DataNodeInfo(2, "node2:50051");
    SetHighestCollectionId(info, nodes_[1]);
    node_registry_->UpdateNode(info);
    REQUIRE(Create("docs", 2).ok());
    CHECK_EQ(core::ToUInt32(coordinator_->GetCollectionMetadata("docs")->collection_id), 4);
    REQUIRE(Create("more").ok());
    CHECK_EQ(core::ToUInt32(coordinator_->GetCollectionMetadata("more")->collection_id), 5);
  }
  SUBCASE("no node told the coordinator about it yet") {
    CHECK_EQ(Create("docs").code(), absl::StatusCode::kAlreadyExists);
  }
  for (const auto& node : nodes_) {
    for (const uint64_t old : {segment(1), uint64_t{900}, segment(3)}) {
      CHECK(node.stored->contains(old));
    }
  }
}

TEST_CASE_FIXTURE(CollectionSegmentsTest, "A drop fails when a data node cannot delete a segment") {
  REQUIRE(Create("stuck", 1, 2).ok());
  REQUIRE_EQ(StoredSegments(), 2);

  *nodes_[1].delete_status = down_;
  CHECK_EQ(coordinator_->DropCollection("stuck").code(), absl::StatusCode::kUnavailable);
  CHECK(coordinator_->GetCollectionMetadata("stuck").ok());

  // The next drop deletes what is left.
  *nodes_[1].delete_status = grpc::Status::OK;
  auto status = coordinator_->DropCollection("stuck");
  INFO(status.message());
  CHECK(status.ok());
  CHECK_FALSE(coordinator_->GetCollectionMetadata("stuck").ok());
  CHECK_EQ(StoredSegments(), 0);
}

TEST_CASE_FIXTURE(CollectionSegmentsTest, "A drop deletes rotated segments and replicas") {
  REQUIRE(Create("other").ok());
  CreateReplicated("dropped");
  auto metadata = coordinator_->GetCollectionMetadata("dropped");
  REQUIRE(metadata.ok());
  const uint32_t id = core::ToUInt32(metadata->collection_id);
  // A rotated segment on the primary, and a copy of it on the replica.
  (*nodes_[0].stored)[900] = id;
  (*nodes_[1].stored)[900] = id;

  auto status = coordinator_->DropCollection("dropped");
  INFO(status.message());
  CHECK(status.ok());
  CHECK_EQ(StoredSegments(), 1);  // the segment of the other collection
  // It needs no replica, and nothing repairs one that it does not need.
  CHECK_EQ(ReplicasOf(0), 0);
  CHECK_NE(PrimaryOf(0), core::kInvalidNodeId);
}

TEST_CASE_FIXTURE(CollectionSegmentsTest, "A node becomes a replica when it has the whole shard") {
  // It uses the same shard, so the replica needs its data too.
  REQUIRE(Create("single").ok());
  REQUIRE(Create("double", 2).ok());
  auto& primary = NodeOf(PrimaryOf(0));
  auto& other = nodes_.at(&primary == nodes_.data() ? 1 : 0);
  CHECK_EQ(ReplicasOf(0), 0);
  CHECK(other.stored->empty());

  std::vector<uint64_t> expected;
  for (const auto& [segment, collection] : *primary.stored) expected.push_back(segment);
  REQUIRE_EQ(expected.size(), 2);
  *other.replicate_status = down_;
  coordinator_->RunHealthCheckCycle();
  CHECK_EQ(ReplicasOf(0), 0);

  *other.replicate_status = grpc::Status::OK;
  primary.sent->clear();
  SUBCASE("with all the collections of the shard") {}
  SUBCASE("also with one that comes during the copy") {
    *other.on_replicate = [&] {
      if (expected.size() > 2) return;
      REQUIRE(Create("late").ok());
      expected.push_back(primary.stored->rbegin()->first);
    };
  }
  coordinator_->RunHealthCheckCycle();
  CHECK_EQ(ReplicasOf(0), 1);
  CHECK_EQ(*primary.sent, expected);
}

TEST_CASE_FIXTURE(CollectionSegmentsTest, "A new collection has its segments on every replica") {
  CreateReplicated("first");
  auto& primary = NodeOf(PrimaryOf(0));
  auto& replica = nodes_.at(&primary == nodes_.data() ? 1 : 0);
  size_t replication_factor = 1;
  SUBCASE("without replicas of its own") {}
  SUBCASE("with replicas") { replication_factor = 2; }
  REQUIRE(Create("second", replication_factor).ok());
  // The replica has no other segment, because a mock does not list its copies.
  CHECK_EQ(replica.stored->size(), 1);
  CHECK(primary.stored->contains(replica.stored->begin()->first));

  // A replica without the segment has no place for the writes after a failover.
  *replica.create_status = down_;
  CHECK(absl::IsUnavailable(Create("third", replication_factor)));
  CHECK_FALSE(coordinator_->GetCollectionMetadata("third").ok());
  CHECK_EQ(primary.stored->size(), 2);
}

TEST_CASE_FIXTURE(CollectionSegmentsTest, "The copies of a shard do not stop the other checks") {
  coordinator_ = std::make_unique<Coordinator>(
      shard_manager_, node_registry_,
      CoordinatorOptions{.client_factory = factory_, .document = document_, .repair_time = {}});
  group_.Elect(document_);
  REQUIRE(Create("docs", 2, 4).ok());
  // The node that gets the copies of the shards 0 and 2.
  auto& busy = NodeOf(PrimaryOf(1));
  *busy.replicate_status = down_;
  const auto replicas = [this] {
    return std::vector<size_t>{ReplicasOf(0), ReplicasOf(1), ReplicasOf(2), ReplicasOf(3)};
  };
  const std::vector<std::vector<size_t>> expected = {
      {0, 0, 0, 0}, {0, 1, 0, 0}, {0, 1, 0, 0}, {0, 1, 0, 1}};
  for (const auto& after_pass : expected) {
    coordinator_->RunHealthCheckCycle();
    CHECK_EQ(replicas(), after_pass);
  }
  *busy.replicate_status = grpc::Status::OK;
  for (int i = 0; i < 2; ++i) coordinator_->RunHealthCheckCycle();
  CHECK_EQ(replicas(), std::vector<size_t>{1, 1, 1, 1});
}

TEST_CASE_FIXTURE(CollectionSegmentsTest, "Two collections can have replicas") {
  REQUIRE(Create("first", 2).ok());
  auto status = Create("second", 2);
  INFO(status.message());
  CHECK(status.ok());
}

TEST_CASE_FIXTURE(CollectionSegmentsTest, "Collections share the shards of the cluster") {
  // Shard 0 of each collection is shard 0 of the cluster.
  CreateReplicated("first");
  // A failover swaps the primary and the replica of shard 0.
  const auto shard = core::MakeShardId(0);
  const auto old_primary = PrimaryOf(0);
  const auto primary =
      old_primary == core::MakeNodeId(1) ? core::MakeNodeId(2) : core::MakeNodeId(1);
  REQUIRE(shard_manager_->RemoveReplica(shard, primary).ok());
  REQUIRE(shard_manager_->SetPrimaryNode(shard, primary).ok());
  REQUIRE(shard_manager_->AddReplica(shard, old_primary).ok());

  SUBCASE("a second collection keeps the primary and the replicas") {
    auto status = Create("second", 2);
    INFO(status.message());
    REQUIRE(status.ok());
    CHECK_EQ(PrimaryOf(0), primary);
    CHECK_EQ(shard_manager_->GetReplicaNodes(shard)->size(), 1);
    // The segment of the second collection is on the primary.
    CHECK_EQ(nodes_[core::ToUInt32(primary) - 1].stored->size(), 1);
  }
  SUBCASE("a drop keeps the primary for the other collection") {
    REQUIRE(Create("second").ok());
    REQUIRE(coordinator_->DropCollection("second").ok());
    CHECK_EQ(PrimaryOf(0), primary);
    CHECK_EQ(shard_manager_->GetReplicaNodes(shard)->size(), 1);
    // The drop of the last collection of the shard frees it.
    REQUIRE(coordinator_->DropCollection("first").ok());
    CHECK_EQ(PrimaryOf(0), core::kInvalidNodeId);
    CHECK_EQ(shard_manager_->GetReplicaNodes(shard)->size(), 0);
  }
  SUBCASE("a failed create keeps the primary for the other collection") {
    for (auto& node : nodes_) *node.create_status = down_;
    CHECK_FALSE(Create("second").ok());
    CHECK_EQ(PrimaryOf(0), primary);
  }
}

// A drain gives the shard of a collection with two copies to the other node.
class PrimarySwapTest : public CollectionSegmentsTest {
 public:
  PrimarySwapTest() {
    CreateReplicated("docs");
    old_id_ = PrimaryOf(0);
    old_ = &nodes_[core::ToUInt32(old_id_) - 1];
    new_ = &nodes_[2 - core::ToUInt32(old_id_)];
    // The new primary needs a copy of the segment.
    new_->stored->clear();
    new_->copies->clear();
    old_->promoted_terms->clear();
    REQUIRE_FALSE(old_->stored->empty());
  }

  uint64_t Term() const {
    return shard_manager_->GetPrimaryNodeAndTerm(core::MakeShardId(0)).value().term;
  }

  core::NodeId old_id_{};
  MockClient* old_ = nullptr;
  MockClient* new_ = nullptr;
};

TEST_CASE_FIXTURE(PrimarySwapTest, "A swap copies the shard before and after the pause") {
  const uint64_t term = Term();
  size_t copies_at_pause = 0;
  *old_->on_pause = [&] { copies_at_pause = new_->copies->size(); };

  coordinator_->HandleDrainingNode(old_id_);
  CHECK_NE(PrimaryOf(0), old_id_);
  CHECK_EQ(Term(), term + 1);
  CHECK_EQ(copies_at_pause, 1);
  CHECK_EQ(new_->copies->size(), 2);
  CHECK_EQ(*new_->promoted_terms, std::vector<uint64_t>{term + 1});
  CHECK(old_->promoted_terms->empty());
}

TEST_CASE_FIXTURE(PrimarySwapTest, "A swap takes a collection that comes during the pause") {
  *old_->on_pause = [&] { REQUIRE(Create("late").ok()); };
  coordinator_->HandleDrainingNode(old_id_);
  CHECK_NE(PrimaryOf(0), old_id_);

  const auto metadata = coordinator_->GetCollectionMetadata("late");
  REQUIRE(metadata.ok());
  CHECK(new_->stored->contains(core::ToUInt64(core::ShardSegmentId(metadata->collection_id, 0))));
}

TEST_CASE_FIXTURE(PrimarySwapTest, "A swap that fails leaves the shard on its primary") {
  const uint64_t term = Term();
  SUBCASE("before the pause") {
    *new_->replicate_status = down_;
    bool paused = false;
    *old_->on_pause = [&] { paused = true; };
    coordinator_->HandleDrainingNode(old_id_);
    CHECK_EQ(PrimaryOf(0), old_id_);
    CHECK_EQ(Term(), term);
    CHECK_FALSE(paused);
  }
  SUBCASE("after the pause") {
    SUBCASE("the old primary cannot stop its writes") { *old_->pause_status = down_; }
    SUBCASE("the last copy fails") {
      *old_->on_pause = [&] { *new_->replicate_status = down_; };
    }
    SUBCASE("the new primary refuses the promotion") { *new_->promote_status = down_; }
    coordinator_->HandleDrainingNode(old_id_);
    CHECK_EQ(PrimaryOf(0), old_id_);
    // The old primary refuses the term that it had before the pause.
    CHECK_EQ(Term(), term + 1);
    CHECK_EQ(*old_->promoted_terms, std::vector<uint64_t>{term + 1});
  }

  // The next check tries again.
  *old_->on_pause = nullptr;
  for (auto* status :
       {old_->pause_status.get(), new_->replicate_status.get(), new_->promote_status.get()}) {
    *status = grpc::Status::OK;
  }
  coordinator_->HandleDrainingNode(old_id_);
  CHECK_NE(PrimaryOf(0), old_id_);
  CHECK_EQ(Term(), new_->promoted_terms->back());
}

TEST_CASE_FIXTURE(PrimarySwapTest, "A new leader goes on after a swap that did not end") {
  *old_->on_pause = [&] { group_.StepDown(); };
  coordinator_->HandleDrainingNode(old_id_);
  // The new node got the promotion, but the registry does not name it.
  REQUIRE_EQ(new_->promoted_terms->size(), 1);
  CHECK(old_->promoted_terms->empty());

  const auto shards = std::make_shared<ShardManager>(16);
  const auto document = group_.AddMember();
  Coordinator next(shards, node_registry_,
                   CoordinatorOptions{.client_factory = factory_, .document = document});
  group_.Elect(document);
  REQUIRE(next.CheckLeader().ok());
  const auto view = shards->GetPrimaryNodeAndTerm(core::MakeShardId(0));
  REQUIRE(view.ok());
  CHECK_EQ(view->node_id, old_id_);
  CHECK_GT(view->term, new_->promoted_terms->back());
}

TEST_CASE_FIXTURE(PrimarySwapTest, "A swap without an answer follows the registry of the group") {
  const uint64_t term = Term();
  SUBCASE("the group names the new primary") {
    *old_->on_pause = [&] { group_.SetNextWrite(test::SharedDocument::NextWrite::kUnanswered); };
    coordinator_->HandleDrainingNode(old_id_);
    CHECK_NE(PrimaryOf(0), old_id_);
    CHECK_EQ(Term(), term + 1);
    CHECK(old_->promoted_terms->empty());
  }
  SUBCASE("the group names the old primary") {
    *old_->on_pause = [&] { group_.SetNextWrite(test::SharedDocument::NextWrite::kLost); };
    coordinator_->HandleDrainingNode(old_id_);
    CHECK_EQ(PrimaryOf(0), old_id_);
    CHECK_EQ(Term(), term + 2);
    // Higher than the term that the new node got.
    CHECK_EQ(*new_->promoted_terms, std::vector<uint64_t>{term + 1});
    CHECK_EQ(*old_->promoted_terms, std::vector<uint64_t>{term + 2});
  }
}

// Three data nodes and a collection of one shard with two copies. Each node
// sends a heartbeat until the test stops it.
class LostNodeTest {
 public:
  LostNodeTest() {
    factory_ = std::make_shared<MockClientFactory>();
    for (uint32_t id = 1; id <= 3; ++id) {
      nodes_[id - 1].list_stored = true;
      factory_->client_map[Address(id)] = &nodes_[id - 1];
    }
    StartCoordinator();
    Pass();
    REQUIRE(coordinator_
                ->CreateCollection("docs", 4, core::MetricType::L2, core::IndexType::FLAT,
                                   /*replication_factor=*/2)
                .ok());
    Pass();
    primary_ = Primary();
    REQUIRE_EQ(Replicas().size(), 1);
    replica_ = Replicas()[0];
    third_ = 6 - primary_ - replica_;
    // The replica has a copy of each segment.
    *nodes_[replica_ - 1].stored = *nodes_[primary_ - 1].stored;
    WriteToAllSegments();
  }

  // Every segment of every node gets the version that a mock has by default.
  void WriteToAllSegments() {
    for (auto& node : nodes_) node.versions->clear();
  }

  // A second call is a restart: only the saved registry stays.
  void StartCoordinator() {
    coordinator_.reset();
    shard_manager_ = std::make_shared<ShardManager>(1);
    node_registry_ =
        std::make_shared<NodeRegistry>(std::chrono::seconds(30), [this] { return now_; });
    coordinator_ = std::make_unique<Coordinator>(
        shard_manager_, node_registry_,
        CoordinatorOptions{
            .client_factory = factory_, .document = document_, .leftover_time = leftover_time_});
    group_.Elect(document_);
    REQUIRE(coordinator_->CheckLeader().ok());
  }

  static std::string Address(uint32_t id) { return "node" + std::to_string(id) + ":50051"; }

  // One health check, a minute after the one before.
  void Pass() {
    now_ += std::chrono::minutes(1);
    SendHeartbeats();
    REQUIRE(coordinator_->CheckLeader().ok());
    coordinator_->RunHealthCheckCycle();
  }

  void SendHeartbeats() {
    for (uint32_t id = 1; id <= 3; ++id) {
      if (down_.contains(id)) continue;
      proto::internal::NodeInfo info;
      info.set_node_id(id);
      info.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
      info.set_status(draining_.contains(id) ? proto::internal::NodeStatus::NODE_STATUS_DRAINING
                                             : proto::internal::NodeStatus::NODE_STATUS_READY);
      info.set_grpc_address(Address(id));
      node_registry_->UpdateNode(info);
    }
  }

  // The segments of a node by their ID, with their collection.
  std::map<uint64_t, uint32_t>& Stored(uint32_t id) { return *nodes_[id - 1].stored; }

  std::map<uint64_t, uint64_t>& Versions(uint32_t id) { return *nodes_[id - 1].versions; }

  // The shard gets a second collection and a replica on each of the other
  // nodes. Every copy of its two segments has version 5.
  void ReplicateToAllNodes() {
    REQUIRE(coordinator_
                ->CreateCollection("triple", 4, core::MetricType::L2, core::IndexType::FLAT,
                                   /*replication_factor=*/3)
                .ok());
    Pass();
    REQUIRE_EQ(Replicas().size(), 2);
    REQUIRE_EQ(Stored(primary_).size(), 2);
    for (const uint32_t id : {primary_, replica_, third_}) {
      Stored(id) = Stored(primary_);
      for (const auto& [segment, collection] : Stored(id)) Versions(id)[segment] = 5;
      nodes_[id - 1].sent->clear();
      nodes_[id - 1].copies->clear();
    }
  }

  // The primary fails, and the other two nodes get its shard.
  void ReplacePrimary() {
    down_ = {primary_};
    Pass();
    REQUIRE_EQ(Primary(), replica_);
    REQUIRE_EQ(Replicas(), std::vector<uint32_t>{third_});
    down_.clear();
    SendHeartbeats();
  }

  uint32_t Primary() const {
    return core::ToUInt32(shard_manager_->GetPrimaryNode(core::MakeShardId(0)).value());
  }
  std::vector<uint32_t> Replicas() const {
    const auto nodes = shard_manager_->GetReplicaNodes(core::MakeShardId(0)).value();
    std::vector<uint32_t> ids;
    ids.reserve(nodes.size());
    for (const auto node : nodes) {
      ids.push_back(core::ToUInt32(node));
    }
    return ids;
  }

  test::SharedDocument group_;
  std::shared_ptr<test::SharedDocument::Member> document_ = group_.AddMember();
  std::chrono::steady_clock::time_point now_{std::chrono::hours(1)};
  std::chrono::milliseconds leftover_time_{0};
  std::set<uint32_t> down_;
  std::set<uint32_t> draining_;
  std::shared_ptr<ShardManager> shard_manager_;
  std::shared_ptr<NodeRegistry> node_registry_;
  std::shared_ptr<MockClientFactory> factory_;
  std::array<MockClient, 3> nodes_;
  std::unique_ptr<Coordinator> coordinator_;
  uint32_t primary_ = 0;
  uint32_t replica_ = 0;
  uint32_t third_ = 0;
};

TEST_CASE_FIXTURE(LostNodeTest, "A shard gets a new replica when a node leaves") {
  uint32_t expected_primary = replica_;
  SUBCASE("the primary fails") { down_ = {primary_}; }
  SUBCASE("the primary drains") { draining_ = {primary_}; }
  SUBCASE("the replica fails") {
    down_ = {replica_};
    expected_primary = primary_;
  }
  for (int i = 0; i < 2; ++i) {
    Pass();
    CHECK_EQ(Primary(), expected_primary);
    CHECK_EQ(Replicas(), std::vector<uint32_t>{third_});
  }
}

TEST_CASE_FIXTURE(LostNodeTest, "A replica that drains stays until another node has the shard") {
  draining_ = {primary_, replica_};
  Pass();
  CHECK_EQ(Primary(), primary_);
  CHECK_EQ(Replicas(), std::vector<uint32_t>{replica_});

  SUBCASE("the primary gives the shard to the third node") {
    coordinator_->MoveShardsOffDrainingNodes();
  }
  SUBCASE("the primary stops first") {
    down_ = {primary_};
    Pass();
    CHECK_EQ(Primary(), replica_);
    CHECK_EQ(Replicas(), std::vector<uint32_t>{third_});
  }
  Pass();
  CHECK_EQ(Primary(), third_);
  CHECK(Replicas().empty());
}

TEST_CASE_FIXTURE(LostNodeTest, "The coordinator forgets a node that stopped after its drain") {
  const auto knows = [&](uint32_t id) {
    RegisteredNode node;
    return node_registry_->GetNode(id, &node);
  };
  SUBCASE("a node without shards") {
    draining_ = {third_};
    Pass();
    CHECK(knows(third_));
    down_ = {third_};
    Pass();
    CHECK_FALSE(knows(third_));
    CHECK_EQ(node_registry_->GetClusterStats().failed_nodes, 0);

    // It starts again.
    draining_.clear();
    down_.clear();
    Pass();
    CHECK(node_registry_->IsNodeRoutable(third_));
  }
  SUBCASE("a node that failed without a drain") {
    down_ = {third_};
    Pass();
    CHECK(knows(third_));
    CHECK_EQ(node_registry_->GetClusterStats().failed_nodes, 1);
  }
  SUBCASE("a node that still has the only copy of a shard") {
    draining_ = {1, 2, 3};
    Pass();
    down_ = {primary_, replica_};
    Pass();
    CHECK(knows(primary_));
    CHECK_EQ(Primary(), primary_);
  }
}

TEST_CASE_FIXTURE(LostNodeTest, "A failover takes the replica with the newest data") {
  ReplicateToAllNodes();
  const uint32_t first = Replicas()[0];
  const uint32_t second = Replicas()[1];
  const uint64_t segment = Stored(primary_).begin()->first;

  uint32_t expected = first;
  SUBCASE("both have the same data") {}
  SUBCASE("the second one missed a change") { Versions(second)[segment] = 4; }
  SUBCASE("the first one missed a change") {
    Versions(first)[segment] = 4;
    expected = second;
    SUBCASE("") {}
    SUBCASE("and has segments that are not of this shard") {
      for (const uint64_t other : {99'000, 99'001}) Stored(first)[other] = 99;
    }
    SUBCASE("and the second one drains") { draining_ = {second}; }
  }
  SUBCASE("the first one misses a segment") {
    Stored(first).erase(segment);
    expected = second;
  }
  SUBCASE("the first one does not answer") {
    *nodes_[first - 1].list_fails = true;
    expected = second;
  }
  SUBCASE("the first one drains") {
    draining_ = {first};
    expected = second;
  }
  SUBCASE("only the first one is there") {
    Versions(first)[segment] = 4;
    down_ = {second};
  }
  down_.insert(primary_);
  Pass();
  CHECK_EQ(Primary(), expected);
  // It has the latest version of each segment.
  for (const uint32_t id : {first, second}) CHECK(nodes_[id - 1].sent->empty());
}

TEST_CASE_FIXTURE(LostNodeTest, "A new primary first gets the newer segments of another replica") {
  ReplicateToAllNodes();
  const uint32_t first = Replicas()[0];
  const uint32_t second = Replicas()[1];
  auto& target = nodes_[first - 1];
  auto& source = nodes_[second - 1];
  const uint64_t missing = Stored(primary_).begin()->first;
  Versions(first)[missing] = 4;
  Versions(second)[Stored(primary_).rbegin()->first] = 4;
  *target.on_replicate = [&] { CHECK(target.promoted_terms->empty()); };

  uint64_t known_version = 4;
  SUBCASE("it has an older version") {}
  SUBCASE("it does not have the segment") {
    Stored(first).erase(missing);
    known_version = 0;
  }
  SUBCASE("the copy fails") {
    *target.replicate_status = {grpc::StatusCode::UNAVAILABLE, "disk full"};
  }
  down_ = {primary_};
  Pass();
  CHECK_EQ(Primary(), first);
  CHECK_EQ(*source.sent, std::vector<uint64_t>{missing});
  CHECK_EQ(*source.known_versions, std::vector<uint64_t>{known_version});
  CHECK(target.sent->empty());
  REQUIRE_EQ(target.copies->size(), 1);
  // The shard takes no writes until then.
  CHECK_LE(target.copies->front().deadline,
           std::chrono::system_clock::now() + std::chrono::minutes(1));
}

TEST_CASE_FIXTURE(LostNodeTest, "A failover does not wait for another copy of the shard") {
  ReplicateToAllNodes();
  const uint32_t first = Replicas()[0];
  const uint32_t second = Replicas()[1];
  Versions(first)[Stored(primary_).begin()->first] = 4;
  Versions(second)[Stored(primary_).rbegin()->first] = 4;
  // The primary fails while the repair copies a segment.
  int copies = 0;
  *nodes_[first - 1].on_replicate = [&] {
    if (++copies > 1) return;
    std::thread([&] { coordinator_->HandleFailedNode(core::MakeNodeId(primary_)); }).join();
    CHECK_EQ(Primary(), first);
  };
  coordinator_->RunConsistencyCheck();
  CHECK_EQ(copies, 1);
  CHECK(nodes_[second - 1].sent->empty());
}

TEST_CASE_FIXTURE(LostNodeTest, "A failover that fails is tried again") {
  auto& promote_status = *nodes_[replica_ - 1].promote_status;
  promote_status = {grpc::StatusCode::UNAVAILABLE, "node busy"};
  down_ = {primary_};
  Pass();
  CHECK_EQ(Primary(), primary_);
  promote_status = grpc::Status::OK;
  Pass();
  CHECK_EQ(Primary(), replica_);
}

TEST_CASE_FIXTURE(LostNodeTest,
                  "A failover that the other coordinators do not take is tried again") {
  down_ = {primary_};
  group_.SetNextWrite(test::SharedDocument::NextWrite::kRefused);
  Pass();
  CHECK_EQ(Primary(), primary_);
  CHECK(nodes_[replica_ - 1].promoted_terms->empty());
  Pass();
  CHECK_EQ(Primary(), replica_);
}

TEST_CASE_FIXTURE(LostNodeTest, "A failover waits for a replica that is down too") {
  down_ = {primary_, replica_};
  Pass();
  // The replica has the only other copy, so the shard map must not forget it.
  CHECK_EQ(Primary(), primary_);
  CHECK_EQ(Replicas(), std::vector<uint32_t>{replica_});
  CHECK(nodes_[third_ - 1].copies->empty());

  down_ = {primary_};
  Pass();
  CHECK_EQ(Primary(), replica_);
}

TEST_CASE_FIXTURE(LostNodeTest, "A shard gets no new replica while its primary is down") {
  down_ = {replica_, third_};
  Pass();
  CHECK(Replicas().empty());

  down_ = {primary_};
  Pass();
  CHECK_EQ(Primary(), primary_);
  CHECK(Replicas().empty());

  down_.clear();
  Pass();
  CHECK_EQ(Primary(), primary_);
  CHECK_EQ(Replicas().size(), 1);
}

TEST_CASE_FIXTURE(LostNodeTest, "A restarted coordinator replaces a node that stays away") {
  uint32_t expected_primary = replica_;
  SUBCASE("the primary") { down_ = {primary_}; }
  SUBCASE("the replica") {
    down_ = {replica_};
    expected_primary = primary_;
  }
  StartCoordinator();
  // The whole cluster can start at the same time, so the node gets 5 minutes.
  for (int minute = 1; minute < 5; ++minute) {
    Pass();
    CHECK_EQ(Primary(), primary_);
    CHECK_EQ(Replicas(), std::vector<uint32_t>{replica_});
  }
  Pass();
  CHECK_EQ(Primary(), expected_primary);
  CHECK_EQ(Replicas(), std::vector<uint32_t>{third_});
}

TEST_CASE_FIXTURE(LostNodeTest, "A node that comes back after a restart keeps its shards") {
  down_ = {primary_, replica_};
  StartCoordinator();
  for (int minute = 1; minute < 10; ++minute) {
    if (minute == 4) down_.clear();
    Pass();
    CHECK_EQ(Primary(), primary_);
    CHECK_EQ(Replicas(), std::vector<uint32_t>{replica_});
  }
}

TEST_CASE_FIXTURE(LostNodeTest, "The shard health counts the copies on the available nodes") {
  const auto healthy = [this] {
    const auto health = coordinator_->GetShardHealth();
    CHECK_EQ(health.total, 1);
    return health.healthy == 1;
  };
  CHECK(healthy());
  // The time of the last heartbeats is over, and no health check ran yet.
  now_ += std::chrono::minutes(1);
  SUBCASE("without the primary") { down_ = {primary_}; }
  SUBCASE("without the replica") { down_ = {replica_}; }
  SendHeartbeats();
  CHECK_FALSE(healthy());
  Pass();
  CHECK(healthy());

  // The other node is the only one, so the shard cannot have a replica.
  const uint32_t last = Primary();
  down_ = {1, 2, 3};
  down_.erase(last);
  Pass();
  CHECK(healthy());
  down_ = {1, 2, 3};
  Pass();
  CHECK_FALSE(healthy());
}

// ============================================================================
// Shard Rebalancing Tests
// ============================================================================

TEST_CASE_FIXTURE(LostNodeTest, "A node that comes back loses the segments of its old shards") {
  ReplacePrimary();
  const auto expected = Stored(replica_);
  REQUIRE_FALSE(expected.empty());
  REQUIRE_EQ(Stored(primary_), expected);
  // Some passes of the health check look for leftover segments.
  for (int i = 0; i < 6; ++i) Pass();
  CHECK(Stored(primary_).empty());
  CHECK_EQ(Stored(replica_), expected);
}

TEST_CASE_FIXTURE(LostNodeTest, "A segment that can be the only good copy stays") {
  ReplacePrimary();
  const uint64_t segment = Stored(primary_).begin()->first;
  SUBCASE("the new primary does not have it") { Stored(replica_).clear(); }
  SUBCASE("the new primary has it without data") { (*nodes_[replica_ - 1].versions)[segment] = 0; }
  SUBCASE("the new primary does not answer") { *nodes_[replica_ - 1].list_fails = true; }
  coordinator_->DeleteLeftoverSegments();
  CHECK_EQ(Stored(primary_).size(), 1);

  // A segment that never had data is not a copy of anything.
  (*nodes_[primary_ - 1].versions)[segment] = 0;
  coordinator_->DeleteLeftoverSegments();
  CHECK_EQ(Stored(primary_).empty(), !*nodes_[replica_ - 1].list_fails);
}

// The primary writes to a new segment and fails before a replica gets a copy.
class LostWritesTest : public LostNodeTest {
 public:
  LostWritesTest() {
    ReplicateToAllNodes();
    for (const uint32_t id : {primary_, replica_, third_}) {
      for (const auto& [segment, collection] : Stored(id)) {
        FirstVersions(id)[segment] = 4;
        kept_[segment] = collection;
      }
    }
  }

  static uint64_t VersionBefore(std::chrono::seconds age) {
    return storage::Segment::VersionAt(std::chrono::system_clock::now() - age);
  }
  std::map<uint64_t, uint64_t>& FirstVersions(uint32_t id) {
    return *nodes_[id - 1].first_versions;
  }

  // A segment that a node started at that time and changed since.
  void AddSegment(uint32_t node, uint64_t segment, std::chrono::seconds age) {
    Stored(node)[segment] = kept_.begin()->second;
    FirstVersions(node)[segment] = VersionBefore(age);
    Versions(node)[segment] = VersionBefore(age) + 1;
  }

  void FailPrimary() {
    failed_ = primary_;
    down_ = {failed_};
    Pass();
    primary_ = Primary();
    REQUIRE_NE(primary_, failed_);
  }

  // The node was away, and now it is a replica again.
  void ReturnFailedNode() {
    down_.clear();
    Pass();
    REQUIRE(std::ranges::contains(Replicas(), failed_));
  }

  static constexpr uint64_t kSegment = core::kFirstStoreSegmentId + 7;
  // The segments that every node has.
  std::map<uint64_t, uint32_t> kept_;
  uint32_t failed_ = 0;
};

TEST_CASE_FIXTURE(LostWritesTest, "A node that comes back loses the writes that nobody else got") {
  AddSegment(primary_, kSegment, std::chrono::seconds(20));
  FailPrimary();
  SUBCASE("the same coordinator") {}
  SUBCASE("a coordinator that restarted") { StartCoordinator(); }
  SUBCASE("after another failover") {
    REQUIRE_EQ(Replicas().size(), 1);
    const uint32_t first = failed_;
    FailPrimary();
    failed_ = first;
    down_ = {6 - first - primary_};
  }
  ReturnFailedNode();
  coordinator_->RunConsistencyCheck();
  CHECK_EQ(Stored(failed_), kept_);
}

TEST_CASE_FIXTURE(LostWritesTest, "A node that is no replica any more loses its lost writes too") {
  // The shard needs one replica, and it has one.
  REQUIRE(coordinator_->DropCollection("triple").ok());
  std::erase_if(kept_, [&](const auto& entry) { return !Stored(primary_).contains(entry.first); });
  REQUIRE_EQ(kept_.size(), 1);
  AddSegment(primary_, kSegment, std::chrono::seconds(20));
  FailPrimary();
  down_.clear();
  SendHeartbeats();
  REQUIRE_FALSE(std::ranges::contains(Replicas(), failed_));
  coordinator_->DeleteLeftoverSegments();
  CHECK(Stored(failed_).empty());
}

TEST_CASE_FIXTURE(LostWritesTest, "A segment that is no lost write stays") {
  uint32_t node = primary_;
  auto age = std::chrono::seconds(20);
  SUBCASE("the replicas miss it for a long time") { age = std::chrono::minutes(11); }
  SUBCASE("a replica did not answer in the failover") { *nodes_[replica_ - 1].list_fails = true; }
  SUBCASE("a replica has a later change of another segment") {
    AddSegment(third_, kSegment + 1, std::chrono::seconds(10));
    AddSegment(replica_, kSegment + 1, std::chrono::seconds(10));
    kept_[kSegment + 1] = kept_.begin()->second;
  }
  SUBCASE("the new primary lost its file later") {
    // It is from before the failure, and only its last changes are lost.
    AddSegment(node, kSegment, std::chrono::hours(1));
    Versions(node)[kSegment] = VersionBefore(std::chrono::seconds(20));
  }
  if (!Stored(node).contains(kSegment)) AddSegment(node, kSegment, age);
  FailPrimary();
  *nodes_[replica_ - 1].list_fails = false;
  ReturnFailedNode();
  coordinator_->RunConsistencyCheck();
  coordinator_->DeleteLeftoverSegments();
  CHECK(Stored(failed_).contains(kSegment));
}

TEST_CASE_FIXTURE(LostWritesTest, "A segment that a new primary starts is no lost write") {
  uint32_t starts = 0;
  // By the clock of the node, that is right after it became the primary.
  auto started = std::chrono::seconds(4);
  SUBCASE("after a failover, with a clock that is behind") {
    for (auto& node : nodes_) *node.clock_delay = std::chrono::seconds(5);
    FailPrimary();
    starts = primary_;
  }
  SUBCASE("after a failover, with a clock that is ahead at first") {
    for (auto& node : nodes_) *node.clock_delay = std::chrono::hours(-1);
    FailPrimary();
    starts = primary_;
    started = std::chrono::seconds(-1);
  }
  SUBCASE("after a second failover, with a clock that is behind") {
    FailPrimary();
    ReturnFailedNode();
    for (auto& node : nodes_) *node.clock_delay = std::chrono::seconds(5);
    FailPrimary();
    starts = primary_;
  }
  SUBCASE("after a later swap to a node whose clock is behind") {
    FailPrimary();
    ReturnFailedNode();
    for (auto& node : nodes_) *node.clock_delay = std::chrono::seconds(5);
    draining_ = {primary_};
    Pass();
    REQUIRE_NE(Primary(), primary_);
    draining_.clear();
    Pass();
    starts = primary_ = Primary();
  }
  AddSegment(starts, kSegment, started);
  const uint64_t first_version = FirstVersions(starts)[kSegment];
  const auto shard = shard_manager_->GetShard(core::MakeShardId(0));
  REQUIRE(shard.ok());
  CHECK_FALSE(shard->IsLost(first_version));
  // The failover itself is known.
  CHECK(shard->IsLost(VersionBefore(started + std::chrono::seconds(30))));
}

TEST_CASE_FIXTURE(LostWritesTest, "The empty segment of a new primary replaces lost writes") {
  // The replicas got the first segment of a new collection while it was empty.
  const uint64_t segment = kept_.begin()->first;
  for (const uint32_t id : {replica_, third_}) Versions(id)[segment] = 0;
  bool replaced = false;
  SUBCASE("the data is lost") {
    AddSegment(primary_, segment, std::chrono::seconds(20));
    replaced = true;
  }
  SUBCASE("the new primary lost the content of the segment") {}
  FailPrimary();
  ReturnFailedNode();
  CHECK_EQ(std::ranges::contains(*nodes_[primary_ - 1].sent, segment), replaced);
}

TEST_CASE_FIXTURE(LostWritesTest, "A node with lost writes is no replica before they are gone") {
  AddSegment(primary_, kSegment, std::chrono::seconds(20));
  FailPrimary();
  auto& status = *nodes_[failed_ - 1].delete_status;
  status = {grpc::StatusCode::UNAVAILABLE, "node busy"};
  down_.clear();
  Pass();
  CHECK_FALSE(std::ranges::contains(Replicas(), failed_));
  status = grpc::Status::OK;
  Pass();
  CHECK(std::ranges::contains(Replicas(), failed_));
  CHECK_EQ(Stored(failed_), kept_);
}

TEST_CASE_FIXTURE(LostNodeTest, "A leftover segment stays while the shard misses a replica") {
  // It asks for no replica, but the next replica of the shard needs it too.
  REQUIRE(
      coordinator_->CreateCollection("single", 4, core::MetricType::L2, core::IndexType::FLAT, 1)
          .ok());
  WriteToAllSegments();
  down_ = {primary_, third_};
  Pass();
  REQUIRE_EQ(Primary(), replica_);
  REQUIRE(Replicas().empty());
  down_ = {third_};
  SendHeartbeats();
  coordinator_->DeleteLeftoverSegments();
  CHECK_EQ(Stored(primary_).size(), 2);

  // The node becomes the replica again and needs no copy.
  Pass();
  CHECK_EQ(Replicas(), std::vector<uint32_t>{primary_});
  CHECK(nodes_[primary_ - 1].copies->empty());
}

TEST_CASE_FIXTURE(LostNodeTest, "A leftover segment stays for the searches that still read it") {
  leftover_time_ = std::chrono::hours(1);
  StartCoordinator();
  SendHeartbeats();
  ReplacePrimary();
  for (int i = 0; i < 2; ++i) coordinator_->DeleteLeftoverSegments();
  CHECK_EQ(Stored(primary_).size(), 1);
}

TEST_CASE_FIXTURE(LostNodeTest, "A node that was away loses the segments of a dropped collection") {
  ReplacePrimary();
  REQUIRE(coordinator_->DropCollection("docs").ok());
  REQUIRE_EQ(Stored(primary_).size(), 1);
  // No node of the cluster knows this collection, for example after the loss
  // of the registry.
  Stored(primary_)[99'000] = 99;
  SUBCASE("the same coordinator") {}
  SUBCASE("a coordinator that restarted") {
    StartCoordinator();
    SendHeartbeats();
  }
  coordinator_->DeleteLeftoverSegments();
  CHECK_EQ(Stored(primary_), std::map<uint64_t, uint32_t>{{99'000, 99}});
}

TEST_CASE_FIXTURE(LostNodeTest, "The coordinator tries a failed delete again") {
  ReplacePrimary();
  auto& status = *nodes_[primary_ - 1].delete_status;
  status = {grpc::StatusCode::UNAVAILABLE, "node busy"};
  coordinator_->DeleteLeftoverSegments();
  CHECK_EQ(Stored(primary_).size(), 1);
  status = grpc::Status::OK;
  coordinator_->DeleteLeftoverSegments();
  CHECK(Stored(primary_).empty());
}

// Data nodes that join the cluster one by one, and the coordinator that moves
// shards between them.
class RebalanceTest {
 public:
  RebalanceTest() { Restart({}); }

  // Makes a new coordinator for the same data nodes and the same shard map.
  void Restart(CoordinatorOptions options) {
    coordinator_.reset();
    options.client_factory = factory_;
    options.leftover_time = std::chrono::milliseconds(0);
    coordinator_ = std::make_unique<Coordinator>(shard_manager_, node_registry_, options);
  }

  // The data node starts, or it changes its status.
  void Join(uint32_t id,
            proto::internal::NodeStatus status = proto::internal::NodeStatus::NODE_STATUS_READY) {
    auto info = test::DataNodeInfo(id, "node" + std::to_string(id) + ":50051", status);
    SetHighestCollectionId(info, Mock(id));
    Mock(id).list_stored = true;
    factory_->client_map[info.grpc_address()] = &Mock(id);
    node_registry_->UpdateNode(info);
  }

  void Create(const std::string& name, size_t replication_factor, size_t num_shards) {
    REQUIRE(coordinator_
                ->CreateCollection(name, 4, core::MetricType::L2, core::IndexType::FLAT,
                                   replication_factor, num_shards)
                .ok());
  }

  MockClient& Mock(uint32_t id) { return mocks_.at(id - 1); }

  // The number of primaries of each data node.
  std::vector<size_t> Primaries() const {
    std::vector<size_t> counts(mocks_.size());
    for (const auto& shard : shard_manager_->GetAllShards()) {
      if (shard.primary_node == core::kInvalidNodeId) continue;
      ++counts.at(core::ToUInt32(shard.primary_node) - 1);
    }
    return counts;
  }

  std::shared_ptr<ShardManager> shard_manager_ = std::make_shared<ShardManager>(16);
  std::shared_ptr<NodeRegistry> node_registry_ =
      std::make_shared<NodeRegistry>(std::chrono::seconds(30));
  std::shared_ptr<MockClientFactory> factory_ = std::make_shared<MockClientFactory>();
  std::array<MockClient, 3> mocks_;
  std::unique_ptr<Coordinator> coordinator_;
};

TEST_CASE_FIXTURE(RebalanceTest, "A new data node gets shards") {
  Join(1);
  Create("first", 1, 8);
  // Another collection uses the same shards.
  Create("second", 1, 4);
  CHECK_EQ(Primaries(), std::vector<size_t>{8, 0, 0});
  CHECK_EQ(coordinator_->RebalanceShards().moves, 0);
  CHECK_EQ(coordinator_->LastRebalanceUnixMs(), 0);

  Join(2);
  const auto result = coordinator_->RebalanceShards();
  CHECK(result.status.ok());
  CHECK_EQ(result.moves, 4);
  CHECK_EQ(Primaries(), std::vector<size_t>{4, 4, 0});
  CHECK_GT(coordinator_->LastRebalanceUnixMs(), 0);
  // Each swap copies the shard before and after the pause of the primary.
  for (const auto& shard : shard_manager_->GetShardsForNode(core::MakeNodeId(2))) {
    const size_t collections = core::ToUInt16(shard.shard_id) < 4 ? 2 : 1;
    const auto segment = core::ToUInt64(
        core::ShardSegmentId(core::MakeCollectionId(1), core::ToUInt16(shard.shard_id)));
    CHECK_EQ(std::ranges::count(*Mock(1).sent, segment), 2);
    if (collections == 1) continue;
    const auto second = core::ToUInt64(
        core::ShardSegmentId(core::MakeCollectionId(2), core::ToUInt16(shard.shard_id)));
    CHECK_EQ(std::ranges::count(*Mock(1).sent, second), 2);
  }

  Join(3);
  while (coordinator_->RebalanceShards().moves > 0) {
  }
  auto primaries = Primaries();
  std::ranges::sort(primaries);
  CHECK_EQ(primaries, std::vector<size_t>{2, 3, 3});
}

TEST_CASE_FIXTURE(RebalanceTest, "A failover starts with the shards that need no copy") {
  Join(1);
  Create("first", 1, 2);
  Join(2);
  Join(3);
  Create("second", 3, 2);
  REQUIRE_EQ(Primaries(), std::vector<size_t>{2, 0, 0});
  for (int i = 0; i < 4; ++i) coordinator_->RunHealthCheckCycle();
  const auto primary = [&](uint16_t shard) {
    return shard_manager_->GetPrimaryNode(core::MakeShardId(shard)).value();
  };
  const auto replicas = shard_manager_->GetReplicaNodes(core::MakeShardId(0)).value();
  REQUIRE_EQ(replicas.size(), 2);
  REQUIRE_EQ(shard_manager_->GetReplicaNodes(core::MakeShardId(1))->size(), 2);
  for (const uint32_t id : {2U, 3U}) *Mock(id).stored = *Mock(1).stored;

  // Each replica of shard 0 has one new segment.
  auto& target = Mock(core::ToUInt32(replicas[0]));
  auto& source = Mock(core::ToUInt32(replicas[1]));
  const auto segment = [](uint32_t collection) {
    return core::ToUInt64(core::ShardSegmentId(core::MakeCollectionId(collection), 0));
  };
  (*target.versions)[segment(1)] = 5;
  (*source.versions)[segment(2)] = 5;
  int copies = 0;
  *target.on_replicate = [&] {
    ++copies;
    CHECK_EQ(primary(0), core::MakeNodeId(1));
    CHECK_NE(primary(1), core::MakeNodeId(1));
  };
  coordinator_->HandleFailedNode(core::MakeNodeId(1));
  CHECK_EQ(copies, 1);
  CHECK_EQ(primary(0), replicas[0]);
}

TEST_CASE_FIXTURE(RebalanceTest, "A rebalance counts the vectors of each shard") {
  Join(1);
  Create("vectors", 1, 4);
  // Shard 2 has 16 MiB. The other shards have no vectors.
  const auto large = core::ToUInt64(core::ShardSegmentId(core::MakeCollectionId(1), 2));
  (*Mock(1).vector_counts)[large] = uint64_t{1024} * 1024;
  Join(2);
  CHECK_EQ(coordinator_->RebalanceShards().moves, 1);
  CHECK_EQ(Primaries(), std::vector<size_t>{3, 1, 0});
  CHECK_EQ(shard_manager_->GetPrimaryNode(core::MakeShardId(2)).value(), core::MakeNodeId(2));
}

TEST_CASE_FIXTURE(RebalanceTest, "A rebalance counts a shard only on its primary") {
  Join(1);
  Join(2);
  Create("vectors", 1, 8);
  // The other node still has an old segment of shard 0.
  const auto old = core::ToUInt64(core::ShardSegmentId(core::MakeCollectionId(1), 0));
  const auto primary = shard_manager_->GetPrimaryNode(core::MakeShardId(0)).value();
  auto& other = Mock(primary == core::MakeNodeId(1) ? 2 : 1);
  (*other.stored)[old] = 1;
  (*other.vector_counts)[old] = uint64_t{1024} * 1024;
  CHECK_EQ(coordinator_->RebalanceShards().moves, 0);
}

TEST_CASE_FIXTURE(RebalanceTest, "No shard moves while a data node with shards is away") {
  Join(1);
  Join(2);
  Create("vectors", 1, 8);
  Join(1, proto::internal::NodeStatus::NODE_STATUS_DRAINING);
  Join(3);
  CHECK(coordinator_->RebalanceShards().status.ok());
  CHECK_EQ(Primaries(), std::vector<size_t>{4, 4, 0});

  Join(1);
  CHECK_GT(coordinator_->RebalanceShards().moves, 0);
}

TEST_CASE_FIXTURE(RebalanceTest, "A rebalance fails when it does not know the sizes") {
  Join(1);
  Create("vectors", 1, 4);
  Join(2);
  *Mock(1).list_fails = true;
  const auto result = coordinator_->RebalanceShards();
  CHECK(absl::IsUnavailable(result.status));
  CHECK_EQ(Primaries(), std::vector<size_t>{4, 0, 0});

  *Mock(1).list_fails = false;
  CHECK_EQ(coordinator_->RebalanceShards().moves, 2);
}

TEST_CASE_FIXTURE(RebalanceTest, "A rebalance goes on after a move that fails") {
  Join(1);
  Create("vectors", 1, 4);
  Join(2);
  *Mock(2).promote_status = grpc::Status(grpc::StatusCode::UNAVAILABLE, "down");
  const auto result = coordinator_->RebalanceShards();
  CHECK_FALSE(result.status.ok());
  CHECK_EQ(result.moves, 0);
  CHECK_EQ(Primaries(), std::vector<size_t>{4, 0, 0});
  // The plan has two moves. Each one sent its shard before the pause and after.
  CHECK_EQ(Mock(1).sent->size(), 4);
}

TEST_CASE_FIXTURE(RebalanceTest, "The leader rebalances without a request") {
  test::SharedDocument group;
  const auto document = group.AddMember();
  group.Elect(document);
  Restart({.document = document, .rebalance_interval = std::chrono::milliseconds(1)});
  Join(1);
  Create("vectors", 1, 8);
  Join(2);
  group.StepDown();
  REQUIRE(coordinator_->Start("localhost:0").ok());
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  CHECK_EQ(Primaries(), std::vector<size_t>{8, 0, 0});

  group.Resume(document);
  CHECK(test::WaitFor([&] { return Primaries() == std::vector<size_t>{4, 4, 0}; }));
  CHECK(coordinator_->Shutdown().ok());
}

TEST_CASE_FIXTURE(RebalanceTest, "A coordinator that stops does not wait for the whole plan") {
  Restart({.rebalance_interval = std::chrono::milliseconds(1)});
  Join(1);
  Create("vectors", 1, 8);
  Join(2);
  std::atomic<bool> moving{false};
  std::atomic<bool> stopping{false};
  *Mock(1).on_pause = [&] {
    moving = true;
    test::WaitFor([&] { return stopping.load(); });
    // Shutdown() sets its flag directly after the test set this one.
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  };
  REQUIRE(coordinator_->Start("localhost:0").ok());
  REQUIRE(test::WaitFor([&] { return moving.load(); }));
  stopping = true;
  CHECK(coordinator_->Shutdown().ok());
  // The plan has four moves.
  CHECK_EQ(Primaries(), std::vector<size_t>{7, 1, 0});
}

// Two data nodes have the eight shards of a collection without replicas, and a
// third one is empty.
class DrainTest : public RebalanceTest {
 public:
  DrainTest() {
    for (uint32_t id = 1; id <= 2; ++id) Join(id);
    Create("single", 1, 8);
    Join(3);
    REQUIRE_EQ(Primaries(), std::vector<size_t>{4, 4, 0});
  }

  void StartToDrain(uint32_t id) { Join(id, proto::internal::NodeStatus::NODE_STATUS_DRAINING); }
};

TEST_CASE_FIXTURE(DrainTest, "A node that drains gives its shards to the other nodes") {
  coordinator_->MoveShardsOffDrainingNodes();
  CHECK_EQ(Primaries(), std::vector<size_t>{4, 4, 0});

  StartToDrain(1);
  SUBCASE("by the size of the shards") {}
  SUBCASE("also when a node does not tell the sizes") { *Mock(2).list_fails = true; }
  coordinator_->MoveShardsOffDrainingNodes();
  CHECK_EQ(Primaries(), std::vector<size_t>{0, 4, 4});
  CHECK_GT(coordinator_->LastRebalanceUnixMs(), 0);
  // Each swap copies the shard before and after the pause of the primary.
  CHECK_EQ(Mock(1).sent->size(), 8);
}

TEST_CASE_FIXTURE(DrainTest, "A data node drains by request and goes on after it") {
  Create("double", 2, 8);
  // It uses the same shards and needs no replica.
  Create("last", 1, 4);
  // A mock does not list the copies that it gets, so each one has them before.
  const auto copy = [this](uint32_t from, uint32_t to) {
    Mock(to).stored->insert(Mock(from).stored->begin(), Mock(from).stored->end());
  };
  copy(1, 2);
  copy(1, 3);
  copy(2, 3);
  coordinator_->RunHealthCheckCycle();
  const auto node = core::MakeNodeId(1);
  auto health = coordinator_->GetShardHealth();
  CHECK_EQ(health.total, 8);
  CHECK_EQ(health.healthy, 8);
  CHECK(health.draining_nodes.empty());

  REQUIRE(coordinator_->SetDrainingNodes({node}).ok());
  Join(1);  // its heartbeat says that it is ready
  health = coordinator_->GetShardHealth();
  CHECK_EQ(health.total, 8);
  // The node has a replica of a shard, so only the collection "double" misses it.
  const auto shards = shard_manager_->GetShardsForNode(node);
  CHECK(std::ranges::any_of(shards, [&](const auto& shard) { return shard.primary_node != node; }));
  CHECK_EQ(health.healthy, 8 - shards.size());
  CHECK_EQ(health.draining_nodes, std::set<core::NodeId>{node});
  for (int i = 0; i < 4; ++i) {
    coordinator_->MoveShardsOffDrainingNodes();
    coordinator_->RunHealthCheckCycle();
  }
  CHECK_EQ(coordinator_->GetShardHealth().healthy, 8);
  CHECK(shard_manager_->GetShardsForNode(node).empty());
  Create("later", 2, 16);
  coordinator_->RunHealthCheckCycle();
  CHECK(shard_manager_->GetShardsForNode(node).empty());
  CHECK_EQ(coordinator_->GetShardHealth().total, 16);

  REQUIRE(coordinator_->SetDrainingNodes({}).ok());
  CHECK_EQ(coordinator_->GetShardHealth().healthy, 16);
  CHECK_GT(coordinator_->RebalanceShards().moves, 0);
  CHECK_FALSE(shard_manager_->GetShardsForNode(node).empty());
}

TEST_CASE_FIXTURE(DrainTest, "A shard moves with a collection that comes during the pause") {
  StartToDrain(1);
  bool created = false;
  *Mock(1).on_pause = [&] {
    if (!created) Create("late", 1, 8);
    created = true;
  };
  coordinator_->MoveShardsOffDrainingNodes();
  REQUIRE(created);
  CHECK_EQ(Primaries(), std::vector<size_t>{0, 4, 4});
  for (const auto& shard : shard_manager_->GetShardsForNode(core::MakeNodeId(3))) {
    const auto segment = core::ToUInt64(
        core::ShardSegmentId(core::MakeCollectionId(2), core::ToUInt16(shard.shard_id)));
    CHECK(std::ranges::contains(*Mock(1).sent, segment));
  }
}

TEST_CASE_FIXTURE(DrainTest, "The replicas spread over the data nodes") {
  Create("double", 2, 8);
  coordinator_->RunHealthCheckCycle();
  std::vector<size_t> shards;
  for (uint32_t id = 1; id <= 3; ++id) {
    shards.push_back(shard_manager_->GetShardsForNode(core::MakeNodeId(id)).size());
  }
  std::ranges::sort(shards);
  CHECK_EQ(shards, std::vector<size_t>{5, 5, 6});
}

TEST_CASE_FIXTURE(DrainTest, "The shards of the last data node stay there") {
  for (uint32_t id = 1; id <= 3; ++id) StartToDrain(id);
  coordinator_->MoveShardsOffDrainingNodes();
  CHECK_EQ(Primaries(), std::vector<size_t>{4, 4, 0});
  CHECK(Mock(1).sent->empty());
}

TEST_CASE_FIXTURE(DrainTest, "A shard does not move to a node that starts to drain") {
  StartToDrain(1);
  Mock(1).promoted_terms->clear();
  Mock(3).promoted_terms->clear();
  *Mock(1).on_pause = [this] { StartToDrain(3); };
  coordinator_->MoveShardsOffDrainingNodes();
  CHECK_EQ(Primaries(), std::vector<size_t>{4, 4, 0});
  // The old primary takes writes again.
  CHECK_EQ(Mock(1).promoted_terms->size(), 1);
  CHECK(Mock(3).promoted_terms->empty());

  coordinator_->MoveShardsOffDrainingNodes();
  CHECK_EQ(Primaries(), std::vector<size_t>{0, 8, 0});
}

TEST_CASE_FIXTURE(DrainTest, "A move that fails does not stop the others") {
  StartToDrain(1);
  bool failed = false;
  *Mock(1).on_pause = [&] {
    *Mock(1).pause_status =
        failed ? grpc::Status::OK : grpc::Status(grpc::StatusCode::UNAVAILABLE, "busy");
    failed = true;
  };
  coordinator_->MoveShardsOffDrainingNodes();
  CHECK_EQ(Primaries()[0], 1);
  coordinator_->MoveShardsOffDrainingNodes();
  CHECK_EQ(Primaries()[0], 0);
}

TEST_CASE_FIXTURE(DrainTest, "A rebalance stops when a node starts to drain") {
  const auto drain = [this] { StartToDrain(1); };
  *Mock(1).on_pause = drain;
  *Mock(2).on_pause = drain;
  // The plan has more than one move.
  CHECK_EQ(coordinator_->RebalanceShards().moves, 1);
}

TEST_CASE_FIXTURE(DrainTest, "The leader moves the shards of a draining node without a request") {
  test::SharedDocument group;
  const auto document = group.AddMember();
  group.Elect(document);
  Restart({.document = document});
  // The registry of the group is empty, but the nodes have the old segments.
  for (uint32_t id = 1; id <= 3; ++id) {
    if (node_registry_->IsNodeHealthy(id)) Join(id);
  }
  Create("shared", 1, 8);
  const auto shards = Primaries()[0];
  REQUIRE_GT(shards, 0);
  group.StepDown();
  REQUIRE(coordinator_->Start("localhost:0").ok());
  StartToDrain(1);
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  CHECK_EQ(Primaries()[0], shards);

  group.Resume(document);
  CHECK(test::WaitFor([&] { return Primaries()[0] == 0; }));
  CHECK(coordinator_->Shutdown().ok());
}

// Shard S has its primary on node 2 and a replica on node 1, and it has most
// of the data. Node 1 also has the primaries of two small shards. The best move
// is the replica of S from node 1 to node 3. Node 1 has two segments of S,
// because the first one was full.
class ReplicaMoveTest : public RebalanceTest {
 public:
  ReplicaMoveTest() {
    for (uint32_t id = 1; id <= 3; ++id) Join(id);
    Create("moved", 2, 1);
    Create("no_replicas", 1, 3);
    REQUIRE(shard_manager_->SetPrimaryNode(shard_, node2_).ok());
    for (const auto& replica : Replicas()) {
      REQUIRE(shard_manager_->RemoveReplica(shard_, replica).ok());
    }
    REQUIRE(shard_manager_->AddReplica(shard_, node1_).ok());
    for (uint16_t other : {1, 2}) {
      REQUIRE(shard_manager_->SetPrimaryNode(core::MakeShardId(other), node1_).ok());
    }

    const auto first = core::ToUInt64(core::ShardSegmentId(core::MakeCollectionId(1), 0));
    const auto other = core::ToUInt64(core::ShardSegmentId(core::MakeCollectionId(2), 0));
    for (auto& mock : mocks_) mock.stored->clear();
    *Mock(1).stored = {{first, 1}, {900, 1}};
    *Mock(2).stored = {{first, 1}, {900, 1}, {other, 2}};
    (*Mock(2).vector_counts)[first] = uint64_t{1024} * 1024;
  }

  // The replica nodes of S.
  std::vector<core::NodeId> Replicas() const {
    return shard_manager_->GetReplicaNodes(shard_).value();
  }

  bool HasReplica(core::NodeId node) const { return std::ranges::contains(Replicas(), node); }

  const core::NodeId node1_ = core::MakeNodeId(1);
  const core::NodeId node2_ = core::MakeNodeId(2);
  const core::NodeId node3_ = core::MakeNodeId(3);
  const core::ShardId shard_ = core::MakeShardId(0);
};

TEST_CASE_FIXTURE(ReplicaMoveTest, "A rebalance gives the replica of a shard to another node") {
  const auto result = coordinator_->RebalanceShards();
  CHECK(result.status.ok());
  CHECK_EQ(result.moves, 1);
  CHECK_EQ(Replicas(), std::vector<core::NodeId>{node3_});
  // The primary sends all collections of the shard, also the one that asks for
  // no replicas.
  CHECK_EQ(Mock(3).copies->size(), 3);
  CHECK_EQ(Mock(2).sent->size(), 3);
  CHECK(Mock(1).sent->empty());

  // A search that got its route before the move still reads node 1.
  CHECK_EQ(Mock(1).stored->size(), 2);
  coordinator_->DeleteLeftoverSegments();
  CHECK(Mock(1).stored->empty());
  CHECK_EQ(Mock(2).stored->size(), 3);
}

TEST_CASE_FIXTURE(ReplicaMoveTest, "A move keeps the segments that it copied until its end") {
  // The shard map names node 3 only after the last copy.
  *Mock(3).on_replicate = [this] {
    *Mock(3).stored = *Mock(1).stored;
    std::thread([this] { coordinator_->DeleteLeftoverSegments(); }).join();
  };
  REQUIRE_EQ(coordinator_->RebalanceShards().moves, 1);
  REQUIRE(HasReplica(node3_));
  coordinator_->DeleteLeftoverSegments();
  CHECK_EQ(Mock(3).stored->size(), 2);
}

// The shard map changes while node 3 copies the segment, and then refuses
// the step of the move. The move stops, and node 1 keeps its segment.
TEST_CASE_FIXTURE(ReplicaMoveTest, "A rebalance move stops when the shard map refuses a step") {
  SUBCASE("Node 3 is already a replica") {
    *Mock(3).on_replicate = [this] {
      if (!HasReplica(node3_)) REQUIRE(shard_manager_->AddReplica(shard_, node3_).ok());
    };
  }
  SUBCASE("Node 1 is no longer a replica") {
    *Mock(3).on_replicate = [this] {
      if (HasReplica(node1_)) REQUIRE(shard_manager_->RemoveReplica(shard_, node1_).ok());
    };
  }

  const auto result = coordinator_->RebalanceShards();
  CHECK_FALSE(result.status.ok());
  CHECK_EQ(result.moves, 0);
  CHECK_EQ(Mock(1).delete_segment_calls->load(), 0);
}

TEST_CASE_FIXTURE(ShardManagerTest, "The primary of a shard is not one of its replicas") {
  const auto shard = core::MakeShardId(0);
  const auto node1 = core::MakeNodeId(1);
  const auto node2 = core::MakeNodeId(2);
  REQUIRE(shard_manager_->SetPrimaryNode(shard, node1).ok());
  CHECK_FALSE(shard_manager_->AddReplica(shard, node1).ok());
  REQUIRE(shard_manager_->AddReplica(shard, node2).ok());

  SUBCASE("at the next term") { REQUIRE(shard_manager_->SetPrimaryNode(shard, node2).ok()); }
  SUBCASE("at a given term") { REQUIRE(shard_manager_->SetPrimaryNode(shard, node2, 9).ok()); }
  CHECK(shard_manager_->GetReplicaNodes(shard).value().empty());
}

TEST_CASE_FIXTURE(ShardManagerTest, "A shard knows the writes of its last failovers") {
  const auto shard = core::MakeShardId(0);
  const auto lost = [&](uint64_t version) {
    return shard_manager_->GetShard(shard).value().IsLost(version);
  };
  REQUIRE(shard_manager_->AddLostWrites(shard, {.first = 10, .end = 20}).ok());
  // A failover without a lost write.
  REQUIRE(shard_manager_->AddLostWrites(shard, {.first = 25, .end = 25}).ok());
  REQUIRE(shard_manager_->AddLostWrites(shard, {.first = 30, .end = 40}).ok());
  CHECK_EQ(shard_manager_->GetShard(shard).value().lost_writes.size(), 2);
  for (const uint64_t version : {10, 19, 30, 39}) CHECK(lost(version));
  for (const uint64_t version : {0, 9, 20, 25, 29, 40}) CHECK_FALSE(lost(version));

  SUBCASE("a new primary whose clock is behind") {
    REQUIRE(shard_manager_->EndLostWrites(shard, 30).ok());
    CHECK(lost(19));
    CHECK_FALSE(lost(30));
    REQUIRE(shard_manager_->EndLostWrites(shard, 15).ok());
    CHECK(lost(14));
    CHECK_FALSE(lost(15));
  }
  SUBCASE("more failovers than a shard keeps") {
    for (uint64_t i = 1; i < ShardManager::kLostWriteRanges; ++i) {
      REQUIRE(shard_manager_->AddLostWrites(shard, {.first = i * 100, .end = (i * 100) + 1}).ok());
    }
    CHECK_FALSE(lost(10));
    CHECK(lost(30));
    CHECK(lost(100));
  }
}

// The health-check loop that Coordinator::Start runs acts only on the Raft
// leader. A node with a stale heartbeat shows whether a pass ran: each pass
// counts one more missed heartbeat for it.
TEST_CASE("Coordinator health-check loop acts only on the Raft leader") {
  // The clock moves one minute ahead, so every heartbeat is stale.
  auto registry = std::make_shared<NodeRegistry>(std::chrono::seconds(1), [] {
    return std::chrono::steady_clock::now() + std::chrono::minutes(1);
  });
  proto::internal::NodeInfo node;
  node.set_node_id(7);
  node.set_grpc_address("localhost:50099");
  node.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  node.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  registry->UpdateNode(node);

  auto missed = [&] {
    RegisteredNode registered;
    REQUIRE(registry->GetNode(7, &registered));
    return registered.missed_heartbeats;
  };

  test::SharedDocument group;
  const auto document = group.AddMember();
  Coordinator coordinator(
      std::make_shared<ShardManager>(4), registry,
      CoordinatorOptions{.document = document,
                         .health_check_interval = std::chrono::milliseconds(10)});
  REQUIRE(coordinator.Start("localhost:0").ok());

  // A follower runs no pass, however long it waits.
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  CHECK_EQ(missed(), 0);

  // The leader runs a pass every interval.
  group.Elect(document);
  CHECK(test::WaitFor([&] { return missed() >= 2; }));

  // Shutdown waits at most one sleep step of the loop, not a whole interval.
  const auto before = std::chrono::steady_clock::now();
  REQUIRE(coordinator.Shutdown().ok());
  CHECK_LT(std::chrono::steady_clock::now() - before, std::chrono::seconds(1));
}

// A node that fails is handled once, and again when it comes back and fails a
// second time: its heartbeat resets the count of missed passes.
TEST_CASE("Coordinator handles each failure of a node once") {
  std::atomic<int64_t> offset_ms{0};
  auto registry = std::make_shared<NodeRegistry>(std::chrono::seconds(1), [&offset_ms] {
    return std::chrono::steady_clock::now() + std::chrono::milliseconds(offset_ms.load());
  });
  auto shards = std::make_shared<ShardManager>(4);
  auto heartbeat = [&](uint32_t id) {
    proto::internal::NodeInfo node;
    node.set_node_id(id);
    node.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
    node.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
    node.set_grpc_address("localhost:" + std::to_string(50050 + id));
    registry->UpdateNode(node);
  };
  for (uint32_t id : {1U, 2U, 3U}) {
    heartbeat(id);
  }
  test::SharedDocument group;
  const auto document = group.AddMember();
  Coordinator coordinator(
      shards, registry,
      CoordinatorOptions{.document = document,
                         .health_check_interval = std::chrono::milliseconds(10)});
  // Makes node 1 the primary of the only shard with a node.
  auto assign_to_node_1 = [&](core::ShardId shard, uint32_t replica) {
    Registry assigned{.shards = ShardManager(4)};
    REQUIRE(assigned.shards.SetPrimaryNode(shard, core::MakeNodeId(1)).ok());
    REQUIRE(assigned.shards.AddReplica(shard, core::MakeNodeId(replica)).ok());
    group.set_document(ToJson(assigned));
    group.Elect(document);
    REQUIRE(coordinator.CheckLeader().ok());
  };
  const core::ShardId first = core::MakeShardId(0);
  const core::ShardId second = core::MakeShardId(1);
  assign_to_node_1(first, 2);
  REQUIRE(coordinator.Start("localhost:0").ok());
  auto primary = [&](core::ShardId shard) {
    auto node = shards->GetPrimaryNode(shard);
    return node.ok() ? core::ToUInt32(*node) : 0U;
  };
  // While the coordinator follows, node 1 falls silent and nodes 2 and 3 send
  // a heartbeat. The leader then finds only node 1 stale.
  auto fail_node_1 = [&] {
    group.StepDown();
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    offset_ms += 2000;
    heartbeat(2);
    heartbeat(3);
    group.Resume(document);
  };

  fail_node_1();
  REQUIRE(test::WaitFor([&] { return primary(first) == 2; }));

  // Node 1 comes back and becomes the primary of a second shard.
  group.StepDown();
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  heartbeat(1);
  assign_to_node_1(second, 3);

  fail_node_1();
  CHECK(test::WaitFor([&] { return primary(second) == 3; }));
  REQUIRE(coordinator.Shutdown().ok());
}

}  // namespace
