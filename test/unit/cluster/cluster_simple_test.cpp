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
#include "cluster/shard_manager.h"
#include "core/types.h"
#include "internal.grpc.pb.h"
#include "support/fake_streams.h"
#include "support/temp_dir.h"
#include "support/wait.h"

namespace {

using namespace gvdb;
using namespace gvdb::cluster;

// ============================================================================
// Shard Manager Tests
// ============================================================================

class ShardManagerTest {
 public:
  ShardManagerTest() {
    shard_manager_ = std::make_unique<ShardManager>(16, ShardingStrategy::HASH);
  }

  std::unique_ptr<ShardManager> shard_manager_;
};

TEST_CASE_FIXTURE(ShardManagerTest, "AssignShardConsistency") {
  // Same vector ID should always map to same shard
  core::VectorId vid = core::MakeVectorId(12345);

  auto shard1 = shard_manager_->AssignShard(vid);
  auto shard2 = shard_manager_->AssignShard(vid);

  CHECK_EQ(shard1, shard2);
}

TEST_CASE_FIXTURE(ShardManagerTest, "ShardManager RegisterNode") {
  core::NodeId node1 = core::MakeNodeId(1);
  core::NodeId node2 = core::MakeNodeId(2);

  auto status1 = shard_manager_->RegisterNode(node1);
  CHECK(status1.ok());

  auto status2 = shard_manager_->RegisterNode(node2);
  CHECK(status2.ok());

  // Duplicate registration should fail
  auto status3 = shard_manager_->RegisterNode(node1);
  CHECK_FALSE(status3.ok());
}

TEST_CASE_FIXTURE(ShardManagerTest, "ShardToNodeMapping") {
  core::NodeId node1 = core::MakeNodeId(1);
  core::NodeId node2 = core::MakeNodeId(2);

  (void)shard_manager_->RegisterNode(node1);
  (void)shard_manager_->RegisterNode(node2);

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

TEST_CASE_FIXTURE(ShardManagerTest, "UpdateShardMetrics") {
  core::ShardId shard = core::MakeShardId(0);

  auto status = shard_manager_->UpdateShardMetrics(shard, size_t{1024} * 1024, 1000, 5000);
  CHECK(status.ok());

  auto shards = shard_manager_->GetAllShards();
  auto info = std::ranges::find_if(shards, [&](const ShardInfo& s) { return s.shard_id == shard; });
  REQUIRE(info != shards.end());
  CHECK_EQ(info->data_size_bytes, 1024 * 1024);
  CHECK_EQ(info->vector_count, 1000);
  CHECK_EQ(info->query_count, 5000);
}

// ============================================================================
// Coordinator Tests
// ============================================================================

class CoordinatorTest {
 public:
  CoordinatorTest() {
    auto shard_manager = std::make_shared<ShardManager>(16, ShardingStrategy::HASH);
    node_registry_ = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
    coordinator_ = std::make_unique<Coordinator>(shard_manager, node_registry_);
  }

  std::shared_ptr<NodeRegistry> node_registry_;
  std::unique_ptr<Coordinator> coordinator_;
};

TEST_CASE_FIXTURE(CoordinatorTest, "Coordinator RegisterNode") {
  meta::NodeInfo node_info;
  node_info.node_id = core::MakeNodeId(1);
  node_info.type = meta::NodeType::QUERY_NODE;
  node_info.status = meta::NodeStatus::HEALTHY;
  node_info.address = "localhost:50051";

  auto status = coordinator_->RegisterNode(node_info);
  CHECK(status.ok());

  // Verify node was registered
  RegisteredNode reg;
  REQUIRE(node_registry_->GetNode(1, &reg));
  CHECK_EQ(reg.info.grpc_address(), "localhost:50051");
}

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
  // Register two data nodes in shard manager and node registry
  core::NodeId primary_id = core::MakeNodeId(1);
  core::NodeId replica_id = core::MakeNodeId(2);

  meta::NodeInfo primary_info;
  primary_info.node_id = primary_id;
  primary_info.type = meta::NodeType::DATA_NODE;
  primary_info.status = meta::NodeStatus::HEALTHY;
  primary_info.address = "localhost:50051";
  REQUIRE(coordinator_->RegisterNode(primary_info).ok());

  meta::NodeInfo replica_info;
  replica_info.node_id = replica_id;
  replica_info.type = meta::NodeType::DATA_NODE;
  replica_info.status = meta::NodeStatus::HEALTHY;
  replica_info.address = "localhost:50052";
  REQUIRE(coordinator_->RegisterNode(replica_info).ok());

  // Create a collection (will assign shards with replication_factor=1 by default)
  auto coll_result = coordinator_->CreateCollection("test_failover", 64, core::MetricType::L2,
                                                    core::IndexType::FLAT, 1);
  REQUIRE(coll_result.ok());

  // Get shard info from the collection metadata
  auto metadata = coordinator_->GetCollectionMetadata("test_failover");
  REQUIRE(metadata.ok());
  REQUIRE_FALSE(metadata->shard_ids.empty());

  // Manually set up a shard with primary=node1 and replica=node2
  // to test failover behavior
  // Access the shared shard_manager through creating a new coordinator is not
  // possible, but we registered both nodes. Manually add replica to shard.
  auto shard_manager = std::make_shared<ShardManager>(16, ShardingStrategy::HASH);
  auto node_registry = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
  auto coord = std::make_unique<Coordinator>(shard_manager, node_registry);

  // Register nodes with shard manager
  REQUIRE(shard_manager->RegisterNode(primary_id).ok());
  REQUIRE(shard_manager->RegisterNode(replica_id).ok());

  // Register nodes with node registry (as healthy)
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

  // Register the failing primary in the coordinator's known-nodes set so we
  // can verify it is pruned on failure.
  coord->DetectNewDataNodes();
  REQUIRE(coord->KnownDataNodesForTesting().count(primary_id) == 1);

  // Handle failure of the primary node
  coord->HandleFailedNode(primary_id);

  // Replica should have been promoted to primary
  auto primary_after = shard_manager->GetPrimaryNode(test_shard);
  REQUIRE(primary_after.ok());
  CHECK_EQ(*primary_after, replica_id);

  // Failed node must be pruned so a rejoin is detected as a scale-up.
  CHECK(coord->KnownDataNodesForTesting().count(primary_id) == 0);
}

TEST_CASE_FIXTURE(CoordinatorTest, "HandleFailedNodeNoReplicaLeavesOrphan") {
  // Set up a coordinator with a shard that has no replicas
  auto shard_manager = std::make_shared<ShardManager>(16, ShardingStrategy::HASH);
  auto node_registry = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
  auto coord = std::make_unique<Coordinator>(shard_manager, node_registry);

  core::NodeId primary_id = core::MakeNodeId(1);
  REQUIRE(shard_manager->RegisterNode(primary_id).ok());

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

  // Register the failing node in the coordinator's known-nodes set so we
  // can verify it is pruned on failure.
  coord->DetectNewDataNodes();
  REQUIRE(coord->KnownDataNodesForTesting().count(primary_id) == 1);

  // Handle failure - no replicas available to promote
  coord->HandleFailedNode(primary_id);

  // After HandleFailedNode, the node is unregistered from shard manager.
  // The shard's primary was node 1, but since there was no replica to promote,
  // the primary remains as node 1 (orphaned shard).
  auto primary_after = shard_manager->GetPrimaryNode(test_shard);
  REQUIRE(primary_after.ok());
  CHECK_EQ(*primary_after, primary_id);

  // Failed node must be pruned so a rejoin is detected as a scale-up.
  CHECK(coord->KnownDataNodesForTesting().count(primary_id) == 0);
}

// ---------------------------------------------------------------------------
// Graceful drain: Coordinator::HandleDrainingNode
// ---------------------------------------------------------------------------

// A draining primary with a routable replica: replica is promoted,
// draining node is unregistered from ShardManager.
TEST_CASE_FIXTURE(CoordinatorTest, "HandleDrainingNodePromotesReplica") {
  auto shard_manager = std::make_shared<ShardManager>(16, ShardingStrategy::HASH);
  auto node_registry = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
  auto coord = std::make_unique<Coordinator>(shard_manager, node_registry);

  core::NodeId primary_id = core::MakeNodeId(1);
  core::NodeId replica_id = core::MakeNodeId(2);
  REQUIRE(shard_manager->RegisterNode(primary_id).ok());
  REQUIRE(shard_manager->RegisterNode(replica_id).ok());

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
  auto shard_manager = std::make_shared<ShardManager>(16, ShardingStrategy::HASH);
  auto node_registry = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
  auto coord = std::make_unique<Coordinator>(shard_manager, node_registry);

  core::NodeId primary_id = core::MakeNodeId(1);
  core::NodeId replica_id = core::MakeNodeId(2);
  REQUIRE(shard_manager->RegisterNode(primary_id).ok());
  REQUIRE(shard_manager->RegisterNode(replica_id).ok());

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
  auto shard_manager = std::make_shared<ShardManager>(16, ShardingStrategy::HASH);
  auto node_registry = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
  auto coord = std::make_unique<Coordinator>(shard_manager, node_registry);

  core::NodeId primary_id = core::MakeNodeId(1);
  REQUIRE(shard_manager->RegisterNode(primary_id).ok());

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

// ---------------------------------------------------------------------------
// Auto-rebalance on node join: Coordinator::DetectNewDataNodes
// ---------------------------------------------------------------------------

// Calling DetectNewDataNodes twice with no changes is idempotent, no new
// entries.
TEST_CASE_FIXTURE(CoordinatorTest, "DetectNewDataNodesIsIdempotentWithoutNewJoin") {
  auto shard_manager = std::make_shared<ShardManager>(16, ShardingStrategy::HASH);
  auto node_registry = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
  auto coord = std::make_unique<Coordinator>(shard_manager, node_registry);

  proto::internal::NodeInfo n;
  n.set_node_id(101);
  n.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  n.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  n.set_grpc_address("localhost:50060");
  node_registry->UpdateNode(n);

  coord->DetectNewDataNodes();
  coord->DetectNewDataNodes();  // no change

  CHECK_EQ(coord->KnownDataNodesForTesting().size(), 1);
}

// A DRAINING node is not counted as "newly joined", it's leaving, not
// arriving.
TEST_CASE_FIXTURE(CoordinatorTest, "DetectNewDataNodesSkipsDrainingNodes") {
  auto shard_manager = std::make_shared<ShardManager>(16, ShardingStrategy::HASH);
  auto node_registry = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
  auto coord = std::make_unique<Coordinator>(shard_manager, node_registry);

  proto::internal::NodeInfo ready;
  ready.set_node_id(101);
  ready.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  ready.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  ready.set_grpc_address("localhost:50060");
  node_registry->UpdateNode(ready);

  proto::internal::NodeInfo draining;
  draining.set_node_id(102);
  draining.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  draining.set_status(proto::internal::NodeStatus::NODE_STATUS_DRAINING);
  draining.set_grpc_address("localhost:50061");
  node_registry->UpdateNode(draining);

  coord->DetectNewDataNodes();

  auto known = coord->KnownDataNodesForTesting();
  REQUIRE_EQ(known.size(), 1);
  CHECK(known.count(core::MakeNodeId(101)) == 1);
  CHECK(known.count(core::MakeNodeId(102)) == 0);
}

// With a client_factory_ wired in, DetectNewDataNodes actually spawns the
// rebalance worker, records the result, and allows subsequent triggers only
// after it finishes. The NullInternalServiceClientFactory is sufficient:
// ExecuteRebalancePlan returns cleanly when there is nothing to rebalance.
TEST_CASE_FIXTURE(CoordinatorTest, "DetectNewDataNodesSpawnsWorkerWhenClientFactoryPresent") {
  auto shard_manager = std::make_shared<ShardManager>(16, ShardingStrategy::HASH);
  auto node_registry = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
  auto client_factory = std::make_shared<NullInternalServiceClientFactory>();
  AutoRebalanceConfig cfg;
  cfg.debounce = std::chrono::seconds(0);  // tests disable debounce
  auto coord = std::make_unique<Coordinator>(
      shard_manager, node_registry,
      CoordinatorOptions{.client_factory = client_factory, .auto_rebalance = cfg});

  proto::internal::NodeInfo n;
  n.set_node_id(101);
  n.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  n.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  n.set_grpc_address("localhost:50060");
  node_registry->UpdateNode(n);

  REQUIRE_FALSE(coord->GetLastAutoRebalance().has_value());
  coord->DetectNewDataNodes();

  // Wait for the detached worker to finish (bounded).
  REQUIRE(coord->WaitForAutoRebalanceIdleForTesting(std::chrono::seconds(5)));

  auto last = coord->GetLastAutoRebalance();
  REQUIRE(last.has_value());
  CHECK(last->status.ok());
  // No shards registered → plan is empty → 0 moves completed.
  CHECK_EQ(last->moves, 0u);
}

TEST_CASE_FIXTURE(CoordinatorTest, "A coordinator stops while a rebalance runs") {
  proto::internal::NodeInfo node;
  node.set_node_id(101);
  node.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  node.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  node.set_grpc_address("localhost:50060");
  // The worker records its result while the coordinator waits for its end. The
  // two race, so the test does this more than once.
  for (int i = 0; i < 20; ++i) {
    auto node_registry = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
    node_registry->UpdateNode(node);
    Coordinator coordinator(
        std::make_shared<ShardManager>(16, ShardingStrategy::HASH), node_registry,
        CoordinatorOptions{.client_factory = std::make_shared<NullInternalServiceClientFactory>()});
    coordinator.DetectNewDataNodes();
    CHECK(coordinator.Shutdown().ok());
    CHECK(coordinator.GetLastAutoRebalance().has_value());
  }
}

// Debounce: with the debounce window set to a large value, a second call
// immediately after the first is suppressed, no new worker spawns.
TEST_CASE_FIXTURE(CoordinatorTest, "DetectNewDataNodesDebouncesSecondCall") {
  auto shard_manager = std::make_shared<ShardManager>(16, ShardingStrategy::HASH);
  auto node_registry = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
  auto client_factory = std::make_shared<NullInternalServiceClientFactory>();
  AutoRebalanceConfig cfg;
  cfg.debounce = std::chrono::hours(1);  // effectively suppress follow-ups
  auto coord = std::make_unique<Coordinator>(
      shard_manager, node_registry,
      CoordinatorOptions{.client_factory = client_factory, .auto_rebalance = cfg});

  proto::internal::NodeInfo a;
  a.set_node_id(101);
  a.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  a.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  a.set_grpc_address("localhost:50060");
  node_registry->UpdateNode(a);

  coord->DetectNewDataNodes();
  REQUIRE(coord->WaitForAutoRebalanceIdleForTesting(std::chrono::seconds(5)));
  auto after_first = coord->GetLastAutoRebalance();
  REQUIRE(after_first.has_value());

  // Add a second node; the debounce window should prevent a second
  // rebalance from running.
  proto::internal::NodeInfo b;
  b.set_node_id(102);
  b.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  b.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  b.set_grpc_address("localhost:50061");
  node_registry->UpdateNode(b);

  coord->DetectNewDataNodes();

  // The GetLastAutoRebalance snapshot must not have advanced, the second
  // call was debounced, so no new worker completed.
  auto after_second = coord->GetLastAutoRebalance();
  REQUIRE(after_second.has_value());
  CHECK_EQ(after_first->completed_at, after_second->completed_at);

  // Both nodes still tracked, though.
  CHECK_EQ(coord->KnownDataNodesForTesting().size(), 2);
}

// Pruning: when a node finishes draining and is unregistered, the known
// set forgets it so a rejoin (same id) is detected as a fresh scale-up.
TEST_CASE_FIXTURE(CoordinatorTest, "DetectNewDataNodesPrunesOnDrainCompletion") {
  auto shard_manager = std::make_shared<ShardManager>(16, ShardingStrategy::HASH);
  auto node_registry = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
  auto coord = std::make_unique<Coordinator>(shard_manager, node_registry);

  core::NodeId id = core::MakeNodeId(101);
  REQUIRE(shard_manager->RegisterNode(id).ok());

  proto::internal::NodeInfo n;
  n.set_node_id(101);
  n.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  n.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  n.set_grpc_address("localhost:50060");
  node_registry->UpdateNode(n);

  coord->DetectNewDataNodes();
  REQUIRE_EQ(coord->KnownDataNodesForTesting().size(), 1);

  // Node transitions to DRAINING and the drain path completes (no shards to
  // migrate, so HandleDrainingNode unregisters immediately).
  n.set_status(proto::internal::NodeStatus::NODE_STATUS_DRAINING);
  node_registry->UpdateNode(n);
  coord->HandleDrainingNode(id);

  // Known set must no longer contain the drained node.
  auto known_after = coord->KnownDataNodesForTesting();
  CHECK(known_after.count(id) == 0);
}

// Idempotency: calling HandleDrainingNode twice after full migration is a
// no-op (the second call finds no shards and silently unregisters again).
TEST_CASE_FIXTURE(CoordinatorTest, "HandleDrainingNodeIsIdempotent") {
  auto shard_manager = std::make_shared<ShardManager>(16, ShardingStrategy::HASH);
  auto node_registry = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
  auto coord = std::make_unique<Coordinator>(shard_manager, node_registry);

  core::NodeId primary_id = core::MakeNodeId(1);
  core::NodeId replica_id = core::MakeNodeId(2);
  REQUIRE(shard_manager->RegisterNode(primary_id).ok());
  REQUIRE(shard_manager->RegisterNode(replica_id).ok());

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

TEST_CASE_FIXTURE(CoordinatorTest, "RegistryPersistsAcrossRestart") {
  gvdb::test::ScopedTempDir tmp("gvdb_coordinator_registry_test");
  const std::string reg_dir = tmp.str();
  // A coordinator that persists its registry in reg_dir.
  coordinator_ =
      std::make_unique<Coordinator>(std::make_shared<ShardManager>(16, ShardingStrategy::HASH),
                                    node_registry_, CoordinatorOptions{.registry_dir = reg_dir});

  meta::NodeInfo node_info;
  node_info.node_id = core::MakeNodeId(1);
  node_info.type = meta::NodeType::DATA_NODE;
  node_info.status = meta::NodeStatus::HEALTHY;
  node_info.address = "localhost:50051";
  REQUIRE(coordinator_->RegisterNode(node_info).ok());

  // First boot: no file yet is not an error.
  REQUIRE(coordinator_->LoadRegistry().ok());

  auto id1 = coordinator_->CreateCollection("persist_a", 128, core::MetricType::L2,
                                            core::IndexType::FLAT, 1, 2);
  REQUIRE(id1.ok());
  auto id2 = coordinator_->CreateCollection("persist_b", 64, core::MetricType::COSINE,
                                            core::IndexType::HNSW, 1);
  REQUIRE(id2.ok());
  REQUIRE(coordinator_->DropCollection("persist_b").ok());

  // "Restart": a fresh coordinator over fresh in-memory state, pointed at
  // the same registry dir.
  auto shard_manager2 = std::make_shared<ShardManager>(16, ShardingStrategy::HASH);
  auto node_registry2 = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
  Coordinator restarted(shard_manager2, node_registry2,
                        CoordinatorOptions{.registry_dir = reg_dir});
  REQUIRE(restarted.LoadRegistry().ok());

  // The surviving collection is fully restored.
  auto meta = restarted.GetCollectionMetadata("persist_a");
  REQUIRE(meta.ok());
  CHECK_EQ(meta->collection_id, *id1);
  CHECK_EQ(meta->dimension, 128);
  CHECK_EQ(meta->metric_type, core::MetricType::L2);
  CHECK_EQ(meta->index_type, core::IndexType::FLAT);
  CHECK_EQ(meta->num_shards, 2);
  CHECK_EQ(meta->shard_ids.size(), 2);

  // The dropped one stays dropped.
  CHECK_FALSE(restarted.GetCollectionMetadata("persist_b").ok());

  // Shard assignments came back: shard 0 has the original primary with a
  // non-zero monotonic term.
  auto restored_view = shard_manager2->GetPrimaryNodeAndTerm(core::MakeShardId(0));
  REQUIRE(restored_view.ok());
  CHECK_EQ(restored_view->node_id, core::MakeNodeId(1));
  CHECK_GT(restored_view->term, 0);

  // New collections must not collide with restored ids.
  REQUIRE(restarted.RegisterNode(node_info).ok());
  auto id3 =
      restarted.CreateCollection("persist_c", 32, core::MetricType::L2, core::IndexType::FLAT, 1);
  REQUIRE(id3.ok());
  CHECK_NE(*id3, *id1);
  CHECK_NE(*id3, *id2);
}

// ============================================================================
// Read Repair Tests
// ============================================================================

class MockClient : public IInternalServiceClient {
 public:
  // The version of the only segment.
  uint64_t version = 1;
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
  };
  // The factory hands out copies of a mock, and the coordinator keeps the
  // copy that it got first. The members below are shared, so they reach the
  // test through every copy. The hooks run inside ReplicateSegment and
  // PausePrimary, as a change that happens during a shard move.
  std::shared_ptr<std::vector<Copy>> copies = std::make_shared<std::vector<Copy>>();
  // The IDs that GetSegment got.
  std::shared_ptr<std::vector<uint64_t>> sent = std::make_shared<std::vector<uint64_t>>();
  std::shared_ptr<std::atomic<int>> delete_segment_calls = std::make_shared<std::atomic<int>>(0);
  std::shared_ptr<std::function<void()>> on_replicate = std::make_shared<std::function<void()>>();
  std::shared_ptr<std::function<void()>> on_pause = std::make_shared<std::function<void()>>();
  std::shared_ptr<bool> list_fails = std::make_shared<bool>(false);
  std::shared_ptr<grpc::Status> replicate_status = std::make_shared<grpc::Status>();
  std::shared_ptr<grpc::Status> pause_status = std::make_shared<grpc::Status>();
  std::shared_ptr<grpc::Status> promote_status = std::make_shared<grpc::Status>();
  // The terms that PreparePromote got.
  std::shared_ptr<std::vector<uint64_t>> promoted_terms = std::make_shared<std::vector<uint64_t>>();

  // The segments of the node by id, with their collection. ListSegments
  // reports them when `list_stored` is set. A segment without an entry in
  // `versions` has the version in `version`. A create or a delete fails with
  // the status in the shared `create_status` and `delete_status`.
  bool list_stored = false;
  std::shared_ptr<std::map<uint64_t, uint32_t>> stored =
      std::make_shared<std::map<uint64_t, uint32_t>>();
  std::shared_ptr<std::map<uint64_t, uint64_t>> versions =
      std::make_shared<std::map<uint64_t, uint64_t>>();
  std::shared_ptr<grpc::Status> create_status = std::make_shared<grpc::Status>();
  std::shared_ptr<grpc::Status> delete_status = std::make_shared<grpc::Status>();

  grpc::Status CreateSegment(grpc::ClientContext*, const proto::internal::CreateSegmentRequest& req,
                             proto::internal::CreateSegmentResponse* resp) override {
    if (!create_status->ok()) return *create_status;
    (*stored)[req.segment_id()] = req.collection_id();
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
      grpc::ClientContext*, proto::internal::ReplicateSegmentResponse* resp) override {
    return std::make_unique<test::FakeClientWriter<proto::internal::SegmentPart>>(
        [this, resp](const std::vector<proto::internal::SegmentPart>& parts, bool complete) {
          std::string data;
          for (const auto& part : parts) data += part.data();
          copies->push_back({.data = data, .complete = complete});
          if (*on_replicate) (*on_replicate)();
          resp->set_success(true);
          return *replicate_status;
        },
        accepted_parts);
  }
  std::unique_ptr<grpc::ClientReaderInterface<proto::internal::SegmentPart>> GetSegment(
      grpc::ClientContext*, const proto::internal::GetSegmentRequest& request) override {
    sent->push_back(request.segment_id());
    std::vector<proto::internal::SegmentPart> parts;
    for (const auto* data : {"one ", "two ", "three"}) {
      if (parts.size() == sent_parts) break;
      parts.emplace_back().set_data(data);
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
      }
      return grpc::Status::OK;
    }
    if (!segment_missing) {
      auto* info = resp->add_segments();
      info->set_segment_id(uint64_t{req.collection_id()} * 65536);
      info->set_collection_id(req.collection_id());
      info->set_version(version);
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
  grpc::Status FreezeWrites(grpc::ClientContext*, const proto::internal::FreezeWritesRequest&,
                            proto::internal::FreezeWritesResponse* resp) override {
    resp->set_success(true);
    return grpc::Status::OK;
  }
  grpc::Status UnfreezeWrites(grpc::ClientContext*, const proto::internal::UnfreezeWritesRequest&,
                              proto::internal::UnfreezeWritesResponse* resp) override {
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
    shard_manager_ = std::make_shared<ShardManager>(16, ShardingStrategy::HASH);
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
  SUBCASE("the replica has the same version") { replica_mock_.version = 7; }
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

// Two data nodes that keep the segments that the coordinator creates.
class CollectionSegmentsTest {
 public:
  CollectionSegmentsTest() {
    shard_manager_ = std::make_shared<ShardManager>(16, ShardingStrategy::HASH);
    node_registry_ = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
    factory_ = std::make_shared<MockClientFactory>();
    coordinator_ = std::make_unique<Coordinator>(shard_manager_, node_registry_,
                                                 CoordinatorOptions{.client_factory = factory_});
    for (uint32_t id = 1; id <= 2; ++id) {
      meta::NodeInfo info;
      info.node_id = core::MakeNodeId(id);
      info.type = meta::NodeType::DATA_NODE;
      info.status = meta::NodeStatus::HEALTHY;
      info.address = "node" + std::to_string(id) + ":50051";
      nodes_[id - 1].list_stored = true;
      factory_->client_map[info.address] = &nodes_[id - 1];
      REQUIRE(coordinator_->RegisterNode(info).ok());
    }
  }

  absl::Status Create(const std::string& name, size_t replication_factor = 1,
                      size_t num_shards = 1) {
    return coordinator_
        ->CreateCollection(name, 4, core::MetricType::L2, core::IndexType::FLAT, replication_factor,
                           num_shards)
        .status();
  }

  // The segment ids on both nodes together.
  size_t StoredSegments() const { return nodes_[0].stored->size() + nodes_[1].stored->size(); }

  // The invalid node id when the shard has no primary.
  core::NodeId PrimaryOf(uint16_t shard) const {
    return shard_manager_->GetPrimaryNode(core::MakeShardId(shard)).value_or(core::kInvalidNodeId);
  }

  const grpc::Status down_{grpc::StatusCode::UNAVAILABLE, "node down"};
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
  REQUIRE(Create("dropped", 2).ok());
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
}

TEST_CASE_FIXTURE(CollectionSegmentsTest, "Two collections can have replicas") {
  REQUIRE(Create("first", 2).ok());
  auto status = Create("second", 2);
  INFO(status.message());
  CHECK(status.ok());
}

TEST_CASE_FIXTURE(CollectionSegmentsTest, "Collections share the shards of the cluster") {
  // Shard 0 of each collection is shard 0 of the cluster.
  REQUIRE(Create("first", 2).ok());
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
    REQUIRE(Create("docs", 2).ok());
    old_id_ = PrimaryOf(0);
    old_ = &nodes_[core::ToUInt32(old_id_) - 1];
    new_ = &nodes_[2 - core::ToUInt32(old_id_)];
    // The new primary needs a copy of the segment.
    new_->stored->clear();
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
  CHECK(std::ranges::contains(*old_->sent,
                              core::ToUInt64(core::ShardSegmentId(metadata->collection_id, 0))));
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
    primary_ = Primary();
    REQUIRE_EQ(Replicas().size(), 1);
    replica_ = Replicas()[0];
    third_ = 6 - primary_ - replica_;
    // The replica has a copy of each segment.
    *nodes_[replica_ - 1].stored = *nodes_[primary_ - 1].stored;
  }

  // A second call is a restart: only the saved registry stays.
  void StartCoordinator() {
    coordinator_.reset();
    shard_manager_ = std::make_shared<ShardManager>(1, ShardingStrategy::HASH);
    node_registry_ =
        std::make_shared<NodeRegistry>(std::chrono::seconds(30), [this] { return now_; });
    coordinator_ =
        std::make_unique<Coordinator>(shard_manager_, node_registry_,
                                      CoordinatorOptions{.client_factory = factory_,
                                                         .registry_dir = dir_.str(),
                                                         .leftover_time = leftover_time_});
    REQUIRE(coordinator_->LoadRegistry().ok());
  }

  static std::string Address(uint32_t id) { return "node" + std::to_string(id) + ":50051"; }

  // One health check, a minute after the one before.
  void Pass() {
    now_ += std::chrono::minutes(1);
    SendHeartbeats();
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

  test::ScopedTempDir dir_{"gvdb_lost_node_test"};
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

TEST_CASE_FIXTURE(LostNodeTest, "A leftover segment stays while the shard misses a replica") {
  down_ = {primary_, third_};
  Pass();
  REQUIRE_EQ(Primary(), replica_);
  REQUIRE(Replicas().empty());
  down_ = {third_};
  SendHeartbeats();
  coordinator_->DeleteLeftoverSegments();
  CHECK_EQ(Stored(primary_).size(), 1);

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

// Three data nodes and a collection of one shard S. S has its primary on
// node 2 and a replica on node 1. Node 1 also holds shards A and B, so it
// carries 800 of the load of 1200 and node 3 carries none. The rebalance
// plan then has one move: the replica of S from node 1 to node 3. Node 1 has
// two segments of S, because the first one was full.
class RebalanceMoveTest {
 public:
  RebalanceMoveTest() {
    shard_manager_ = std::make_shared<ShardManager>(16, ShardingStrategy::HASH);
    node_registry_ = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
    factory_ = std::make_shared<MockClientFactory>();
    coordinator_ = std::make_unique<Coordinator>(
        shard_manager_, node_registry_,
        CoordinatorOptions{.client_factory = factory_,
                           .leftover_time = std::chrono::milliseconds(0)});
    // RegisterNode adds each node to the shard manager and the node registry.
    for (uint32_t id = 1; id <= 3; ++id) {
      meta::NodeInfo info;
      info.node_id = core::MakeNodeId(id);
      info.type = meta::NodeType::DATA_NODE;
      info.status = meta::NodeStatus::HEALTHY;
      info.address = "node" + std::to_string(id) + ":50051";
      mocks_[id - 1].list_stored = true;
      factory_->client_map[info.address] = &mocks_[id - 1];
      REQUIRE(coordinator_->RegisterNode(info).ok());
    }
    REQUIRE(
        coordinator_->CreateCollection("moved", 4, core::MetricType::L2, core::IndexType::FLAT, 1)
            .ok());
    auto metadata = coordinator_->GetCollectionMetadata("moved");
    REQUIRE(metadata.ok());
    REQUIRE_EQ(metadata->shard_ids.size(), 1);
    shard_ = metadata->shard_ids[0];
    const uint32_t collection = core::ToUInt32(metadata->collection_id);
    for (auto& mock : mocks_) mock.stored->clear();
    *mocks_[0].stored = {
        {core::ToUInt64(core::ShardSegmentId(metadata->collection_id, 0)), collection},
        {900, collection}};
    *mocks_[1].stored = *mocks_[0].stored;

    REQUIRE(shard_manager_->SetPrimaryNode(shard_, node2_).ok());
    auto replicas = shard_manager_->GetReplicaNodes(shard_);
    REQUIRE(replicas.ok());
    for (const auto& replica : *replicas) {
      REQUIRE(shard_manager_->RemoveReplica(shard_, replica).ok());
    }
    REQUIRE(shard_manager_->AddReplica(shard_, node1_).ok());
    REQUIRE(shard_manager_->UpdateShardMetrics(shard_, 400, 1, 0).ok());

    int other_shards = 0;
    for (uint16_t i = 0; i < 16 && other_shards < 2; ++i) {
      const auto other = core::MakeShardId(i);
      if (other == shard_) continue;
      REQUIRE(shard_manager_->SetPrimaryNode(other, node1_).ok());
      REQUIRE(shard_manager_->UpdateShardMetrics(other, 300, 1, 0).ok());
      ++other_shards;
    }
  }

  // The replica nodes of S.
  std::vector<core::NodeId> Replicas() const {
    auto replicas = shard_manager_->GetReplicaNodes(shard_);
    REQUIRE(replicas.ok());
    return *replicas;
  }

  bool HasReplica(core::NodeId node) const { return std::ranges::contains(Replicas(), node); }

  const core::NodeId node1_ = core::MakeNodeId(1);
  const core::NodeId node2_ = core::MakeNodeId(2);
  const core::NodeId node3_ = core::MakeNodeId(3);
  std::shared_ptr<ShardManager> shard_manager_;
  std::shared_ptr<NodeRegistry> node_registry_;
  std::shared_ptr<MockClientFactory> factory_;
  MockClient mocks_[3];
  std::unique_ptr<Coordinator> coordinator_;
  core::ShardId shard_{};
};

TEST_CASE_FIXTURE(RebalanceMoveTest,
                  "A rebalance move gives the replica of a shard to another node") {
  auto moves = coordinator_->ExecuteRebalancePlan(core::CollectionId(0));
  REQUIRE(moves.ok());
  CHECK_EQ(*moves, 1);
  CHECK(HasReplica(node3_));
  CHECK_FALSE(HasReplica(node1_));
  CHECK_EQ(mocks_[2].copies->size(), 2);
  CHECK_EQ(shard_manager_->GetShardState(shard_).value(), ShardState::ACTIVE);

  // A search that got its route before the move still reads node 1.
  CHECK_EQ(mocks_[0].stored->size(), 2);
  coordinator_->DeleteLeftoverSegments();
  CHECK(mocks_[0].stored->empty());
  CHECK_EQ(mocks_[1].stored->size(), 2);
}

TEST_CASE_FIXTURE(RebalanceMoveTest, "A move keeps the segments that it copied until its end") {
  // The shard map names node 3 only after the last copy.
  *mocks_[2].on_replicate = [this] {
    *mocks_[2].stored = *mocks_[1].stored;
    std::thread([this] { coordinator_->DeleteLeftoverSegments(); }).join();
  };
  REQUIRE_EQ(coordinator_->ExecuteRebalancePlan(core::CollectionId(0)).value(), 1);
  REQUIRE(HasReplica(node3_));
  coordinator_->DeleteLeftoverSegments();
  CHECK_EQ(mocks_[2].stored->size(), 2);
}

// The shard map changes while node 3 copies the segment, and then refuses
// the step of the move. The move stops, and node 1 keeps its segment.
TEST_CASE_FIXTURE(RebalanceMoveTest, "A rebalance move stops when the shard map refuses a step") {
  SUBCASE("Node 3 is already a replica") {
    *mocks_[2].on_replicate = [this] {
      if (!HasReplica(node3_)) REQUIRE(shard_manager_->AddReplica(shard_, node3_).ok());
    };
  }
  SUBCASE("Node 1 is no longer a replica") {
    *mocks_[2].on_replicate = [this] {
      if (HasReplica(node1_)) REQUIRE(shard_manager_->RemoveReplica(shard_, node1_).ok());
    };
  }

  auto moves = coordinator_->ExecuteRebalancePlan(core::CollectionId(0));
  REQUIRE(moves.ok());
  CHECK_EQ(*moves, 0);
  CHECK_EQ(mocks_[0].delete_segment_calls->load(), 0);
  CHECK_EQ(shard_manager_->GetShardState(shard_).value(), ShardState::ACTIVE);
}

TEST_CASE_FIXTURE(ShardManagerTest, "CalculateRebalancePlan_Balanced_NoMoves") {
  core::NodeId n1 = core::MakeNodeId(1);
  core::NodeId n2 = core::MakeNodeId(2);
  core::NodeId n3 = core::MakeNodeId(3);
  REQUIRE(shard_manager_->RegisterNode(n1).ok());
  REQUIRE(shard_manager_->RegisterNode(n2).ok());
  REQUIRE(shard_manager_->RegisterNode(n3).ok());

  // Assign 6 shards evenly: 2 per node, equal size
  for (int i = 0; i < 6; ++i) {
    auto sid = core::MakeShardId(i);
    core::NodeId primary = (i < 2) ? n1 : (i < 4) ? n2 : n3;
    REQUIRE(shard_manager_->SetPrimaryNode(sid, primary).ok());
    REQUIRE(shard_manager_->UpdateShardMetrics(sid, 1000, 100, 50).ok());
  }

  auto moves = shard_manager_->CalculateRebalancePlan();
  CHECK(moves.empty());
}

TEST_CASE_FIXTURE(ShardManagerTest, "CalculateRebalancePlan_Imbalanced_GeneratesMoves") {
  core::NodeId n1 = core::MakeNodeId(1);
  core::NodeId n2 = core::MakeNodeId(2);
  core::NodeId n3 = core::MakeNodeId(3);
  REQUIRE(shard_manager_->RegisterNode(n1).ok());
  REQUIRE(shard_manager_->RegisterNode(n2).ok());
  REQUIRE(shard_manager_->RegisterNode(n3).ok());

  // Overload node 1: 4 shards with large data, nodes 2 and 3 have 1 small shard each
  for (int i = 0; i < 4; ++i) {
    auto sid = core::MakeShardId(i);
    REQUIRE(shard_manager_->SetPrimaryNode(sid, n1).ok());
    REQUIRE(shard_manager_->UpdateShardMetrics(sid, 10000, 1000, 500).ok());
  }
  auto sid4 = core::MakeShardId(4);
  REQUIRE(shard_manager_->SetPrimaryNode(sid4, n2).ok());
  REQUIRE(shard_manager_->UpdateShardMetrics(sid4, 1000, 100, 50).ok());

  auto sid5 = core::MakeShardId(5);
  REQUIRE(shard_manager_->SetPrimaryNode(sid5, n3).ok());
  REQUIRE(shard_manager_->UpdateShardMetrics(sid5, 1000, 100, 50).ok());

  auto moves = shard_manager_->CalculateRebalancePlan();
  CHECK(moves.size() > 0);

  // All moves should be from node 1 (the overloaded node)
  for (const auto& move : moves) {
    CHECK_EQ(move.source_node, n1);
    bool valid_target = (move.target_node == n2 || move.target_node == n3);
    CHECK(valid_target);
  }
}

TEST_CASE_FIXTURE(ShardManagerTest, "CalculateRebalancePlan_SingleNode_NoMoves") {
  core::NodeId n1 = core::MakeNodeId(1);
  REQUIRE(shard_manager_->RegisterNode(n1).ok());

  auto sid = core::MakeShardId(0);
  REQUIRE(shard_manager_->SetPrimaryNode(sid, n1).ok());
  REQUIRE(shard_manager_->UpdateShardMetrics(sid, 10000, 1000, 500).ok());

  auto moves = shard_manager_->CalculateRebalancePlan();
  CHECK(moves.empty());
}

TEST_CASE_FIXTURE(ShardManagerTest, "CalculateRebalancePlan_SkipsMigratingShards") {
  core::NodeId n1 = core::MakeNodeId(1);
  core::NodeId n2 = core::MakeNodeId(2);
  REQUIRE(shard_manager_->RegisterNode(n1).ok());
  REQUIRE(shard_manager_->RegisterNode(n2).ok());

  // All shards on node 1, heavily imbalanced
  for (int i = 0; i < 4; ++i) {
    auto sid = core::MakeShardId(i);
    REQUIRE(shard_manager_->SetPrimaryNode(sid, n1).ok());
    REQUIRE(shard_manager_->UpdateShardMetrics(sid, 10000, 1000, 500).ok());
  }

  // Give node 2 a small shard so total_load > 0 independent of MIGRATING
  // state (isolates the MIGRATING skip from the early-return-on-zero-load path)
  auto sid_n2 = core::MakeShardId(10);
  REQUIRE(shard_manager_->SetPrimaryNode(sid_n2, n2).ok());
  REQUIRE(shard_manager_->UpdateShardMetrics(sid_n2, 1000, 100, 50).ok());

  // Set node 1's shards to MIGRATING
  for (int i = 0; i < 4; ++i) {
    REQUIRE(shard_manager_->SetShardState(core::MakeShardId(i), ShardState::MIGRATING).ok());
  }

  auto moves = shard_manager_->CalculateRebalancePlan();
  CHECK(moves.empty());
}

TEST_CASE_FIXTURE(ShardManagerTest, "SetShardState_Transitions") {
  auto sid = core::MakeShardId(0);

  auto initial = shard_manager_->GetShardState(sid);
  REQUIRE(initial.ok());
  CHECK_EQ(*initial, ShardState::ACTIVE);

  REQUIRE(shard_manager_->SetShardState(sid, ShardState::MIGRATING).ok());
  auto migrating = shard_manager_->GetShardState(sid);
  REQUIRE(migrating.ok());
  CHECK_EQ(*migrating, ShardState::MIGRATING);

  REQUIRE(shard_manager_->SetShardState(sid, ShardState::ACTIVE).ok());
  auto active = shard_manager_->GetShardState(sid);
  REQUIRE(active.ok());
  CHECK_EQ(*active, ShardState::ACTIVE);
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

TEST_CASE_FIXTURE(ShardManagerTest, "SetShardState_NotFound") {
  auto bad_sid = core::MakeShardId(9999);
  auto status = shard_manager_->SetShardState(bad_sid, ShardState::MIGRATING);
  CHECK_FALSE(status.ok());
  CHECK(absl::IsNotFound(status));
}

TEST_CASE_FIXTURE(ShardManagerTest, "GetShardState_NotFound") {
  auto bad_sid = core::MakeShardId(9999);
  auto result = shard_manager_->GetShardState(bad_sid);
  CHECK_FALSE(result.ok());
  CHECK(absl::IsNotFound(result.status()));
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

  std::atomic<bool> leader{false};
  Coordinator coordinator(
      std::make_shared<ShardManager>(4, ShardingStrategy::HASH), registry,
      CoordinatorOptions{.is_leader = [&leader] { return leader.load(); },
                         .health_check_interval = std::chrono::milliseconds(10)});
  REQUIRE(coordinator.Start("localhost:0").ok());

  // A follower runs no pass, however long it waits.
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  CHECK_EQ(missed(), 0);

  // The leader runs a pass every interval.
  leader = true;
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
  auto shards = std::make_shared<ShardManager>(4, ShardingStrategy::HASH);
  auto heartbeat = [&](uint32_t id) {
    proto::internal::NodeInfo node;
    node.set_node_id(id);
    node.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
    node.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
    node.set_grpc_address("localhost:" + std::to_string(50050 + id));
    registry->UpdateNode(node);
  };
  for (uint32_t id : {1U, 2U, 3U}) {
    REQUIRE(shards->RegisterNode(core::MakeNodeId(id)).ok());
    heartbeat(id);
  }
  const core::ShardId first = core::MakeShardId(0);
  const core::ShardId second = core::MakeShardId(1);
  REQUIRE(shards->SetPrimaryNode(first, core::MakeNodeId(1)).ok());
  REQUIRE(shards->AddReplica(first, core::MakeNodeId(2)).ok());

  std::atomic<bool> leader{false};
  Coordinator coordinator(
      shards, registry,
      CoordinatorOptions{.is_leader = [&leader] { return leader.load(); },
                         .health_check_interval = std::chrono::milliseconds(10)});
  REQUIRE(coordinator.Start("localhost:0").ok());
  auto primary = [&](core::ShardId shard) {
    auto node = shards->GetPrimaryNode(shard);
    return node.ok() ? core::ToUInt32(*node) : 0U;
  };
  // While the coordinator follows, node 1 falls silent and nodes 2 and 3 send
  // a heartbeat. The leader then finds only node 1 stale.
  auto fail_node_1 = [&] {
    leader = false;
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    offset_ms += 2000;
    heartbeat(2);
    heartbeat(3);
    leader = true;
  };

  fail_node_1();
  REQUIRE(test::WaitFor([&] { return primary(first) == 2; }));

  // Node 1 comes back and becomes the primary of a second shard.
  leader = false;
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  heartbeat(1);
  REQUIRE(shards->RegisterNode(core::MakeNodeId(1)).ok());
  REQUIRE(shards->SetPrimaryNode(second, core::MakeNodeId(1)).ok());
  REQUIRE(shards->AddReplica(second, core::MakeNodeId(3)).ok());

  fail_node_1();
  CHECK(test::WaitFor([&] { return primary(second) == 3; }));
  REQUIRE(coordinator.Shutdown().ok());
}

}  // namespace
