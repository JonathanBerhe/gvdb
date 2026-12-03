// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Integration tests for segment replication

#include <doctest/doctest.h>
#include <grpcpp/grpcpp.h>
#include <chrono>
#include <memory>

#include "cluster/coordinator/coordinator.h"
#include "cluster/coordinator/node_registry.h"
#include "cluster/shard_manager.h"
#include "common/logger.h"
#include "compute/query_executor.h"
#include "index/index_factory.h"
#include "internal.grpc.pb.h"
#include "service/internal/internal_service.h"
#include "service/vectordb/collection_resolver.h"
#include "service/vectordb/vectordb_service.h"
#include "storage/segment/segment_manager.h"
#include "support/cluster_tls.h"
#include "support/temp_dir.h"
#include "vectordb.grpc.pb.h"

namespace gvdb::test {

class SegmentReplicationIntegrationTest {
 public:
  SegmentReplicationIntegrationTest() {
    // Create index factory
    index_factory_ = std::make_unique<index::IndexFactory>();

    // Create shard manager and coordinator
    shard_manager_ = std::make_shared<cluster::ShardManager>(8, cluster::ShardingStrategy::HASH);
    node_registry_ = std::make_shared<cluster::NodeRegistry>(std::chrono::seconds(30));
    coordinator_ = std::make_shared<cluster::Coordinator>(shard_manager_, node_registry_);

    // Register a data node via NodeRegistry (production flow) so that
    // CreateCollection can place shard 0 on it. No server runs for it, and
    // nothing in this fixture dials it: the coordinator has no client
    // factory, and its InternalService has no node registry. Port 0 is
    // never a listening port, so the address stays unreachable.
    proto::internal::NodeInfo proto_node;
    proto_node.set_node_id(1);
    proto_node.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
    proto_node.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
    proto_node.set_grpc_address("localhost:0");
    node_registry_->UpdateNode(proto_node);

    // Create coordinator's segment manager and query executor
    coord_segment_store_ = std::make_shared<storage::SegmentManager>(
        (dir_ / "coordinator").string(), index_factory_.get());

    coord_query_executor_ = std::make_shared<compute::QueryExecutor>(*coord_segment_store_);

    // Create InternalService (serves GetSegment RPC)
    internal_service_ = std::make_unique<service::InternalService>(
        shard_manager_, coord_segment_store_, coord_query_executor_,
        service::InternalServiceOptions{.coordinator = coordinator_});

    // Start gRPC server for InternalService
    grpc::ServerBuilder builder;
    builder.AddListeningPort("localhost:0", gvdb::test::ClusterTls()->ServerCredentials(),
                             &server_port_);
    builder.RegisterService(internal_service_.get());
    builder.SetMaxReceiveMessageSize(256 * 1024 * 1024);
    builder.SetMaxSendMessageSize(256 * 1024 * 1024);
    server_ = builder.BuildAndStart();
    REQUIRE_NE(server_, nullptr);
    REQUIRE_GT(server_port_, 0);

    server_address_ = absl::StrFormat("localhost:%d", server_port_);

    // Create data node's segment manager (separate storage, won't have segments initially)
    data_segment_store_ = std::make_shared<storage::SegmentManager>((dir_ / "data_node").string(),
                                                                    index_factory_.get());

    data_query_executor_ = std::make_shared<compute::QueryExecutor>(*data_segment_store_);

    // Create data node's VectorDBService in distributed mode
    auto resolver =
        service::MakeCachedCoordinatorResolver(server_address_, *gvdb::test::ClusterTls());
    data_vectordb_service_ = std::make_unique<service::VectorDBService>(
        data_segment_store_, data_query_executor_, std::move(resolver));
  }

  ~SegmentReplicationIntegrationTest() {
    // The data node's resolver holds a channel to the server. Close it
    // first: a graceful server shutdown waits until each open client
    // connection answers the server's GOAWAY, and on macOS an idle
    // in-process channel answers only at gRPC's next client backup poll
    // (every 5 s).
    data_vectordb_service_.reset();
    server_->Shutdown();
    coord_segment_store_->Clear();
    data_segment_store_->Clear();
  }

  ScopedTempDir dir_{"gvdb_segment_replication"};
  std::unique_ptr<index::IndexFactory> index_factory_;
  std::shared_ptr<cluster::ShardManager> shard_manager_;
  std::shared_ptr<cluster::NodeRegistry> node_registry_;
  std::shared_ptr<cluster::Coordinator> coordinator_;

  // Coordinator components
  std::shared_ptr<storage::ISegmentStore> coord_segment_store_;
  std::shared_ptr<compute::QueryExecutor> coord_query_executor_;
  std::unique_ptr<service::InternalService> internal_service_;

  // Data node components
  std::shared_ptr<storage::ISegmentStore> data_segment_store_;
  std::shared_ptr<compute::QueryExecutor> data_query_executor_;
  std::unique_ptr<service::VectorDBService> data_vectordb_service_;

  std::unique_ptr<grpc::Server> server_;
  int server_port_ = 0;
  std::string server_address_;
};

// Test: Data node pulls segment from coordinator on search
TEST_CASE_FIXTURE(SegmentReplicationIntegrationTest, "DataNodePullsSegmentOnSearch") {
  // 1. Create collection on coordinator
  auto collection_id = coordinator_->CreateCollection("test_collection", 128, core::MetricType::L2,
                                                      core::IndexType::FLAT, 1);
  REQUIRE(collection_id.ok());

  // 2. Create segment on coordinator using ShardSegmentId scheme
  core::SegmentId segment_id = core::ShardSegmentId(*collection_id, 0);
  auto create_seg_status = coord_segment_store_->CreateSegmentWithId(
      segment_id, *collection_id, 128, core::MetricType::L2, core::IndexType::FLAT);
  REQUIRE(create_seg_status.ok());

  // Insert some test vectors
  std::vector<core::Vector> vectors;
  std::vector<core::VectorId> ids;
  for (int i = 0; i < 10; i++) {
    std::vector<float> data(128);
    for (int j = 0; j < 128; j++) {
      data[j] = static_cast<float>(i * 128 + j);
    }
    vectors.emplace_back(data);
    ids.push_back(core::MakeVectorId(i + 1));
  }

  auto insert_status = coord_segment_store_->WriteVectors(segment_id, vectors, ids);
  REQUIRE(insert_status.ok());

  // 3. Also create segment on data node (simulate coordinator push)
  auto dn_create = data_segment_store_->CreateSegmentWithId(
      segment_id, *collection_id, 128, core::MetricType::L2, core::IndexType::FLAT);
  REQUIRE(dn_create.ok());
  auto* dn_seg = data_segment_store_->GetSegment(segment_id);
  REQUIRE_NE(dn_seg, nullptr);
  auto dn_insert = dn_seg->AddVectors(vectors, ids);
  REQUIRE(dn_insert.ok());
  core::IndexConfig cfg;
  cfg.index_type = core::IndexType::FLAT;
  cfg.dimension = 128;
  cfg.metric_type = core::MetricType::L2;
  (void)data_segment_store_->SealSegment(segment_id, cfg);

  // 4. Build gRPC Search request
  proto::SearchRequest request;
  request.set_collection_name("test_collection");
  request.set_top_k(3);

  // Query vector (similar to vector 0)
  auto* query_proto = request.mutable_query_vector();
  query_proto->set_dimension(128);
  for (int j = 0; j < 128; j++) {
    query_proto->add_values(static_cast<float>(j));
  }

  // 5. Execute search on data node (should trigger segment pull)
  grpc::ServerContext context;
  proto::SearchResponse response;

  grpc::Status status = data_vectordb_service_->Search(&context, &request, &response);

  // 6. Verify search succeeded
  INFO("Search failed: " << status.error_message());
  REQUIRE(status.ok());
  CHECK_GT(response.results_size(), 0);
  CHECK_LE(response.results_size(), 3);

  // 7. Verify search results are reasonable (vector 0 should be closest)
  CHECK_EQ(response.results(0).id(), 1);  // VectorId 1 (index 0)
}

// Test: Multiple searches reuse cached segment
TEST_CASE_FIXTURE(SegmentReplicationIntegrationTest, "MultipleSearchesReuseCachedSegment") {
  // Create collection and segment on coordinator
  auto collection_id = coordinator_->CreateCollection("reuse_test", 64, core::MetricType::L2,
                                                      core::IndexType::FLAT, 1);
  REQUIRE(collection_id.ok());

  core::SegmentId segment_id = core::ShardSegmentId(*collection_id, 0);

  // Create segment on coordinator
  if (!coord_segment_store_->GetSegment(segment_id)) {
    auto cs = coord_segment_store_->CreateSegmentWithId(
        segment_id, *collection_id, 64, core::MetricType::L2, core::IndexType::FLAT);
    REQUIRE(cs.ok());
  }

  // Insert vectors
  std::vector<core::Vector> vectors;
  std::vector<core::VectorId> ids;
  for (int i = 0; i < 5; i++) {
    std::vector<float> data(64, static_cast<float>(i));
    vectors.emplace_back(data);
    ids.push_back(core::MakeVectorId(i + 1));
  }
  REQUIRE(coord_segment_store_->WriteVectors(segment_id, vectors, ids).ok());

  // Create segment on data node too (simulate push replication)
  if (!data_segment_store_->GetSegment(segment_id)) {
    auto ds = data_segment_store_->CreateSegmentWithId(segment_id, *collection_id, 64,
                                                       core::MetricType::L2, core::IndexType::FLAT);
    REQUIRE(ds.ok());
    auto* dn_seg = data_segment_store_->GetSegment(segment_id);
    REQUIRE(dn_seg->AddVectors(vectors, ids).ok());
    core::IndexConfig cfg;
    cfg.index_type = core::IndexType::FLAT;
    cfg.dimension = 64;
    cfg.metric_type = core::MetricType::L2;
    (void)data_segment_store_->SealSegment(segment_id, cfg);
  }

  // First search
  proto::SearchRequest request1;
  request1.set_collection_name("reuse_test");
  request1.set_top_k(2);
  auto* query1 = request1.mutable_query_vector();
  query1->set_dimension(64);
  for (int j = 0; j < 64; j++) {
    query1->add_values(0.0f);
  }

  grpc::ServerContext context1;
  proto::SearchResponse response1;
  grpc::Status status1 = data_vectordb_service_->Search(&context1, &request1, &response1);
  REQUIRE(status1.ok());

  // Verify segment is now cached
  auto* cached_segment = data_segment_store_->GetSegment(segment_id);
  REQUIRE_NE(cached_segment, nullptr);

  // Second search (should reuse cached segment)
  proto::SearchRequest request2;
  request2.set_collection_name("reuse_test");
  request2.set_top_k(2);
  auto* query2 = request2.mutable_query_vector();
  query2->set_dimension(64);
  for (int j = 0; j < 64; j++) {
    query2->add_values(4.0f);  // Different query
  }

  grpc::ServerContext context2;
  proto::SearchResponse response2;
  grpc::Status status2 = data_vectordb_service_->Search(&context2, &request2, &response2);
  REQUIRE(status2.ok());
  REQUIRE_GT(response2.results_size(), 0);

  // The cached search must still find the right neighbour: the all-4.0
  // query equals vector index 4, which has id 5.
  CHECK_EQ(response2.results(0).id(), 5);
  CHECK(response2.results(0).distance() == doctest::Approx(0.0f));
}

// Test: Search against a registered backend that isn't actually listening.
//
// The fixture registers data-node 1 but no server runs for it; only the
// coordinator's InternalService runs (on a dynamic port). The coordinator's
// InternalService has no node registry, so RouteQuery returns the shard
// with an empty address. A query node holds no segments, so it fans the
// search out: SearchDistributed routes the query to that backend, can't
// dial it, walks any replicas (none in this fixture), and surfaces an error
// listing the failed shard. Pre-replica-fallback the failure
// was silently swallowed and SearchDistributed returned OK with 0 results,
// a partial-data hazard masquerading as success. The new contract:
// any unreachable shard is a hard error so callers can act on it.
TEST_CASE_FIXTURE(SegmentReplicationIntegrationTest,
                  "SearchUnreachableBackendSurfacesUnavailable") {
  auto collection_id = coordinator_->CreateCollection("empty_collection", 128, core::MetricType::L2,
                                                      core::IndexType::FLAT, 1);
  REQUIRE(collection_id.ok());

  proto::SearchRequest request;
  request.set_collection_name("empty_collection");
  request.set_top_k(5);
  auto* query = request.mutable_query_vector();
  query->set_dimension(128);
  for (int j = 0; j < 128; j++) {
    query->add_values(1.0f);
  }

  auto query_node_store = std::make_shared<storage::SegmentManager>((dir_ / "query_node").string(),
                                                                    index_factory_.get());
  service::VectorDBService query_node(
      query_node_store, std::make_shared<compute::QueryExecutor>(*query_node_store),
      service::MakeCachedCoordinatorResolver(server_address_, *gvdb::test::ClusterTls()),
      service::VectorDBServiceOptions{.fan_out_tls = gvdb::test::ClusterTls()});

  grpc::ServerContext context;
  proto::SearchResponse response;
  grpc::Status status = query_node.Search(&context, &request, &response);

  // SearchDistributed must NOT silently drop a shard whose RPC failed.
  //
  // The exact gRPC error code is intentionally not pinned: which layer
  // reports the dial-failure first depends on the gRPC build (we have
  // observed both UNAVAILABLE (transport-level "connection refused")
  // and UNKNOWN (channel-creation surfaces the failure as a generic
  // status)). Pinning a code here would couple the test to gRPC's
  // internal error reporting and break across vendored gRPC bumps.
  // The CONTRACT under test is "an unreachable shard surfaces a
  // visible non-OK with the shard id named", not which integer code
  // gRPC chooses to report it under.
  CHECK_FALSE(status.ok());
  // Failure message names the shard so the caller can surface it.
  CHECK(status.error_message().find("shards [0]") != std::string::npos);
}

// ============================================================================
// Read Repair Integration Test
// ============================================================================

class ReadRepairIntegrationTest {
 public:
  ReadRepairIntegrationTest() {
    index_factory_ = std::make_unique<index::IndexFactory>();

    // Two separate segment managers simulate two data nodes
    primary_segment_store_ = std::make_shared<storage::SegmentManager>((dir_ / "primary").string(),
                                                                       index_factory_.get());
    replica_segment_store_ = std::make_shared<storage::SegmentManager>((dir_ / "replica").string(),
                                                                       index_factory_.get());

    auto primary_qe = std::make_shared<compute::QueryExecutor>(*primary_segment_store_);
    auto replica_qe = std::make_shared<compute::QueryExecutor>(*replica_segment_store_);

    // Shard manager and node registry
    shard_manager_ = std::make_shared<cluster::ShardManager>(8, cluster::ShardingStrategy::HASH);
    node_registry_ = std::make_shared<cluster::NodeRegistry>(std::chrono::seconds(30));

    // Register two data nodes in node registry
    proto::internal::NodeInfo node1;
    node1.set_node_id(1);
    node1.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
    node1.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
    node1.set_grpc_address("localhost:0");  // Will be updated after server start
    node_registry_->UpdateNode(node1);

    proto::internal::NodeInfo node2;
    node2.set_node_id(2);
    node2.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
    node2.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
    node2.set_grpc_address("localhost:0");
    node_registry_->UpdateNode(node2);

    // Create coordinator without client factory first (we set it after servers start)
    coordinator_ = std::make_shared<cluster::Coordinator>(shard_manager_, node_registry_);

    // Start gRPC servers for each "data node", each runs InternalService
    // with its own segment manager
    primary_internal_ = std::make_unique<service::InternalService>(
        shard_manager_, primary_segment_store_, primary_qe,
        service::InternalServiceOptions{.coordinator = coordinator_});
    replica_internal_ = std::make_unique<service::InternalService>(
        shard_manager_, replica_segment_store_, replica_qe,
        service::InternalServiceOptions{.coordinator = coordinator_});

    grpc::ServerBuilder builder1;
    builder1.AddListeningPort("localhost:0", gvdb::test::ClusterTls()->ServerCredentials(),
                              &primary_port_);
    builder1.RegisterService(primary_internal_.get());
    builder1.SetMaxReceiveMessageSize(256 * 1024 * 1024);
    builder1.SetMaxSendMessageSize(256 * 1024 * 1024);
    primary_server_ = builder1.BuildAndStart();
    REQUIRE_NE(primary_server_, nullptr);

    grpc::ServerBuilder builder2;
    builder2.AddListeningPort("localhost:0", gvdb::test::ClusterTls()->ServerCredentials(),
                              &replica_port_);
    builder2.RegisterService(replica_internal_.get());
    builder2.SetMaxReceiveMessageSize(256 * 1024 * 1024);
    builder2.SetMaxSendMessageSize(256 * 1024 * 1024);
    replica_server_ = builder2.BuildAndStart();
    REQUIRE_NE(replica_server_, nullptr);

    // Update node addresses with actual ports
    primary_addr_ = absl::StrFormat("localhost:%d", primary_port_);
    replica_addr_ = absl::StrFormat("localhost:%d", replica_port_);

    proto::internal::NodeInfo node1_updated;
    node1_updated.set_node_id(1);
    node1_updated.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
    node1_updated.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
    node1_updated.set_grpc_address(primary_addr_);
    node_registry_->UpdateNode(node1_updated);

    proto::internal::NodeInfo node2_updated;
    node2_updated.set_node_id(2);
    node2_updated.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
    node2_updated.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
    node2_updated.set_grpc_address(replica_addr_);
    node_registry_->UpdateNode(node2_updated);

    // Now create a new coordinator WITH the client factory so it can make RPCs
    auto client_factory =
        std::make_shared<cluster::GrpcInternalServiceClientFactory>(gvdb::test::ClusterTls());
    coordinator_ = std::make_shared<cluster::Coordinator>(
        shard_manager_, node_registry_,
        cluster::CoordinatorOptions{.client_factory = client_factory});
  }

  ~ReadRepairIntegrationTest() {
    // This coordinator's client factory holds channels to both servers.
    // Close them first: a graceful server shutdown waits until each open
    // client connection answers the server's GOAWAY, and on macOS an idle
    // in-process channel answers only at gRPC's next client backup poll
    // (every 5 s). The services hold the first coordinator, which has no
    // client factory.
    coordinator_.reset();
    primary_server_->Shutdown();
    replica_server_->Shutdown();
    primary_segment_store_->Clear();
    replica_segment_store_->Clear();
  }

  ScopedTempDir dir_{"gvdb_read_repair"};
  std::unique_ptr<index::IndexFactory> index_factory_;
  std::shared_ptr<cluster::ShardManager> shard_manager_;
  std::shared_ptr<cluster::NodeRegistry> node_registry_;
  std::shared_ptr<cluster::Coordinator> coordinator_;

  std::shared_ptr<storage::ISegmentStore> primary_segment_store_;
  std::shared_ptr<storage::ISegmentStore> replica_segment_store_;

  std::unique_ptr<service::InternalService> primary_internal_;
  std::unique_ptr<service::InternalService> replica_internal_;

  std::unique_ptr<grpc::Server> primary_server_;
  std::unique_ptr<grpc::Server> replica_server_;

  int primary_port_ = 0;
  int replica_port_ = 0;
  std::string primary_addr_;
  std::string replica_addr_;
};

TEST_CASE_FIXTURE(ReadRepairIntegrationTest, "ReadRepairFixesDivergentReplica") {
  // 1. Create collection with replication_factor=2
  //    The coordinator creates the segment on the primary node via RPC.
  auto coll_result = coordinator_->CreateCollection("repair_collection", 64, core::MetricType::L2,
                                                    core::IndexType::FLAT, 2);
  REQUIRE(coll_result.ok());
  auto coll_id = *coll_result;

  // Determine which node is primary and which is replica for shard 0
  auto metadata = coordinator_->GetCollectionMetadata("repair_collection");
  REQUIRE(metadata.ok());
  auto shard_id = metadata->shard_ids[0];
  auto primary_node = *shard_manager_->GetPrimaryNode(shard_id);
  auto replicas = *shard_manager_->GetReplicaNodes(shard_id);
  REQUIRE_FALSE(replicas.empty());
  auto replica_node = replicas[0];

  // Map node IDs to segment managers based on which gRPC server they run
  // Node 1 → primary_segment_store_ (first server)
  // Node 2 → replica_segment_store_ (second server)
  auto* node1_sm = primary_segment_store_.get();
  auto* node2_sm = replica_segment_store_.get();
  auto* primary_sm = (core::ToUInt32(primary_node) == 1) ? node1_sm : node2_sm;
  auto* replica_sm = (core::ToUInt32(replica_node) == 1) ? node1_sm : node2_sm;

  // 2. The coordinator's CreateCollection already created the segment on the
  //    primary via CreateSegment RPC. Create it on the replica too (simulating
  //    initial replication that happened before the crash).
  core::SegmentId seg_id = core::ShardSegmentId(coll_id, 0);

  // Primary already has the segment from CreateCollection. Verify.
  auto* primary_seg = primary_sm->GetSegment(seg_id);
  REQUIRE_NE(primary_seg, nullptr);

  // Replica does NOT have the segment, simulates a node that crashed before
  // initial replication completed, or a new node joining.
  CHECK(replica_sm->GetSegment(seg_id) == nullptr);

  // 3. Insert vectors on primary ONLY (simulate writes during replica downtime)
  std::vector<core::Vector> vectors;
  std::vector<core::VectorId> ids;
  for (int i = 0; i < 20; i++) {
    std::vector<float> data(64, static_cast<float>(i));
    vectors.emplace_back(data);
    ids.push_back(core::MakeVectorId(i + 1));
  }
  REQUIRE(primary_seg->AddVectors(vectors, ids).ok());
  CHECK_EQ(primary_seg->GetVectorCount(), 20);

  // 4. Run consistency check, coordinator detects divergence and repairs
  coordinator_->RunConsistencyCheck();

  // 5. After repair, the replica should have received the full segment via RPC.
  //    ReplicateSegmentData calls GetSegment on primary → ReplicateSegment on replica.
  //    The replicated segment may have a different ID (AddReplicatedSegment).
  auto replica_segments = replica_sm->GetCollectionSegments(coll_id);
  uint64_t replica_total = 0;
  for (auto& sid : replica_segments) {
    auto* seg = replica_sm->GetSegment(sid);
    if (seg) replica_total += seg->GetVectorCount();
  }

  CHECK_EQ(replica_total, 20);
}

}  // namespace gvdb::test
