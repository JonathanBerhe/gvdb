// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Integration tests for segment replication

#include <doctest/doctest.h>
#include <grpcpp/grpcpp.h>
#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "cluster/coordinator/coordinator.h"
#include "cluster/coordinator/node_registry.h"
#include "cluster/datanode/primary_term_tracker.h"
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
#include "support/vectors.h"
#include "vectordb.grpc.pb.h"

namespace gvdb::test {

class SegmentReplicationIntegrationTest {
 public:
  SegmentReplicationIntegrationTest() {
    // Create index factory
    index_factory_ = std::make_unique<index::IndexFactory>();

    // Create shard manager and coordinator
    shard_manager_ = std::make_shared<cluster::ShardManager>(8);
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

    // Create InternalService (serves GetCollectionMetadata and RouteQuery)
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
  }

  ~SegmentReplicationIntegrationTest() {
    server_->Shutdown();
    coord_segment_store_->Clear();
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

  std::unique_ptr<grpc::Server> server_;
  int server_port_ = 0;
  std::string server_address_;
};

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

constexpr core::Dimension kDimension = 8;

// The stores of the primary and of the replica of one shard.
struct ShardStores {
  storage::ISegmentStore& primary;
  storage::ISegmentStore& replica;
};

// A vector that has `value` in every dimension.
core::Vector VectorOf(float value) { return core::Vector(std::vector<float>(kDimension, value)); }

std::vector<core::Vector> VectorsOf(float value, size_t count) {
  return std::vector<core::Vector>(count, VectorOf(value));
}

// The first value of each vector of the segment, by vector ID.
std::map<uint64_t, float> ValuesOf(const storage::Segment& segment) {
  std::map<uint64_t, float> values;
  for (const auto& id : segment.GetAllVectorIds()) {
    const auto found = segment.GetVectors({id}, /*include_metadata=*/false);
    REQUIRE_EQ(found.found_vectors.size(), 1);
    values[core::ToUInt64(id)] = found.found_vectors[0][0];
  }
  return values;
}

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
    shard_manager_ = std::make_shared<cluster::ShardManager>(8);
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
        service::InternalServiceOptions{.coordinator = coordinator_,
                                        .primary_term_tracker = &primary_tracker_});
    replica_internal_ = std::make_unique<service::InternalService>(
        shard_manager_, replica_segment_store_, replica_qe,
        service::InternalServiceOptions{.coordinator = coordinator_,
                                        .primary_term_tracker = &replica_tracker_});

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

  // Node 1 has the first store and node 2 the second one.
  ShardStores StoresOf(const std::string& collection, size_t shard_index) {
    const auto metadata = coordinator_->GetCollectionMetadata(collection);
    REQUIRE(metadata.ok());
    const auto primary = shard_manager_->GetPrimaryNode(metadata->shard_ids.at(shard_index));
    REQUIRE(primary.ok());
    if (*primary == core::MakeNodeId(1)) return {*primary_segment_store_, *replica_segment_store_};
    return {*replica_segment_store_, *primary_segment_store_};
  }

  ScopedTempDir dir_{"gvdb_read_repair"};
  std::unique_ptr<index::IndexFactory> index_factory_;
  std::shared_ptr<cluster::ShardManager> shard_manager_;
  std::shared_ptr<cluster::NodeRegistry> node_registry_;
  std::shared_ptr<cluster::Coordinator> coordinator_;

  std::shared_ptr<storage::ISegmentStore> primary_segment_store_;
  std::shared_ptr<storage::ISegmentStore> replica_segment_store_;
  cluster::PrimaryTermTracker primary_tracker_;
  cluster::PrimaryTermTracker replica_tracker_;

  std::unique_ptr<service::InternalService> primary_internal_;
  std::unique_ptr<service::InternalService> replica_internal_;

  std::unique_ptr<grpc::Server> primary_server_;
  std::unique_ptr<grpc::Server> replica_server_;

  int primary_port_ = 0;
  int replica_port_ = 0;
  std::string primary_addr_;
  std::string replica_addr_;
};

// The coordinator makes the replica of each shard equal to its primary.
TEST_CASE_FIXTURE(ReadRepairIntegrationTest, "The repair makes a replica equal to its primary") {
  const auto collection_id = coordinator_->CreateCollection(
      "repair", kDimension, core::MetricType::L2, core::IndexType::FLAT, /*replication_factor=*/2);
  REQUIRE(collection_id.ok());
  coordinator_->RunHealthCheckCycle();
  auto [primary, replica] = StoresOf("repair", 0);
  const auto segment_id = core::ShardSegmentId(*collection_id, 0);
  const auto segment = primary.GetSegment(segment_id).value_or(nullptr);
  REQUIRE_NE(segment, nullptr);

  // The replica has the segment before its first vectors.
  REQUIRE(replica.GetSegment(segment_id).ok());
  REQUIRE(segment->AddVectors(VectorsOf(1, 3), SequentialIds(3)).ok());
  coordinator_->RunConsistencyCheck();
  REQUIRE(replica.GetSegment(segment_id).ok());
  REQUIRE_EQ(ValuesOf(*replica.GetSegment(segment_id).value()), ValuesOf(*segment));

  SUBCASE("after new vectors") {
    REQUIRE(segment->AddVectors(VectorsOf(2, 4), SequentialIds(4, 4)).ok());
  }
  SUBCASE("after a change that keeps the number of vectors") {
    REQUIRE(segment->UpsertVectors({VectorOf(9)}, {core::MakeVectorId(2)}, {}).ok());
  }
  SUBCASE("after the delete of every vector") {
    REQUIRE(segment->DeleteVectors(SequentialIds(3)).ok());
  }
  SUBCASE("after the shard got a second segment") {
    const auto second =
        primary.GetWritableSegment(*collection_id, 0, storage::Segment::kMaxSegmentSize);
    REQUIRE_NE(second, nullptr);
    REQUIRE_NE(second, segment);
    REQUIRE(second->AddVectors(VectorsOf(3, 5), SequentialIds(5, 100)).ok());
  }
  coordinator_->RunConsistencyCheck();

  const auto expected = primary.GetShardSegments(*collection_id, 0);
  CHECK_EQ(replica.GetShardSegments(*collection_id, 0).size(), expected.size());
  for (const auto id : expected) {
    CAPTURE(core::ToUInt64(id));
    const auto copy = replica.GetSegment(id).value_or(nullptr);
    REQUIRE_NE(copy, nullptr);
    CHECK_EQ(ValuesOf(*copy), ValuesOf(*primary.GetSegment(id).value()));
  }
}

TEST_CASE_FIXTURE(ReadRepairIntegrationTest, "A replica gets an index after its primary") {
  const auto collection_id = coordinator_->CreateCollection(
      "sealed", kDimension, core::MetricType::L2, core::IndexType::FLAT, /*replication_factor=*/2);
  REQUIRE(collection_id.ok());
  coordinator_->RunHealthCheckCycle();
  auto [primary, replica] = StoresOf("sealed", 0);
  const auto id = core::ShardSegmentId(*collection_id, 0);
  REQUIRE(primary.WriteVectors(id, VectorsOf(1, 3), SequentialIds(3)).ok());
  coordinator_->RunConsistencyCheck();
  REQUIRE_EQ(ValuesOf(*replica.GetSegment(id).value()), ValuesOf(*primary.GetSegment(id).value()));

  // No write comes after the index build.
  core::IndexConfig config;
  config.index_type = core::IndexType::FLAT;
  config.dimension = kDimension;
  REQUIRE(primary.SealSegment(id, config).ok());
  coordinator_->RunConsistencyCheck();
  const auto copy = replica.GetSegment(id).value();
  CHECK(copy->HasIndex());
  CHECK_EQ(ValuesOf(*copy), ValuesOf(*primary.GetSegment(id).value()));

  // From now on, the replica gets only the changes, and it keeps its index.
  for (const float x : {10.0F, 20.0F}) {
    REQUIRE(
        primary
            .ChangeSegment(
                id,
                [&](storage::Segment& segment) {
                  return segment.UpsertVectors({VectorOf(x)}, {core::MakeVectorId(2)}, {}).status();
                })
            .ok());
    coordinator_->RunConsistencyCheck();
    CHECK_EQ(replica.GetSegment(id).value(), copy);
    CHECK_EQ(ValuesOf(*copy), ValuesOf(*primary.GetSegment(id).value()));
    CHECK_EQ(copy->GetVersion(), primary.GetSegment(id).value()->GetVersion());
  }

  // A copy with a change that the primary never had is replaced.
  REQUIRE(copy->DeleteVectors({core::MakeVectorId(1)}).ok());
  coordinator_->RunConsistencyCheck();
  CHECK_NE(replica.GetSegment(id).value(), copy);
  CHECK_EQ(ValuesOf(*replica.GetSegment(id).value()), ValuesOf(*primary.GetSegment(id).value()));
}

// Each node is the primary of one shard and has the replica of the other one,
// and both nodes make new segments because the old ones are full.
TEST_CASE_FIXTURE(ReadRepairIntegrationTest, "A copy never replaces a segment of another shard") {
  constexpr uint32_t kShards = 2;
  constexpr size_t kNewSegments = 3;
  const auto collection_id =
      coordinator_->CreateCollection("both", kDimension, core::MetricType::L2,
                                     core::IndexType::FLAT, /*replication_factor=*/2, kShards);
  REQUIRE(collection_id.ok());
  coordinator_->RunHealthCheckCycle();
  std::map<core::SegmentId, std::map<uint64_t, float>> written;
  for (uint32_t shard = 0; shard < kShards; ++shard) {
    auto [primary, replica] = StoresOf("both", shard);
    for (size_t i = 0; i < kNewSegments; ++i) {
      const auto segment =
          primary.GetWritableSegment(*collection_id, shard, storage::Segment::kMaxSegmentSize);
      REQUIRE_NE(segment, nullptr);
      const uint64_t first_id = 1 + (100 * shard) + (10 * i);
      REQUIRE(
          segment
              ->AddVectors(VectorsOf(static_cast<float>(first_id), 2), SequentialIds(2, first_id))
              .ok());
      written[segment->GetId()] = ValuesOf(*segment);
    }
  }
  CHECK_EQ(written.size(), kShards * kNewSegments);

  coordinator_->RunConsistencyCheck();
  for (const auto* store : {&primary_segment_store_, &replica_segment_store_}) {
    for (const auto& [id, values] : written) {
      CAPTURE(core::ToUInt64(id));
      const auto segment = (*store)->GetSegment(id).value_or(nullptr);
      REQUIRE_NE(segment, nullptr);
      CHECK_EQ(ValuesOf(*segment), values);
    }
  }
}

// The collections of a shard have the same replicas, also a collection that
// asks for none.
TEST_CASE_FIXTURE(ReadRepairIntegrationTest, "A failover keeps every collection of the shard") {
  const auto single = coordinator_->CreateCollection(
      "single", kDimension, core::MetricType::L2, core::IndexType::FLAT, /*replication_factor=*/1);
  REQUIRE(single.ok());
  const auto shard = core::MakeShardId(0);
  const auto old_primary = shard_manager_->GetPrimaryNode(shard);
  REQUIRE(old_primary.ok());
  auto [source, target] = StoresOf("single", 0);
  const auto first = source.GetSegment(core::ShardSegmentId(*single, 0)).value_or(nullptr);
  REQUIRE_NE(first, nullptr);
  REQUIRE(first->AddVectors(VectorsOf(1, 3), SequentialIds(3)).ok());
  const auto replicated =
      coordinator_->CreateCollection("replicated", kDimension, core::MetricType::L2,
                                     core::IndexType::FLAT, /*replication_factor=*/2);
  REQUIRE(replicated.ok());
  coordinator_->RunHealthCheckCycle();
  // The repair copies the later writes of both collections.
  REQUIRE(first->AddVectors(VectorsOf(2, 4), SequentialIds(4, 4)).ok());
  const auto second = source.GetSegment(core::ShardSegmentId(*replicated, 0)).value_or(nullptr);
  REQUIRE_NE(second, nullptr);
  REQUIRE(second->AddVectors(VectorsOf(3, 5), SequentialIds(5)).ok());
  coordinator_->RunConsistencyCheck();

  coordinator_->HandleFailedNode(*old_primary);
  REQUIRE_NE(shard_manager_->GetPrimaryNode(shard).value(), *old_primary);
  for (const auto& segment : {first, second}) {
    CAPTURE(core::ToUInt64(segment->GetId()));
    const auto copy = target.GetSegment(segment->GetId()).value_or(nullptr);
    REQUIRE_NE(copy, nullptr);
    CHECK_EQ(ValuesOf(*copy), ValuesOf(*segment));
  }
}

// The repair runs every 30 seconds, so a replica does not have the last
// writes.
TEST_CASE_FIXTURE(ReadRepairIntegrationTest, "A drain gives every write to the new primary") {
  const auto replicated =
      coordinator_->CreateCollection("replicated", kDimension, core::MetricType::L2,
                                     core::IndexType::FLAT, /*replication_factor=*/2);
  REQUIRE(replicated.ok());
  coordinator_->RunHealthCheckCycle();
  const auto single = coordinator_->CreateCollection(
      "single", kDimension, core::MetricType::L2, core::IndexType::FLAT, /*replication_factor=*/1);
  REQUIRE(single.ok());
  const auto shard = core::MakeShardId(0);
  const auto old_primary = shard_manager_->GetPrimaryNode(shard);
  REQUIRE(old_primary.ok());
  auto [source, target] = StoresOf("replicated", 0);

  const auto replicated_segment =
      source.GetSegment(core::ShardSegmentId(*replicated, 0)).value_or(nullptr);
  REQUIRE_NE(replicated_segment, nullptr);
  REQUIRE(replicated_segment->AddVectors(VectorsOf(1, 3), SequentialIds(3)).ok());
  coordinator_->RunConsistencyCheck();
  REQUIRE(replicated_segment->AddVectors(VectorsOf(2, 4), SequentialIds(4, 4)).ok());
  const auto single_segment = source.GetSegment(core::ShardSegmentId(*single, 0)).value_or(nullptr);
  REQUIRE_NE(single_segment, nullptr);
  REQUIRE(single_segment->AddVectors(VectorsOf(3, 5), SequentialIds(5)).ok());

  coordinator_->HandleDrainingNode(*old_primary);

  REQUIRE_NE(shard_manager_->GetPrimaryNode(shard).value(), *old_primary);
  for (const auto& segment : {replicated_segment, single_segment}) {
    CAPTURE(core::ToUInt64(segment->GetId()));
    const auto copy = target.GetSegment(segment->GetId()).value_or(nullptr);
    REQUIRE_NE(copy, nullptr);
    CHECK_EQ(ValuesOf(*copy), ValuesOf(*segment));
  }
}

}  // namespace gvdb::test
