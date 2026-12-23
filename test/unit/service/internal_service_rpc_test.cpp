// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include <doctest/doctest.h>
#include <grpcpp/grpcpp.h>
#include <chrono>
#include <functional>
#include <initializer_list>
#include <memory>
#include <set>
#include <thread>
#include <utility>
#include <vector>
#include "cluster/coordinator/coordinator.h"
#include "cluster/coordinator/node_registry.h"
#include "cluster/datanode/primary_term_tracker.h"
#include "cluster/shard_manager.h"
#include "compute/query_cache.h"
#include "compute/query_executor.h"
#include "index/index_factory.h"
#include "internal.grpc.pb.h"
#include "rpc/message_limits.h"
#include "service/internal/internal_service.h"
#include "storage/backup/backup_manager.h"
#include "storage/backup/restore_manager.h"
#include "storage/segment/segment.h"
#include "storage/segment/segment_manager.h"
#include "support/grpc_server.h"
#include "support/hooked_object_store.h"
#include "support/segment_changes.h"
#include "support/shared_document.h"
#include "support/temp_dir.h"
#include "support/unloadable_segment_store.h"
#include "support/vectors.h"
#include "support/wait.h"

namespace {

using namespace gvdb;
using namespace gvdb::service;
using namespace gvdb::cluster;

// ============================================================================
// Fixture: Comprehensive InternalService test fixture
// ============================================================================

class InternalServiceRpcTest {
 public:
  InternalServiceRpcTest() {
    // Core dependencies
    shard_manager_ = std::make_shared<ShardManager>(8);
    node_registry_ = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
    coordinator_ = std::make_shared<Coordinator>(shard_manager_, node_registry_);
    index_factory_ = std::make_unique<index::IndexFactory>();
    segment_store_ =
        std::make_shared<storage::SegmentManager>(tmp_dir_.str(), index_factory_.get());
    query_executor_ = std::make_shared<compute::QueryExecutor>(
        *segment_store_, nullptr, std::make_shared<compute::QueryCache>());

    // Register a fake data node
    proto::internal::NodeInfo proto_node;
    proto_node.set_node_id(1);
    proto_node.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
    proto_node.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
    proto_node.set_grpc_address("localhost:50051");
    node_registry_->UpdateNode(proto_node);

    // Create the service under test with all dependencies
    UseTracker(nullptr);
  }

  // Replaces the service under test with one that changes `tracker`
  // in PausePrimary and PreparePromote. Null leaves the service without a
  // tracker.
  void UseTracker(PrimaryTermTracker* tracker,
                  std::chrono::milliseconds running_write_limit = std::chrono::seconds(30)) {
    service_ = std::make_unique<InternalService>(
        shard_manager_, segment_store_, query_executor_,
        InternalServiceOptions{.node_registry = node_registry_,
                               .coordinator = coordinator_,
                               .primary_term_tracker = tracker,
                               .running_write_limit = running_write_limit});
  }

  ~InternalServiceRpcTest() {
    service_.reset();
    query_executor_.reset();
    segment_store_.reset();
    index_factory_.reset();
  }

  struct Fetched {
    grpc::Status status;
    std::vector<proto::internal::SegmentPart> parts;
  };

  // Calls GetSegment. The handler streams its reply, so the call needs a
  // server.
  Fetched FetchSegment(uint64_t segment_id, uint64_t known_version = 0) {
    gvdb::test::TestGrpcServer server({service_.get()});
    REQUIRE(server.ok());
    auto stub = proto::internal::InternalService::NewStub(server.NewChannel());
    grpc::ClientContext ctx;
    proto::internal::GetSegmentRequest request;
    request.set_segment_id(segment_id);
    request.set_known_version(known_version);
    auto reader = stub->GetSegment(&ctx, request);
    Fetched fetched;
    proto::internal::SegmentPart part;
    while (reader->Read(&part)) fetched.parts.push_back(part);
    fetched.status = reader->Finish();
    return fetched;
  }

  // Calls ReplicateSegment with the given parts.
  grpc::Status SendSegment(const std::vector<proto::internal::SegmentPart>& parts,
                           proto::internal::ReplicateSegmentResponse* response) {
    gvdb::test::TestGrpcServer server({service_.get()});
    REQUIRE(server.ok());
    auto stub = proto::internal::InternalService::NewStub(server.NewChannel());
    grpc::ClientContext ctx;
    auto writer = stub->ReplicateSegment(&ctx, response);
    for (const auto& part : parts) {
      if (!writer->Write(part)) break;
    }
    writer->WritesDone();
    return writer->Finish();
  }

 protected:
  // Segment storage. Declared first, so the folder is removed after every
  // other member is gone.
  gvdb::test::ScopedTempDir tmp_dir_{"gvdb_rpc_test"};
  std::shared_ptr<ShardManager> shard_manager_;
  std::shared_ptr<NodeRegistry> node_registry_;
  std::shared_ptr<Coordinator> coordinator_;
  std::unique_ptr<index::IndexFactory> index_factory_;
  std::shared_ptr<storage::ISegmentStore> segment_store_;
  std::shared_ptr<compute::QueryExecutor> query_executor_;
  std::unique_ptr<InternalService> service_;
};

// ============================================================================
// 1. Shard Management Tests
// ============================================================================

TEST_CASE_FIXTURE(InternalServiceRpcTest, "GetShardAssignments_WithData") {
  (void)shard_manager_->SetPrimaryNode(core::MakeShardId(1), core::MakeNodeId(1));
  (void)shard_manager_->SetPrimaryNode(core::MakeShardId(2), core::MakeNodeId(1));

  grpc::ServerContext ctx;
  proto::internal::GetShardAssignmentsRequest request;
  request.set_collection_id(0);  // 0 = all
  proto::internal::GetShardAssignmentsResponse response;

  auto status = service_->GetShardAssignments(&ctx, &request, &response);

  CHECK(status.ok());
  // The fixture's ShardManager has 8 shards, and GetAllShards returns all of
  // them, also the shards without a primary.
  CHECK_EQ(response.assignments_size(), 8);

  // Verify the assigned shards have the correct primary node
  bool found_shard_1 = false;
  for (int i = 0; i < response.assignments_size(); ++i) {
    const auto& assignment = response.assignments(i);
    if (assignment.shard_id() == 1) {
      CHECK_EQ(assignment.primary_node_id(), 1);
      found_shard_1 = true;
    }
  }
  CHECK(found_shard_1);
}

// ============================================================================
// 2. Segment Operations Tests
// ============================================================================

TEST_CASE_FIXTURE(InternalServiceRpcTest, "CreateSegment_Success") {
  grpc::ServerContext ctx;
  proto::internal::CreateSegmentRequest request;
  request.set_segment_id(100);
  request.set_collection_id(1);
  request.set_dimension(128);
  request.set_metric_type("L2");
  request.set_index_type("FLAT");
  proto::internal::CreateSegmentResponse response;

  auto status = service_->CreateSegment(&ctx, &request, &response);

  CHECK(status.ok());
  CHECK(response.success());
  CHECK(response.message().find("successfully") != std::string::npos);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "CreateSegment_InvalidSegmentId") {
  grpc::ServerContext ctx;
  proto::internal::CreateSegmentRequest request;
  request.set_segment_id(0);  // Invalid
  request.set_collection_id(1);
  request.set_dimension(128);
  request.set_metric_type("L2");
  request.set_index_type("FLAT");
  proto::internal::CreateSegmentResponse response;

  auto status = service_->CreateSegment(&ctx, &request, &response);

  CHECK_FALSE(status.ok());
  CHECK_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "CreateSegment_InvalidCollectionId") {
  grpc::ServerContext ctx;
  proto::internal::CreateSegmentRequest request;
  request.set_segment_id(200);
  request.set_collection_id(0);  // Invalid
  request.set_dimension(128);
  request.set_metric_type("L2");
  request.set_index_type("FLAT");
  proto::internal::CreateSegmentResponse response;

  auto status = service_->CreateSegment(&ctx, &request, &response);

  CHECK_FALSE(status.ok());
  CHECK_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "CreateSegment_InvalidDimension") {
  grpc::ServerContext ctx;
  proto::internal::CreateSegmentRequest request;
  request.set_segment_id(201);
  request.set_collection_id(1);
  request.set_dimension(0);  // Invalid
  request.set_metric_type("L2");
  request.set_index_type("FLAT");
  proto::internal::CreateSegmentResponse response;

  auto status = service_->CreateSegment(&ctx, &request, &response);

  CHECK_FALSE(status.ok());
  CHECK_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "CreateSegment_InvalidMetricType") {
  grpc::ServerContext ctx;
  proto::internal::CreateSegmentRequest request;
  request.set_segment_id(202);
  request.set_collection_id(1);
  request.set_dimension(128);
  request.set_metric_type("GARBAGE");
  request.set_index_type("FLAT");
  proto::internal::CreateSegmentResponse response;

  auto status = service_->CreateSegment(&ctx, &request, &response);

  CHECK_FALSE(status.ok());
  CHECK_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "ListSegments_Empty") {
  // List segments for a collection that has no segments
  grpc::ServerContext ctx;
  proto::internal::ListSegmentsRequest request;
  request.set_collection_id(9999);
  proto::internal::ListSegmentsResponse response;

  auto status = service_->ListSegments(&ctx, &request, &response);

  CHECK(status.ok());
  CHECK_EQ(response.segments_size(), 0);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "DeleteSegment_InvalidId") {
  grpc::ServerContext ctx;
  proto::internal::DeleteSegmentRequest request;
  request.set_segment_id(0);  // Invalid
  proto::internal::DeleteSegmentResponse response;

  auto status = service_->DeleteSegment(&ctx, &request, &response);

  CHECK_FALSE(status.ok());
  CHECK_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "DeleteSegment_Nonexistent") {
  grpc::ServerContext ctx;
  proto::internal::DeleteSegmentRequest request;
  request.set_segment_id(999999);
  proto::internal::DeleteSegmentResponse response;

  auto status = service_->DeleteSegment(&ctx, &request, &response);

  CHECK(status.ok());
  CHECK_FALSE(response.success());
  CHECK(response.message().find("not found") != std::string::npos);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "A search does not find a deleted segment in the cache") {
  const auto collection = core::MakeCollectionId(1);
  const auto kept = core::ShardSegmentId(collection, 0);
  const auto deleted = core::ShardSegmentId(collection, 1);
  const auto vectors = gvdb::test::RandomVectors(2, 8);
  for (const auto id : {kept, deleted}) {
    REQUIRE(
        segment_store_
            ->CreateSegmentWithId(id, collection, 8, core::MetricType::L2, core::IndexType::FLAT)
            .ok());
  }
  REQUIRE(segment_store_->WriteVectors(kept, {vectors[0]}, {core::MakeVectorId(1)}).ok());
  REQUIRE(segment_store_->WriteVectors(deleted, {vectors[1]}, {core::MakeVectorId(2)}).ok());

  auto before = query_executor_->Search(collection, vectors[1], 10);
  REQUIRE(before.ok());
  REQUIRE_EQ(before->entries.size(), 2);

  grpc::ServerContext ctx;
  proto::internal::DeleteSegmentRequest request;
  request.set_segment_id(core::ToUInt64(deleted));
  proto::internal::DeleteSegmentResponse response;
  REQUIRE(service_->DeleteSegment(&ctx, &request, &response).ok());
  REQUIRE(response.success());

  auto after = query_executor_->Search(collection, vectors[1], 10);
  REQUIRE(after.ok());
  REQUIRE_EQ(after->entries.size(), 1);
  CHECK_EQ(core::ToUInt64(after->entries[0].id), 1);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "GetSegment_InvalidId") {
  auto status = FetchSegment(0).status;

  CHECK_FALSE(status.ok());
  CHECK_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "GetSegment_Nonexistent") {
  auto status = FetchSegment(888888).status;

  CHECK_FALSE(status.ok());
  CHECK_EQ(status.error_code(), grpc::StatusCode::NOT_FOUND);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "A segment travels in parts") {
  // 3.2 MB of vectors.
  constexpr core::Dimension kDimension = 1024;
  constexpr size_t kVectors = 800;
  const auto segment_id = core::MakeSegmentId(900);
  REQUIRE(segment_store_
              ->CreateSegmentWithId(segment_id, core::MakeCollectionId(4), kDimension,
                                    core::MetricType::L2, core::IndexType::FLAT)
              .ok());
  REQUIRE(segment_store_
              ->WriteVectors(segment_id, gvdb::test::RandomVectors(kVectors, kDimension, 1),
                             gvdb::test::SequentialIds(kVectors))
              .ok());

  auto fetched = FetchSegment(900);
  INFO(fetched.status.error_message());
  REQUIRE(fetched.status.ok());
  auto& parts = fetched.parts;
  REQUIRE_EQ(parts.size(), 7);
  CHECK_EQ(parts[0].segment_info().segment_id(), 900);
  CHECK_EQ(parts[0].segment_info().collection_id(), 4);
  CHECK_EQ(parts[0].segment_info().vector_count(), kVectors);
  size_t bytes = 0;
  for (const auto& part : parts) {
    CHECK_LE(part.data().size(), rpc::kSegmentPartBytes);
    // The smallest message limit that a server can have is 1 MB.
    CHECK_LE(part.ByteSizeLong(), 1024 * 1024);
    bytes += part.data().size();
  }
  CHECK_EQ(parts[0].total_bytes(), bytes);

  // The node lost the segment and gets it back.
  REQUIRE(segment_store_->DropSegment(segment_id, false).ok());
  proto::internal::ReplicateSegmentResponse response;

  SUBCASE("All parts give the segment") {
    REQUIRE(SendSegment(parts, &response).ok());
    INFO(response.message());
    CHECK(response.success());
    const auto segment = segment_store_->GetSegment(segment_id).value_or(nullptr);
    REQUIRE_NE(segment, nullptr);
    CHECK_EQ(segment->GetVectorCount(), kVectors);
  }
  SUBCASE("A copy with wrong parts is refused") {
    SUBCASE("The last part is missing") { parts.pop_back(); }
    SUBCASE("A part came twice") { parts.push_back(parts.back()); }
    SUBCASE("The first part has no size") { parts[0].clear_total_bytes(); }
    SUBCASE("The first part has no segment id") { parts[0].clear_segment_info(); }
    SUBCASE("There are no parts") { parts.clear(); }
    CHECK_EQ(SendSegment(parts, &response).error_code(), grpc::StatusCode::INVALID_ARGUMENT);
    CHECK(absl::IsNotFound(segment_store_->GetSegment(segment_id).status()));
  }
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "A search after a new copy of a segment finds its data") {
  const auto collection = core::MakeCollectionId(4);
  const auto segment_id = core::MakeSegmentId(900);
  const auto vectors = gvdb::test::RandomVectors(2, 8, 1);
  REQUIRE(segment_store_
              ->CreateSegmentWithId(segment_id, collection, 8, core::MetricType::L2,
                                    core::IndexType::FLAT)
              .ok());
  REQUIRE(segment_store_->WriteVectors(segment_id, {vectors[0]}, {core::MakeVectorId(1)}).ok());
  const auto nearest = [&] {
    const auto found = query_executor_->Search(collection, vectors[1], 1);
    REQUIRE(found.ok());
    REQUIRE_EQ(found->entries.size(), 1);
    return core::ToUInt64(found->entries[0].id);
  };
  // The cache keeps this result.
  CHECK_EQ(nearest(), 1);

  storage::Segment source(segment_id, collection, 8, core::MetricType::L2);
  REQUIRE(source.AddVectors(vectors, {core::MakeVectorId(1), core::MakeVectorId(2)}).ok());
  const auto bytes = source.SerializeToBytes();
  REQUIRE(bytes.ok());
  proto::internal::SegmentPart part;
  part.mutable_segment_info()->set_segment_id(900);
  part.set_total_bytes(bytes->size());
  part.set_data(*bytes);
  proto::internal::ReplicateSegmentResponse response;
  REQUIRE(SendSegment({part}, &response).ok());
  INFO(response.message());
  REQUIRE(response.success());
  CHECK_EQ(nearest(), 2);
}

// The service has a copy of a sealed segment, and the test has the segment.
class SealedCopyTest : public InternalServiceRpcTest {
 public:
  SealedCopyTest() {
    REQUIRE(gvdb::test::AddSixVectors(source_).ok());
    core::IndexConfig config;
    config.index_type = core::IndexType::FLAT;
    config.dimension = gvdb::test::kChangesDimension;
    config.metric_type = core::MetricType::L2;
    auto index = index_factory_->CreateIndex(config);
    REQUIRE(index.ok());
    REQUIRE(source_.Seal(std::move(*index)).ok());
  }

  std::shared_ptr<storage::Segment> Copy() { return segment_store_->GetSegment(kId).value(); }

  // Sends the segment, or the changes after a version.
  proto::internal::ReplicateSegmentResponse Send(uint64_t changes_after = 0) {
    const auto data = changes_after == 0 ? source_.SerializeToBytes().value()
                                         : source_.SerializeChanges(changes_after).value();
    proto::internal::SegmentPart part;
    part.mutable_segment_info()->set_segment_id(core::ToUInt64(kId));
    part.set_total_bytes(data.size());
    part.set_changes_after(changes_after);
    part.set_data(data);
    proto::internal::ReplicateSegmentResponse response;
    REQUIRE(SendSegment({part}, &response).ok());
    return response;
  }

 protected:
  static constexpr core::SegmentId kId{900};
  static constexpr core::CollectionId kCollection{4};
  storage::Segment source_{kId, kCollection, gvdb::test::kChangesDimension, core::MetricType::L2};
};

TEST_CASE_FIXTURE(SealedCopyTest, "A copy of a sealed segment takes only the changes") {
  bool flushed = true;
  SUBCASE("a copy on the disk") { REQUIRE(Send().success()); }
  SUBCASE("a copy that is not on the disk") {
    // Its flush failed.
    const auto bytes = source_.SerializeToBytes().value();
    REQUIRE(
        segment_store_->AddReplicatedSegment(storage::Segment::DeserializeFromBytes(bytes).value())
            .ok());
    flushed = false;
  }
  const auto copy = Copy();
  CHECK_EQ(copy->IsFlushed(), flushed);
  const auto nearest = [&] {
    const auto found = query_executor_->Search(kCollection, gvdb::test::ChangesVector(200.0F), 1);
    REQUIRE(found.ok());
    REQUIRE_EQ(found->entries.size(), 1);
    return core::ToUInt64(found->entries[0].id);
  };
  // The cache keeps this result.
  CHECK_EQ(nearest(), 6);

  const auto version = source_.GetVersion();
  REQUIRE(gvdb::test::ChangeFourVectors(source_).ok());
  const auto response = Send(version);
  INFO(response.message());
  REQUIRE(response.success());
  CHECK_EQ(nearest(), 2);
  // No new copy replaced it.
  CHECK_EQ(Copy(), copy);
  CHECK(copy->IsFlushed());
  CHECK_EQ(copy->GetVersion(), source_.GetVersion());
  gvdb::test::CheckFourChanges(*copy);
}

TEST_CASE_FIXTURE(SealedCopyTest, "A node refuses changes that its copy cannot take") {
  REQUIRE(Send().success());
  const auto version = source_.GetVersion();
  REQUIRE(gvdb::test::ChangeFourVectors(source_).ok());
  PrimaryTermTracker tracker;
  std::string expected;
  SUBCASE("the node is the primary now") {
    REQUIRE(tracker.RecordPrimary(Copy()->GetShardIndex(), 1));
    UseTracker(&tracker);
    expected = "is the primary";
  }
  SUBCASE("the copy has another version") {
    REQUIRE(Copy()->DeleteVectors({core::MakeVectorId(5)}).ok());
    expected = "is not a sealed segment with the version";
  }
  SUBCASE("the node has no copy any more") {
    REQUIRE(segment_store_->DropSegment(kId, true).ok());
    expected = "not found";
  }
  const auto response = Send(version);
  CHECK_FALSE(response.success());
  INFO(response.message());
  CHECK(response.message().contains(expected));
  if (const auto left = segment_store_->GetSegment(kId); left.ok()) {
    CHECK_EQ((*left)->ReadVectors({core::MakeVectorId(2)}).value()[0][0], 2.0F);
  }
}

TEST_CASE_FIXTURE(SealedCopyTest, "GetSegment sends only the changes that a copy misses") {
  REQUIRE(Send().success());
  const auto version = Copy()->GetVersion();
  REQUIRE(segment_store_->ChangeSegment(kId, gvdb::test::ChangeFourVectors).ok());

  uint64_t known_version = version;
  uint64_t changes_after = version;
  SUBCASE("the node knows the version") {}
  SUBCASE("the node does not know the version") {
    ++known_version;
    changes_after = 0;
  }
  SUBCASE("the caller wants the whole segment") { known_version = changes_after = 0; }
  const auto fetched = FetchSegment(core::ToUInt64(kId), known_version);
  REQUIRE(fetched.status.ok());
  REQUIRE_EQ(fetched.parts.size(), 1);
  const auto& part = fetched.parts[0];
  CHECK_EQ(part.changes_after(), changes_after);
  CHECK_EQ(part.segment_info().version(), Copy()->GetVersion());
  CHECK_EQ(part.total_bytes(), part.data().size());

  // `source_` is a copy with the old version.
  if (changes_after != 0) {
    REQUIRE(source_.ApplyCopiedChanges(version, part.data()).ok());
    gvdb::test::CheckFourChanges(source_);
  } else {
    const auto whole = storage::Segment::DeserializeFromBytes(part.data());
    REQUIRE(whole.ok());
    gvdb::test::CheckFourChanges(**whole);
  }
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "ListSegments gives the segments of a shard") {
  const auto docs = core::MakeCollectionId(4);
  const auto other = core::MakeCollectionId(5);
  const auto create = [&](core::CollectionId collection, uint32_t shard) {
    const auto id = core::ShardSegmentId(collection, shard);
    REQUIRE(
        segment_store_
            ->CreateSegmentWithId(id, collection, 8, core::MetricType::L2, core::IndexType::FLAT)
            .ok());
    return uint64_t{core::ToUInt64(id)};
  };
  const auto docs_0 = create(docs, 0);
  const auto docs_1 = create(docs, 1);
  const auto other_0 = create(other, 0);
  REQUIRE(segment_store_
              ->WriteVectors(core::ShardSegmentId(docs, 1), gvdb::test::RandomVectors(3, 8, 1),
                             gvdb::test::SequentialIds(3))
              .ok());

  proto::internal::ListSegmentsRequest request;
  std::set<uint64_t> expected;
  SUBCASE("all") { expected = {docs_0, docs_1, other_0}; }
  SUBCASE("of a collection") {
    request.set_collection_id(4);
    expected = {docs_0, docs_1};
  }
  SUBCASE("of shard 0 of a collection") {
    request.set_collection_id(4);
    request.set_shard_id(0);
    expected = {docs_0};
  }
  SUBCASE("of shard 1 of a collection") {
    request.set_collection_id(4);
    request.set_shard_id(1);
    expected = {docs_1};
  }

  grpc::ServerContext ctx;
  proto::internal::ListSegmentsResponse response;
  REQUIRE(service_->ListSegments(&ctx, &request, &response).ok());
  std::set<uint64_t> listed;
  for (const auto& segment : response.segments()) {
    listed.insert(segment.segment_id());
    if (segment.segment_id() != docs_1) continue;
    CHECK_EQ(segment.collection_id(), 4);
    CHECK_EQ(segment.shard_id(), 1);
    CHECK_EQ(segment.vector_count(), 3);
    CHECK_EQ(segment.version(),
             segment_store_->GetSegment(core::ShardSegmentId(docs, 1)).value()->GetVersion());
    CHECK_EQ(segment.first_version(), segment.version());
  }
  CHECK_EQ(listed, expected);
}

// ============================================================================
// 3. Query Routing Tests
// ============================================================================

TEST_CASE_FIXTURE(InternalServiceRpcTest, "RouteQuery_NoCoordinator") {
  // Create service without coordinator
  auto service_no_coord =
      std::make_unique<InternalService>(shard_manager_, segment_store_, nullptr,
                                        InternalServiceOptions{.node_registry = node_registry_});

  grpc::ServerContext ctx;
  proto::internal::RouteQueryRequest request;
  request.set_collection_name("anything");
  proto::internal::RouteQueryResponse response;

  auto status = service_no_coord->RouteQuery(&ctx, &request, &response);

  CHECK_FALSE(status.ok());
  CHECK_EQ(status.error_code(), grpc::StatusCode::FAILED_PRECONDITION);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "RouteQuery_NonexistentCollection") {
  grpc::ServerContext ctx;
  proto::internal::RouteQueryRequest request;
  request.set_collection_name("does_not_exist");
  proto::internal::RouteQueryResponse response;

  auto status = service_->RouteQuery(&ctx, &request, &response);

  CHECK_FALSE(status.ok());
  CHECK_EQ(status.error_code(), grpc::StatusCode::NOT_FOUND);
}

// When a shard's primary is draining and the caller set
// prefer_routable_replica, RouteQuery must return a non-draining replica
// instead of the draining primary. This is the integration-level proof that
// the drain signal actually sheds query traffic off the draining node.
TEST_CASE_FIXTURE(InternalServiceRpcTest, "RouteQuery_PrefersReplicaWhenPrimaryDraining") {
  // Register two data nodes (primary=1, replica=2) with both the registry
  // and the shard manager.
  proto::internal::NodeInfo replica_info;
  replica_info.set_node_id(2);
  replica_info.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  replica_info.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  replica_info.set_grpc_address("localhost:50052");
  node_registry_->UpdateNode(replica_info);

  auto coll = coordinator_->CreateCollection("drain_route_test", 8, core::MetricType::L2,
                                             core::IndexType::FLAT, 1);
  REQUIRE(coll.ok());
  auto metadata = coordinator_->GetCollectionMetadata("drain_route_test");
  REQUIRE(metadata.ok());
  for (const auto& sid : metadata->shard_ids) {
    (void)shard_manager_->SetPrimaryNode(sid, core::MakeNodeId(1));
    (void)shard_manager_->AddReplica(sid, core::MakeNodeId(2));
  }

  // Primary transitions to DRAINING via a final heartbeat.
  proto::internal::NodeInfo drain_info;
  drain_info.set_node_id(1);
  drain_info.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  drain_info.set_status(proto::internal::NodeStatus::NODE_STATUS_DRAINING);
  drain_info.set_grpc_address("localhost:50051");
  node_registry_->UpdateNode(drain_info);

  // Read path: prefer_routable_replica=true → coordinator must pick replica 2.
  {
    grpc::ServerContext ctx;
    proto::internal::RouteQueryRequest req;
    req.set_collection_name("drain_route_test");
    req.set_prefer_routable_replica(true);
    proto::internal::RouteQueryResponse resp;
    auto status = service_->RouteQuery(&ctx, &req, &resp);
    REQUIRE(status.ok());
    REQUIRE(resp.target_node_ids_size() > 0);
    for (int i = 0; i < resp.target_node_ids_size(); ++i) {
      CHECK_EQ(resp.target_node_ids(i), 2u);
      CHECK_EQ(resp.target_node_addresses(i), "localhost:50052");
    }
  }

  // Write path: prefer_routable_replica=false (default) → must stay on
  // primary 1 even though it is draining. The drain signal must not silently
  // redirect writes; HandleDrainingNode handles primary migration.
  {
    grpc::ServerContext ctx;
    proto::internal::RouteQueryRequest req;
    req.set_collection_name("drain_route_test");
    // read_only left default (false)
    proto::internal::RouteQueryResponse resp;
    auto status = service_->RouteQuery(&ctx, &req, &resp);
    REQUIRE(status.ok());
    REQUIRE(resp.target_node_ids_size() > 0);
    for (int i = 0; i < resp.target_node_ids_size(); ++i) {
      CHECK_EQ(resp.target_node_ids(i), 1u);
      CHECK_EQ(resp.target_node_addresses(i), "localhost:50051");
    }
  }
}

// If the primary is draining AND no routable replica exists, RouteQuery must
// fall back to the primary rather than returning an empty address. Better to
// have stale routing than broken routing, the caller will see a connection
// error on the now-dead node and can retry.
TEST_CASE_FIXTURE(InternalServiceRpcTest, "RouteQuery_FallsBackToPrimaryWhenNoReplicaRoutable") {
  auto coll = coordinator_->CreateCollection("drain_solo", 8, core::MetricType::L2,
                                             core::IndexType::FLAT, 1);
  REQUIRE(coll.ok());
  auto metadata = coordinator_->GetCollectionMetadata("drain_solo");
  REQUIRE(metadata.ok());
  for (const auto& sid : metadata->shard_ids) {
    (void)shard_manager_->SetPrimaryNode(sid, core::MakeNodeId(1));
  }

  // Primary drains; no replica exists.
  proto::internal::NodeInfo drain_info;
  drain_info.set_node_id(1);
  drain_info.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  drain_info.set_status(proto::internal::NodeStatus::NODE_STATUS_DRAINING);
  drain_info.set_grpc_address("localhost:50051");
  node_registry_->UpdateNode(drain_info);

  grpc::ServerContext ctx;
  proto::internal::RouteQueryRequest req;
  req.set_collection_name("drain_solo");
  req.set_prefer_routable_replica(true);
  proto::internal::RouteQueryResponse resp;
  auto status = service_->RouteQuery(&ctx, &req, &resp);
  REQUIRE(status.ok());
  REQUIRE(resp.target_node_ids_size() > 0);
  for (int i = 0; i < resp.target_node_ids_size(); ++i) {
    CHECK_EQ(resp.target_node_ids(i), 1u);
  }
}

// When reads opt into replica fallback and the primary is healthy, the
// per-shard options list must lead with the primary and append every
// routable replica so the caller has fallback targets to walk on a
// transient first-attempt failure.
TEST_CASE_FIXTURE(InternalServiceRpcTest,
                  "RouteQuery_OptionsListIncludesPrimaryAndRoutableReplicas") {
  // Register primary (1) + two replicas (2, 3), all READY.
  for (uint32_t id = 1; id <= 3; ++id) {
    proto::internal::NodeInfo info;
    info.set_node_id(id);
    info.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
    info.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
    info.set_grpc_address("localhost:5005" + std::to_string(id));
    node_registry_->UpdateNode(info);
  }

  auto coll = coordinator_->CreateCollection("options_test", 8, core::MetricType::L2,
                                             core::IndexType::FLAT, 1);
  REQUIRE(coll.ok());
  auto metadata = coordinator_->GetCollectionMetadata("options_test");
  REQUIRE(metadata.ok());
  for (const auto& sid : metadata->shard_ids) {
    (void)shard_manager_->SetPrimaryNode(sid, core::MakeNodeId(1));
    (void)shard_manager_->AddReplica(sid, core::MakeNodeId(2));
    (void)shard_manager_->AddReplica(sid, core::MakeNodeId(3));
  }

  grpc::ServerContext ctx;
  proto::internal::RouteQueryRequest req;
  req.set_collection_name("options_test");
  req.set_prefer_routable_replica(true);
  proto::internal::RouteQueryResponse resp;
  REQUIRE(service_->RouteQuery(&ctx, &req, &resp).ok());

  REQUIRE(resp.per_shard_options_size() > 0);
  const auto& opts = resp.per_shard_options(0).options();
  REQUIRE(opts.size() == 3);
  // Primary is options[0]; replicas follow in assignment order.
  CHECK(opts[0].is_primary());
  CHECK(opts[0].node_id() == 1u);
  CHECK_FALSE(opts[1].is_primary());
  CHECK(opts[1].node_id() == 2u);
  CHECK_FALSE(opts[2].is_primary());
  CHECK(opts[2].node_id() == 3u);
  // Legacy parallel arrays mirror options[0].
  REQUIRE(resp.target_node_ids_size() > 0);
  CHECK(resp.target_node_ids(0) == opts[0].node_id());
  CHECK(resp.target_node_addresses(0) == opts[0].node_address());
}

// The caller takes the position of a shard in the answer as its index, so the
// answer never leaves a shard out.
TEST_CASE_FIXTURE(InternalServiceRpcTest, "RouteQuery fails when a shard has no primary") {
  proto::internal::NodeInfo info;
  info.set_node_id(1);
  info.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  info.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  info.set_grpc_address("localhost:50051");
  node_registry_->UpdateNode(info);
  REQUIRE(
      coordinator_->CreateCollection("three", 8, core::MetricType::L2, core::IndexType::FLAT, 1, 3)
          .ok());
  proto::internal::RouteQueryRequest request;
  request.set_collection_name("three");
  proto::internal::RouteQueryResponse response;
  grpc::ServerContext context;
  REQUIRE(service_->RouteQuery(&context, &request, &response).ok());
  CHECK_EQ(response.per_shard_options_size(), 3);

  REQUIRE(shard_manager_->SetPrimaryNode(core::MakeShardId(1), core::kInvalidNodeId).ok());
  CHECK_EQ(service_->RouteQuery(&context, &request, &response).error_code(),
           grpc::StatusCode::UNAVAILABLE);
}

// When the primary is draining and the caller opts into replica fallback,
// options[0] must be a routable replica and the draining primary must be
// the *last* fallback (not absent, see RouteQuery_FallsBackToPrimary…).
TEST_CASE_FIXTURE(InternalServiceRpcTest, "RouteQuery_OptionsListPlacesDrainingPrimaryLast") {
  for (uint32_t id = 1; id <= 3; ++id) {
    proto::internal::NodeInfo info;
    info.set_node_id(id);
    info.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
    info.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
    info.set_grpc_address("localhost:6006" + std::to_string(id));
    node_registry_->UpdateNode(info);
  }

  auto coll = coordinator_->CreateCollection("drain_options_test", 8, core::MetricType::L2,
                                             core::IndexType::FLAT, 1);
  REQUIRE(coll.ok());
  auto metadata = coordinator_->GetCollectionMetadata("drain_options_test");
  REQUIRE(metadata.ok());
  for (const auto& sid : metadata->shard_ids) {
    (void)shard_manager_->SetPrimaryNode(sid, core::MakeNodeId(1));
    (void)shard_manager_->AddReplica(sid, core::MakeNodeId(2));
    (void)shard_manager_->AddReplica(sid, core::MakeNodeId(3));
  }

  // Primary 1 transitions to DRAINING.
  proto::internal::NodeInfo drain_info;
  drain_info.set_node_id(1);
  drain_info.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  drain_info.set_status(proto::internal::NodeStatus::NODE_STATUS_DRAINING);
  drain_info.set_grpc_address("localhost:60061");
  node_registry_->UpdateNode(drain_info);

  grpc::ServerContext ctx;
  proto::internal::RouteQueryRequest req;
  req.set_collection_name("drain_options_test");
  req.set_prefer_routable_replica(true);
  proto::internal::RouteQueryResponse resp;
  REQUIRE(service_->RouteQuery(&ctx, &req, &resp).ok());

  REQUIRE(resp.per_shard_options_size() > 0);
  const auto& opts = resp.per_shard_options(0).options();
  REQUIRE(opts.size() == 3);
  // Routable replicas first, primary last.
  CHECK_FALSE(opts[0].is_primary());
  CHECK_FALSE(opts[1].is_primary());
  CHECK(opts[2].is_primary());
  CHECK(opts[2].node_id() == 1u);
  // Routable replicas chosen in assignment order.
  CHECK(opts[0].node_id() == 2u);
  CHECK(opts[1].node_id() == 3u);
  // Legacy parallel arrays mirror options[0] (the chosen replica).
  CHECK(resp.target_node_ids(0) == 2u);
}

// Pathological case: prefer_routable_replica=true, primary is draining,
// AND every replica is non-routable (heartbeat lost, never re-registered
// in the node_registry). The contract is "always emit something so the
// caller sees a deterministic failure, never an empty options list":
// the primary stays as a last-resort fallback even though it's draining.
// The caller will dial it, see UNAVAILABLE, and surface that to the user.
TEST_CASE_FIXTURE(InternalServiceRpcTest,
                  "RouteQuery_OptionsListPrimaryLastResortWhenAllReplicasDown") {
  // Step 1: register both nodes READY so CreateCollection succeeds.
  proto::internal::NodeInfo primary;
  primary.set_node_id(1);
  primary.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  primary.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  primary.set_grpc_address("localhost:80081");
  node_registry_->UpdateNode(primary);

  proto::internal::NodeInfo replica;
  replica.set_node_id(2);
  replica.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  replica.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  replica.set_grpc_address("localhost:80082");
  node_registry_->UpdateNode(replica);

  auto coll = coordinator_->CreateCollection("all_replicas_down_test", 8, core::MetricType::L2,
                                             core::IndexType::FLAT, 1);
  REQUIRE(coll.ok());
  auto metadata = coordinator_->GetCollectionMetadata("all_replicas_down_test");
  REQUIRE(metadata.ok());
  for (const auto& sid : metadata->shard_ids) {
    (void)shard_manager_->SetPrimaryNode(sid, core::MakeNodeId(1));
    (void)shard_manager_->AddReplica(sid, core::MakeNodeId(2));
  }

  // Step 2: replica goes DRAINING (i.e. not routable). Primary also
  // goes DRAINING simultaneously, the pathological "everything is
  // draining" state.
  primary.set_status(proto::internal::NodeStatus::NODE_STATUS_DRAINING);
  node_registry_->UpdateNode(primary);
  replica.set_status(proto::internal::NodeStatus::NODE_STATUS_DRAINING);
  node_registry_->UpdateNode(replica);

  grpc::ServerContext ctx;
  proto::internal::RouteQueryRequest req;
  req.set_collection_name("all_replicas_down_test");
  req.set_prefer_routable_replica(true);
  proto::internal::RouteQueryResponse resp;
  REQUIRE(service_->RouteQuery(&ctx, &req, &resp).ok());

  REQUIRE(resp.per_shard_options_size() > 0);
  const auto& opts = resp.per_shard_options(0).options();
  // No routable replica found, primary kept as last-resort fallback so
  // the options list is non-empty and the caller sees a deterministic
  // (non-empty) routing decision.
  REQUIRE(opts.size() == 1);
  CHECK(opts[0].is_primary());
  CHECK(opts[0].node_id() == 1u);
  CHECK(opts[0].node_address() == "localhost:80081");
}

// Writes must always go to the primary; the options list must contain
// only the primary even when replicas exist. Replica fallback would
// silently violate write ordering.
TEST_CASE_FIXTURE(InternalServiceRpcTest, "RouteQuery_OptionsListWritesPrimaryOnly") {
  for (uint32_t id = 1; id <= 2; ++id) {
    proto::internal::NodeInfo info;
    info.set_node_id(id);
    info.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
    info.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
    info.set_grpc_address("localhost:7007" + std::to_string(id));
    node_registry_->UpdateNode(info);
  }

  auto coll = coordinator_->CreateCollection("write_options_test", 8, core::MetricType::L2,
                                             core::IndexType::FLAT, 1);
  REQUIRE(coll.ok());
  auto metadata = coordinator_->GetCollectionMetadata("write_options_test");
  REQUIRE(metadata.ok());
  for (const auto& sid : metadata->shard_ids) {
    (void)shard_manager_->SetPrimaryNode(sid, core::MakeNodeId(1));
    (void)shard_manager_->AddReplica(sid, core::MakeNodeId(2));
  }

  grpc::ServerContext ctx;
  proto::internal::RouteQueryRequest req;
  req.set_collection_name("write_options_test");
  // prefer_routable_replica left default (false), write semantics.
  proto::internal::RouteQueryResponse resp;
  REQUIRE(service_->RouteQuery(&ctx, &req, &resp).ok());

  REQUIRE(resp.per_shard_options_size() > 0);
  const auto& opts = resp.per_shard_options(0).options();
  REQUIRE(opts.size() == 1);
  CHECK(opts[0].is_primary());
  CHECK(opts[0].node_id() == 1u);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "ExecuteShardQuery_NonexistentSegment") {
  grpc::ServerContext ctx;
  proto::internal::ExecuteShardQueryRequest request;
  request.set_collection_id(9999);
  request.set_shard_id(0);
  request.add_query_vector(1.0f);
  request.add_query_vector(2.0f);
  request.set_top_k(5);
  proto::internal::ExecuteShardQueryResponse response;

  auto status = service_->ExecuteShardQuery(&ctx, &request, &response);

  CHECK_FALSE(status.ok());
  CHECK_EQ(status.error_code(), grpc::StatusCode::NOT_FOUND);
}

// The proxy asks a replica after UNAVAILABLE, but not after NOT_FOUND.
TEST_CASE_FIXTURE(InternalServiceRpcTest, "A segment that does not load is unavailable") {
  auto store = std::make_shared<gvdb::test::UnloadableSegmentStore>(tmp_dir_.str() + "/node",
                                                                    index_factory_.get());
  const auto collection_id = core::MakeCollectionId(4);
  const auto segment_id = core::ShardSegmentId(collection_id, 0);
  REQUIRE(store
              ->CreateSegmentWithId(segment_id, collection_id, 2, core::MetricType::L2,
                                    core::IndexType::FLAT)
              .ok());
  store->unloadable = {segment_id};
  service_.reset();
  query_executor_ = std::make_shared<compute::QueryExecutor>(*store);
  segment_store_ = store;
  UseTracker(nullptr);

  proto::internal::ExecuteShardQueryRequest query;
  query.set_collection_id(core::ToUInt32(collection_id));
  query.add_query_vector(1.0f);
  query.add_query_vector(2.0f);
  query.set_top_k(5);
  grpc::ServerContext query_ctx;
  proto::internal::ExecuteShardQueryResponse query_response;
  CHECK_EQ(service_->ExecuteShardQuery(&query_ctx, &query, &query_response).error_code(),
           grpc::StatusCode::UNAVAILABLE);

  proto::internal::ExecuteHybridShardQueryRequest hybrid;
  hybrid.set_collection_id(core::ToUInt32(collection_id));
  grpc::ServerContext hybrid_ctx;
  proto::internal::ExecuteHybridShardQueryResponse hybrid_response;
  CHECK_EQ(service_->ExecuteHybridShardQuery(&hybrid_ctx, &hybrid, &hybrid_response).error_code(),
           grpc::StatusCode::UNAVAILABLE);

  CHECK_EQ(FetchSegment(core::ToUInt64(segment_id)).status.error_code(),
           grpc::StatusCode::UNAVAILABLE);

  proto::internal::DeleteSegmentRequest remove;
  remove.set_segment_id(core::ToUInt64(segment_id));
  grpc::ServerContext remove_ctx;
  proto::internal::DeleteSegmentResponse remove_response;
  REQUIRE(service_->DeleteSegment(&remove_ctx, &remove, &remove_response).ok());
  // A drop of the collection must also delete a damaged segment.
  CHECK(remove_response.success());
  CHECK(segment_store_->ListSegments().empty());
}

// A bad filter is an INVALID_ARGUMENT error, not an INTERNAL one.
TEST_CASE_FIXTURE(InternalServiceRpcTest, "ExecuteShardQuery_BadFilterIsInvalidArgument") {
  const auto collection = core::MakeCollectionId(77);
  REQUIRE(segment_store_
              ->CreateSegmentWithId(core::ShardSegmentId(collection, 0), collection, 2,
                                    core::MetricType::L2, core::IndexType::FLAT)
              .ok());

  grpc::ServerContext ctx;
  proto::internal::ExecuteShardQueryRequest request;
  request.set_collection_id(77);
  request.set_shard_id(0);
  request.add_query_vector(1.0F);
  request.add_query_vector(2.0F);
  request.set_top_k(5);
  request.set_filter("price <");
  proto::internal::ExecuteShardQueryResponse response;

  auto status = service_->ExecuteShardQuery(&ctx, &request, &response);
  CHECK_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
}

// A shard has more than one segment after its first one was full.
TEST_CASE_FIXTURE(InternalServiceRpcTest, "ExecuteShardQuery searches every segment of its shard") {
  const auto collection = core::MakeCollectionId(78);
  core::IndexConfig flat;
  flat.index_type = core::IndexType::FLAT;
  flat.dimension = 2;
  flat.metric_type = core::MetricType::L2;
  // The vector with id i is (i, 0), so the query (0, 0) ranks them by id.
  const auto write = [&](uint32_t shard, std::initializer_list<uint64_t> ids) {
    std::vector<core::Vector> vectors;
    std::vector<core::VectorId> vector_ids;
    for (uint64_t id : ids) {
      vectors.emplace_back(std::vector<float>{static_cast<float>(id), 0.0F});
      vector_ids.push_back(core::MakeVectorId(id));
    }
    auto segment = segment_store_->GetWritableSegment(collection, shard, 0);
    REQUIRE(segment != nullptr);
    REQUIRE(segment->AddVectors(vectors, vector_ids).ok());
  };
  for (uint32_t shard = 0; shard < 2; ++shard) {
    REQUIRE(segment_store_
                ->CreateSegmentWithId(core::ShardSegmentId(collection, shard), collection, 2,
                                      core::MetricType::L2, core::IndexType::FLAT)
                .ok());
  }
  write(0, {2, 4});
  write(1, {1, 3});
  for (uint32_t shard = 0; shard < 2; ++shard) {
    REQUIRE(segment_store_->SealSegment(core::ShardSegmentId(collection, shard), flat).ok());
  }
  write(0, {6, 8});
  write(1, {5});

  struct Row {
    uint32_t shard;
    std::vector<uint64_t> expected_ids;
  };
  for (const Row& row : {Row{0, {2, 4, 6, 8}}, Row{1, {1, 3, 5}}}) {
    CAPTURE(row.shard);
    grpc::ServerContext ctx;
    proto::internal::ExecuteShardQueryRequest request;
    request.set_collection_id(78);
    request.set_shard_id(row.shard);
    request.add_query_vector(0.0F);
    request.add_query_vector(0.0F);
    request.set_top_k(10);
    proto::internal::ExecuteShardQueryResponse response;
    REQUIRE(service_->ExecuteShardQuery(&ctx, &request, &response).ok());
    std::vector<uint64_t> ids;
    for (const auto& result : response.results()) ids.push_back(result.id());
    CHECK_EQ(ids, row.expected_ids);
  }

  // The node has no segment of shard 2.
  grpc::ServerContext ctx;
  proto::internal::ExecuteShardQueryRequest request;
  request.set_collection_id(78);
  request.set_shard_id(2);
  request.add_query_vector(0.0F);
  request.add_query_vector(0.0F);
  request.set_top_k(10);
  proto::internal::ExecuteShardQueryResponse response;
  CHECK_EQ(service_->ExecuteShardQuery(&ctx, &request, &response).error_code(),
           grpc::StatusCode::NOT_FOUND);
}

// The caller fuses the ranks of all shards, so a shard answers with the score
// of each candidate.
TEST_CASE_FIXTURE(InternalServiceRpcTest, "ExecuteHybridShardQuery returns the candidates") {
  const auto collection = core::MakeCollectionId(79);
  for (uint32_t shard = 0; shard < 2; ++shard) {
    REQUIRE(segment_store_
                ->CreateSegmentWithId(core::ShardSegmentId(collection, shard), collection, 2,
                                      core::MetricType::L2, core::IndexType::FLAT)
                .ok());
    auto segment = segment_store_->GetWritableSegment(collection, shard, 0);
    REQUIRE(segment != nullptr);
    // Shard 0 has the vectors 2 to 8 and shard 1 has the vectors 1 to 7. The
    // vector with id i is (i, 0) and has the sparse value i.
    for (uint64_t id = shard == 0 ? 2 : 1; id <= 8; id += 2) {
      REQUIRE(segment
                  ->AddVectorsWithSparse(
                      {core::Vector(std::vector<float>{static_cast<float>(id), 0.0F})},
                      {core::MakeVectorId(id)}, {{{"text", "word" + std::to_string(id)}}},
                      {{id, core::SparseVector({{9, static_cast<float>(id)}})}})
                  .ok());
    }
  }

  proto::internal::ExecuteHybridShardQueryRequest request;
  request.set_collection_id(79);
  request.set_shard_id(0);
  auto& query = *request.mutable_query();
  query.mutable_query_vector()->set_dimension(2);
  query.mutable_query_vector()->add_values(1.0F);
  query.mutable_query_vector()->add_values(0.0F);
  query.set_text_query("word6 word7");
  query.mutable_sparse_query()->add_indices(9);
  query.mutable_sparse_query()->add_values(2.0F);
  query.set_top_k(1);
  query.set_return_metadata(true);
  proto::internal::ExecuteHybridShardQueryResponse response;
  const auto execute = [&] {
    grpc::ServerContext context;
    response.Clear();
    return service_->ExecuteHybridShardQuery(&context, &request, &response);
  };
  const auto check = [](const auto& list, const std::vector<std::pair<uint64_t, float>>& expected) {
    std::vector<std::pair<uint64_t, float>> found;
    found.reserve(list.size());
    for (const auto& entry : list) found.emplace_back(entry.id(), entry.distance());
    CHECK(found == expected);
  };

  // Each query gives three candidates for a top_k of 1.
  REQUIRE(execute().ok());
  check(response.dense(), {{2, 1.0F}, {4, 3.0F}, {6, 5.0F}});
  check(response.sparse(), {{8, 16.0F}, {6, 12.0F}, {4, 8.0F}});
  REQUIRE_EQ(response.text_size(), 1);
  CHECK_EQ(response.text(0).id(), 6);
  CHECK_GT(response.text(0).distance(), 0.0F);
  CHECK_EQ(response.metadata_size(), 4);
  CHECK_EQ(response.metadata().at(8).fields().at("text").string_value(), "word8");

  // A query with weight 0 gives none.
  query.set_vector_weight(0.0F);
  query.set_return_metadata(false);
  REQUIRE(execute().ok());
  CHECK_EQ(response.dense_size(), 0);
  CHECK_EQ(response.sparse_size(), 3);
  CHECK_EQ(response.metadata_size(), 0);

  query.mutable_query_vector()->set_dimension(3);
  query.mutable_query_vector()->add_values(0.0F);
  CHECK_EQ(execute().error_code(), grpc::StatusCode::INVALID_ARGUMENT);
  query.clear_query_vector();
  query.set_filter("text = ");
  CHECK_EQ(execute().error_code(), grpc::StatusCode::INVALID_ARGUMENT);
  query.clear_filter();
  request.set_shard_id(2);
  CHECK_EQ(execute().error_code(), grpc::StatusCode::NOT_FOUND);
}

// ============================================================================
// 4. Health Monitoring Tests
// ============================================================================

TEST_CASE_FIXTURE(InternalServiceRpcTest, "Heartbeat_UpdatesRegistry") {
  // Send heartbeat for a new node
  {
    grpc::ServerContext ctx;
    proto::internal::HeartbeatRequest request;
    auto* info = request.mutable_node_info();
    info->set_node_id(20);
    info->set_node_type(proto::internal::NodeType::NODE_TYPE_QUERY_NODE);
    info->set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
    info->set_grpc_address("localhost:50070");
    proto::internal::HeartbeatResponse response;

    auto status = service_->Heartbeat(&ctx, &request, &response);
    REQUIRE(status.ok());
  }

  // Verify node was added to the registry
  RegisteredNode node;
  bool found = node_registry_->GetNode(20, &node);
  CHECK(found);
  CHECK_EQ(node.info.node_id(), 20);
  CHECK_EQ(node.info.node_type(), proto::internal::NodeType::NODE_TYPE_QUERY_NODE);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "Heartbeat_ReturnsAssignedShards") {
  // Assign shards
  (void)shard_manager_->SetPrimaryNode(core::MakeShardId(1), core::MakeNodeId(30));
  (void)shard_manager_->SetPrimaryNode(core::MakeShardId(3), core::MakeNodeId(30));

  grpc::ServerContext ctx;
  proto::internal::HeartbeatRequest request;
  auto* info = request.mutable_node_info();
  info->set_node_id(30);
  info->set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  info->set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  proto::internal::HeartbeatResponse response;

  auto status = service_->Heartbeat(&ctx, &request, &response);

  CHECK(status.ok());
  CHECK(response.acknowledged());
  // The node has 2 shard assignments (primary for shard 1 and 3)
  CHECK(response.shard_primaries_size() >= 2);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "GetClusterHealth_Healthy") {
  // Register healthy nodes
  proto::internal::NodeInfo n1;
  n1.set_node_id(40);
  n1.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  n1.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  node_registry_->UpdateNode(n1);

  proto::internal::NodeInfo n2;
  n2.set_node_id(41);
  n2.set_node_type(proto::internal::NodeType::NODE_TYPE_QUERY_NODE);
  n2.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  node_registry_->UpdateNode(n2);

  grpc::ServerContext ctx;
  proto::internal::GetClusterHealthRequest request;
  proto::internal::GetClusterHealthResponse response;

  auto status = service_->GetClusterHealth(&ctx, &request, &response);

  CHECK(status.ok());
  CHECK_EQ(response.cluster_status(), "healthy");
  // Should include the healthy nodes we registered plus the one from fixture setup
  CHECK(response.nodes_size() >= 2);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "GetClusterHealth_Degraded") {
  // A registry with a short timeout and a fake clock, so that the test
  // decides which heartbeats are older than the timeout. The fake time is
  // declared before the registry, so it outlives it.
  auto now = std::chrono::steady_clock::time_point{} + std::chrono::hours(1);
  auto short_registry =
      std::make_shared<NodeRegistry>(std::chrono::milliseconds(1), [&now] { return now; });

  // Register three nodes
  proto::internal::NodeInfo n1;
  n1.set_node_id(50);
  n1.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  n1.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  short_registry->UpdateNode(n1);

  proto::internal::NodeInfo n2;
  n2.set_node_id(51);
  n2.set_node_type(proto::internal::NodeType::NODE_TYPE_QUERY_NODE);
  n2.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  short_registry->UpdateNode(n2);

  proto::internal::NodeInfo n3;
  n3.set_node_id(52);
  n3.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  n3.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  short_registry->UpdateNode(n3);

  // Let the timeout pass
  now += std::chrono::milliseconds(5);

  // Re-register two nodes to make them healthy again (healthy=2, failed=1)
  // The logic is: healthy_nodes > failed_nodes -> "degraded"
  short_registry->UpdateNode(n1);
  short_registry->UpdateNode(n3);

  // Create a service with the short-timeout registry
  auto degraded_service = std::make_unique<InternalService>(
      shard_manager_, segment_store_, nullptr,
      InternalServiceOptions{.node_registry = short_registry, .coordinator = coordinator_});

  grpc::ServerContext ctx;
  proto::internal::GetClusterHealthRequest request;
  proto::internal::GetClusterHealthResponse response;

  auto status = degraded_service->GetClusterHealth(&ctx, &request, &response);

  CHECK(status.ok());
  // Stats: healthy=2, failed=1 -> "degraded" (healthy > failed, but failed > 0)
  CHECK_EQ(response.cluster_status(), "degraded");
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "GetClusterHealth_CountsTheShards") {
  for (const uint32_t id : {1U, 2U}) {
    proto::internal::NodeInfo info;
    info.set_node_id(id);
    info.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
    info.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
    node_registry_->UpdateNode(info);
  }
  REQUIRE(coordinator_
              ->CreateCollection("docs", 4, core::MetricType::L2, core::IndexType::FLAT,
                                 /*replication_factor=*/1, /*num_shards=*/4)
              .ok());
  const auto health = [&] {
    grpc::ServerContext ctx;
    const proto::internal::GetClusterHealthRequest request;
    proto::internal::GetClusterHealthResponse response;
    REQUIRE(service_->GetClusterHealth(&ctx, &request, &response).ok());
    return response;
  };
  CHECK_EQ(health().total_shards(), 4);
  CHECK_EQ(health().healthy_shards(), 4);
  CHECK_EQ(health().draining_node_ids_size(), 0);

  grpc::ServerContext ctx;
  proto::internal::SetDrainingNodesRequest request;
  request.add_node_ids(1);
  request.add_node_ids(1);
  proto::internal::SetDrainingNodesResponse response;
  REQUIRE(service_->SetDrainingNodes(&ctx, &request, &response).ok());
  const auto draining = health();
  CHECK_EQ(draining.total_shards(), 4);
  CHECK_EQ(draining.healthy_shards(), 2);
  REQUIRE_EQ(draining.draining_node_ids_size(), 1);
  CHECK_EQ(draining.draining_node_ids(0), 1);
  // The node itself is ready.
  for (const auto& node : draining.nodes()) {
    CHECK_EQ(node.status(), proto::internal::NodeStatus::NODE_STATUS_READY);
  }
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "GetClusterHealth_NoRegistry") {
  // A node that is not a coordinator has no node registry.
  auto service_no_registry = std::make_unique<InternalService>(
      shard_manager_, segment_store_, nullptr, InternalServiceOptions{.coordinator = coordinator_});

  grpc::ServerContext ctx;
  proto::internal::GetClusterHealthRequest request;
  proto::internal::GetClusterHealthResponse response;

  auto status = service_no_registry->GetClusterHealth(&ctx, &request, &response);

  CHECK(status.ok());
  CHECK_EQ(response.cluster_status(), "healthy");
  CHECK_EQ(response.nodes_size(), 0);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "Only the leader answers from the registry") {
  test::SharedDocument group;
  const auto document = group.AddMember();
  coordinator_ = std::make_shared<Coordinator>(shard_manager_, node_registry_,
                                               CoordinatorOptions{.document = document});
  UseTracker(nullptr);
  group.Elect(document);
  REQUIRE(coordinator_
              ->CreateCollection("docs", 4, core::MetricType::L2, core::IndexType::FLAT,
                                 /*replication_factor=*/1)
              .ok());

  for (const bool leads : {true, false}) {
    CAPTURE(leads);
    if (!leads) group.StepDown();
    const auto expected = leads ? grpc::StatusCode::OK : grpc::StatusCode::UNAVAILABLE;
    grpc::ServerContext ctx;
    {
      proto::internal::GetShardAssignmentsResponse response;
      const proto::internal::GetShardAssignmentsRequest request;
      CHECK_EQ(service_->GetShardAssignments(&ctx, &request, &response).error_code(), expected);
    }
    {
      proto::internal::GetCollectionMetadataRequest request;
      request.set_collection_name("docs");
      proto::internal::GetCollectionMetadataResponse response;
      CHECK_EQ(service_->GetCollectionMetadata(&ctx, &request, &response).error_code(), expected);
    }
    {
      proto::internal::RouteQueryRequest request;
      request.set_collection_name("docs");
      proto::internal::RouteQueryResponse response;
      CHECK_EQ(service_->RouteQuery(&ctx, &request, &response).error_code(), expected);
    }
    {
      const proto::internal::GetClusterHealthRequest request;
      proto::internal::GetClusterHealthResponse response;
      CHECK_EQ(service_->GetClusterHealth(&ctx, &request, &response).error_code(), expected);
    }
    {
      const proto::internal::SetDrainingNodesRequest request;
      proto::internal::SetDrainingNodesResponse response;
      CHECK_EQ(service_->SetDrainingNodes(&ctx, &request, &response).error_code(), expected);
    }
    {
      // Every coordinator learns about the node.
      proto::internal::HeartbeatRequest request;
      request.mutable_node_info()->set_node_id(1);
      request.mutable_node_info()->set_node_type(proto::internal::NODE_TYPE_DATA_NODE);
      request.mutable_node_info()->set_status(leads ? proto::internal::NODE_STATUS_READY
                                                    : proto::internal::NODE_STATUS_DRAINING);
      proto::internal::HeartbeatResponse response;
      CHECK(service_->Heartbeat(&ctx, &request, &response).ok());
      CHECK(response.acknowledged());
      CHECK_EQ(response.shard_primaries_size(), leads ? 1 : 0);
      CHECK_EQ(node_registry_->GetDrainingNodes().empty(), leads);
    }
  }
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "A node without Raft refuses the membership RPCs") {
  grpc::ServerContext ctx;
  const auto refuses =
      [&]<typename Request, typename Response>(grpc::Status (InternalService::*method)(
          grpc::ServerContext*, const Request*, Response*)) {
        const Request request;
        Response response;
        return ((*service_).*method)(&ctx, &request, &response).error_code() ==
               grpc::StatusCode::FAILED_PRECONDITION;
      };
  CHECK(refuses(&InternalService::GetLeaderInfo));
  CHECK(refuses(&InternalService::JoinCluster));
  CHECK(refuses(&InternalService::RemovePeer));
  CHECK(refuses(&InternalService::GetRaftMembership));
  CHECK(refuses(&InternalService::TransferLeadership));
}

// ============================================================================
// Additional edge case tests
// ============================================================================

TEST_CASE_FIXTURE(InternalServiceRpcTest, "CreateSegment_ThenGetSegment_RoundTrip") {
  // Create a segment
  {
    grpc::ServerContext ctx;
    proto::internal::CreateSegmentRequest req;
    req.set_segment_id(600);
    req.set_collection_id(3);
    req.set_dimension(64);
    req.set_metric_type("COSINE");
    req.set_index_type("FLAT");
    proto::internal::CreateSegmentResponse resp;
    auto s = service_->CreateSegment(&ctx, &req, &resp);
    REQUIRE(s.ok());
    REQUIRE(resp.success());
  }

  // Get the segment and verify fields match
  {
    auto [status, parts] = FetchSegment(600);
    CHECK(status.ok());
    REQUIRE_EQ(parts.size(), 1);
    CHECK_EQ(parts[0].segment_info().segment_id(), 600);
    CHECK_EQ(parts[0].segment_info().collection_id(), 3);
    CHECK_EQ(parts[0].segment_info().vector_count(), 0);
  }
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "CreateSegment_ThenDelete_ThenGetFails") {
  // Create
  {
    grpc::ServerContext ctx;
    proto::internal::CreateSegmentRequest req;
    req.set_segment_id(700);
    req.set_collection_id(1);
    req.set_dimension(16);
    req.set_metric_type("L2");
    req.set_index_type("FLAT");
    proto::internal::CreateSegmentResponse resp;
    auto s = service_->CreateSegment(&ctx, &req, &resp);
    REQUIRE(s.ok());
    REQUIRE(resp.success());
  }

  // Delete
  {
    grpc::ServerContext ctx;
    proto::internal::DeleteSegmentRequest req;
    req.set_segment_id(700);
    proto::internal::DeleteSegmentResponse resp;
    auto s = service_->DeleteSegment(&ctx, &req, &resp);
    REQUIRE(s.ok());
    REQUIRE(resp.success());
    CHECK(resp.message().find("deleted successfully") != std::string::npos);
  }

  // Get should now fail
  {
    auto s = FetchSegment(700).status;
    CHECK_FALSE(s.ok());
    CHECK_EQ(s.error_code(), grpc::StatusCode::NOT_FOUND);
  }
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "Heartbeat_ZeroNodeId_NoShards") {
  // A heartbeat with node_id=0 should still be acknowledged
  // but should not return shard primaries (the code checks node_id > 0)
  grpc::ServerContext ctx;
  proto::internal::HeartbeatRequest request;
  auto* info = request.mutable_node_info();
  info->set_node_id(0);
  info->set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  info->set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
  proto::internal::HeartbeatResponse response;

  auto status = service_->Heartbeat(&ctx, &request, &response);

  CHECK(status.ok());
  CHECK(response.acknowledged());
  CHECK_EQ(response.shard_primaries_size(), 0);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "CreateSegment_InvalidIndexType") {
  grpc::ServerContext ctx;
  proto::internal::CreateSegmentRequest request;
  request.set_segment_id(800);
  request.set_collection_id(1);
  request.set_dimension(128);
  request.set_metric_type("L2");
  request.set_index_type("NOT_AN_INDEX");
  proto::internal::CreateSegmentResponse response;

  auto status = service_->CreateSegment(&ctx, &request, &response);

  CHECK_FALSE(status.ok());
  CHECK_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "RouteQuery_WithShardAssignment") {
  // Full end-to-end route query: create collection, assign shards, route
  auto coll_result = coordinator_->CreateCollection("full_route_test", 64, core::MetricType::COSINE,
                                                    core::IndexType::HNSW, 1);
  REQUIRE(coll_result.ok());

  auto metadata = coordinator_->GetCollectionMetadata("full_route_test");
  REQUIRE(metadata.ok());
  for (const auto& sid : metadata->shard_ids) {
    (void)shard_manager_->SetPrimaryNode(sid, core::MakeNodeId(1));
  }

  grpc::ServerContext ctx;
  proto::internal::RouteQueryRequest request;
  request.set_collection_name("full_route_test");
  proto::internal::RouteQueryResponse response;

  auto status = service_->RouteQuery(&ctx, &request, &response);

  CHECK(status.ok());
  CHECK(response.collection_id() > 0);
  CHECK(response.target_shard_ids_size() > 0);
  CHECK(response.target_node_ids_size() == response.target_shard_ids_size());
  CHECK(response.target_node_addresses_size() == response.target_shard_ids_size());

  // The first target node should be node 1
  CHECK_EQ(response.target_node_ids(0), 1);
}

// ============================================================================
// Two-Phase Primary Swap Tests
// ============================================================================
//
// These cover the data-node-side PausePrimary / PreparePromote handlers
// in isolation: the fixture's service_ has no PrimaryTermTracker (it is
// optional), so each test gives the service its own tracker with
// UseTracker and observes the resulting state transitions.

TEST_CASE_FIXTURE(InternalServiceRpcTest, "PreparePromote_RecordsPrimaryAtTerm") {
  PrimaryTermTracker tracker;
  UseTracker(&tracker);

  grpc::ServerContext ctx;
  proto::internal::PreparePromoteRequest req;
  req.set_shard_id(7);
  req.set_new_term(3);
  proto::internal::PreparePromoteResponse resp;

  const auto before = std::chrono::system_clock::now();
  auto status = service_->PreparePromote(&ctx, &req, &resp);

  CHECK(status.ok());
  CHECK(resp.success());
  CHECK_GE(resp.first_version(), storage::Segment::VersionAt(before));
  CHECK_LE(resp.first_version(), storage::Segment::VersionAt(std::chrono::system_clock::now()));

  auto snap = tracker.Get(7);
  CHECK(snap.has_entry);
  CHECK(snap.is_primary);
  CHECK_EQ(snap.term, 3u);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "PreparePromote_IdempotentReplay") {
  PrimaryTermTracker tracker;
  UseTracker(&tracker);

  grpc::ServerContext ctx1, ctx2;
  proto::internal::PreparePromoteRequest req;
  req.set_shard_id(2);
  req.set_new_term(5);
  proto::internal::PreparePromoteResponse resp1, resp2;

  // First call promotes; second call at the same term must be idempotent OK.
  CHECK(service_->PreparePromote(&ctx1, &req, &resp1).ok());
  CHECK(resp1.success());
  CHECK(service_->PreparePromote(&ctx2, &req, &resp2).ok());
  CHECK(resp2.success());

  auto snap = tracker.Get(2);
  CHECK_EQ(snap.term, 5u);
  CHECK(snap.is_primary);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "PreparePromote_RejectsTermRegression") {
  PrimaryTermTracker tracker;
  UseTracker(&tracker);

  // First, promote at term 5.
  {
    grpc::ServerContext ctx;
    proto::internal::PreparePromoteRequest req;
    req.set_shard_id(3);
    req.set_new_term(5);
    proto::internal::PreparePromoteResponse resp;
    CHECK(service_->PreparePromote(&ctx, &req, &resp).ok());
  }

  // Now try to "promote" at a smaller term. The handler must reject:
  // term must be strictly greater than the recorded one to fire.
  grpc::ServerContext ctx;
  proto::internal::PreparePromoteRequest req;
  req.set_shard_id(3);
  req.set_new_term(4);
  proto::internal::PreparePromoteResponse resp;
  auto status = service_->PreparePromote(&ctx, &req, &resp);

  CHECK_FALSE(resp.success());
  CHECK_EQ(status.error_code(), grpc::StatusCode::FAILED_PRECONDITION);
  // Tracker state must remain at the larger term.
  CHECK_EQ(tracker.Get(3).term, 5u);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "PreparePromote_NewTermZeroRejected") {
  PrimaryTermTracker tracker;
  UseTracker(&tracker);

  grpc::ServerContext ctx;
  proto::internal::PreparePromoteRequest req;
  req.set_shard_id(1);
  req.set_new_term(0);  // invalid: term 0 is the "no entry" sentinel
  proto::internal::PreparePromoteResponse resp;
  auto status = service_->PreparePromote(&ctx, &req, &resp);

  CHECK_FALSE(resp.success());
  CHECK_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "PreparePromote_FailsClosedWithoutTracker") {
  // Default fixture leaves tracker null. The handler must surface
  // FAILED_PRECONDITION rather than crash, so a misrouted RPC sent to
  // a non-data-node host gives a useful error.
  grpc::ServerContext ctx;
  proto::internal::PreparePromoteRequest req;
  req.set_shard_id(0);
  req.set_new_term(1);
  proto::internal::PreparePromoteResponse resp;
  auto status = service_->PreparePromote(&ctx, &req, &resp);

  CHECK_FALSE(resp.success());
  CHECK_EQ(status.error_code(), grpc::StatusCode::FAILED_PRECONDITION);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "PausePrimary_DemoteToNotPrimary") {
  PrimaryTermTracker tracker;
  UseTracker(&tracker);

  // Set up: this node is primary at term 4.
  CHECK(tracker.RecordPrimary(11, 4));

  // Coordinator pauses us before promoting another node to term 5.
  grpc::ServerContext ctx;
  proto::internal::PausePrimaryRequest req;
  req.set_shard_id(11);
  req.set_new_term(5);
  req.set_new_primary_node_id(42);
  proto::internal::PausePrimaryResponse resp;

  auto status = service_->PausePrimary(&ctx, &req, &resp);

  CHECK(status.ok());
  CHECK(resp.success());

  auto snap = tracker.Get(11);
  CHECK(snap.has_entry);
  CHECK_FALSE(snap.is_primary);
  // Tracker stamps last_known_term = new_term - 1; subsequent stale
  // writes tagged with term ≤ 4 are still rejected.
  CHECK_EQ(snap.term, 4u);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "PausePrimary_ReplaySafe") {
  PrimaryTermTracker tracker;
  UseTracker(&tracker);

  CHECK(tracker.RecordPrimary(8, 2));

  proto::internal::PausePrimaryRequest req;
  req.set_shard_id(8);
  req.set_new_term(3);
  req.set_new_primary_node_id(99);

  // Two consecutive PausePrimary calls (e.g. coordinator retried after a
  // transient timeout) must both succeed without corrupting state.
  for (int i = 0; i < 2; ++i) {
    grpc::ServerContext ctx;
    proto::internal::PausePrimaryResponse resp;
    auto status = service_->PausePrimary(&ctx, &req, &resp);
    CHECK(status.ok());
    CHECK(resp.success());
  }

  CHECK_FALSE(tracker.Get(8).is_primary);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "PausePrimary waits for the running writes") {
  PrimaryTermTracker tracker;
  CHECK(tracker.RecordPrimary(8, 2));
  auto write = tracker.BeginWrite(8, 2);

  proto::internal::PausePrimaryRequest req;
  req.set_shard_id(8);
  req.set_new_term(3);
  grpc::ServerContext ctx;
  proto::internal::PausePrimaryResponse resp;
  SUBCASE("and succeeds after their end") {
    UseTracker(&tracker);
    std::thread writer([&] {
      // The write ends only after the pause began.
      CHECK(test::WaitFor([&] { return !tracker.Get(8).is_primary; }, std::chrono::seconds(30)));
      write.running = {};
    });
    CHECK(service_->PausePrimary(&ctx, &req, &resp).ok());
    writer.join();
    CHECK(resp.success());
  }
  SUBCASE("and fails when one does not end") {
    UseTracker(&tracker, std::chrono::milliseconds(10));
    CHECK(service_->PausePrimary(&ctx, &req, &resp).ok());
    CHECK_FALSE(resp.success());
  }
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "PausePrimary fails on a primary at a newer term") {
  PrimaryTermTracker tracker;
  UseTracker(&tracker);
  CHECK(tracker.RecordPrimary(8, 5));

  proto::internal::PausePrimaryRequest req;
  req.set_shard_id(8);
  req.set_new_term(3);
  grpc::ServerContext ctx;
  proto::internal::PausePrimaryResponse resp;
  CHECK(service_->PausePrimary(&ctx, &req, &resp).ok());
  CHECK_FALSE(resp.success());
  CHECK(tracker.Get(8).is_primary);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "PausePrimary_NewTermZeroRejected") {
  PrimaryTermTracker tracker;
  UseTracker(&tracker);

  grpc::ServerContext ctx;
  proto::internal::PausePrimaryRequest req;
  req.set_shard_id(0);
  req.set_new_term(0);
  proto::internal::PausePrimaryResponse resp;
  auto status = service_->PausePrimary(&ctx, &req, &resp);

  CHECK_FALSE(resp.success());
  CHECK_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
}

TEST_CASE_FIXTURE(InternalServiceRpcTest, "PausePrimary_FailsClosedWithoutTracker") {
  // Default fixture: tracker is null. Hard-fail.
  grpc::ServerContext ctx;
  proto::internal::PausePrimaryRequest req;
  req.set_shard_id(0);
  req.set_new_term(1);
  proto::internal::PausePrimaryResponse resp;
  auto status = service_->PausePrimary(&ctx, &req, &resp);

  CHECK_FALSE(resp.success());
  CHECK_EQ(status.error_code(), grpc::StatusCode::FAILED_PRECONDITION);
}

// ============================================================================
// RestoreShard
// ============================================================================

// Calls `on_add` before each segment that a restore adds.
class HookedSegmentStore : public storage::SegmentManager {
 public:
  using SegmentManager::SegmentManager;

  std::function<void()> on_add;

  absl::Status AddReplicatedSegment(std::unique_ptr<storage::Segment> segment) override {
    if (on_add) on_add();
    return SegmentManager::AddReplicatedSegment(std::move(segment));
  }
};

// A data node that is the primary of shard 0 at term 2, with a backup of two
// vectors and an empty collection for the restore.
class RestoreShardTest : public InternalServiceRpcTest {
 public:
  RestoreShardTest() {
    service_.reset();
    auto store =
        std::make_shared<HookedSegmentStore>(tmp_dir_.str() + "/node", index_factory_.get());
    hooked_store_ = store.get();
    query_executor_ = std::make_shared<compute::QueryExecutor>(
        *store, nullptr, std::make_shared<compute::QueryCache>());
    segment_store_ = std::move(store);

    for (const auto collection : {source_, target_}) {
      REQUIRE(segment_store_
                  ->CreateSegmentWithId(core::ShardSegmentId(collection, 0), collection, 8,
                                        core::MetricType::L2, core::IndexType::FLAT)
                  .ok());
    }
    REQUIRE(segment_store_
                ->WriteVectors(core::ShardSegmentId(source_, 0), vectors_,
                               gvdb::test::SequentialIds(vectors_.size(), 1))
                .ok());

    storage::BackupManagerOptions backup;
    backup.default_object_store = &objects_;
    backup.s3_bucket = "bucket";
    backup.flushed_segments_root = tmp_dir_.str() + "/node";
    backup.tmp_dir = tmp_dir_.str() + "/backup";
    storage::BackupManager backups(std::move(backup));
    const auto id = backups.StartBackupLocal(
        "source", source_, 8, core::MetricType::L2, core::IndexType::FLAT, /*num_shards=*/1,
        storage::S3BackupTarget{"bucket", ""}, segment_store_, "backup-1");
    REQUIRE(id.ok());
    REQUIRE(gvdb::test::WaitFor(
        [&] { return backups.GetStatus(*id)->state == storage::BackupState::COMPLETED; }));

    storage::RestoreManagerOptions restore;
    restore.default_object_store = &objects_;
    restore.s3_bucket = "bucket";
    restore.staging_dir = tmp_dir_.str() + "/restore";
    CHECK(tracker_.RecordPrimary(0, 2));
    service_ = std::make_unique<InternalService>(
        shard_manager_, segment_store_, query_executor_,
        InternalServiceOptions{
            .restore_manager = std::make_shared<storage::RestoreManager>(std::move(restore)),
            .primary_term_tracker = &tracker_});
  }

  grpc::Status RestoreShard() {
    proto::internal::RestoreShardRequest request;
    request.set_backup_id("backup-1");
    request.set_target_collection_id(core::ToUInt32(target_));
    request.set_shard_id(0);
    request.mutable_source()->mutable_s3()->set_bucket("bucket");
    grpc::ServerContext context;
    proto::internal::RestoreShardResponse response;
    return service_->RestoreShard(&context, &request, &response);
  }

  // The number of vectors that a search in the restored collection finds.
  size_t Found() {
    const auto found = query_executor_->Search(target_, vectors_[0], 10);
    REQUIRE(found.ok());
    return found->entries.size();
  }

 protected:
  const core::CollectionId source_ = core::MakeCollectionId(4);
  const core::CollectionId target_ = core::MakeCollectionId(5);
  const std::vector<core::Vector> vectors_ = gvdb::test::RandomVectors(2, 8, 1);
  gvdb::test::HookedObjectStore objects_;
  PrimaryTermTracker tracker_;
  HookedSegmentStore* hooked_store_ = nullptr;  // segment_store_
};

TEST_CASE_FIXTURE(RestoreShardTest, "A restore adds no segment after a pause of the primary") {
  // The pause comes while the restore downloads the files of the segment.
  objects_.on_download = [&](const std::string& /*key*/) {
    proto::internal::PausePrimaryRequest request;
    request.set_shard_id(0);
    request.set_new_term(3);
    grpc::ServerContext context;
    proto::internal::PausePrimaryResponse response;
    CHECK(service_->PausePrimary(&context, &request, &response).ok());
    CHECK(response.success());
    return absl::OkStatus();
  };
  CHECK_EQ(RestoreShard().error_code(), grpc::StatusCode::ABORTED);
  REQUIRE_EQ(segment_store_->GetCollectionSegments(target_).size(), 1);
  CHECK_EQ(segment_store_->GetSegment(core::ShardSegmentId(target_, 0)).value()->GetVectorCount(),
           0);
}

TEST_CASE_FIXTURE(RestoreShardTest, "A pause waits for the segment that a restore adds") {
  bool waits = false;
  hooked_store_->on_add = [&] { waits = !tracker_.WaitForWrites(0, std::chrono::milliseconds(0)); };
  const auto status = RestoreShard();
  INFO(status.error_message());
  REQUIRE(status.ok());
  CHECK(waits);
  CHECK(tracker_.WaitForWrites(0, std::chrono::milliseconds(0)));
}

TEST_CASE_FIXTURE(RestoreShardTest, "A search after the restore of a shard finds its data") {
  // The cache keeps this result.
  CHECK_EQ(Found(), 0);
  REQUIRE(RestoreShard().ok());
  CHECK_EQ(Found(), vectors_.size());
}

}  // namespace
