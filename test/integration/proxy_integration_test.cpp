// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Integration test: full flow through proxy -> coordinator + data nodes

#include <doctest/doctest.h>
#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <initializer_list>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "cluster/coordinator/coordinator.h"
#include "cluster/coordinator/internal_client.h"
#include "cluster/coordinator/node_registry.h"
#include "cluster/datanode/primary_term_tracker.h"
#include "cluster/shard_manager.h"
#include "compute/query_executor.h"
#include "index/index_factory.h"
#include "service/internal/internal_service.h"
#include "service/proxy/proxy_service.h"
#include "service/vectordb/collection_resolver.h"
#include "service/vectordb/coordinator_service.h"
#include "service/vectordb/vectordb_service.h"
#include "storage/import/bulk_importer.h"
#include "storage/objstore/object_store.h"
#include "storage/segment/segment_manager.h"
#include "support/cluster_tls.h"
#include "support/npy.h"
#include "support/temp_dir.h"
#include "support/wait.h"
#include "vectordb.grpc.pb.h"

namespace gvdb::test {

namespace {

// Starts a server on a free local port with the given services and the
// 256 MB message limits of the production servers. Sets *address to
// "localhost:<port>".
std::unique_ptr<grpc::Server> StartServer(std::initializer_list<grpc::Service*> services,
                                          std::string* address) {
  grpc::ServerBuilder builder;
  int port = 0;
  builder.AddListeningPort("localhost:0", gvdb::test::ClusterTls()->ServerCredentials(), &port);
  for (auto* service : services) {
    builder.RegisterService(service);
  }
  builder.SetMaxReceiveMessageSize(256 * 1024 * 1024);
  builder.SetMaxSendMessageSize(256 * 1024 * 1024);
  auto server = builder.BuildAndStart();
  REQUIRE_NE(server, nullptr);
  REQUIRE_GT(port, 0);
  *address = "localhost:" + std::to_string(port);
  return server;
}

}  // namespace

class ProxyIntegrationTest {
 public:
  explicit ProxyIntegrationTest(int data_nodes = 1) {
    index_factory_ = std::make_unique<index::IndexFactory>();

    // --- Step 1: Start coordinator first (data node needs its address) ---
    shard_manager_ = std::make_shared<cluster::ShardManager>(8);
    node_registry_ = std::make_shared<cluster::NodeRegistry>(std::chrono::seconds(30));

    coord_segment_store_ = std::make_shared<storage::SegmentManager>(
        (dir_ / "coordinator").string(), index_factory_.get());
    coord_query_executor_ = std::make_shared<compute::QueryExecutor>(*coord_segment_store_);

    // The client factory lets CreateCollection send CreateSegment to the
    // data node that step 3 registers.
    auto client_factory =
        std::make_shared<cluster::GrpcInternalServiceClientFactory>(gvdb::test::ClusterTls());
    coordinator_ = std::make_shared<cluster::Coordinator>(
        shard_manager_, node_registry_,
        cluster::CoordinatorOptions{.client_factory = client_factory});

    coord_internal_service_ = std::make_unique<service::InternalService>(
        shard_manager_, coord_segment_store_, coord_query_executor_,
        service::InternalServiceOptions{.node_registry = node_registry_,
                                        .coordinator = coordinator_});

    coord_vectordb_service_ =
        std::make_unique<service::CoordinatorService>(coordinator_, coord_query_executor_);

    coord_server_ = StartServer({coord_internal_service_.get(), coord_vectordb_service_.get()},
                                &coord_address_);

    // --- Step 2: Start the data nodes and register them with the coordinator ---
    for (int i = 0; i < data_nodes; ++i) {
      data_nodes_.push_back(StartDataNode(static_cast<uint32_t>(100 + i)));
    }

    // --- Step 3: Start the query node, which holds no segments ---
    query_segment_store_ = std::make_shared<storage::SegmentManager>((dir_ / "query_node").string(),
                                                                     index_factory_.get());
    query_service_ = std::make_unique<service::VectorDBService>(
        query_segment_store_, std::make_shared<compute::QueryExecutor>(*query_segment_store_),
        service::MakeCachedCoordinatorResolver(coord_address_, *gvdb::test::ClusterTls()),
        service::VectorDBServiceOptions{.fan_out_tls = gvdb::test::ClusterTls()});
    query_server_ = StartServer({query_service_.get()}, &query_address_);

    // --- Step 4: Start proxy ---
    proxy_service_ = std::make_unique<service::ProxyService>(coord_address_, query_address_,
                                                             gvdb::test::ClusterTls());
    proxy_server_ = StartServer({proxy_service_.get()}, &proxy_address_);

    // Client connects to proxy
    auto channel = gvdb::test::ClusterTls()->MakeChannel(proxy_address_);
    client_ = proto::VectorDBService::NewStub(channel);
  }

  ~ProxyIntegrationTest() {
    // Close every client channel before the server that it dials. A
    // graceful server shutdown waits until each open client connection
    // answers the server's GOAWAY, and on macOS an idle in-process channel
    // answers only at gRPC's next client backup poll (every 5 s).
    client_.reset();
    proxy_server_->Shutdown();
    proxy_server_.reset();
    proxy_service_.reset();  // Its channels dial every other node.
    query_server_->Shutdown();
    query_server_.reset();
    query_service_.reset();  // Its channels dial the coordinator and the data nodes.

    // The coordinator and the data node dial each other: the coordinator's
    // clients dial the data node, and the data node's resolver dials the
    // coordinator. A deadline that has passed makes the coordinator close
    // its connections at once instead of waiting for the data node's
    // channel. No call is running at this point, so none is cancelled.
    coord_server_->Shutdown(std::chrono::system_clock::now());
    coord_server_.reset();
    coord_vectordb_service_.reset();
    coord_internal_service_.reset();
    coordinator_.reset();  // Its clients dial the data nodes.
    for (auto& node : data_nodes_) {
      node->server->Shutdown();
      node->server.reset();
    }
  }

  // A data node with InternalService for CreateSegment and VectorDBService
  // for the reads and the writes.
  struct DataNode {
    cluster::PrimaryTermTracker primary_terms;
    std::shared_ptr<storage::ISegmentStore> segment_store;
    std::shared_ptr<compute::QueryExecutor> query_executor;
    std::shared_ptr<storage::BulkImporter> bulk_importer;
    std::unique_ptr<service::InternalService> internal_service;
    std::unique_ptr<service::VectorDBService> vectordb_service;
    std::unique_ptr<grpc::Server> server;
    std::string address;
  };

  std::unique_ptr<DataNode> StartDataNode(uint32_t node_id) {
    const std::string name = "data_node_" + std::to_string(node_id);
    auto node = std::make_unique<DataNode>();
    node->segment_store =
        std::make_shared<storage::SegmentManager>((dir_ / name).string(), index_factory_.get());
    node->query_executor = std::make_shared<compute::QueryExecutor>(*node->segment_store);
    node->internal_service = std::make_unique<service::InternalService>(
        std::make_shared<cluster::ShardManager>(8), node->segment_store, node->query_executor,
        service::InternalServiceOptions{.primary_term_tracker = &node->primary_terms});

    // The data node runs server-side imports from an in-memory object store.
    node->bulk_importer = std::make_shared<storage::BulkImporter>(
        node->segment_store, &object_store_, (dir_ / (name + "_import_tmp")).string());

    // The CachedCoordinatorResolver resolves the collection names.
    node->vectordb_service = std::make_unique<service::VectorDBService>(
        node->segment_store, node->query_executor,
        service::MakeCachedCoordinatorResolver(coord_address_, *gvdb::test::ClusterTls()),
        service::VectorDBServiceOptions{.bulk_importer = node->bulk_importer,
                                        .primary_term_tracker = &node->primary_terms});
    node->server =
        StartServer({node->internal_service.get(), node->vectordb_service.get()}, &node->address);

    proto::internal::NodeInfo info;
    info.set_node_id(node_id);
    info.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
    info.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
    info.set_grpc_address(node->address);
    node_registry_->UpdateNode(info);
    return node;
  }

  ScopedTempDir dir_{"gvdb_proxy_integration"};
  std::unique_ptr<index::IndexFactory> index_factory_;

  std::shared_ptr<cluster::ShardManager> shard_manager_;
  std::shared_ptr<cluster::NodeRegistry> node_registry_;
  std::shared_ptr<cluster::Coordinator> coordinator_;

  std::shared_ptr<storage::ISegmentStore> coord_segment_store_;
  std::shared_ptr<compute::QueryExecutor> coord_query_executor_;
  std::unique_ptr<service::InternalService> coord_internal_service_;
  std::unique_ptr<service::CoordinatorService> coord_vectordb_service_;
  std::unique_ptr<grpc::Server> coord_server_;
  std::string coord_address_;

  storage::InMemoryObjectStore object_store_;
  std::vector<std::unique_ptr<DataNode>> data_nodes_;

  std::shared_ptr<storage::ISegmentStore> query_segment_store_;
  std::unique_ptr<service::VectorDBService> query_service_;
  std::unique_ptr<grpc::Server> query_server_;
  std::string query_address_;

  std::unique_ptr<service::ProxyService> proxy_service_;
  std::unique_ptr<grpc::Server> proxy_server_;
  std::string proxy_address_;

  std::unique_ptr<proto::VectorDBService::Stub> client_;
};

TEST_CASE_FIXTURE(ProxyIntegrationTest, "FullWorkflowThroughProxy") {
  // 1. Create collection via proxy -> coordinator -> CreateSegment on data node
  {
    proto::CreateCollectionRequest req;
    req.set_collection_name("proxy_workflow");
    req.set_dimension(4);
    req.set_metric(proto::CreateCollectionRequest::L2);
    req.set_index_type(proto::CreateCollectionRequest::FLAT);

    proto::CreateCollectionResponse resp;
    grpc::ClientContext ctx;
    auto status = client_->CreateCollection(&ctx, req, &resp);
    INFO("CreateCollection failed: " << status.error_message());
    REQUIRE(status.ok());
    CHECK_GT(resp.collection_id(), 0);
  }

  // 2. Insert vectors via proxy -> data node
  {
    proto::InsertRequest req;
    req.set_collection_name("proxy_workflow");

    for (int i = 1; i <= 5; ++i) {
      auto* vec = req.add_vectors();
      vec->set_id(i);
      auto* v = vec->mutable_vector();
      v->set_dimension(4);
      v->add_values(static_cast<float>(i));
      v->add_values(0.0f);
      v->add_values(0.0f);
      v->add_values(0.0f);
    }

    proto::InsertResponse resp;
    grpc::ClientContext ctx;
    auto status = client_->Insert(&ctx, req, &resp);
    INFO("Insert failed: " << status.error_message());
    REQUIRE(status.ok());
    CHECK_EQ(resp.inserted_count(), 5);
  }

  // 3. Search via proxy -> data node
  {
    proto::SearchRequest req;
    req.set_collection_name("proxy_workflow");
    req.set_top_k(3);
    auto* query = req.mutable_query_vector();
    query->set_dimension(4);
    query->add_values(1.0f);
    query->add_values(0.0f);
    query->add_values(0.0f);
    query->add_values(0.0f);

    proto::SearchResponse resp;
    grpc::ClientContext ctx;
    auto status = client_->Search(&ctx, req, &resp);
    INFO("Search failed: " << status.error_message());
    REQUIRE(status.ok());
    CHECK_GT(resp.results_size(), 0);
    CHECK_EQ(resp.results(0).id(), 1);
  }

  // 4. List collections via proxy -> coordinator
  {
    proto::ListCollectionsRequest req;
    proto::ListCollectionsResponse resp;
    grpc::ClientContext ctx;
    auto status = client_->ListCollections(&ctx, req, &resp);
    INFO(status.error_message());
    REQUIRE(status.ok());
    CHECK_GE(resp.collections_size(), 1);
  }

  // 5. Drop collection via proxy -> coordinator
  {
    proto::DropCollectionRequest req;
    req.set_collection_name("proxy_workflow");
    proto::DropCollectionResponse resp;
    grpc::ClientContext ctx;
    auto status = client_->DropCollection(&ctx, req, &resp);
    INFO(status.error_message());
    REQUIRE(status.ok());
  }
}

// The data node keeps the metadata of the collections that it served.
// After a drop and a create with the same name, the name is another
// collection, with another id and here another dimension. Every call must
// reach the new collection.
TEST_CASE_FIXTURE(ProxyIntegrationTest,
                  "A collection that is dropped and created again works "
                  "through the proxy") {
  auto create = [&](uint32_t dimension) {
    proto::CreateCollectionRequest req;
    req.set_collection_name("recreated");
    req.set_dimension(dimension);
    req.set_metric(proto::CreateCollectionRequest::L2);
    req.set_index_type(proto::CreateCollectionRequest::FLAT);
    proto::CreateCollectionResponse resp;
    grpc::ClientContext ctx;
    return client_->CreateCollection(&ctx, req, &resp);
  };
  // Vector `id` is (id, 0, 0, ...).
  auto vector = [](uint64_t id, uint32_t dimension) {
    proto::Vector v;
    v.set_dimension(dimension);
    v.add_values(static_cast<float>(id));
    for (uint32_t i = 1; i < dimension; ++i) v.add_values(0.0F);
    return v;
  };
  auto insert = [&](std::initializer_list<uint64_t> ids, uint32_t dimension) {
    proto::InsertRequest req;
    req.set_collection_name("recreated");
    for (uint64_t id : ids) {
      auto* entry = req.add_vectors();
      entry->set_id(id);
      *entry->mutable_vector() = vector(id, dimension);
    }
    proto::InsertResponse resp;
    grpc::ClientContext ctx;
    return client_->Insert(&ctx, req, &resp);
  };

  REQUIRE(create(4).ok());
  {
    auto status = insert({1, 2, 3}, 4);
    INFO(status.error_message());
    REQUIRE(status.ok());
  }
  // The data node now has the first collection in its cache.
  {
    proto::GetRequest req;
    req.set_collection_name("recreated");
    req.add_ids(1);
    proto::GetResponse resp;
    grpc::ClientContext ctx;
    REQUIRE(client_->Get(&ctx, req, &resp).ok());
    REQUIRE_EQ(resp.vectors_size(), 1);
  }

  {
    proto::DropCollectionRequest req;
    req.set_collection_name("recreated");
    proto::DropCollectionResponse resp;
    grpc::ClientContext ctx;
    REQUIRE(client_->DropCollection(&ctx, req, &resp).ok());
  }
  REQUIRE(create(8).ok());

  {
    auto status = insert({10, 11, 12}, 8);
    INFO(status.error_message());
    CHECK(status.ok());
  }
  {
    proto::GetRequest req;
    req.set_collection_name("recreated");
    req.add_ids(10);
    req.add_ids(1);
    proto::GetResponse resp;
    grpc::ClientContext ctx;
    auto status = client_->Get(&ctx, req, &resp);
    INFO(status.error_message());
    CHECK(status.ok());
    REQUIRE_EQ(resp.vectors_size(), 1);
    CHECK_EQ(resp.vectors(0).id(), 10);
  }
  {
    proto::SearchRequest req;
    req.set_collection_name("recreated");
    req.set_top_k(3);
    *req.mutable_query_vector() = vector(11, 8);
    proto::SearchResponse resp;
    grpc::ClientContext ctx;
    auto status = client_->Search(&ctx, req, &resp);
    INFO(status.error_message());
    CHECK(status.ok());
    REQUIRE_GT(resp.results_size(), 0);
    CHECK_EQ(resp.results(0).id(), 11);
  }
}

// The proxy sends an import to the data node of the collection. The status
// call carries only the import id, which names the collection.
TEST_CASE_FIXTURE(ProxyIntegrationTest, "A server-side bulk import works through the proxy") {
  {
    proto::CreateCollectionRequest req;
    req.set_collection_name("imported");
    req.set_dimension(4);
    req.set_metric(proto::CreateCollectionRequest::L2);
    req.set_index_type(proto::CreateCollectionRequest::FLAT);
    proto::CreateCollectionResponse resp;
    grpc::ClientContext ctx;
    REQUIRE(client_->CreateCollection(&ctx, req, &resp).ok());
  }
  // Row r is (r, r, r, r). The importer gives row r the id r + 1.
  constexpr size_t kRows = 20;
  REQUIRE(object_store_
              .PutObject("data/vectors.npy", BuildNpy(kRows, 4,
                                                      [](size_t row, size_t /*column*/) {
                                                        return static_cast<float>(row);
                                                      }))
              .ok());

  std::string import_id;
  {
    proto::BulkImportRequest req;
    req.set_collection_name("imported");
    req.set_source_uri("s3://bucket/data/vectors.npy");
    proto::BulkImportResponse resp;
    grpc::ClientContext ctx;
    auto status = client_->BulkImport(&ctx, req, &resp);
    INFO(status.error_message());
    REQUIRE(status.ok());
    import_id = resp.import_id();
  }

  proto::GetImportStatusResponse import_status;
  REQUIRE(WaitFor([&] {
    proto::GetImportStatusRequest req;
    req.set_import_id(import_id);
    grpc::ClientContext ctx;
    import_status.Clear();
    return client_->GetImportStatus(&ctx, req, &import_status).ok() &&
           import_status.state() != proto::IMPORT_PENDING &&
           import_status.state() != proto::IMPORT_RUNNING;
  }));
  INFO(import_status.error_message());
  REQUIRE_EQ(import_status.state(), proto::IMPORT_COMPLETED);
  CHECK_EQ(import_status.imported_vectors(), kRows);

  {
    proto::GetRequest req;
    req.set_collection_name("imported");
    req.add_ids(1);
    req.add_ids(kRows);
    proto::GetResponse resp;
    grpc::ClientContext ctx;
    REQUIRE(client_->Get(&ctx, req, &resp).ok());
    CHECK_EQ(resp.vectors_size(), 2);
  }

  // A cancel of a finished job is accepted and changes nothing.
  {
    proto::CancelImportRequest req;
    req.set_import_id(import_id);
    proto::CancelImportResponse resp;
    grpc::ClientContext ctx;
    auto status = client_->CancelImport(&ctx, req, &resp);
    INFO(status.error_message());
    CHECK(status.ok());
  }
  {
    proto::GetImportStatusRequest req;
    req.set_import_id(import_id);
    grpc::ClientContext ctx;
    REQUIRE(client_->GetImportStatus(&ctx, req, &import_status).ok());
    CHECK_EQ(import_status.state(), proto::IMPORT_COMPLETED);
  }
}

TEST_CASE_FIXTURE(ProxyIntegrationTest, "The proxy passes on a reply of several megabytes") {
  // 6 MB of vectors. The gRPC default allows 4 MB in one message.
  constexpr int kDimension = 1024;
  constexpr int kVectors = 1500;
  {
    proto::CreateCollectionRequest req;
    req.set_collection_name("large_reply");
    req.set_dimension(kDimension);
    req.set_metric(proto::CreateCollectionRequest::L2);
    req.set_index_type(proto::CreateCollectionRequest::FLAT);
    proto::CreateCollectionResponse resp;
    grpc::ClientContext ctx;
    REQUIRE(client_->CreateCollection(&ctx, req, &resp).ok());
  }
  proto::GetRequest get;
  get.set_collection_name("large_reply");
  {
    proto::InsertRequest req;
    req.set_collection_name("large_reply");
    for (int id = 1; id <= kVectors; ++id) {
      auto* vector = req.add_vectors();
      vector->set_id(id);
      vector->mutable_vector()->set_dimension(kDimension);
      vector->mutable_vector()->mutable_values()->Resize(kDimension, static_cast<float>(id));
      get.add_ids(id);
    }
    proto::InsertResponse resp;
    grpc::ClientContext ctx;
    auto status = client_->Insert(&ctx, req, &resp);
    INFO("Insert: " << status.error_message());
    REQUIRE(status.ok());
  }
  proto::GetResponse resp;
  grpc::ClientContext ctx;
  auto status = client_->Get(&ctx, get, &resp);
  INFO("Get: " << status.error_message());
  REQUIRE(status.ok());
  CHECK_EQ(resp.vectors_size(), kVectors);
}

// A collection of four shards on two data nodes. Vector `id` is
// (id, 0, 0, 0) in shard id % 4, with the text "word<id>".
class ShardedProxyTest : public ProxyIntegrationTest {
 public:
  static constexpr uint32_t kShards = 4;
  static constexpr uint64_t kVectors = 40;

  explicit ShardedProxyTest(uint32_t replication_factor = 1) : ProxyIntegrationTest(2) {
    const auto created = Create("sharded", replication_factor);
    INFO(created.error_message());
    REQUIRE(created.ok());
    // Each node has some of the shards, so no node has every vector.
    for (const auto& node : data_nodes_) {
      const auto segments = node->segment_store->ListSegments().size();
      REQUIRE_GT(segments, 0);
      REQUIRE_LT(segments, kShards);
    }

    proto::InsertRequest insert;
    insert.set_collection_name("sharded");
    for (uint64_t id = 1; id <= kVectors; ++id) AddVector(insert, id);
    proto::InsertResponse inserted;
    grpc::ClientContext insert_context;
    const auto status = client_->Insert(&insert_context, insert, &inserted);
    INFO(status.error_message());
    REQUIRE(status.ok());
    REQUIRE_EQ(inserted.inserted_count(), kVectors);
  }

  grpc::Status Create(const std::string& name, uint32_t replication_factor) {
    proto::CreateCollectionRequest request;
    request.set_collection_name(name);
    request.set_dimension(4);
    request.set_metric(proto::CreateCollectionRequest::L2);
    request.set_index_type(proto::CreateCollectionRequest::FLAT);
    request.set_num_shards(kShards);
    request.set_replication_factor(replication_factor);
    proto::CreateCollectionResponse response;
    grpc::ClientContext context;
    return client_->CreateCollection(&context, request, &response);
  }

  template <typename Request>
  static void AddVector(Request& request, uint64_t id) {
    auto* entry = request.add_vectors();
    entry->set_id(id);
    *entry->mutable_vector() = MakeVector(static_cast<float>(id));
    (*entry->mutable_metadata()->mutable_fields())["text"].set_string_value("word" +
                                                                            std::to_string(id));
  }

  static proto::Vector MakeVector(float first) {
    proto::Vector vector;
    vector.set_dimension(4);
    for (const float value : {first, 0.0F, 0.0F, 0.0F}) vector.add_values(value);
    return vector;
  }

  proto::GetResponse Get(const std::vector<uint64_t>& ids) {
    proto::GetRequest request;
    request.set_collection_name("sharded");
    request.set_return_metadata(true);
    request.mutable_ids()->Add(ids.begin(), ids.end());
    proto::GetResponse response;
    grpc::ClientContext context;
    const auto status = client_->Get(&context, request, &response);
    INFO(status.error_message());
    REQUIRE(status.ok());
    return response;
  }

  proto::ListVectorsResponse List(uint64_t offset, uint32_t limit) {
    proto::ListVectorsRequest request;
    request.set_collection_name("sharded");
    request.set_offset(offset);
    request.set_limit(limit);
    proto::ListVectorsResponse response;
    grpc::ClientContext context;
    const auto status = client_->ListVectors(&context, request, &response);
    INFO(status.error_message());
    REQUIRE(status.ok());
    return response;
  }

  // The ids of the `top_k` vectors nearest to (first, 0, 0, 0), nearest first.
  // Each result has its distance and the text of its vector.
  std::vector<uint64_t> Search(float first, uint32_t top_k, const std::string& filter = "") {
    proto::SearchRequest request;
    request.set_collection_name("sharded");
    *request.mutable_query_vector() = MakeVector(first);
    request.set_top_k(top_k);
    request.set_filter(filter);
    request.set_return_metadata(true);
    proto::SearchResponse response;
    grpc::ClientContext context;
    const auto status = client_->Search(&context, request, &response);
    INFO(status.error_message());
    REQUIRE(status.ok());
    std::vector<uint64_t> ids;
    for (const auto& result : response.results()) {
      ids.push_back(result.id());
      CHECK(result.distance() ==
            doctest::Approx(std::abs(static_cast<float>(result.id()) - first)).epsilon(0.001));
      CHECK_EQ(result.metadata().fields().at("text").string_value(),
               "word" + std::to_string(result.id()));
    }
    return ids;
  }

  // The vectors with a distance of at most `radius` to (first, 0, 0, 0).
  proto::RangeSearchRequest RangeRequest(float first, float radius) {
    proto::RangeSearchRequest request;
    request.set_collection_name("sharded");
    *request.mutable_query_vector() = MakeVector(first);
    request.set_radius(radius);
    request.set_return_metadata(true);
    return request;
  }

  // The ids of the results, nearest first. Each result has the text of its
  // vector.
  std::vector<uint64_t> RangeSearch(const proto::RangeSearchRequest& request) {
    proto::RangeSearchResponse response;
    grpc::ClientContext context;
    const auto status = client_->RangeSearch(&context, request, &response);
    INFO(status.error_message());
    REQUIRE(status.ok());
    std::vector<uint64_t> ids;
    for (const auto& result : response.results()) {
      ids.push_back(result.id());
      CHECK_EQ(result.metadata().fields().at("text").string_value(),
               "word" + std::to_string(result.id()));
    }
    return ids;
  }
};

// The collection of ShardedProxyTest with a copy of each shard on the other
// data node, so each node has every vector.
class ReplicatedProxyTest : public ShardedProxyTest {
 public:
  ReplicatedProxyTest() : ShardedProxyTest(2) {
    coordinator_->RunHealthCheckCycle();
    for (const auto& node : data_nodes_) {
      REQUIRE_EQ(node->segment_store->ListSegments().size(), kShards);
    }
  }
};

TEST_CASE_FIXTURE(ShardedProxyTest, "Get returns the vectors of every shard in the asked order") {
  const auto response = Get({40, 99, 3, 2, 1, 40, 100, 17});
  std::vector<uint64_t> found;
  for (const auto& vector : response.vectors()) {
    found.push_back(vector.id());
    CHECK_EQ(vector.vector().values(0), static_cast<float>(vector.id()));
    CHECK_EQ(vector.metadata().fields().at("text").string_value(),
             "word" + std::to_string(vector.id()));
  }
  CHECK_EQ(found, std::vector<uint64_t>{40, 3, 2, 1, 40, 17});
  CHECK_EQ(std::vector<uint64_t>(response.not_found_ids().begin(), response.not_found_ids().end()),
           std::vector<uint64_t>{99, 100});
}

TEST_CASE_FIXTURE(ShardedProxyTest, "A list pages through every shard") {
  for (const uint32_t limit : {1U, 7U, 20U, 40U, 100U}) {
    CAPTURE(limit);
    std::vector<uint64_t> listed;
    bool has_more = true;
    while (has_more && listed.size() <= kVectors) {
      const auto page = List(listed.size(), limit);
      CHECK_EQ(page.total_count(), kVectors);
      CHECK_EQ(page.vectors_size(), std::min<uint64_t>(limit, kVectors - listed.size()));
      for (const auto& vector : page.vectors()) listed.push_back(vector.id());
      has_more = page.has_more();
    }
    CHECK_EQ(listed.size(), kVectors);
    CHECK_EQ(std::set<uint64_t>(listed.begin(), listed.end()).size(), kVectors);
  }
  // The default page has 20 vectors, and a page after the end has none.
  CHECK_EQ(List(0, 0).vectors_size(), 20);
  const auto after = List(kVectors, 10);
  CHECK_EQ(after.vectors_size(), 0);
  CHECK_EQ(after.total_count(), kVectors);
  CHECK_FALSE(after.has_more());
}

TEST_CASE_FIXTURE(ShardedProxyTest, "A client chooses how many nodes have each shard") {
  const auto refused = Create("three", 3);
  CHECK_EQ(refused.error_code(), grpc::StatusCode::FAILED_PRECONDITION);
  CHECK_EQ(refused.error_message(),
           "Not enough data nodes for replication factor 3 (have 2 nodes)");
  for (const uint32_t replication_factor : {0U, 1U, 2U}) {
    const auto name = "copies" + std::to_string(replication_factor);
    REQUIRE(Create(name, replication_factor).ok());
    CHECK_EQ(coordinator_->GetCollectionMetadata(name)->replication_factor,
             std::max(replication_factor, 1U));
  }
}

TEST_CASE_FIXTURE(ShardedProxyTest, "A search returns the nearest vectors of every shard") {
  // Neighbours are in different shards, so the order comes from the merge of
  // the shards.
  CHECK_EQ(Search(20.2F, 5), std::vector<uint64_t>{20, 21, 19, 22, 18});
  // More than the ten vectors of one shard.
  CHECK_EQ(Search(1.0F, 12), std::vector<uint64_t>{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12});
  CHECK_EQ(Search(20.2F, 100).size(), kVectors);
  CHECK_EQ(Search(20.2F, 5, "text = 'word3'"), std::vector<uint64_t>{3});
}

TEST_CASE_FIXTURE(ReplicatedProxyTest, "A search returns each vector once") {
  CHECK_EQ(Search(20.2F, 5), std::vector<uint64_t>{20, 21, 19, 22, 18});
  CHECK_EQ(Search(20.2F, 100).size(), kVectors);
}

TEST_CASE_FIXTURE(ShardedProxyTest, "A range search finds the vectors of every shard") {
  auto request = RangeRequest(20.2F, 2.5F);
  CHECK_EQ(RangeSearch(request), std::vector<uint64_t>{20, 21, 19, 22, 18});
  request.set_max_results(2);
  CHECK_EQ(RangeSearch(request), std::vector<uint64_t>{20, 21});
  request.set_filter("text = 'word18'");
  CHECK_EQ(RangeSearch(request), std::vector<uint64_t>{18});
}

TEST_CASE_FIXTURE(ReplicatedProxyTest, "A range search returns each vector once") {
  auto request = RangeRequest(20.2F, 2.5F);
  CHECK_EQ(RangeSearch(request), std::vector<uint64_t>{20, 21, 19, 22, 18});
  request.set_max_results(3);
  CHECK_EQ(RangeSearch(request), std::vector<uint64_t>{20, 21, 19});
}

TEST_CASE_FIXTURE(ReplicatedProxyTest, "A range search uses a replica of a node that is down") {
  data_nodes_.front()->server->Shutdown(std::chrono::system_clock::now());
  CHECK_EQ(RangeSearch(RangeRequest(20.2F, 2.5F)), std::vector<uint64_t>{20, 21, 19, 22, 18});
}

TEST_CASE_FIXTURE(ShardedProxyTest, "A hybrid search finds the vectors of every shard") {
  const auto search = [&](const std::string& text, std::optional<float> vector, uint32_t top_k) {
    proto::HybridSearchRequest request;
    request.set_collection_name("sharded");
    request.set_text_query(text);
    if (vector) *request.mutable_query_vector() = MakeVector(*vector);
    request.set_top_k(top_k);
    request.set_return_metadata(true);
    proto::HybridSearchResponse response;
    grpc::ClientContext context;
    const auto status = client_->HybridSearch(&context, request, &response);
    INFO(status.error_message());
    REQUIRE(status.ok());
    return response;
  };
  for (const uint64_t id : {5, 6, 7, 8}) {
    CAPTURE(id);
    // Only one vector has the word.
    const auto by_text = search("word" + std::to_string(id), std::nullopt, 3);
    REQUIRE_EQ(by_text.results_size(), 1);
    CHECK_EQ(by_text.results(0).id(), id);
    CHECK_EQ(by_text.results(0).metadata().fields().at("text").string_value(),
             "word" + std::to_string(id));
  }
  // The ranks count the vectors of all shards. Vectors 16 and 24 are in the
  // shard of 20.
  std::vector<uint64_t> nearest;
  const auto by_vector = search("", 20.2F, 5);
  for (const auto& result : by_vector.results()) nearest.push_back(result.id());
  CHECK_EQ(nearest, std::vector<uint64_t>{20, 21, 19, 22, 18});
  // Vector 21 is second by the vector and first by the text.
  CHECK_EQ(search("word21", 20.2F, 1).results(0).id(), 21);
}

TEST_CASE_FIXTURE(ShardedProxyTest, "An upsert writes each vector to its shard") {
  proto::UpsertRequest request;
  request.set_collection_name("sharded");
  // Vectors 35 to 40 are there, and 41 to 46 are new.
  for (uint64_t id = 35; id <= 46; ++id) {
    AddVector(request, id);
    request.mutable_vectors()->rbegin()->mutable_vector()->set_values(1, 1.0F);
  }
  proto::UpsertResponse response;
  grpc::ClientContext context;
  const auto status = client_->Upsert(&context, request, &response);
  INFO(status.error_message());
  REQUIRE(status.ok());
  CHECK_EQ(response.upserted_count(), 12);
  CHECK_EQ(response.updated_count(), 6);
  CHECK_EQ(response.inserted_count(), 6);

  CHECK_EQ(List(0, 1).total_count(), 46);
  const auto stored = Get({35, 36, 37, 38, 43, 44, 45, 46});
  REQUIRE_EQ(stored.vectors_size(), 8);
  for (const auto& vector : stored.vectors()) CHECK_EQ(vector.vector().values(1), 1.0F);
}

TEST_CASE_FIXTURE(ShardedProxyTest, "A delete and a metadata update reach every shard") {
  for (const uint64_t id : {9, 10, 11, 12}) {
    CAPTURE(id);
    proto::UpdateMetadataRequest request;
    request.set_collection_name("sharded");
    request.set_id(id);
    (*request.mutable_metadata()->mutable_fields())["text"].set_string_value("changed");
    proto::UpdateMetadataResponse response;
    grpc::ClientContext context;
    const auto status = client_->UpdateMetadata(&context, request, &response);
    INFO(status.error_message());
    REQUIRE(status.ok());
    CHECK(response.updated());
  }
  const auto changed = Get({9, 10, 11, 12});
  REQUIRE_EQ(changed.vectors_size(), 4);
  for (const auto& vector : changed.vectors()) {
    CHECK_EQ(vector.metadata().fields().at("text").string_value(), "changed");
  }

  proto::DeleteRequest request;
  request.set_collection_name("sharded");
  for (const uint64_t id : {99, 1, 2, 3, 4, 98}) request.add_ids(id);
  proto::DeleteResponse response;
  grpc::ClientContext context;
  const auto status = client_->Delete(&context, request, &response);
  INFO(status.error_message());
  REQUIRE(status.ok());
  CHECK_EQ(response.deleted_count(), 4);
  CHECK_EQ(std::vector<uint64_t>(response.not_found_ids().begin(), response.not_found_ids().end()),
           std::vector<uint64_t>{99, 98});
  CHECK_EQ(Get({1, 2, 3, 4, 5}).vectors_size(), 1);
  CHECK_EQ(List(0, 1).total_count(), kVectors - 4);
}

TEST_CASE_FIXTURE(ShardedProxyTest, "A stream insert writes each vector to its shard") {
  proto::InsertResponse response;
  grpc::ClientContext context;
  auto writer = client_->StreamInsert(&context, &response);
  for (uint64_t first = 41; first <= 61; first += 10) {
    proto::InsertRequest chunk;
    chunk.set_collection_name("sharded");
    for (uint64_t id = first; id < first + 10; ++id) AddVector(chunk, id);
    REQUIRE(writer->Write(chunk));
  }
  writer->WritesDone();
  const auto status = writer->Finish();
  INFO(status.error_message());
  REQUIRE(status.ok());
  CHECK_EQ(response.inserted_count(), 30);
  CHECK_EQ(Get({41, 42, 43, 44, 67, 68, 69, 70}).vectors_size(), 8);
  CHECK_EQ(List(0, 1).total_count(), 70);
}

TEST_CASE_FIXTURE(ShardedProxyTest, "A stream insert writes to one collection") {
  proto::InsertResponse response;
  grpc::ClientContext context;
  auto writer = client_->StreamInsert(&context, &response);
  proto::InsertRequest message;
  message.set_collection_name("sharded");
  AddVector(message, 41);
  REQUIRE(writer->Write(message));
  message.set_collection_name("other");
  writer->Write(message);
  writer->WritesDone();
  CHECK_EQ(writer->Finish().error_code(), grpc::StatusCode::INVALID_ARGUMENT);
  CHECK_EQ(List(0, 1).total_count(), kVectors + 1);
}

}  // namespace gvdb::test
