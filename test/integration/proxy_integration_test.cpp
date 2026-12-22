// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Integration test: full flow through proxy -> coordinator + data node

#include <doctest/doctest.h>
#include <grpcpp/grpcpp.h>

#include <chrono>
#include <initializer_list>
#include <memory>
#include <string>

#include "cluster/coordinator/coordinator.h"
#include "cluster/coordinator/internal_client.h"
#include "cluster/coordinator/node_registry.h"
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
  ProxyIntegrationTest() {
    index_factory_ = std::make_unique<index::IndexFactory>();

    // --- Step 1: Start coordinator first (data node needs its address) ---
    shard_manager_ = std::make_shared<cluster::ShardManager>(8, cluster::ShardingStrategy::HASH);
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

    // --- Step 2: Start data node (InternalService for CreateSegment + VectorDBService for
    // Insert/Search) ---
    dn_segment_store_ = std::make_shared<storage::SegmentManager>((dir_ / "data_node").string(),
                                                                  index_factory_.get());
    dn_query_executor_ = std::make_shared<compute::QueryExecutor>(*dn_segment_store_);

    auto dn_shard_manager =
        std::make_shared<cluster::ShardManager>(8, cluster::ShardingStrategy::HASH);
    dn_internal_service_ = std::make_unique<service::InternalService>(
        dn_shard_manager, dn_segment_store_, dn_query_executor_);

    // The data node runs server-side imports from an in-memory object store.
    dn_bulk_importer_ = std::make_shared<storage::BulkImporter>(dn_segment_store_, &object_store_,
                                                                (dir_ / "import_tmp").string());

    // Data node's VectorDBService uses CachedCoordinatorResolver -> can resolve collection names
    auto dn_resolver =
        service::MakeCachedCoordinatorResolver(coord_address_, *gvdb::test::ClusterTls());
    dn_vectordb_service_ = std::make_unique<service::VectorDBService>(
        dn_segment_store_, dn_query_executor_, std::move(dn_resolver),
        service::VectorDBServiceOptions{.bulk_importer = dn_bulk_importer_});

    dn_server_ =
        StartServer({dn_internal_service_.get(), dn_vectordb_service_.get()}, &dn_address_);

    // --- Step 3: Register data node with the coordinator ---
    proto::internal::NodeInfo proto_node;
    proto_node.set_node_id(100);
    proto_node.set_node_type(proto::internal::NodeType::NODE_TYPE_DATA_NODE);
    proto_node.set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
    proto_node.set_grpc_address(dn_address_);
    node_registry_->UpdateNode(proto_node);

    // --- Step 4: Start proxy ---
    // Post-1.7: proxy takes a single query-node URI (no more static
    // --data-nodes fallback list). In production this is a dns:///
    // headless-service URI; here we substitute the data-node address as
    // the query-node target because the data-node's VectorDBService
    // happens to implement Search locally, which keeps this test
    // exercising the same code paths without spinning up a separate
    // query-node binary. Do NOT take this as "data-nodes serve Search in
    // production": they do not, because a real deployment always has query-node
    // pods.
    proxy_service_ = std::make_unique<service::ProxyService>(
        std::vector<std::string>{coord_address_}, dn_address_, gvdb::test::ClusterTls());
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
    proxy_service_.reset();  // Its channels dial the coordinator and the data node.

    // The coordinator and the data node dial each other: the coordinator's
    // clients dial the data node, and the data node's resolver dials the
    // coordinator. A deadline that has passed makes the coordinator close
    // its connections at once instead of waiting for the data node's
    // channel. No call is running at this point, so none is cancelled.
    coord_server_->Shutdown(std::chrono::system_clock::now());
    coord_server_.reset();
    coord_vectordb_service_.reset();
    coord_internal_service_.reset();
    coordinator_.reset();  // Its clients dial the data node.
    dn_server_->Shutdown();
    dn_server_.reset();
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
  std::shared_ptr<storage::ISegmentStore> dn_segment_store_;
  std::shared_ptr<compute::QueryExecutor> dn_query_executor_;
  std::shared_ptr<storage::BulkImporter> dn_bulk_importer_;
  std::unique_ptr<service::InternalService> dn_internal_service_;
  std::unique_ptr<service::VectorDBService> dn_vectordb_service_;
  std::unique_ptr<grpc::Server> dn_server_;
  std::string dn_address_;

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

TEST_CASE_FIXTURE(ProxyIntegrationTest, "HealthCheckThroughProxy") {
  proto::HealthCheckRequest req;
  proto::HealthCheckResponse resp;
  grpc::ClientContext ctx;
  auto status = client_->HealthCheck(&ctx, req, &resp);
  REQUIRE(status.ok());
  CHECK_EQ(resp.status(), proto::HealthCheckResponse::SERVING);
}

}  // namespace gvdb::test
