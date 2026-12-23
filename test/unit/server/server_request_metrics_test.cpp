// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// The metrics of the requests, with the server that every program starts
// (server::StartGrpcServer) and the service of a single node.

#include <doctest/doctest.h>
#include <grpcpp/grpcpp.h>

#include <memory>
#include <string>

#include "auth/rbac.h"
#include "compute/query_executor.h"
#include "index/index_factory.h"
#include "server/bootstrap.h"
#include "server/builders.h"
#include "service/vectordb/collection_resolver.h"
#include "service/vectordb/vectordb_service.h"
#include "storage/segment/segment_manager.h"
#include "support/metrics.h"
#include "support/temp_dir.h"
#include "vectordb.grpc.pb.h"

namespace {

using namespace gvdb;

using Stub = proto::VectorDBService::Stub;

constexpr char kWriterKey[] = "writer-key";
constexpr char kReaderKey[] = "reader-key";

class RequestMetricsTest {
 public:
  RequestMetricsTest() {
    auth::AuthConfig auth;
    auth.enabled = true;
    auth.roles = {{kWriterKey, "admin", {}}, {kReaderKey, "readonly", {"*"}}};
    server::InterceptorFactories interceptors;
    auto rbac_store = server::AddAuthInterceptor(auth, interceptors);
    REQUIRE(rbac_store.ok());

    service_ = std::make_unique<service::VectorDBService>(
        segment_store_, query_executor_, service::MakeLocalResolver(segment_store_),
        service::VectorDBServiceOptions{.rbac_store = *rbac_store});
    // The caller of StartGrpcServer picks the address, so a socket file in the
    // folder of the test stands in for a free port.
    const std::string address = "unix:" + (test_dir_ / "s").string();
    auto server =
        server::StartGrpcServer(address, config::ServerConfig{}, {service_.get()},
                                grpc::InsecureServerCredentials(), std::move(interceptors));
    REQUIRE(server.ok());
    server_ = std::move(*server);
    stub_ = proto::VectorDBService::NewStub(
        grpc::CreateChannel(address, grpc::InsecureChannelCredentials()));
  }

  // Closes the connection first. The server waits for it otherwise, because an
  // idle client of the same process does not see that the server stops.
  ~RequestMetricsTest() {
    stub_.reset();
    server_->Shutdown();
  }

  template <typename Request, typename Response>
  grpc::StatusCode Call(grpc::Status (Stub::*method)(grpc::ClientContext*, const Request&,
                                                     Response*),
                        const Request& request, const char* key = kWriterKey) {
    grpc::ClientContext context;
    context.AddMetadata("authorization", std::string("Bearer ") + key);
    Response response;
    return (stub_.get()->*method)(&context, request, &response).error_code();
  }

  void CreateCollection(const std::string& name) {
    proto::CreateCollectionRequest request;
    request.set_collection_name(name);
    request.set_dimension(2);
    request.set_metric(proto::CreateCollectionRequest::L2);
    request.set_index_type(proto::CreateCollectionRequest::FLAT);
    REQUIRE_EQ(Call(&Stub::CreateCollection, request), grpc::StatusCode::OK);
  }

  // A stream insert of `messages` messages with two vectors each.
  grpc::StatusCode StreamInsert(const std::string& name, uint64_t first_id, int messages) {
    grpc::ClientContext context;
    context.AddMetadata("authorization", std::string("Bearer ") + kWriterKey);
    proto::InsertResponse response;
    auto writer = stub_->StreamInsert(&context, &response);
    for (int i = 0; i < messages; ++i) {
      writer->Write(Batch<proto::InsertRequest>(name, first_id, 2));
      first_id += 2;
    }
    writer->WritesDone();
    return writer->Finish().error_code();
  }

  // A request for `name` with `count` vectors of dimension 2.
  template <typename Request>
  static Request Batch(const std::string& name, uint64_t first_id, int count) {
    Request request;
    request.set_collection_name(name);
    for (int i = 0; i < count; ++i) {
      auto* vector = request.add_vectors();
      vector->set_id(first_id + i);
      SetVector(vector->mutable_vector());
      (*vector->mutable_metadata()->mutable_fields())["text"].set_string_value("red apple");
    }
    return request;
  }

  static void SetVector(proto::Vector* vector) {
    vector->set_dimension(2);
    vector->add_values(1);
    vector->add_values(0);
  }

  test::ScopedTempDir test_dir_{"gvdb_rm"};
  index::IndexFactory index_factory_;
  std::shared_ptr<storage::ISegmentStore> segment_store_ =
      std::make_shared<storage::SegmentManager>((test_dir_ / "data").string(), &index_factory_);
  std::shared_ptr<compute::QueryExecutor> query_executor_ =
      std::make_shared<compute::QueryExecutor>(*segment_store_);
  std::unique_ptr<service::VectorDBService> service_;
  std::unique_ptr<grpc::Server> server_;
  std::unique_ptr<Stub> stub_;
};

TEST_CASE_FIXTURE(RequestMetricsTest, "Every request on a collection is counted") {
  const std::string name = "every_request";
  CreateCollection(name);
  REQUIRE_EQ(Call(&Stub::Insert, Batch<proto::InsertRequest>(name, 1, 3)), grpc::StatusCode::OK);
  REQUIRE_EQ(StreamInsert(name, 10, 2), grpc::StatusCode::OK);
  REQUIRE_EQ(Call(&Stub::Upsert, Batch<proto::UpsertRequest>(name, 3, 2)), grpc::StatusCode::OK);

  proto::SearchRequest search;
  search.set_collection_name(name);
  search.set_top_k(1);
  SetVector(search.mutable_query_vector());
  CHECK_EQ(Call(&Stub::Search, search), grpc::StatusCode::OK);
  proto::RangeSearchRequest range_search;
  range_search.set_collection_name(name);
  range_search.set_radius(1);
  SetVector(range_search.mutable_query_vector());
  CHECK_EQ(Call(&Stub::RangeSearch, range_search), grpc::StatusCode::OK);
  proto::HybridSearchRequest hybrid_search;
  hybrid_search.set_collection_name(name);
  hybrid_search.set_top_k(1);
  hybrid_search.set_text_query("apple");
  SetVector(hybrid_search.mutable_query_vector());
  CHECK_EQ(Call(&Stub::HybridSearch, hybrid_search), grpc::StatusCode::OK);

  proto::GetRequest get;
  get.set_collection_name(name);
  get.add_ids(1);
  CHECK_EQ(Call(&Stub::Get, get), grpc::StatusCode::OK);
  proto::ListVectorsRequest list;
  list.set_collection_name(name);
  CHECK_EQ(Call(&Stub::ListVectors, list), grpc::StatusCode::OK);
  proto::UpdateMetadataRequest update;
  update.set_collection_name(name);
  update.set_id(1);
  (*update.mutable_metadata()->mutable_fields())["text"].set_string_value("green apple");
  CHECK_EQ(Call(&Stub::UpdateMetadata, update), grpc::StatusCode::OK);
  proto::DeleteRequest remove;
  remove.set_collection_name(name);
  remove.add_ids(1);
  CHECK_EQ(Call(&Stub::Delete, remove), grpc::StatusCode::OK);
  proto::DropCollectionRequest drop;
  drop.set_collection_name(name);
  CHECK_EQ(Call(&Stub::DropCollection, drop), grpc::StatusCode::OK);

  for (const std::string operation :
       {"CreateCollection", "Insert", "StreamInsert", "Upsert", "Search", "RangeSearch",
        "HybridSearch", "Get", "ListVectors", "UpdateMetadata", "Delete", "DropCollection"}) {
    CAPTURE(operation);
    CHECK_EQ(test::RequestCount(operation, name, "OK"), 1);
    const auto time = test::FindMetric("gvdb_request_duration_seconds",
                                       {{"operation", operation}, {"collection", name}});
    REQUIRE(time.has_value());
    CHECK_EQ(time->histogram.sample_count, 1);
  }
  // 3 of the insert, 4 of the stream insert and 2 of the upsert.
  CHECK_EQ(test::CounterValue("gvdb_vectors_written_total", {{"collection", name}}), 9);
}

TEST_CASE_FIXTURE(RequestMetricsTest, "The items of a stream insert are its vectors") {
  CreateCollection("stream_items");
  const auto sum = [] {
    const auto items = test::FindMetric("gvdb_request_items", {{"operation", "StreamInsert"}});
    return items ? items->histogram.sample_sum : 0;
  };
  const double before = sum();
  REQUIRE_EQ(StreamInsert("stream_items", 1, 3), grpc::StatusCode::OK);
  CHECK_EQ(sum(), before + 6);
}

TEST_CASE_FIXTURE(RequestMetricsTest, "A refused request is counted with its error") {
  const std::string name = "refused";
  CreateCollection(name);
  const auto batch = Batch<proto::InsertRequest>(name, 1, 1);

  // The guard refuses these calls before it records the collection.
  const double unauthenticated = test::RequestCount("Insert", "", "UNAUTHENTICATED");
  const double denied = test::RequestCount("Insert", "", "PERMISSION_DENIED");
  REQUIRE_EQ(Call(&Stub::Insert, batch, "wrong-key"), grpc::StatusCode::UNAUTHENTICATED);
  REQUIRE_EQ(Call(&Stub::Insert, batch, kReaderKey), grpc::StatusCode::PERMISSION_DENIED);
  CHECK_EQ(test::RequestCount("Insert", "", "UNAUTHENTICATED"), unauthenticated + 1);
  CHECK_EQ(test::RequestCount("Insert", "", "PERMISSION_DENIED"), denied + 1);

  proto::RangeSearchRequest no_vector;
  no_vector.set_collection_name(name);
  REQUIRE_EQ(Call(&Stub::RangeSearch, no_vector), grpc::StatusCode::INVALID_ARGUMENT);
  CHECK_EQ(test::RequestCount("RangeSearch", name, "INVALID_ARGUMENT"), 1);
  CHECK_EQ(test::CounterValue("gvdb_vectors_written_total", {{"collection", name}}), 0);
}

}  // namespace
