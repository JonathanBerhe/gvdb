// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include <doctest/doctest.h>
#include <grpcpp/grpcpp.h>

#include <chrono>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "auth/request_details.h"
#include "internal.grpc.pb.h"
#include "rpc/interceptors/call_names.h"
#include "rpc/interceptors/metrics_interceptor.h"
#include "support/metrics.h"
#include "vectordb.grpc.pb.h"

namespace {

using namespace gvdb;

// Answers each call with `answer`, after the time `work`.
class FakeApi final : public proto::VectorDBService::Service {
 public:
  grpc::Status Upsert(grpc::ServerContext* /*context*/, const proto::UpsertRequest* request,
                      proto::UpsertResponse* /*response*/) override {
    auth::RequestDetails::SetCollection(request->collection_name());
    auth::RequestDetails::SetItemCount(request->vectors_size());
    std::this_thread::sleep_for(work);
    return answer;
  }

  grpc::Status HealthCheck(grpc::ServerContext* /*context*/,
                           const proto::HealthCheckRequest* /*request*/,
                           proto::HealthCheckResponse* /*response*/) override {
    return grpc::Status::OK;
  }

  grpc::Status answer;
  std::chrono::milliseconds work{0};
};

class FakeInternalApi final : public proto::internal::InternalService::Service {
 public:
  grpc::Status Heartbeat(grpc::ServerContext* /*context*/,
                         const proto::internal::HeartbeatRequest* /*request*/,
                         proto::internal::HeartbeatResponse* /*response*/) override {
    return grpc::Status::OK;
  }
};

class MetricsInterceptorTest {
 public:
  MetricsInterceptorTest() {
    std::vector<std::unique_ptr<grpc::experimental::ServerInterceptorFactoryInterface>> creators;
    creators.push_back(std::make_unique<rpc::MetricsInterceptorFactory>());
    grpc::ServerBuilder builder;
    int port = 0;
    builder.AddListeningPort("localhost:0", grpc::InsecureServerCredentials(), &port);
    builder.RegisterService(&api_);
    builder.RegisterService(&internal_api_);
    builder.experimental().SetInterceptorCreators(std::move(creators));
    server_ = builder.BuildAndStart();
    REQUIRE(server_ != nullptr);
    channel_ = grpc::CreateChannel("localhost:" + std::to_string(port),
                                   grpc::InsecureChannelCredentials());
  }

  // Closes the connection first. The server waits for it otherwise, because an
  // idle client of the same process does not see that the server stops.
  ~MetricsInterceptorTest() {
    channel_.reset();
    server_->Shutdown();
  }

  grpc::StatusCode Upsert(const std::string& collection, int vectors) {
    proto::UpsertRequest request;
    request.set_collection_name(collection);
    for (int i = 0; i < vectors; ++i) request.add_vectors()->set_id(i + 1);
    proto::UpsertResponse response;
    grpc::ClientContext context;
    return proto::VectorDBService::NewStub(channel_)
        ->Upsert(&context, request, &response)
        .error_code();
  }

  FakeApi api_;
  FakeInternalApi internal_api_;
  std::unique_ptr<grpc::Server> server_;
  std::shared_ptr<grpc::Channel> channel_;
};

TEST_CASE_FIXTURE(MetricsInterceptorTest, "A call is counted with its status, time and items") {
  api_.work = std::chrono::milliseconds(20);
  const auto items_before = test::FindMetric("gvdb_request_items", {{"operation", "Upsert"}});
  REQUIRE_EQ(Upsert("counted", 3), grpc::StatusCode::OK);
  REQUIRE_EQ(Upsert("counted", 5), grpc::StatusCode::OK);
  api_.answer = grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "wrong dimension");
  REQUIRE_EQ(Upsert("counted", 1), grpc::StatusCode::INVALID_ARGUMENT);

  CHECK_EQ(test::RequestCount("Upsert", "counted", "OK"), 2);
  CHECK_EQ(test::RequestCount("Upsert", "counted", "INVALID_ARGUMENT"), 1);

  const auto time = test::FindMetric("gvdb_request_duration_seconds",
                                     {{"operation", "Upsert"}, {"collection", "counted"}});
  REQUIRE(time.has_value());
  CHECK_EQ(time->histogram.sample_count, 3);
  CHECK_GE(time->histogram.sample_sum, 0.06);
  CHECK_LT(time->histogram.sample_sum, 30);

  const auto items = test::FindMetric("gvdb_request_items", {{"operation", "Upsert"}});
  REQUIRE(items.has_value());
  CHECK_EQ(items->histogram.sample_count,
           (items_before ? items_before->histogram.sample_count : 0) + 3);
  CHECK_EQ(items->histogram.sample_sum,
           (items_before ? items_before->histogram.sample_sum : 0) + 9);
}

TEST_CASE_FIXTURE(MetricsInterceptorTest, "The name of a missing collection is no label") {
  const double before = test::RequestCount("Upsert", "", "NOT_FOUND");
  api_.answer = grpc::Status(grpc::StatusCode::NOT_FOUND, "no such collection");
  REQUIRE_EQ(Upsert("missing", 1), grpc::StatusCode::NOT_FOUND);
  CHECK_EQ(test::RequestCount("Upsert", "", "NOT_FOUND"), before + 1);
  CHECK_EQ(test::RequestCount("Upsert", "missing", "NOT_FOUND"), 0);
  CHECK_FALSE(test::FindMetric("gvdb_request_duration_seconds",
                               {{"operation", "Upsert"}, {"collection", "missing"}}));
}

// The threads of the server run one call after another, so a call can find
// the details of the last one.
TEST_CASE_FIXTURE(MetricsInterceptorTest, "A call does not get the collection of the last call") {
  const double before = test::RequestCount("HealthCheck", "", "OK");
  auto stub = proto::VectorDBService::NewStub(channel_);
  for (int i = 0; i < 20; ++i) {
    REQUIRE_EQ(Upsert("last_call", 2), grpc::StatusCode::OK);
    proto::HealthCheckRequest request;
    proto::HealthCheckResponse response;
    grpc::ClientContext context;
    REQUIRE(stub->HealthCheck(&context, request, &response).ok());
  }
  CHECK_EQ(test::RequestCount("HealthCheck", "", "OK"), before + 20);
  CHECK_EQ(test::RequestCount("HealthCheck", "last_call", "OK"), 0);
  CHECK_FALSE(test::FindMetric("gvdb_request_items", {{"operation", "HealthCheck"}}));
}

TEST_CASE_FIXTURE(MetricsInterceptorTest, "The calls between the nodes are not counted") {
  proto::internal::HeartbeatRequest request;
  proto::internal::HeartbeatResponse response;
  grpc::ClientContext context;
  REQUIRE(proto::internal::InternalService::NewStub(channel_)
              ->Heartbeat(&context, request, &response)
              .ok());
  CHECK_EQ(test::RequestCount("Heartbeat", "", "OK"), 0);
}

TEST_CASE("OperationName is the method of a call") {
  CHECK_EQ(rpc::OperationName("/gvdb.proto.VectorDBService/Insert"), "Insert");
  CHECK_EQ(rpc::OperationName("Insert"), "Insert");
  CHECK_EQ(rpc::OperationName(""), "");
}

}  // namespace
