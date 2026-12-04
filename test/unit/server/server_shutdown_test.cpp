// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include <doctest/doctest.h>
#include <grpcpp/grpcpp.h>

#include <atomic>
#include <chrono>
#include <future>
#include <memory>
#include <thread>

#include "server/bootstrap.h"
#include "vectordb.grpc.pb.h"

namespace {

using namespace gvdb;

// A HealthCheck that runs until gRPC cancels its call, or until the test
// releases it.
class StuckService final : public proto::VectorDBService::Service {
 public:
  grpc::Status HealthCheck(grpc::ServerContext* context,
                           const proto::HealthCheckRequest* /*request*/,
                           proto::HealthCheckResponse* /*response*/) override {
    started = true;
    while (!context->IsCancelled() && !released) {
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return grpc::Status::OK;
  }

  std::atomic<bool> started{false};
  std::atomic<bool> released{false};
};

// A call that never ends must not block the stop of the server: the server
// cancels it after the grace period.
TEST_CASE("StopServing ends a call that runs past the grace period") {
  StuckService service;
  grpc::ServerBuilder builder;
  int port = 0;
  builder.AddListeningPort("localhost:0", grpc::InsecureServerCredentials(), &port);
  builder.RegisterService(&service);
  auto server = builder.BuildAndStart();
  REQUIRE(server != nullptr);

  auto channel =
      grpc::CreateChannel("localhost:" + std::to_string(port), grpc::InsecureChannelCredentials());
  auto stub = proto::VectorDBService::NewStub(channel);
  std::thread client([&stub] {
    grpc::ClientContext context;
    proto::HealthCheckRequest request;
    proto::HealthCheckResponse response;
    (void)stub->HealthCheck(&context, request, &response);
  });
  while (!service.started) std::this_thread::sleep_for(std::chrono::milliseconds(5));

  auto stopped = std::async(std::launch::async, [&server] {
    server::StopServing(*server, std::chrono::milliseconds(200));
  });
  const bool in_time = stopped.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
  // Release the call in any case, so the test ends also when the check fails.
  service.released = true;
  stopped.wait();
  client.join();
  CHECK(in_time);
}

}  // namespace
