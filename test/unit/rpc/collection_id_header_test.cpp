// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// rpc::StampCollectionIdHeader and rpc::ReadCollectionIdHeader over a real
// call: the server reads what the client stamped.

#include "rpc/collection_id_header.h"

#include <doctest/doctest.h>
#include <grpcpp/grpcpp.h>

#include <chrono>
#include <optional>
#include <string>

#include "support/grpc_server.h"
#include "vectordb.grpc.pb.h"

namespace gvdb::rpc {
namespace {

// Keeps what ReadCollectionIdHeader returned for the last HealthCheck.
class HeaderReader final : public proto::VectorDBService::Service {
 public:
  grpc::Status HealthCheck(grpc::ServerContext* context,
                           const proto::HealthCheckRequest* /*request*/,
                           proto::HealthCheckResponse* /*response*/) override {
    last = ReadCollectionIdHeader(context);
    return grpc::Status::OK;
  }

  absl::StatusOr<std::optional<core::CollectionId>> last = std::nullopt;
};

TEST_CASE("The collection id header carries the routed collection id") {
  HeaderReader reader;
  test::TestGrpcServer server{&reader};
  REQUIRE(server.ok());
  auto stub = proto::VectorDBService::NewStub(server.NewChannel());

  // Calls HealthCheck after `prepare` sets up the client context.
  auto call = [&](auto prepare) {
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
    prepare(context);
    proto::HealthCheckRequest request;
    proto::HealthCheckResponse response;
    REQUIRE(stub->HealthCheck(&context, request, &response).ok());
  };

  call([](grpc::ClientContext&) {});
  REQUIRE(reader.last.ok());
  CHECK_FALSE(reader.last->has_value());

  call([](grpc::ClientContext& context) {
    StampCollectionIdHeader(&context, core::MakeCollectionId(4'000'000'000U));
  });
  REQUIRE(reader.last.ok());
  REQUIRE(reader.last->has_value());
  CHECK_EQ(**reader.last, core::MakeCollectionId(4'000'000'000U));

  for (const std::string value : {"x7", "-1", "4294967296", ""}) {
    CAPTURE(value);
    call([&](grpc::ClientContext& context) { context.AddMetadata(kCollectionIdHeader, value); });
    CHECK_EQ(reader.last.status().code(), absl::StatusCode::kInvalidArgument);
  }
}

}  // namespace
}  // namespace gvdb::rpc
