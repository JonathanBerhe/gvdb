// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// The collection id header and the shard index header over a real call: the
// server reads what the client stamped.

#include "rpc/collection_id_header.h"

#include <doctest/doctest.h>
#include <grpcpp/grpcpp.h>

#include <chrono>
#include <optional>
#include <string>

#include "rpc/shard_index_header.h"
#include "support/grpc_server.h"
#include "vectordb.grpc.pb.h"

namespace gvdb::rpc {
namespace {

// Keeps what the last HealthCheck had in its headers.
class HeaderReader final : public proto::VectorDBService::Service {
 public:
  grpc::Status HealthCheck(grpc::ServerContext* context,
                           const proto::HealthCheckRequest* /*request*/,
                           proto::HealthCheckResponse* /*response*/) override {
    last = ReadCollectionIdHeader(context);
    last_shard = ReadShardIndexHeader(context);
    return grpc::Status::OK;
  }

  absl::StatusOr<std::optional<core::CollectionId>> last = std::nullopt;
  absl::StatusOr<std::optional<uint32_t>> last_shard = std::nullopt;
};

TEST_CASE("The headers carry the routed collection id and the shard index") {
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
  REQUIRE(reader.last_shard.ok());
  CHECK_FALSE(reader.last_shard->has_value());

  call([](grpc::ClientContext& context) {
    StampCollectionIdHeader(&context, core::MakeCollectionId(4'000'000'000U));
    StampShardIndexHeader(&context, 999);
  });
  REQUIRE(reader.last.ok());
  REQUIRE(reader.last->has_value());
  CHECK_EQ(**reader.last, core::MakeCollectionId(4'000'000'000U));
  REQUIRE(reader.last_shard.ok());
  CHECK_EQ(*reader.last_shard, std::optional<uint32_t>(999));

  for (const std::string value : {"x7", "-1", "4294967296", ""}) {
    CAPTURE(value);
    call([&](grpc::ClientContext& context) {
      context.AddMetadata(kCollectionIdHeader, value);
      context.AddMetadata(kShardIndexHeader, value);
    });
    CHECK_EQ(reader.last.status().code(), absl::StatusCode::kInvalidArgument);
    CHECK_EQ(reader.last_shard.status().code(), absl::StatusCode::kInvalidArgument);
  }
}

}  // namespace
}  // namespace gvdb::rpc
