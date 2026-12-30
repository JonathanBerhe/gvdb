// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include <doctest/doctest.h>
#include <grpcpp/grpcpp.h>
#include <chrono>
#include <memory>
#include <string>

#include "cluster/coordinator/internal_client.h"
#include "internal.grpc.pb.h"
#include "support/cluster_tls.h"

namespace {

using namespace gvdb;

// ============================================================================
// Mock InternalService for Testing
// ============================================================================

class MockInternalService : public proto::internal::InternalService::Service {
 public:
  grpc::Status CreateSegment(grpc::ServerContext* /*context*/,
                             const proto::internal::CreateSegmentRequest* /*request*/,
                             proto::internal::CreateSegmentResponse* response) override {
    response->set_success(true);
    return grpc::Status::OK;
  }
};

// ============================================================================
// Test Fixture
// ============================================================================

// The server listens on a port that the operating system picks. The fixture
// does not use TestGrpcServer because ClientReconnectsAfterServerRestart must
// start the server again on the same port.
class InternalClientTest {
 public:
  InternalClientTest() {
    // Create mock service
    mock_service_ = std::make_unique<MockInternalService>();

    StartServer("localhost:0");
    server_address_ = "localhost:" + std::to_string(port_);
  }

  ~InternalClientTest() {
    StopServer();
    mock_service_.reset();
  }

  // BuildAndStart returns when the server accepts connections, so no wait
  // is needed before the first call.
  void StartServer(const std::string& address) {
    grpc::ServerBuilder builder;
    builder.AddListeningPort(address, test::ClusterTls()->ServerCredentials(), &port_);
    builder.RegisterService(mock_service_.get());
    server_ = builder.BuildAndStart();
    REQUIRE(server_ != nullptr);
    REQUIRE(port_ > 0);
  }

  // Graceful shutdown with no deadline. The server sends GOAWAY and a PING to
  // each connected client and closes the connection after the client acks,
  // so when this returns every client has seen the GOAWAY and its next call
  // opens a new connection. The listening socket is closed too.
  void StopServer() {
    if (server_) {
      server_->Shutdown();
      server_.reset();
    }
  }

  int port_ = 0;
  std::string server_address_;
  std::unique_ptr<MockInternalService> mock_service_;
  std::unique_ptr<grpc::Server> server_;
};

// ============================================================================
// NullInternalServiceClientFactory Tests
// ============================================================================

TEST_CASE_FIXTURE(InternalClientTest, "NullFactoryReturnsNullptrForAnyAddress") {
  cluster::NullInternalServiceClientFactory factory;

  auto client1 = factory.CreateClient(core::MakeNodeId(1), "localhost:50051");
  auto client2 = factory.CreateClient(core::MakeNodeId(2), "192.168.1.1:8080");
  auto client3 = factory.CreateClient(core::MakeNodeId(3), "invalid:99999");

  CHECK_EQ(client1, nullptr);
  CHECK_EQ(client2, nullptr);
  CHECK_EQ(client3, nullptr);
}

// ============================================================================
// Connection Handling Tests
// ============================================================================

TEST_CASE_FIXTURE(InternalClientTest, "ClientHandlesServerUnavailable") {
  // Stop the server. Its port came from the operating system and is closed
  // now, so the call below finds nothing listening on server_address_,
  // unless another process binds that exact port in the moment between.
  StopServer();

  // Create client (should succeed - lazy connection)
  cluster::GrpcInternalServiceClientFactory factory(test::ClusterTls());
  auto client = factory.CreateClient(core::MakeNodeId(1), server_address_);
  REQUIRE_NE(client, nullptr);

  // Call RPC (should fail with UNAVAILABLE)
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(1));
  proto::internal::CreateSegmentRequest request;
  request.set_collection_id(42);
  request.set_dimension(128);
  proto::internal::CreateSegmentResponse response;

  auto status = client->CreateSegment(&context, request, &response);

  CHECK_FALSE(status.ok());
  // Status code should indicate connection failure
  CHECK((status.error_code() == grpc::StatusCode::UNAVAILABLE ||
         status.error_code() == grpc::StatusCode::DEADLINE_EXCEEDED));
}

TEST_CASE_FIXTURE(InternalClientTest, "ClientReconnectsAfterServerRestart") {
  // Create client
  cluster::GrpcInternalServiceClientFactory factory(test::ClusterTls());
  auto client = factory.CreateClient(core::MakeNodeId(1), server_address_);
  REQUIRE_NE(client, nullptr);

  // First RPC succeeds
  {
    grpc::ClientContext context;
    proto::internal::CreateSegmentRequest request;
    request.set_collection_id(1);
    request.set_dimension(128);
    request.set_metric_type("L2");
    request.set_index_type("FLAT");
    proto::internal::CreateSegmentResponse response;

    auto status = client->CreateSegment(&context, request, &response);
    CHECK(status.ok());
  }

  // Stop the server. StopServer returns after the client has acked the
  // GOAWAY, so the second call below cannot go out on the old connection.
  // The client is idle here, and on macOS gRPC reads an idle client socket
  // only in its backup poller (every 5 s by default), so this can take up
  // to 5 s there.
  StopServer();

  // Restart the server on the same port
  StartServer(server_address_);

  // Second RPC should succeed after reconnection
  {
    grpc::ClientContext context;
    proto::internal::CreateSegmentRequest request;
    request.set_collection_id(2);
    request.set_dimension(128);
    request.set_metric_type("L2");
    request.set_index_type("FLAT");
    proto::internal::CreateSegmentResponse response;

    auto status = client->CreateSegment(&context, request, &response);
    CHECK(status.ok());
  }
}

}  // namespace
