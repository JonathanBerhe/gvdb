// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "rpc/leader_channel.h"

#include <doctest/doctest.h>
#include <grpcpp/health_check_service_interface.h>

#include <array>
#include <atomic>
#include <chrono>
#include <memory>
#include <string>
#include <thread>

#include "internal.grpc.pb.h"
#include "support/cluster_tls.h"
#include "support/grpc_server.h"
#include "support/wait.h"
#include "vectordb.grpc.pb.h"

namespace {

using namespace gvdb;

// Counts the calls, and refuses them like a coordinator that is not the
// leader.
class FakeInternalService final : public proto::internal::InternalService::Service {
 public:
  grpc::Status GetShardAssignments(
      grpc::ServerContext* /*context*/,
      const proto::internal::GetShardAssignmentsRequest* /*request*/,
      proto::internal::GetShardAssignmentsResponse* /*response*/) override {
    ++calls;
    return refuses ? grpc::Status(grpc::StatusCode::UNAVAILABLE, "not the leader")
                   : grpc::Status::OK;
  }

  std::atomic<int> calls{0};
  std::atomic<bool> refuses{false};
};

class FakeClientApi final : public proto::VectorDBService::Service {
 public:
  grpc::Status CreateCollection(grpc::ServerContext* /*context*/,
                                const proto::CreateCollectionRequest* /*request*/,
                                proto::CreateCollectionResponse* /*response*/) override {
    ++creates;
    return refuses ? grpc::Status(grpc::StatusCode::UNAVAILABLE, "not the leader")
                   : grpc::Status::OK;
  }

  std::atomic<int> creates{0};
  std::atomic<bool> refuses{false};
};

// Two coordinators behind one target.
class LeaderChannelTest {
 public:
  LeaderChannelTest() {
    for (auto& node : nodes_) Start(node);
    channel_ = rpc::MakeLeaderChannel(*test::ClusterTls(),
                                      "ipv4:127.0.0.1:" + std::to_string(nodes_[0].server->port()) +
                                          ",127.0.0.1:" + std::to_string(nodes_[1].server->port()));
    stub_ = proto::internal::InternalService::NewStub(channel_);
    client_ = proto::VectorDBService::NewStub(channel_);
  }

  // No node leads when `leader` is -1.
  void Elect(int leader) {
    for (int i = 0; i < 2; ++i) {
      auto* server = nodes_[i].server->get();
      if (server == nullptr) continue;  // it is down
      server->GetHealthCheckService()->SetServingStatus(rpc::kLeaderHealthService, i == leader);
    }
  }

  grpc::Status Call(std::chrono::milliseconds limit = std::chrono::seconds(10)) {
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + limit);
    proto::internal::GetShardAssignmentsResponse response;
    return stub_->GetShardAssignments(&context, {}, &response);
  }

  grpc::Status Create() {
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
    proto::CreateCollectionResponse response;
    return client_->CreateCollection(&context, {}, &response);
  }

  struct Node {
    FakeInternalService internal;
    FakeClientApi client_api;
    std::unique_ptr<test::TestGrpcServer> server;
  };

  // Starts the server of the node. After the first start it keeps its port.
  static void Start(Node& node) {
    grpc::EnableDefaultHealthCheckService(true);
    node.server = std::make_unique<test::TestGrpcServer>(
        std::initializer_list<grpc::Service*>{&node.internal, &node.client_api},
        node.server ? node.server->port() : 0);
    grpc::EnableDefaultHealthCheckService(false);
    REQUIRE(node.server->ok());
  }

  std::array<Node, 2> nodes_;
  std::shared_ptr<grpc::Channel> channel_;
  std::unique_ptr<proto::internal::InternalService::Stub> stub_;
  std::unique_ptr<proto::VectorDBService::Stub> client_;
};

TEST_CASE_FIXTURE(LeaderChannelTest, "Every call goes to the leader") {
  Elect(1);
  for (int i = 0; i < 6; ++i) {
    const auto status = Call();
    INFO(status.error_message());
    CHECK(status.ok());
  }
  CHECK_EQ(nodes_[0].internal.calls, 0);
  CHECK_EQ(nodes_[1].internal.calls, 6);

  // The channel follows the leadership, also when the old leader is gone.
  nodes_[1].server->Shutdown();
  Elect(0);
  CHECK(Call().ok());
  CHECK_EQ(nodes_[0].internal.calls, 1);
}

TEST_CASE_FIXTURE(LeaderChannelTest, "A call waits for the next leader") {
  Elect(-1);
  CHECK_EQ(Call(std::chrono::milliseconds(300)).error_code(), grpc::StatusCode::DEADLINE_EXCEEDED);

  std::thread election([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(700));
    Elect(0);
  });
  // Also a call that changes something: no coordinator got it yet.
  const auto status = Create();
  election.join();
  INFO(status.error_message());
  CHECK(status.ok());
  CHECK_EQ(nodes_[0].client_api.creates, 1);
}

// The limits below are shorter than the 5 seconds between two looks of gRPC at
// a connection that no call waits for.
TEST_CASE_FIXTURE(LeaderChannelTest, "A lookup finds a new leader in time") {
  Elect(1);
  REQUIRE(Call().ok());
  // The channel can hear of the change after the call, and then the old leader
  // refuses it.
  nodes_[1].internal.refuses = true;
  Elect(0);
  const auto status = Call(rpc::kLeaderLookupTimeout);
  INFO(status.error_message());
  CHECK(status.ok());
  CHECK_EQ(nodes_[0].internal.calls, 1);
}

TEST_CASE_FIXTURE(LeaderChannelTest, "A lookup finds a coordinator that started late") {
  for (auto& node : nodes_) node.server->Shutdown();
  CHECK_FALSE(Call(std::chrono::milliseconds(300)).ok());
  for (auto& node : nodes_) Start(node);
  Elect(0);
  const auto status = Call(rpc::kLeaderLookupTimeout);
  INFO(status.error_message());
  CHECK(status.ok());
}

TEST_CASE_FIXTURE(LeaderChannelTest, "LookUpAtLeader says that no leader answered") {
  Elect(-1);
  proto::internal::GetShardAssignmentsResponse response;
  const auto status = rpc::LookUpAtLeader(
      *stub_, &proto::internal::InternalService::Stub::GetShardAssignments, {}, &response);
  CHECK_EQ(status.error_code(), grpc::StatusCode::UNAVAILABLE);
}

TEST_CASE_FIXTURE(LeaderChannelTest, "Only a call that reads is tried again") {
  Elect(0);
  nodes_[0].internal.refuses = true;
  CHECK_EQ(Call().error_code(), grpc::StatusCode::UNAVAILABLE);
  CHECK_EQ(nodes_[0].internal.calls, 5);

  nodes_[0].client_api.refuses = true;
  CHECK_EQ(Create().error_code(), grpc::StatusCode::UNAVAILABLE);
  CHECK_EQ(nodes_[0].client_api.creates, 1);
}

TEST_CASE("A server without the health service gets calls") {
  FakeInternalService service;
  const test::TestGrpcServer server({&service});
  REQUIRE(server.ok());
  const auto stub = proto::internal::InternalService::NewStub(
      rpc::MakeLeaderChannel(*test::ClusterTls(), server.address()));
  grpc::ClientContext context;
  proto::internal::GetShardAssignmentsResponse response;
  CHECK(stub->GetShardAssignments(&context, {}, &response).ok());
  CHECK_EQ(service.calls, 1);
}

}  // namespace
