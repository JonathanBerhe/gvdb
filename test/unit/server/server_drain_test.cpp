// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include <doctest/doctest.h>
#include <grpcpp/grpcpp.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>
#include <utility>

#include "internal.grpc.pb.h"
#include "server/cluster_steps.h"
#include "support/cluster_tls.h"
#include "support/grpc_server.h"
#include "support/node_info.h"

namespace {

using namespace gvdb;
using namespace std::chrono_literals;

// A coordinator whose shard map names node 101 in the first `polls_with_shards`
// answers.
class FakeCoordinator final : public proto::internal::InternalService::Service {
 public:
  grpc::Status Heartbeat(grpc::ServerContext* context,
                         const proto::internal::HeartbeatRequest* request,
                         proto::internal::HeartbeatResponse* response) override {
    if (request->node_info().status() == proto::internal::NodeStatus::NODE_STATUS_DRAINING) {
      ++draining;
    }
    WaitWhile(heartbeats_hang, *context);
    response->set_acknowledged(true);
    return grpc::Status::OK;
  }

  grpc::Status GetShardAssignments(
      grpc::ServerContext* context, const proto::internal::GetShardAssignmentsRequest* /*request*/,
      proto::internal::GetShardAssignmentsResponse* response) override {
    auto* shard = response->add_assignments();
    const bool named = ++polls <= polls_with_shards;
    if (polls == failing_poll) return grpc::Status(grpc::StatusCode::INTERNAL, "broken");
    WaitWhile(polls_hang, *context);
    shard->set_primary_node_id(named && !as_replica ? 101 : 102);
    shard->add_node_ids(named && as_replica ? 101 : 103);
    return grpc::Status::OK;
  }

  grpc::Status GetClusterHealth(grpc::ServerContext* /*context*/,
                                const proto::internal::GetClusterHealthRequest* /*request*/,
                                proto::internal::GetClusterHealthResponse* response) override {
    // Only a data node that stays can take the shards.
    *response->add_nodes() = test::DataNodeInfo(101, "data-1:50060");
    auto query_node = test::DataNodeInfo(201, "query-1:50070");
    query_node.set_node_type(proto::internal::NodeType::NODE_TYPE_QUERY_NODE);
    *response->add_nodes() = std::move(query_node);
    *response->add_nodes() =
        test::DataNodeInfo(102, "data-2:50060",
                           other_node_ready ? proto::internal::NodeStatus::NODE_STATUS_READY
                                            : proto::internal::NodeStatus::NODE_STATUS_DRAINING);
    return grpc::Status::OK;
  }

  int polls_with_shards = 0;
  bool as_replica = false;
  bool other_node_ready = true;
  int failing_poll = 0;
  bool heartbeats_hang = false;
  bool polls_hang = false;
  std::atomic<int> polls{0};
  // The heartbeats that say that the node drains.
  std::atomic<int> draining{0};

 private:
  // Until the client gives up.
  static void WaitWhile(bool hangs, const grpc::ServerContext& context) {
    while (hangs && !context.IsCancelled()) std::this_thread::sleep_for(5ms);
  }
};

bool Drain(const std::string& coordinators, std::chrono::milliseconds timeout,
           std::chrono::milliseconds give_up) {
  const auto heartbeat =
      server::StartHeartbeat(coordinators, test::ClusterTls(), 101, "data-1:50060", "",
                             proto::internal::NodeType::NODE_TYPE_DATA_NODE);
  return server::DrainNode(*heartbeat, coordinators, 101,
                           {.timeout = timeout, .poll = 5ms, .give_up = give_up},
                           *test::ClusterTls());
}

TEST_CASE("A data node that stops waits until it has no shards") {
  FakeCoordinator coordinator;
  const test::TestGrpcServer server({&coordinator});
  SUBCASE("it has no shards at all") { coordinator.polls_with_shards = 0; }
  SUBCASE("it is the primary of a shard") { coordinator.polls_with_shards = 3; }
  SUBCASE("it has a replica") {
    coordinator.polls_with_shards = 3;
    coordinator.as_replica = true;
  }
  CHECK(Drain(server.address(), 20s, 20s));
  CHECK_EQ(coordinator.polls, coordinator.polls_with_shards + 1);
}

TEST_CASE("A data node that stops does not wait without need") {
  FakeCoordinator coordinator;
  coordinator.polls_with_shards = 1'000'000;
  test::TestGrpcServer server({&coordinator});
  const auto start = std::chrono::steady_clock::now();
  SUBCASE("no other data node is ready") {
    coordinator.other_node_ready = false;
    CHECK_FALSE(Drain(server.address(), 20s, 100ms));
  }
  SUBCASE("no coordinator answers") {
    const std::string address = server.address();
    server.Shutdown();
    CHECK_FALSE(Drain(address, 20s, 100ms));
  }
  CHECK_LT(std::chrono::steady_clock::now() - start, 10s);
}

TEST_CASE("A data node waits as long as another one can take its shards") {
  FakeCoordinator coordinator;
  // These polls take longer than the time to give up.
  coordinator.polls_with_shards = 60;
  SUBCASE("the leader always answers") {}
  SUBCASE("the leader does not answer one late poll") { coordinator.failing_poll = 55; }
  const test::TestGrpcServer server({&coordinator});
  CHECK(Drain(server.address(), 20s, 200ms));
}

TEST_CASE("The drain of a data node keeps its time limit") {
  FakeCoordinator coordinator;
  coordinator.polls_with_shards = 1'000'000;
  std::chrono::milliseconds timeout = 1200ms;
  SUBCASE("the shards stay") {}
  SUBCASE("the leader hangs at the heartbeats") { coordinator.heartbeats_hang = true; }
  SUBCASE("the leader hangs at the polls") { coordinator.polls_hang = true; }
  SUBCASE("the node waits for no drain") { timeout = 0ms; }
  const test::TestGrpcServer server({&coordinator});
  const auto start = std::chrono::steady_clock::now();
  // The end of the heartbeats counts too.
  CHECK_FALSE(Drain(server.address(), timeout, 20s));
  CHECK_LT(std::chrono::steady_clock::now() - start, timeout + 700ms);
  if (!coordinator.heartbeats_hang) CHECK_GT(coordinator.draining, 0);
  CHECK_EQ(coordinator.polls > 0, timeout > 0ms && !coordinator.heartbeats_hang);
}

}  // namespace
