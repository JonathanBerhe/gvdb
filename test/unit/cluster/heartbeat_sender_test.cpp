// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include <doctest/doctest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <string>
#include <thread>
#include <vector>

#include "cluster/datanode/heartbeat_sender.h"
#include "cluster/datanode/primary_term_tracker.h"
#include "internal.grpc.pb.h"
#include "support/cluster_tls.h"
#include "support/grpc_server.h"
#include "support/wait.h"

namespace {

using namespace gvdb;
using namespace std::chrono_literals;
using proto::internal::NodeStatus;

// A coordinator that keeps the heartbeats. A leader names the others.
class FakeCoordinator final : public proto::internal::InternalService::Service {
 public:
  grpc::Status Heartbeat(grpc::ServerContext* context,
                         const proto::internal::HeartbeatRequest* request,
                         proto::internal::HeartbeatResponse* response) override {
    received.push_back(request->node_info());
    if (request->node_info().status() == NodeStatus::NODE_STATUS_DRAINING) ++draining;
    ++calls;
    while (hangs && !context->IsCancelled()) std::this_thread::sleep_for(5ms);
    if (fails) return grpc::Status(grpc::StatusCode::INTERNAL, "broken");
    response->set_acknowledged(true);
    for (const auto& address : others) response->add_other_coordinators(address);
    if (names_primary) {
      auto* shard = response->add_shard_primaries();
      shard->set_shard_id(3);
      shard->set_primary_node_id(101);
      shard->set_term(5);
    }
    return grpc::Status::OK;
  }

  std::vector<proto::internal::NodeInfo> received;
  std::atomic<int> calls{0};
  std::atomic<int> draining{0};
  std::vector<std::string> others;
  bool names_primary = false;
  std::atomic<bool> fails{false};
  std::atomic<bool> hangs{false};
};

TEST_CASE("A node sends its heartbeats to all coordinators") {
  FakeCoordinator leader;
  FakeCoordinator second;
  FakeCoordinator third;
  test::TestGrpcServer leader_server({&leader});
  test::TestGrpcServer second_server({&second});
  test::TestGrpcServer third_server({&third});
  leader.others = {second_server.address(), third_server.address()};
  leader.names_primary = true;

  cluster::PrimaryTermTracker tracker;
  cluster::HeartbeatSender sender(leader_server.address(), test::ClusterTls(), 101, "data-1:50060",
                                  proto::internal::NODE_TYPE_DATA_NODE, &tracker);
  CHECK(sender.SendHeartbeat());
  for (const auto* coordinator : {&leader, &second, &third}) {
    REQUIRE_EQ(coordinator->received.size(), 1);
    CHECK_EQ(coordinator->received[0].node_id(), 101);
    CHECK_EQ(coordinator->received[0].grpc_address(), "data-1:50060");
    CHECK_EQ(coordinator->received[0].status(), NodeStatus::NODE_STATUS_READY);
  }
  CHECK_EQ(tracker.Get(3).term, 5);
  CHECK(tracker.Get(3).is_primary);

  // Without an answer of the leader, the others still get the heartbeat.
  leader.fails = true;
  CHECK_FALSE(sender.SendHeartbeat());
  CHECK_EQ(second.received.size(), 2);
  CHECK_EQ(third.received.size(), 2);

  // The group has only two coordinators now, and one of them is down.
  leader.fails = false;
  leader.others = {third_server.address()};
  third_server.Shutdown();
  sender.Start();
  CHECK(sender.Drain(10s));
  sender.Stop();
  CHECK_EQ(leader.received.back().status(), NodeStatus::NODE_STATUS_DRAINING);
  CHECK_EQ(second.received.size(), 2);
  CHECK_EQ(third.received.size(), 2);
}

TEST_CASE("The heartbeats go on after one that fails") {
  FakeCoordinator leader;
  leader.fails = true;
  const test::TestGrpcServer server({&leader});
  cluster::HeartbeatSender sender(server.address(), test::ClusterTls(), 101, "data-1:50060",
                                  proto::internal::NODE_TYPE_DATA_NODE);
  sender.Start();
  CHECK(test::WaitFor([&] { return leader.calls >= 2; }, std::chrono::seconds(5)));
  sender.Stop();
}

// A node that drains still has shards to give away. Without heartbeats, the
// coordinator would treat it as failed.
TEST_CASE("The heartbeats go on while the node drains") {
  FakeCoordinator leader;
  const test::TestGrpcServer server({&leader});
  cluster::HeartbeatSender sender(server.address(), test::ClusterTls(), 101, "data-1:50060",
                                  proto::internal::NODE_TYPE_DATA_NODE);
  sender.Start();
  REQUIRE(test::WaitFor([&] { return leader.calls >= 1; }));
  CHECK_EQ(leader.draining, 0);
  // The node does not wait for the time of the next heartbeat.
  const auto start = std::chrono::steady_clock::now();
  CHECK(sender.Drain(10s));
  CHECK_LT(std::chrono::steady_clock::now() - start, 1500ms);
  CHECK(test::WaitFor([&] { return leader.draining >= 3; }));
  sender.Stop();
  // No heartbeat after the first one with this status says "ready".
  const auto first = std::ranges::find(leader.received, NodeStatus::NODE_STATUS_DRAINING,
                                       &proto::internal::NodeInfo::status);
  CHECK(std::all_of(first, leader.received.end(), [](const auto& node) {
    return node.status() == NodeStatus::NODE_STATUS_DRAINING;
  }));
}

TEST_CASE("The end of the heartbeats does not wait for a coordinator that hangs") {
  FakeCoordinator leader;
  FakeCoordinator second;
  test::TestGrpcServer second_server({&second});
  leader.others = {second_server.address()};
  test::TestGrpcServer server({&leader});
  cluster::HeartbeatSender sender(server.address(), test::ClusterTls(), 101, "data-1:50060",
                                  proto::internal::NODE_TYPE_DATA_NODE);
  bool leader_hangs = false;
  bool second_hangs = false;
  SUBCASE("the leader") { leader_hangs = true; }
  SUBCASE("another coordinator") { second_hangs = true; }
  SUBCASE("both") { leader_hangs = second_hangs = true; }
  // The first heartbeat tells the node that there is a second coordinator.
  REQUIRE(sender.SendHeartbeat());
  leader.hangs = leader_hangs;
  second.hangs = second_hangs;
  sender.Start();
  auto& hanging = leader_hangs ? leader : second;
  REQUIRE(test::WaitFor([&] { return hanging.calls >= 2; }));

  const auto start = std::chrono::steady_clock::now();
  if (leader_hangs) CHECK_FALSE(sender.Drain(100ms));
  sender.Stop();
  CHECK_LT(std::chrono::steady_clock::now() - start, 700ms);
}

TEST_CASE("A node tells the leader again that it drains") {
  FakeCoordinator leader;
  leader.fails = true;
  const test::TestGrpcServer server({&leader});
  cluster::HeartbeatSender sender(server.address(), test::ClusterTls(), 101, "data-1:50060",
                                  proto::internal::NODE_TYPE_DATA_NODE);
  sender.Start();
  std::thread recovery([&] {
    CHECK(test::WaitFor([&] { return leader.draining >= 1; }));
    leader.fails = false;
  });
  CHECK(sender.Drain(20s));
  recovery.join();
  CHECK_GE(leader.draining, 2);
}

}  // namespace
