// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include <doctest/doctest.h>

#include <atomic>
#include <chrono>
#include <string>
#include <vector>

#include "cluster/datanode/heartbeat_sender.h"
#include "cluster/datanode/primary_term_tracker.h"
#include "internal.grpc.pb.h"
#include "support/cluster_tls.h"
#include "support/grpc_server.h"
#include "support/wait.h"

namespace {

using namespace gvdb;
using proto::internal::NodeStatus;

// A coordinator that keeps the heartbeats. A leader names the others.
class FakeCoordinator final : public proto::internal::InternalService::Service {
 public:
  grpc::Status Heartbeat(grpc::ServerContext* /*context*/,
                         const proto::internal::HeartbeatRequest* request,
                         proto::internal::HeartbeatResponse* response) override {
    received.push_back(request->node_info());
    ++calls;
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
  std::vector<std::string> others;
  bool names_primary = false;
  bool fails = false;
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

  std::atomic<bool> shutdown{true};
  cluster::PrimaryTermTracker tracker;
  cluster::HeartbeatSender sender(leader_server.address(), test::ClusterTls(), 101, "data-1:50060",
                                  proto::internal::NODE_TYPE_DATA_NODE, shutdown, &tracker);
  CHECK(sender.SendHeartbeat(NodeStatus::NODE_STATUS_READY));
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
  CHECK_FALSE(sender.SendHeartbeat(NodeStatus::NODE_STATUS_READY));
  CHECK_EQ(second.received.size(), 2);
  CHECK_EQ(third.received.size(), 2);

  // The group has only two coordinators now, and one of them is down.
  leader.fails = false;
  leader.others = {third_server.address()};
  third_server.Shutdown();
  CHECK(sender.DrainAndStop());
  CHECK_EQ(leader.received.back().status(), NodeStatus::NODE_STATUS_DRAINING);
  CHECK_EQ(second.received.size(), 2);
  CHECK_EQ(third.received.size(), 2);
}

TEST_CASE("The heartbeats go on after one that fails") {
  FakeCoordinator leader;
  leader.fails = true;
  const test::TestGrpcServer server({&leader});
  std::atomic<bool> shutdown{false};
  cluster::HeartbeatSender sender(server.address(), test::ClusterTls(), 101, "data-1:50060",
                                  proto::internal::NODE_TYPE_DATA_NODE, shutdown, nullptr);
  sender.Start();
  CHECK(test::WaitFor([&] { return leader.calls >= 2; }, std::chrono::seconds(5)));
  shutdown = true;
  sender.Stop();
}

}  // namespace
