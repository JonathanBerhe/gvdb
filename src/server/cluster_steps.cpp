// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "server/cluster_steps.h"

#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <chrono>
#include <string>
#include <thread>
#include <utility>

#include "absl/strings/str_cat.h"
#include "cluster/coordinator/raft_peer_client.h"
#include "common/logger.h"
#include "internal.grpc.pb.h"
#include "rpc/leader_channel.h"
#include "server/bootstrap.h"

namespace gvdb::server {

absl::StatusOr<std::unique_ptr<consensus::RaftNode>> StartRaft(
    const consensus::RaftConfig& config, std::shared_ptr<const rpc::InternalTls> tls) {
  consensus::RaftTls raft_tls = cluster::MakeRaftTls(tls);
  auto peer_client = std::make_shared<cluster::GrpcRaftPeerClient>(std::move(tls));
  auto created = consensus::RaftNode::Create(config, std::move(raft_tls), std::move(peer_client));
  if (!created.ok()) return WithPrefix("Failed to start Raft: ", created.status());
  std::unique_ptr<consensus::RaftNode> raft = std::move(*created);
  if (auto status = raft->Start(); !status.ok()) {
    return WithPrefix("Failed to start Raft: ", status);
  }
  return raft;
}

void WaitForLeaderElection(const consensus::RaftNode& raft, std::chrono::seconds timeout) {
  common::Logger::Instance().Info("Waiting up to {}s for leader election...", timeout.count());
  const auto start_time = std::chrono::steady_clock::now();
  while (!raft.IsLeader() && raft.GetLeaderId() < 0) {
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    if (ShutdownFlag().load()) break;
    if (std::chrono::steady_clock::now() - start_time > timeout) {
      common::Logger::Instance().Warn(
          "No Raft leader elected after {}s, continuing startup; "
          "election will complete when enough peers are reachable",
          timeout.count());
      break;
    }
  }
}

namespace {

// Asks the coordinator at `address` to remove `node_id` from the Raft group.
// Returns true when the group does not have the node any more.
bool AskToRemove(const std::string& address, int node_id, const rpc::InternalTls& tls) {
  const auto stub = proto::internal::InternalService::NewStub(tls.MakeChannel(address));
  proto::internal::RemovePeerRequest req;
  req.set_node_id(static_cast<uint32_t>(node_id));
  proto::internal::RemovePeerResponse resp;
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(3));
  const auto status = stub->RemovePeer(&ctx, req, &resp);
  if (status.ok() && resp.success()) return true;
  common::Logger::Instance().Info("{} did not remove this node from the Raft group: {}", address,
                                  status.ok() ? resp.message() : status.error_message());
  return false;
}

}  // namespace

void RemoveSelfFromRaft(consensus::RaftNode& raft, int node_id,
                        const std::vector<std::string>& grpc_peers, const rpc::InternalTls& tls) {
  if (grpc_peers.empty()) return;

  // This fits in the 30 s grace period that Kubernetes gives a pod by default.
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (std::chrono::steady_clock::now() < deadline) {
    const auto members = raft.GetClusterMembership();
    if (!raft.HasMember(node_id)) {
      common::Logger::Instance().Info("This node left the Raft group");
      return;
    }
    if (members.size() == 1) return;  // the last node keeps the group

    if (raft.IsLeader()) {
      // A scale-down stops the nodes with the highest ids, so the lowest id
      // stays the longest.
      int successor = 0;
      for (const auto& member : members) {
        if (member.node_id == node_id || member.is_learner) continue;
        if (successor == 0 || member.node_id < successor) successor = member.node_id;
      }
      if (raft.YieldLeadership(successor).ok()) continue;
    } else {
      const auto index = static_cast<size_t>(raft.GetLeaderId()) - 1;
      if (index < grpc_peers.size() && AskToRemove(grpc_peers[index], node_id, tls)) continue;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
  }
  common::Logger::Instance().Warn("This node is still in the Raft group when it stops");
}

void ReportLeadership(cluster::Coordinator& coordinator, grpc::Server& server,
                      const std::atomic<bool>& stop) {
  // Much shorter than an election, so the clients lose little time.
  constexpr std::chrono::milliseconds kInterval{100};
  absl::Status last = absl::UnknownError("not known yet");
  while (!stop.load()) {
    auto status = coordinator.CheckLeader();
    if (status != last) {
      server.GetHealthCheckService()->SetServingStatus(rpc::kLeaderHealthService, status.ok());
      common::Logger::Instance().Info("Coordinator role: {}",
                                      status.ok() ? "leader" : status.ToString());
      last = std::move(status);
    }
    std::this_thread::sleep_for(kInterval);
  }
  // The clients send their next calls to another coordinator.
  server.GetHealthCheckService()->SetServingStatus(rpc::kLeaderHealthService, false);
}

std::unique_ptr<cluster::HeartbeatSender> StartHeartbeat(
    const std::string& coordinators, std::shared_ptr<const rpc::InternalTls> tls, int node_id,
    const std::string& bind_address, const std::string& advertise_address,
    proto::internal::NodeType node_type, cluster::PrimaryTermTracker* tracker,
    std::shared_ptr<const storage::ISegmentStore> segment_store) {
  if (coordinators.empty()) return nullptr;
  const std::string& address = advertise_address.empty() ? bind_address : advertise_address;
  auto heartbeat = std::make_unique<cluster::HeartbeatSender>(
      coordinators, std::move(tls), node_id, address, node_type, tracker, std::move(segment_store));
  heartbeat->Start();
  return heartbeat;
}

namespace {

using InternalStub = proto::internal::InternalService::Stub;

using TimePoint = std::chrono::steady_clock::time_point;

// A poll takes 2 seconds at most, and it ends when the whole wait ends.
void SetPollDeadline(grpc::ClientContext& context, TimePoint end) {
  const auto left =
      std::chrono::duration_cast<std::chrono::milliseconds>(end - std::chrono::steady_clock::now());
  context.set_deadline(std::chrono::system_clock::now() +
                       std::min<std::chrono::milliseconds>(left, std::chrono::seconds(2)));
}

// Whether the shard map still gives a shard to the node.
absl::StatusOr<bool> HasShards(InternalStub& stub, uint32_t node_id, TimePoint end) {
  proto::internal::GetShardAssignmentsRequest request;
  request.set_collection_id(0);  // all collections
  proto::internal::GetShardAssignmentsResponse response;
  grpc::ClientContext context;
  SetPollDeadline(context, end);
  if (const auto status = stub.GetShardAssignments(&context, request, &response); !status.ok()) {
    return absl::UnavailableError(status.error_message());
  }
  return std::ranges::any_of(response.assignments(), [&](const auto& shard) {
    return shard.primary_node_id() == node_id || std::ranges::contains(shard.node_ids(), node_id);
  });
}

// Whether another data node can take the shards of the node.
absl::StatusOr<bool> OtherDataNodeIsReady(InternalStub& stub, uint32_t node_id, TimePoint end) {
  proto::internal::GetClusterHealthResponse response;
  grpc::ClientContext context;
  SetPollDeadline(context, end);
  const auto status = stub.GetClusterHealth(&context, {}, &response);
  if (!status.ok()) return absl::UnavailableError(status.error_message());
  return std::ranges::any_of(response.nodes(), [&](const auto& node) {
    return node.node_id() != node_id &&
           node.node_type() == proto::internal::NodeType::NODE_TYPE_DATA_NODE &&
           node.status() == proto::internal::NodeStatus::NODE_STATUS_READY;
  });
}

// Waits until the coordinator moved every shard off the node, or returns why
// the node waits no longer.
absl::Status WaitUntilNoShards(InternalStub& stub, uint32_t node_id, const DrainWait& wait,
                               TimePoint end) {
  // The last time when the shards could move.
  auto last_hope = std::chrono::steady_clock::now();
  while (true) {
    const auto has_shards = HasShards(stub, node_id, end);
    if (has_shards.ok() && !*has_shards) return absl::OkStatus();
    const auto other_node = OtherDataNodeIsReady(stub, node_id, end);
    const auto now = std::chrono::steady_clock::now();
    if (now + wait.poll >= end) return absl::DeadlineExceededError("the time to wait is over");
    if (has_shards.ok() && other_node.ok() && *other_node) {
      last_hope = now;
    } else if (now - last_hope >= wait.give_up) {
      if (has_shards.ok() && other_node.ok()) {
        return absl::UnavailableError("no other data node is ready");
      }
      return absl::UnavailableError(
          absl::StrCat("the leader of the coordinators does not answer: ",
                       (has_shards.ok() ? other_node : has_shards).status().message()));
    }
    std::this_thread::sleep_for(wait.poll);
  }
}

}  // namespace

bool DrainNode(cluster::HeartbeatSender& heartbeat, const std::string& coordinators, int node_id,
               const DrainWait& wait, const rpc::InternalTls& tls) {
  const auto end = std::chrono::steady_clock::now() + wait.timeout;
  // Without a leader that answers, no shard can move.
  const auto limit = std::min(wait.timeout, wait.give_up);
  const bool told =
      heartbeat.Drain(std::max<std::chrono::milliseconds>(limit, std::chrono::seconds(1)));

  absl::Status status = absl::UnavailableError("the leader of the coordinators does not answer");
  if (told) {
    const auto stub =
        proto::internal::InternalService::NewStub(rpc::MakeLeaderChannel(tls, coordinators));
    status = WaitUntilNoShards(*stub, static_cast<uint32_t>(node_id), wait, end);
  }
  if (status.ok()) {
    common::Logger::Instance().Info("Drain: no shard is on this node any more");
    return true;
  }
  common::Logger::Instance().Warn(
      "Drain: this node stops and can still have shards, because {}. A shard without another copy "
      "is not available until the node starts again",
      status.message());
  return false;
}

}  // namespace gvdb::server
