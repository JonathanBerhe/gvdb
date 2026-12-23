// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "server/cluster_steps.h"

#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <thread>
#include <utility>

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
  auto heartbeat = std::make_unique<cluster::HeartbeatSender>(coordinators, std::move(tls), node_id,
                                                              address, node_type, ShutdownFlag(),
                                                              tracker, std::move(segment_store));
  heartbeat->Start();
  return heartbeat;
}

void WaitForDrainCompletion(const std::string& coordinators, int node_id,
                            std::chrono::seconds timeout, const rpc::InternalTls& tls) {
  if (coordinators.empty() || timeout.count() <= 0) return;

  auto channel = rpc::MakeLeaderChannel(tls, coordinators);
  auto stub = proto::internal::InternalService::NewStub(channel);

  const auto deadline = std::chrono::steady_clock::now() + timeout;
  // The coordinator health loop runs once a second, so a faster poll only
  // spins before the coordinator sees the draining node.
  const auto poll_interval = std::chrono::milliseconds(1000);
  int consecutive_rpc_failures = 0;

  while (std::chrono::steady_clock::now() < deadline) {
    proto::internal::GetShardAssignmentsRequest req;
    req.set_collection_id(0);  // All collections.
    proto::internal::GetShardAssignmentsResponse resp;
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));

    auto status = stub->GetShardAssignments(&ctx, req, &resp);
    if (!status.ok()) {
      ++consecutive_rpc_failures;
      common::Logger::Instance().Warn("Drain wait: GetShardAssignments failed (attempt {}): {}",
                                      consecutive_rpc_failures, status.error_message());
      // A short exponential backoff, capped so the loop still polls within
      // the budget.
      auto backoff = std::chrono::milliseconds(
          std::min(2000, 250 * (1 << std::min(3, consecutive_rpc_failures - 1))));
      if (std::chrono::steady_clock::now() + backoff >= deadline) break;
      std::this_thread::sleep_for(backoff);
      continue;
    }
    consecutive_rpc_failures = 0;

    const auto self = static_cast<uint32_t>(node_id);
    const bool still_assigned =
        std::any_of(resp.assignments().begin(), resp.assignments().end(), [&](const auto& a) {
          return a.primary_node_id() == self ||
                 std::find(a.node_ids().begin(), a.node_ids().end(), self) != a.node_ids().end();
        });
    if (!still_assigned) {
      common::Logger::Instance().Info("Drain wait: node {} has no remaining shard assignments",
                                      node_id);
      return;
    }
    // Do not sleep past the deadline when it is close.
    if (std::chrono::steady_clock::now() + poll_interval >= deadline) break;
    std::this_thread::sleep_for(poll_interval);
  }
  common::Logger::Instance().Warn(
      "Drain wait: timeout reached with shards still assigned to node {} "
      "(coordinator will fall back to heartbeat-timeout eviction)",
      node_id);
}

}  // namespace gvdb::server
