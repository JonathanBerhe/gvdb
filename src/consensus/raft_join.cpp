// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Joining a Raft group: the --raft-peers parsing, the startup probe for a
// group that runs, and the join request to its leader.

#include "consensus/raft_node.h"

#include <libnuraft/nuraft.hxx>

#include <algorithm>
#include <chrono>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "absl/strings/str_cat.h"
#include "common/logger.h"
#include "consensus/gvdb_state_manager.h"
#include "core/status.h"

namespace gvdb::consensus {

namespace {

// How long a node that left its group waits for the group at its start. After
// a restart of the whole cluster, the other coordinators need some time.
constexpr std::chrono::seconds kGroupWait{60};

}  // namespace

absl::StatusOr<RaftPeerSpec> ParseRaftPeerSpec(const std::string& spec) {
  // Be tolerant of whitespace introduced by hand-edited YAML / env vars:
  // strip leading/trailing whitespace on the whole spec, the id, and the
  // endpoint. Reject any embedded whitespace in the id or inside the
  // endpoint's host/port to keep errors unambiguous.
  auto strip = [](const std::string& s) {
    auto begin = s.find_first_not_of(" \t\r\n");
    if (begin == std::string::npos) return std::string();
    auto end = s.find_last_not_of(" \t\r\n");
    return s.substr(begin, end - begin + 1);
  };

  std::string trimmed = strip(spec);
  auto first_colon = trimmed.find(':');
  if (first_colon == std::string::npos || first_colon == 0) {
    return absl::InvalidArgumentError(
        absl::StrCat("Raft peer must be 'id:host:port', got: ", spec));
  }
  RaftPeerSpec out;
  std::string id_str = strip(trimmed.substr(0, first_colon));
  if (id_str.find_first_of(" \t\r\n") != std::string::npos) {
    return absl::InvalidArgumentError(absl::StrCat("Raft peer id contains whitespace in: ", spec));
  }
  try {
    out.id = std::stoi(id_str);
  } catch (const std::exception&) {
    return absl::InvalidArgumentError(absl::StrCat("Raft peer id must be an integer in: ", spec));
  }
  if (out.id <= 0) {
    return absl::InvalidArgumentError(absl::StrCat("Raft peer id must be > 0 in: ", spec));
  }
  out.endpoint = strip(trimmed.substr(first_colon + 1));
  if (out.endpoint.empty() || !out.endpoint.contains(':') ||
      out.endpoint.find(':') == out.endpoint.size() - 1 ||
      out.endpoint.find_first_of(" \t\r\n") != std::string::npos) {
    return absl::InvalidArgumentError(
        absl::StrCat("Raft peer endpoint must be 'host:port' in: ", spec));
  }
  return out;
}

absl::StatusOr<std::vector<RaftPeerSpec>> ParseRaftPeers(int self_id,
                                                         const std::vector<std::string>& peers) {
  std::vector<RaftPeerSpec> parsed;
  parsed.reserve(peers.size());
  std::set<int> seen_ids;
  for (const auto& peer : peers) {
    ASSIGN_OR_RETURN(parsed.emplace_back(), ParseRaftPeerSpec(peer));
    if (!seen_ids.insert(parsed.back().id).second) {
      return absl::InvalidArgumentError(
          absl::StrCat("Duplicate Raft peer id ", parsed.back().id, " in --raft-peers"));
    }
  }
  if (!parsed.empty() && !seen_ids.contains(self_id)) {
    return absl::InvalidArgumentError(absl::StrCat("--node-id ", self_id,
                                                   " does not appear in --raft-peers, the declared "
                                                   "peer list must include this node"));
  }
  return parsed;
}

std::string RaftNode::GrpcAddress(int32_t node_id) const {
  // Node ids start at 1, and the addresses are in the order of the ids.
  const auto index = static_cast<size_t>(node_id) - 1;
  const auto& addresses = config_.coordinator_grpc_peers;
  return index < addresses.size() ? addresses[index] : "";
}

std::optional<RaftNode::RunningGroup> RaftNode::FindRunningGroup() const {
  // One call after the other: when the group runs, the first coordinator
  // almost always answers. Only the first start of a cluster asks all of them
  // for nothing.
  constexpr std::chrono::milliseconds kTimeout{1500};
  const std::string self = GrpcAddress(config_.node_id);
  for (const auto& peer : config_.coordinator_grpc_peers) {
    if (peer.empty() || peer == self) continue;
    auto group = peer_client_->GetGroup(peer, kTimeout);
    const std::string leader = group.ok() ? GrpcAddress(group->leader_id) : "";
    if (!leader.empty() && leader != self) {
      if (leader != peer) group = peer_client_->GetGroup(leader, kTimeout);
      if (group.ok() && GrpcAddress(group->leader_id) == leader) {
        common::Logger::Instance().Info("Found a Raft group of {} with leader {} ({})",
                                        group->member_ids.size(), group->leader_id, leader);
        return RunningGroup{
            .leader = leader,
            .has_this_node = std::ranges::contains(group->member_ids, config_.node_id)};
      }
    }
    common::Logger::Instance().Debug(
        "No Raft leader through {} ({})", peer,
        group.ok() ? "it knows no leader" : std::string(group.status().message()));
  }
  return std::nullopt;
}

absl::Status RaftNode::PrepareGroup() {
  ASSIGN_OR_RETURN(const auto peers, ParseRaftPeers(config_.node_id, config_.peers));
  const auto saved = state_mgr_->load_config();
  // A node that shuts down leaves its group. It can only join again, because
  // the group goes on without it.
  const bool left_group = saved->get_server(config_.node_id) == nullptr;
  const bool has_data =
      saved->get_servers().size() > 1 || state_mgr_->load_log_store()->next_slot() > 1;

  auto running = FindRunningGroup();
  const auto deadline = std::chrono::steady_clock::now() + kGroupWait;
  while (left_group && !running && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::seconds(1));
    running = FindRunningGroup();
  }

  if (left_group && !running) {
    return absl::UnavailableError(
        "This coordinator left its Raft group, and no other coordinator answers with a leader");
  }
  if (left_group || (running && !running->has_this_node)) {
    // NuRaft adds only a node that is in no other group. The group has all
    // the data, so the old data of this node can go.
    if (has_data || left_group) {
      common::Logger::Instance().Info("The Raft group does not have this node: it joins as new");
      RETURN_IF_ERROR(DeleteState());
      RETURN_IF_ERROR(OpenState());
    }
    joining_peer_ = running->leader;
    return absl::OkStatus();
  }
  if (has_data) {
    // Members can join and leave while the group runs, so the saved group
    // counts and not the declared one.
    common::Logger::Instance().Info("Using the saved Raft group with {} member(s)",
                                    saved->get_servers().size());
    return absl::OkStatus();
  }

  for (const auto& peer : peers) {
    if (peer.id == config_.node_id) continue;  // self already in config
    saved->get_servers().push_back(nuraft::cs_new<nuraft::srv_config>(peer.id, peer.endpoint));
  }
  state_mgr_->save_config(*saved);
  common::Logger::Instance().Info("New Raft group with {} member(s)", saved->get_servers().size());
  return absl::OkStatus();
}

bool RaftNode::WaitForMembership(std::chrono::steady_clock::time_point deadline) const {
  while (true) {
    // Before the join, the list has only this node. The leader then sends its
    // list without this node, and at last the list with all the members.
    if (GetClusterMembership().size() > 1 && HasMember(config_.node_id)) return true;
    if (std::chrono::steady_clock::now() >= deadline) return false;
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
}

absl::Status RaftNode::AnnounceJoinToCluster() {
  // Called from Start() after InitializeNuRaft returns, only when
  // PrepareGroup set joining_peer_. Calls JoinCluster on the leader. If the
  // leader changed, the answer has the current_leader_id, and we retry
  // against that one.
  //
  // Retry strategy: exponential backoff (250ms → 500ms → 1s → 2s → 4s,
  // capped) bounded by an absolute wall-clock deadline of kTotalBudget.
  // Concurrent scale-up (two pods joining simultaneously) is the dominant
  // hard case: the leader serializes via NuRaft's CONFIG_CHANGING gate,
  // so the second pod sees Unavailable until the first commits. add_srv
  // typically commits in 100-300ms; snapshot-install for log catch-up
  // can extend that to seconds. 20s total budget accommodates both.
  if (joining_peer_.empty() || config_.coordinator_grpc_peers.empty()) {
    return absl::FailedPreconditionError("AnnounceJoinToCluster called without joining_peer_ set");
  }

  const std::string self_endpoint =
      config_.advertise_address.empty() ? config_.listen_address : config_.advertise_address;

  constexpr auto kTotalBudget = std::chrono::seconds(20);
  constexpr auto kInitialBackoff = std::chrono::milliseconds(250);
  constexpr auto kMaxBackoff = std::chrono::seconds(4);
  constexpr auto kJoinWait = std::chrono::seconds(5);
  const auto deadline = std::chrono::steady_clock::now() + kTotalBudget;

  std::string target = joining_peer_;
  auto backoff = kInitialBackoff;
  int attempt = 0;
  while (std::chrono::steady_clock::now() < deadline) {
    ++attempt;
    auto reply =
        peer_client_->JoinCluster(target, config_.node_id, self_endpoint, std::chrono::seconds(5));
    if (!reply.ok()) {
      common::Logger::Instance().Warn("JoinCluster attempt {} to {} transport failure: {}", attempt,
                                      target, reply.status().message());
    } else if (reply->success) {
      common::Logger::Instance().Info("JoinCluster accepted on attempt {} via {}: {}", attempt,
                                      target, reply->message);
      // The leader answers before the group changes. When this node has the
      // new list of members, it also has the log up to that change.
      if (WaitForMembership(std::min(deadline, std::chrono::steady_clock::now() + kJoinWait))) {
        joining_peer_.clear();
        return absl::OkStatus();
      }
      common::Logger::Instance().Warn("This node is not a member after the join, trying again");
    } else if (reply->current_leader_id > 0) {
      // Non-leader redirect: follow the returned leader id without
      // consuming extra backoff (the target was simply wrong).
      std::string new_target = GrpcAddress(reply->current_leader_id);
      if (!new_target.empty() && new_target != target) {
        common::Logger::Instance().Info("JoinCluster redirected to leader_id={} ({})",
                                        reply->current_leader_id, new_target);
        target = new_target;
        continue;
      }
      common::Logger::Instance().Warn(
          "JoinCluster redirect to leader_id={} unresolvable (grpc_peers has {} entries); "
          "will retry on same target",
          reply->current_leader_id, config_.coordinator_grpc_peers.size());
    } else {
      // Non-success without a leader hint: usually CONFIG_CHANGING from
      // a concurrent add_srv. The message surfaces the NuRaft code for
      // diagnosability. Back off and retry the same target (it may still
      // be leader, just busy).
      common::Logger::Instance().Warn(
          "JoinCluster attempt {} denied: {} (leader_id=0; likely concurrent config change)",
          attempt, reply->message);
    }

    // Exponential backoff, capped at kMaxBackoff. Don't oversleep the deadline.
    auto remaining = deadline - std::chrono::steady_clock::now();
    if (remaining <= std::chrono::milliseconds(0)) break;
    auto remaining_ms = std::chrono::duration_cast<std::chrono::milliseconds>(remaining);
    auto sleep_for = std::min(backoff, remaining_ms);
    std::this_thread::sleep_for(sleep_for);
    // kMaxBackoff is seconds; cast to milliseconds for comparison.
    auto max_backoff_ms = std::chrono::duration_cast<std::chrono::milliseconds>(kMaxBackoff);
    backoff = std::min(backoff * 2, max_backoff_ms);
  }

  return absl::UnavailableError(
      absl::StrCat("AnnounceJoinToCluster: no coordinator accepted the join after ", attempt,
                   " attempts within ", kTotalBudget.count(), "s"));
}

}  // namespace gvdb::consensus
