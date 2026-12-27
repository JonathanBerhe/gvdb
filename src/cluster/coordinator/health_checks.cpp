// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// The health check loop: failed nodes and the replication check. The other
// checks are in drain.cpp, replication.cpp and leftover_segments.cpp.

#include <algorithm>
#include <chrono>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <thread>
#include <utility>
#include <vector>
#include "cluster/coordinator/coordinator.h"
#include "cluster/coordinator/registry.h"
#include "common/logger.h"
#include "common/metrics.h"
#include "core/status.h"

namespace gvdb::cluster {

namespace {

// A shard can stay without a primary for a long time. The log says so when the
// node fails, and then about once a minute.
constexpr uint64_t kPassesPerReport = 12;

}  // namespace

void Coordinator::StartHealthCheckLoop() {
  health_check_thread_ = std::make_unique<std::thread>([this] { HealthCheckLoop(); });
  common::Logger::Instance().Info("Health check loop started");
}

void Coordinator::StopHealthCheckLoop() {
  if (health_check_thread_ && health_check_thread_->joinable()) {
    health_check_thread_->join();
    common::Logger::Instance().Info("Health check loop stopped");
  }
}

void Coordinator::HealthCheckLoop() {
  while (running_.load(std::memory_order_acquire)) {
    // Only the Raft leader acts. A follower waits for the next interval.
    if (CheckLeader().ok()) RunHealthCheckCycle();

    for (auto slept = std::chrono::milliseconds{0};
         slept < health_check_interval_ && running_.load(std::memory_order_acquire);
         slept += kSleepStep) {
      std::this_thread::sleep_for(kSleepStep);
    }
  }
}

void Coordinator::RunHealthCheckCycle() {
  ShareNodeAddresses();

  // Check draining nodes BEFORE failure detection: a cleanly draining node
  // that finishes migration has no shards any more; if we ran failure
  // detection first, a draining node whose heartbeat had just timed out
  // would be handled as a failure instead (less graceful).
  DetectDrainingNodes();
  DetectFailedNodes();
  CheckReplication();

  const bool repair = ++health_check_cycle_count_ % kRepairIntervalCycles == 0;
  if (repair || next_repair_) CheckConsistency();
  if (repair) DeleteLeftoverSegments();
}

void Coordinator::CheckReplication() {
  if (!client_factory_) return;
  std::vector<std::pair<core::ShardId, size_t>> shards;
  {
    const std::shared_lock lock(collection_mutex_);
    const auto copies = CopiesOfShards(collections_);
    shards.assign(copies.begin(), copies.end());
  }
  if (last_replicated_) {
    const auto next = std::ranges::upper_bound(shards, *last_replicated_, {},
                                               &std::pair<core::ShardId, size_t>::first);
    std::ranges::rotate(shards, next);
  }

  // The copies must not keep the other checks waiting. The next pass goes on.
  const auto end = std::chrono::steady_clock::now() + repair_time_;
  for (const auto& [shard_id, copies] : shards) {
    if (!AddMissingReplica(shard_id, copies)) continue;
    last_replicated_ = shard_id;
    if (std::chrono::steady_clock::now() >= end) return;
  }
}

bool Coordinator::AddMissingReplica(core::ShardId shard_id, size_t copies) {
  const auto primary = shard_manager_->GetPrimaryNode(shard_id);
  if (!primary.ok() || *primary == core::kInvalidNodeId) return false;
  // Without its primary, the shard has no source for a copy.
  if (!node_registry_->IsNodeHealthy(core::ToUInt32(*primary))) return false;
  const auto replicas =
      shard_manager_->GetReplicaNodes(shard_id).value_or(std::vector<core::NodeId>{});
  // The primary counts too.
  if (replicas.size() + 1 >= copies) return false;

  // The node with the fewest shards. The rebalance also looks at their size.
  auto nodes = RoutableDataNodes();
  std::erase_if(nodes, [&](core::NodeId node) {
    return node == *primary || std::ranges::contains(replicas, node);
  });
  if (nodes.empty()) return false;
  const core::NodeId node = std::ranges::min(nodes, {}, [&](core::NodeId id) {
    return std::pair(shard_manager_->GetShardsForNode(id).size(), id);
  });
  // The shard moves to another node. The next check looks at it again.
  const std::unique_lock copy_lock(CopyMutex(shard_id), std::try_to_lock);
  if (!copy_lock) return false;

  const auto status =
      CopyThenChange(shard_id, *primary, node, std::nullopt,
                     [&](ShardManager& shard_map) { return shard_map.AddReplica(shard_id, node); });
  if (status.ok()) {
    common::Logger::Instance().Info("Node {} is a new replica of shard {}", core::ToUInt32(node),
                                    core::ToUInt16(shard_id));
  } else {
    common::Logger::Instance().Error("Node {} is no replica of shard {}: {}", core::ToUInt32(node),
                                     core::ToUInt16(shard_id), status.message());
  }
  return true;
}

void Coordinator::DetectFailedNodes() {
  for (const auto& node : node_registry_->DetectFailedNodes()) {
    // The registry reports a node on every pass while it stays down. A
    // failover can fail, or wait for a replica. So each pass tries again as
    // long as the shard map names the node.
    const auto id = core::MakeNodeId(node.node_id);
    const bool has_shards = !shard_manager_->GetShardsForNode(id).empty();
    if (node.drained && !has_shards) {
      // It stopped on purpose and nobody misses it. When it starts again, its
      // first heartbeat brings it back.
      node_registry_->RemoveNode(node.node_id);
      continue;
    }
    if (node.passes == 1 || has_shards) {
      HandleFailedNode(id, node.passes % kPassesPerReport == 1);
    }
  }
}

std::optional<Coordinator::Failover> Coordinator::PlanFailover(
    const ShardInfo& shard, std::map<core::NodeId, std::optional<NodeSegments>>& nodes) {
  auto replicas = shard.replica_nodes;
  std::erase_if(replicas, [&](core::NodeId node) {
    return !node_registry_->IsNodeHealthy(core::ToUInt32(node));
  });
  if (replicas.empty()) return std::nullopt;
  Failover failover{.shard_id = shard.shard_id, .last_version = 0};

  std::map<core::CollectionId, uint32_t> collections;
  {
    const std::shared_lock lock(collection_mutex_);
    collections = CollectionsOnShardLocked(shard.shard_id);
  }
  const auto in_shard = [&](const proto::internal::SegmentInfo& segment) {
    const auto collection = collections.find(core::MakeCollectionId(segment.collection_id()));
    return collection != collections.end() && collection->second == segment.shard_id();
  };

  // A repair that fails or that has no time left leaves an old copy on one
  // replica only.
  struct Latest {
    uint64_t version = 0;
    std::vector<core::NodeId> nodes{};
  };
  std::map<uint64_t, Latest> segments;
  for (const auto node : replicas) {
    if (!nodes.contains(node)) {
      auto listed = SegmentsOnNode(node);
      if (!listed.ok()) {
        common::Logger::Instance().Warn("Cannot compare the data of replica {}: {}",
                                        core::ToUInt32(node), listed.status().message());
      }
      nodes[node] = listed.ok() ? std::optional(*std::move(listed)) : std::nullopt;
    }
    const auto& of_node = nodes[node];
    if (!of_node) {
      failover.last_version.reset();
      continue;
    }
    for (const auto& [segment_id, segment] : *of_node) {
      if (!in_shard(segment)) continue;
      if (failover.last_version) {
        failover.last_version = std::max(*failover.last_version, segment.version());
      }
      auto& latest = segments[segment_id];
      if (segment.version() > latest.version) latest = {.version = segment.version()};
      if (segment.version() == latest.version) latest.nodes.push_back(node);
    }
  }
  const auto up_to_date = [](const Latest& latest, core::NodeId node) {
    return std::ranges::contains(latest.nodes, node);
  };
  failover.new_primary = std::ranges::max(replicas, {}, [&](core::NodeId node) {
    const auto count = std::ranges::count_if(
        segments, [&](const auto& segment) { return up_to_date(segment.second, node); });
    // A shard on a node that drains must move again.
    return std::pair(count, node_registry_->IsNodeRoutable(core::ToUInt32(node)));
  });
  const auto& of_primary = nodes[failover.new_primary];
  for (const auto& [segment_id, latest] : segments) {
    if (up_to_date(latest, failover.new_primary)) continue;
    auto& newer = failover.newer_segments[segment_id];
    newer.source = latest.nodes.front();
    if (!of_primary) continue;
    const auto old = of_primary->find(segment_id);
    if (old != of_primary->end()) newer.known_version = KnownVersion(old->second);
  }
  return failover;
}

void Coordinator::CopyNewerSegments(const Failover& failover,
                                    std::chrono::system_clock::time_point end) {
  if (failover.newer_segments.empty()) return;
  // Another copy of the shard can take long, and the shard needs a primary.
  const std::unique_lock copy_lock(CopyMutex(failover.shard_id), std::try_to_lock);
  for (const auto& [segment_id, newer] : failover.newer_segments) {
    const auto status = copy_lock
                            ? ReplicateSegmentData(core::MakeSegmentId(segment_id), newer.source,
                                                   failover.new_primary, end, newer.known_version)
                            : absl::AbortedError("another copy of the shard runs");
    if (!status.ok()) {
      common::Logger::Instance().Warn(
          "Node {} becomes the primary of shard {} without the newest data of segment {}, which "
          "node {} has: {}",
          core::ToUInt32(failover.new_primary), core::ToUInt16(failover.shard_id), segment_id,
          core::ToUInt32(newer.source), status.message());
    }
  }
}

void Coordinator::HandleFailedNode(core::NodeId failed_node_id, bool report) {
  size_t shards_without_primary = 0;
  std::vector<core::ShardId> lost_replicas;
  std::vector<Failover> failovers;
  std::map<core::NodeId, std::optional<NodeSegments>> replica_segments;
  for (const auto& shard : shard_manager_->GetShardsForNode(failed_node_id)) {
    if (shard.primary_node != failed_node_id) {
      // The primary makes a new replica on another node (CheckReplication). If
      // the primary is down too, this node can have the only other copy, and
      // it becomes the primary when it comes back first.
      if (node_registry_->IsNodeHealthy(core::ToUInt32(shard.primary_node))) {
        lost_replicas.push_back(shard.shard_id);
      }
      continue;
    }

    if (auto failover = PlanFailover(shard, replica_segments)) {
      failovers.push_back(*std::move(failover));
    } else {
      ++shards_without_primary;
    }
  }

  // The shards that need no copy do not wait for the others.
  std::ranges::stable_sort(failovers, {},
                           [](const Failover& failover) { return failover.newer_segments.size(); });
  const auto end = std::chrono::system_clock::now() + kPausedCopyTime;
  for (const auto& failover : failovers) {
    CopyNewerSegments(failover, end);
    const auto status =
        ReplacePrimary(failover.shard_id, failover.new_primary, failover.last_version);
    if (status.ok()) {
      common::Logger::Instance().Info(
          "Promoted node {} to primary for shard {} (was on failed node {})",
          core::ToUInt32(failover.new_primary), core::ToUInt16(failover.shard_id),
          core::ToUInt32(failed_node_id));
    } else {
      common::Logger::Instance().Warn(
          "Failed-node promotion: shard {} gets no new primary ({}); "
          "will retry next health-check cycle",
          core::ToUInt16(failover.shard_id), status.message());
    }
  }
  if (shards_without_primary > 0 && report) {
    common::Logger::Instance().Error(
        "Node {} failed, and no healthy node has a replica for {} of its shards. They take no "
        "writes",
        core::ToUInt32(failed_node_id), shards_without_primary);
  }

  if (lost_replicas.empty()) return;
  const auto removed = ChangeShards([&](ShardManager& shard_map) {
    for (const auto shard_id : lost_replicas) {
      RETURN_IF_ERROR(shard_map.RemoveReplica(shard_id, failed_node_id));
    }
    return absl::OkStatus();
  });
  if (!removed.ok()) {
    common::Logger::Instance().Warn("Node {} failed and stays in the shard map: {}",
                                    core::ToUInt32(failed_node_id), removed.message());
  }
}

}  // namespace gvdb::cluster
