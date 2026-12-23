// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// The health check loop: draining and failed data nodes, and the replication
// check.

#include <algorithm>
#include <chrono>
#include <mutex>
#include <set>
#include <thread>
#include <vector>
#include "cluster/coordinator/coordinator.h"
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

void Coordinator::DetectDrainingNodes() {
  // Ask the registry for nodes that are actively draining (status = DRAINING
  // AND heartbeat still fresh). Stale draining nodes are intentionally
  // excluded: they will be handled as hard failures by DetectFailedNodes
  // below. This also avoids wasted iteration over the long tail of never-
  // pruned dead nodes that accumulate in NodeRegistry.
  auto draining = node_registry_->GetDrainingNodes();
  for (const auto& reg : draining) {
    HandleDrainingNode(core::MakeNodeId(reg.info.node_id()));
  }
}

void Coordinator::HandleDrainingNode(core::NodeId draining_node_id) {
  auto shards = shard_manager_->GetShardsForNode(draining_node_id);
  if (shards.empty()) return;

  for (const auto& shard_info : shards) {
    auto primary_result = shard_manager_->GetPrimaryNode(shard_info.shard_id);
    if (!primary_result.ok()) continue;
    auto replicas_result = shard_manager_->GetReplicaNodes(shard_info.shard_id);
    std::vector<core::NodeId> replicas;
    if (replicas_result.ok()) replicas = *replicas_result;

    if (*primary_result == draining_node_id) {
      // Case 1: draining node is PRIMARY. Prefer promoting an existing
      // routable replica (fast, no data movement).
      core::NodeId new_primary = core::kInvalidNodeId;
      for (const auto& r : replicas) {
        if (r == draining_node_id) continue;
        if (node_registry_->IsNodeRoutable(core::ToUInt32(r))) {
          new_primary = r;
          break;
        }
      }

      if (new_primary == core::kInvalidNodeId) {
        // No routable replica to promote. Leave this shard for the next
        // cycle: either another node becomes routable or the draining
        // node's heartbeat eventually times out and HandleFailedNode
        // takes over with its own replica-promotion logic. Proactive
        // segment replication to a fresh node is not done here: it needs
        // the collection context to compute ShardSegmentId and bounded
        // concurrency.
        common::Logger::Instance().Warn(
            "Drain: no routable replica for shard {} on draining node {}; "
            "will retry next cycle",
            core::ToUInt16(shard_info.shard_id), core::ToUInt32(draining_node_id));
        continue;
      }

      // Primary swap goes through TransferPrimary so the draining node
      // stops accepting writes the moment we commit, instead of writing
      // to a node we've decided is going away.
      auto status = TransferPrimary(shard_info.shard_id, draining_node_id, new_primary);
      if (status.ok()) {
        common::Logger::Instance().Info(
            "Drain: promoted replica {} to primary for shard {} "
            "(was on draining node {})",
            core::ToUInt32(new_primary), core::ToUInt16(shard_info.shard_id),
            core::ToUInt32(draining_node_id));
      } else {
        common::Logger::Instance().Warn(
            "Drain: TransferPrimary failed for shard {} ({}); will retry next cycle",
            core::ToUInt16(shard_info.shard_id), status.message());
      }
    } else {
      // Case 2: draining node is a REPLICA. Primary still serves this
      // shard, so we can drop the replica immediately.
      const auto status = ChangeShards([&](ShardManager& shard_map) {
        return shard_map.RemoveReplica(shard_info.shard_id, draining_node_id);
      });
      if (status.ok()) {
        common::Logger::Instance().Info("Drain: removed draining node {} as replica of shard {}",
                                        core::ToUInt32(draining_node_id),
                                        core::ToUInt16(shard_info.shard_id));
      }
    }
  }

  if (shard_manager_->GetShardsForNode(draining_node_id).empty()) {
    common::Logger::Instance().Info("Drain: node {} has no shards any more",
                                    core::ToUInt32(draining_node_id));
  }
}

void Coordinator::CheckReplication() {
  if (!client_factory_) return;

  for (const auto& shard : ReplicatedShards()) {
    auto primary_result = shard_manager_->GetPrimaryNode(shard.shard_id);
    if (!primary_result.ok() || *primary_result == core::kInvalidNodeId) continue;
    const core::NodeId primary = *primary_result;
    // Without its primary, the shard has no source for a copy.
    if (!node_registry_->IsNodeHealthy(core::ToUInt32(primary))) continue;
    const auto replicas =
        shard_manager_->GetReplicaNodes(shard.shard_id).value_or(std::vector<core::NodeId>{});
    // The primary counts too.
    if (replicas.size() + 1 >= shard.replication_factor) continue;

    // Under-replicated: find a healthy node that does not have the shard.
    const auto nodes = GetHealthyNodes(meta::NodeType::DATA_NODE);
    const auto node = std::ranges::find_if(nodes, [&](const meta::NodeInfo& info) {
      return info.node_id != primary && !std::ranges::contains(replicas, info.node_id);
    });
    if (node == nodes.end()) continue;
    // The shard moves to another node. The next check looks at it again.
    const std::unique_lock copy_lock(CopyMutex(shard.shard_id), std::try_to_lock);
    if (!copy_lock) continue;

    // One new replica for each shard in one check.
    const auto copied = CopyShard(shard.collection_id, shard.shard_index, primary, node->node_id);
    if (!copied.ok()) {
      common::Logger::Instance().Error("Cannot copy shard {} of collection {} to node {}: {}",
                                       shard.shard_index, core::ToUInt32(shard.collection_id),
                                       core::ToUInt32(node->node_id), copied.status().message());
      continue;
    }
    const auto added = ChangeShards([&](ShardManager& shard_map) {
      return shard_map.AddReplica(shard.shard_id, node->node_id);
    });
    if (!added.ok()) {
      common::Logger::Instance().Error("Node {} is no replica of shard {}: {}",
                                       core::ToUInt32(node->node_id),
                                       core::ToUInt16(shard.shard_id), added.message());
      continue;
    }
    common::Logger::Instance().Info("Auto-replicated shard {} of collection {} to node {}",
                                    shard.shard_index, core::ToUInt32(shard.collection_id),
                                    core::ToUInt32(node->node_id));
  }
}

void Coordinator::DetectFailedNodes() {
  for (const auto& node : node_registry_->DetectFailedNodes()) {
    if (node.passes == 1) {
      common::Logger::Instance().Warn("Node {} failed (heartbeat timeout)", node.node_id);
    }
    // The registry reports a node on every pass while it stays down. A
    // failover can fail, or wait for a replica. So each pass tries again as
    // long as the shard map names the node.
    const auto id = core::MakeNodeId(node.node_id);
    if (node.passes == 1 || !shard_manager_->GetShardsForNode(id).empty()) {
      HandleFailedNode(id, node.passes % kPassesPerReport == 1);
    }
  }
}

void Coordinator::HandleFailedNode(core::NodeId failed_node_id, bool report) {
  size_t shards_without_primary = 0;
  std::vector<core::ShardId> lost_replicas;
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

    const auto new_primary = std::ranges::find_if(shard.replica_nodes, [&](core::NodeId replica) {
      return node_registry_->IsNodeRoutable(core::ToUInt32(replica));
    });
    if (new_primary == shard.replica_nodes.end()) {
      ++shards_without_primary;
      continue;
    }
    // Without an old node, TransferPrimary makes no call to the failed one.
    const auto status = TransferPrimary(shard.shard_id, core::kInvalidNodeId, *new_primary);
    if (status.ok()) {
      common::Logger::Instance().Info(
          "Promoted node {} to primary for shard {} (was on failed node {})",
          core::ToUInt32(*new_primary), core::ToUInt16(shard.shard_id),
          core::ToUInt32(failed_node_id));
    } else {
      common::Logger::Instance().Warn(
          "Failed-node promotion: TransferPrimary failed for shard {} ({}); "
          "will retry next health-check cycle",
          core::ToUInt16(shard.shard_id), status.message());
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
