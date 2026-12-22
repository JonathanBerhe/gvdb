// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// The health check loop: draining, new and failed data nodes, and the
// replication check.

#include <algorithm>
#include <chrono>
#include <mutex>
#include <set>
#include <thread>
#include <vector>
#include "cluster/coordinator/coordinator.h"
#include "common/logger.h"
#include "common/metrics.h"

namespace gvdb::cluster {

namespace {

// The loop sleeps in steps of this length, so Shutdown() waits at most one
// step instead of a whole interval.
constexpr std::chrono::milliseconds kSleepStep{100};

// A shard can stay without a primary for a long time. The log says so when the
// node fails, and then about once a minute.
constexpr uint32_t kPassesPerReport = 12;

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
  bool recovered = false;
  bool was_leader = true;  // Start() seeded the known data nodes.

  while (running_.load(std::memory_order_acquire)) {
    // Only the Raft leader acts. A follower waits for the next interval.
    if (!IsLeader()) {
      was_leader = false;
    } else {
      if (!was_leader) {
        // Nodes that joined while this coordinator followed are not new to
        // the cluster, so they must not start a rebalance.
        SeedKnownDataNodes();
        was_leader = true;
      }
      if (!recovered) {
        // Recover any shards left in MIGRATING state from a prior crash.
        RecoverMigratingShards();
        recovered = true;
      }
      RunHealthCheckCycle();
    }

    for (auto slept = std::chrono::milliseconds{0};
         slept < health_check_interval_ && running_.load(std::memory_order_acquire);
         slept += kSleepStep) {
      std::this_thread::sleep_for(kSleepStep);
    }
  }
}

void Coordinator::RunHealthCheckCycle() {
  // Check draining nodes BEFORE failure detection: a cleanly draining node
  // that finishes migration will be unregistered here; if we ran failure
  // detection first, a draining node whose heartbeat had just timed out
  // would be handled as a failure instead (less graceful).
  DetectDrainingNodes();
  DetectFailedNodes();
  // Fire auto-rebalance if any new data node has joined since last cycle.
  // Ordered after drain/failure so we don't rebalance
  // onto nodes that are actively leaving.
  DetectNewDataNodes();
  CheckReplication();

  health_check_cycle_count_++;
  if (health_check_cycle_count_ % kRepairIntervalCycles == 0 || next_repair_) {
    CheckConsistency();
  }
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

std::set<core::NodeId> Coordinator::KnownDataNodesForTesting() const {
  std::scoped_lock lock(known_nodes_mutex_);
  return known_data_nodes_;
}

std::optional<Coordinator::LastAutoRebalance> Coordinator::GetLastAutoRebalance() const {
  std::scoped_lock lock(rebalance_worker_mutex_);
  return last_auto_rebalance_;
}

bool Coordinator::WaitForAutoRebalanceIdleForTesting(std::chrono::milliseconds timeout) {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (std::chrono::steady_clock::now() < deadline) {
    if (!rebalance_in_flight_.load(std::memory_order_acquire)) return true;
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  return !rebalance_in_flight_.load(std::memory_order_acquire);
}

void Coordinator::DetectNewDataNodes() {
  // Lock ordering: NodeRegistry's own shared_mutex is acquired inside this
  // call and released before we take known_nodes_mutex_ below. Never hold
  // known_nodes_mutex_ while calling back into NodeRegistry.
  auto data_nodes =
      node_registry_->GetHealthyNodesByType(proto::internal::NodeType::NODE_TYPE_DATA_NODE);

  std::vector<core::NodeId> newly_seen;
  bool within_debounce = false;
  {
    std::scoped_lock lock(known_nodes_mutex_);
    for (const auto& n : data_nodes) {
      if (n.IsDraining()) continue;  // don't count departing nodes
      auto id = core::MakeNodeId(n.info.node_id());
      auto [it, inserted] = known_data_nodes_.insert(id);
      if (inserted) newly_seen.push_back(id);
    }

    if (newly_seen.empty()) return;

    // In single-node / in-process test mode there is no coordinator client
    // to actually execute the rebalance. Tracking is done above so the
    // baseline is correct if a client_factory_ is later wired in.
    if (!client_factory_) return;

    // Debounce: in a rolling restart scenario, several pods come up in
    // quick succession. Only fire the rebalance once per debounce window
    // regardless of how many nodes newly joined. The timestamp is read and
    // written under the same mutex as known_data_nodes_.
    const auto now = std::chrono::steady_clock::now();
    if (last_auto_rebalance_at_ != std::chrono::steady_clock::time_point{} &&
        now - last_auto_rebalance_at_ < auto_rebalance_config_.debounce) {
      within_debounce = true;
    } else {
      last_auto_rebalance_at_ = now;
    }
  }

  std::string ids_str;
  for (size_t i = 0; i < newly_seen.size(); ++i) {
    if (i > 0) ids_str += ",";
    ids_str += std::to_string(core::ToUInt32(newly_seen[i]));
  }

  if (within_debounce) {
    common::Logger::Instance().Info(
        "Auto-rebalance: new data node(s) [{}] seen; skipping rebalance "
        "(within debounce window)",
        ids_str);
    common::MetricsRegistry::Instance().IncAutoRebalanceDebounced();
    return;
  }

  // Overlap guard: one rebalance thread at a time. If a worker is still
  // running from a previous trigger, drop this one rather than spawn a
  // concurrent rebalance that would double-count moves and log noise.
  bool expected = false;
  if (!rebalance_in_flight_.compare_exchange_strong(expected, true, std::memory_order_acq_rel)) {
    common::Logger::Instance().Info(
        "Auto-rebalance: previous worker still in flight; skipping "
        "trigger for new node(s) [{}]",
        ids_str);
    common::MetricsRegistry::Instance().IncAutoRebalanceDebounced();
    return;
  }

  common::Logger::Instance().Info(
      "Auto-rebalance: new data node(s) [{}] joined; scheduling "
      "ExecuteRebalancePlan",
      ids_str);
  common::MetricsRegistry::Instance().IncAutoRebalanceTriggered();

  // Join any previous finished worker so we don't leak the thread handle.
  // Then start a new one.
  {
    std::scoped_lock lock(rebalance_worker_mutex_);
    if (rebalance_worker_ && rebalance_worker_->joinable()) {
      rebalance_worker_->join();
    }
    rebalance_worker_ = std::make_unique<std::thread>([this]() {
      auto result = ExecuteRebalancePlan(core::CollectionId(0));
      LastAutoRebalance snapshot;
      snapshot.completed_at = std::chrono::steady_clock::now();
      // Capture wall time at completion so downstream readers (the
      // operator's GVDBCluster.status.lastRebalance) don't have to
      // reconstruct it from a monotonic clock: a conversion that breaks
      // under NTP steps and silently drops data across process restarts.
      snapshot.completed_unix_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                       std::chrono::system_clock::now().time_since_epoch())
                                       .count();
      if (result.ok()) {
        snapshot.status = absl::OkStatus();
        snapshot.moves = *result;
        if (*result == 0) {
          common::Logger::Instance().Debug(
              "Auto-rebalance completed: 0 shards moved (already balanced)");
        } else {
          common::Logger::Instance().Info("Auto-rebalance completed: {} shards moved", *result);
          common::MetricsRegistry::Instance().AddAutoRebalanceMovesCompleted(*result);
        }
      } else {
        snapshot.status = result.status();
        common::Logger::Instance().Warn("Auto-rebalance failed: {}", result.status().message());
        common::MetricsRegistry::Instance().IncAutoRebalanceFailures();
      }
      {
        std::scoped_lock inner(rebalance_worker_mutex_);
        last_auto_rebalance_ = snapshot;
      }
      rebalance_in_flight_.store(false, std::memory_order_release);
    });
  }
}

void Coordinator::HandleDrainingNode(core::NodeId draining_node_id) {
  auto shards = shard_manager_->GetShardsForNode(draining_node_id);
  if (shards.empty()) {
    // No shards left on this node: either already drained or the node
    // never held any. Unregister once from ShardManager (idempotent, we
    // tolerate the NotFound on subsequent cycles).
    (void)shard_manager_->UnregisterNode(draining_node_id, /*graceful=*/true);
    {
      // Same pruning as the post-migration path: let a future rejoin
      // be detected as a scale-up event.
      std::scoped_lock lock(known_nodes_mutex_);
      known_data_nodes_.erase(draining_node_id);
    }
    return;
  }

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
      auto status = shard_manager_->RemoveReplica(shard_info.shard_id, draining_node_id);
      if (status.ok()) {
        common::Logger::Instance().Info("Drain: removed draining node {} as replica of shard {}",
                                        core::ToUInt32(draining_node_id),
                                        core::ToUInt16(shard_info.shard_id));
      }
    }
  }

  // If all shards migrated, finalize by unregistering.
  auto remaining = shard_manager_->GetShardsForNode(draining_node_id);
  if (remaining.empty()) {
    (void)shard_manager_->UnregisterNode(draining_node_id, /*graceful=*/true);
    {
      // Forget this node so a future rejoin (same id) is treated as a
      // genuine scale-up event and auto-rebalance fires again.
      std::scoped_lock lock(known_nodes_mutex_);
      known_data_nodes_.erase(draining_node_id);
    }
    common::Logger::Instance().Info("Drain: node {} fully drained, unregistered from shard manager",
                                    core::ToUInt32(draining_node_id));
  }
}

void Coordinator::CheckReplication() {
  if (!client_factory_) return;
  bool assignments_changed = false;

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
    (void)shard_manager_->AddReplica(shard.shard_id, node->node_id);
    assignments_changed = true;
    common::Logger::Instance().Info("Auto-replicated shard {} of collection {} to node {}",
                                    shard.shard_index, core::ToUInt32(shard.collection_id),
                                    core::ToUInt32(node->node_id));
  }
  if (assignments_changed) PersistRegistry();
}

void Coordinator::DetectFailedNodes() {
  for (const uint32_t node_id : node_registry_->DetectFailedNodes()) {
    // The registry reports a node on every pass while it stays down.
    RegisteredNode node;
    const bool first_pass = node_registry_->GetNode(node_id, &node) && node.missed_heartbeats == 1;
    if (first_pass) {
      common::Logger::Instance().Warn("Node {} failed (heartbeat timeout)", node_id);
    }
    // A failover can fail, or wait for a replica. So each pass tries again as
    // long as the shard map names the node.
    const auto id = core::MakeNodeId(node_id);
    if (first_pass || !shard_manager_->GetShardsForNode(id).empty()) HandleFailedNode(id);
  }
}

void Coordinator::HandleFailedNode(core::NodeId failed_node_id) {
  size_t shards_without_primary = 0;
  bool replicas_changed = false;
  for (const auto& shard : shard_manager_->GetShardsForNode(failed_node_id)) {
    if (shard.primary_node != failed_node_id) {
      // The primary makes a new replica on another node (CheckReplication). If
      // the primary is down too, this node can have the only other copy, and
      // it becomes the primary when it comes back first.
      if (node_registry_->IsNodeHealthy(core::ToUInt32(shard.primary_node)) &&
          shard_manager_->RemoveReplica(shard.shard_id, failed_node_id).ok()) {
        replicas_changed = true;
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
  RegisteredNode node;
  const bool report = node_registry_->GetNode(core::ToUInt32(failed_node_id), &node) &&
                      node.missed_heartbeats % kPassesPerReport == 1;
  if (shards_without_primary > 0 && report) {
    common::Logger::Instance().Error(
        "Node {} failed, and no healthy node has a replica for {} of its shards. They take no "
        "writes",
        core::ToUInt32(failed_node_id), shards_without_primary);
  }

  // Remove failed node from shard manager. NOT_FOUND means that the shard
  // manager did not know the node, so there is nothing to remove.
  if (auto status = shard_manager_->UnregisterNode(failed_node_id, false); status.ok()) {
    common::Logger::Instance().Info("Removed failed node {} from shard manager",
                                    core::ToUInt32(failed_node_id));
  } else if (!absl::IsNotFound(status)) {
    common::Logger::Instance().Warn("Could not remove failed node {} from the shard manager: {}",
                                    core::ToUInt32(failed_node_id), status.message());
  }
  {
    // Same pruning as the drain path: allow a future rejoin to be detected
    // as a scale-up event.
    std::scoped_lock lock(known_nodes_mutex_);
    known_data_nodes_.erase(failed_node_id);
  }
  // TransferPrimary saves its own changes.
  if (replicas_changed) PersistRegistry();
}

}  // namespace gvdb::cluster
