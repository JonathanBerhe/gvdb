// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Takes the shards off the data nodes that drain: the ones that stop, and the
// ones of SetDrainingNodes. Such a node still answers, so it can give its data
// to other nodes before it stops.

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <string>
#include <utility>
#include <vector>

#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include "cluster/coordinator/coordinator.h"
#include "cluster/coordinator/registry.h"
#include "cluster/rebalance_plan.h"
#include "common/logger.h"
#include "core/status.h"

namespace gvdb::cluster {

absl::Status Coordinator::SetDrainingNodes(std::set<core::NodeId> nodes) {
  const std::unique_lock lock(collection_mutex_);
  if (nodes == node_registry_->DrainRequests()) return absl::OkStatus();
  common::Logger::Instance().Info("Drain: the nodes [{}] must give away their shards",
                                  absl::StrJoin(nodes, ", ", [](std::string* out, auto node) {
                                    absl::StrAppend(out, core::ToUInt32(node));
                                  }));
  Registry registry = CopyRegistryLocked();
  registry.draining_nodes = std::move(nodes);
  return CommitRegistryLocked(std::move(registry));
}

Coordinator::ShardHealth Coordinator::GetShardHealth() const {
  const std::shared_lock lock(collection_mutex_);
  const auto nodes = RoutableDataNodes();
  std::map<core::ShardId, size_t> copies;  // how many each shard must have
  for (const auto& [id, metadata] : collections_) {
    for (const auto shard_id : metadata.shard_ids) {
      copies[shard_id] =
          std::max(copies[shard_id], std::min(metadata.replication_factor, nodes.size()));
    }
  }

  ShardHealth health{.total = static_cast<uint32_t>(copies.size()),
                     .draining_nodes = node_registry_->DrainRequests()};
  const auto stays = [&](core::NodeId node) { return std::ranges::contains(nodes, node); };
  for (const auto& shard : shard_manager_->GetAllShards()) {
    const auto wanted = copies.find(shard.shard_id);
    if (wanted == copies.end() || !stays(shard.primary_node)) continue;
    const auto replicas = std::ranges::count_if(shard.replica_nodes, stays);
    if (static_cast<size_t>(replicas) + 1 >= wanted->second) ++health.healthy;
  }
  return health;
}

void Coordinator::DetectDrainingNodes() {
  for (const auto& node : node_registry_->GetDrainingNodes()) {
    HandleDrainingNode(core::MakeNodeId(node.info.node_id()));
  }
}

std::optional<core::NodeId> Coordinator::RoutableReplica(const ShardInfo& shard) const {
  const auto replica = std::ranges::find_if(shard.replica_nodes, [&](core::NodeId node) {
    return node_registry_->IsNodeRoutable(core::ToUInt32(node));
  });
  if (replica == shard.replica_nodes.end()) return std::nullopt;
  return *replica;
}

void Coordinator::HandleDrainingNode(core::NodeId draining_node_id) {
  const auto shards = shard_manager_->GetShardsForNode(draining_node_id);
  if (shards.empty()) return;

  for (const auto& shard : shards) {
    if (shard.primary_node != draining_node_id) {
      // While the primary is down or drains too, this copy can be the only one
      // that stays.
      if (!node_registry_->IsNodeRoutable(core::ToUInt32(shard.primary_node))) continue;
      const auto status = ChangeShards([&](ShardManager& shard_map) {
        return shard_map.RemoveReplica(shard.shard_id, draining_node_id);
      });
      if (status.ok()) {
        common::Logger::Instance().Info("Drain: removed draining node {} as replica of shard {}",
                                        core::ToUInt32(draining_node_id),
                                        core::ToUInt16(shard.shard_id));
      }
      continue;
    }

    const auto new_primary = RoutableReplica(shard);
    if (!new_primary) continue;
    const auto status = TransferPrimary(shard.shard_id, draining_node_id, *new_primary);
    if (status.ok()) {
      common::Logger::Instance().Info(
          "Drain: promoted replica {} to primary for shard {} (was on draining node {})",
          core::ToUInt32(*new_primary), core::ToUInt16(shard.shard_id),
          core::ToUInt32(draining_node_id));
    } else {
      common::Logger::Instance().Warn(
          "Drain: TransferPrimary failed for shard {} ({}); will retry next cycle",
          core::ToUInt16(shard.shard_id), status.message());
    }
  }

  if (shard_manager_->GetShardsForNode(draining_node_id).empty()) {
    common::Logger::Instance().Info("Drain: node {} has no shards any more",
                                    core::ToUInt32(draining_node_id));
  }
}

std::set<core::ShardId> Coordinator::ShardsThatNeedANode() const {
  std::set<core::ShardId> result;
  for (const auto& node : node_registry_->GetDrainingNodes()) {
    const auto id = core::MakeNodeId(node.info.node_id());
    for (const auto& shard : shard_manager_->GetShardsForNode(id)) {
      if (shard.primary_node == id && !RoutableReplica(shard)) result.insert(shard.shard_id);
    }
  }
  return result;
}

void Coordinator::MoveShardsOffDrainingNodes() {
  if (!client_factory_) return;
  const auto leaving = ShardsThatNeedANode();
  if (leaving.empty()) return;

  const auto shards = AssignedShards();
  auto sizes = ShardSizes(shards);
  if (!sizes.ok()) {
    // The node stops soon. A plan by the number of shards is good enough, and
    // the next rebalance knows the sizes again.
    sizes.emplace();
    for (const auto& shard : shards) sizes->emplace(shard.shard_id, 1);
  }
  for (const auto& move : PlanDrain(shards, RoutableDataNodes(), *sizes, leaving)) {
    if (stopping_.load(std::memory_order_acquire) || !CheckLeader().ok()) return;
    // The target can drain too in the meantime. The next pass makes a new plan.
    if (!node_registry_->IsNodeRoutable(core::ToUInt32(move.target_node))) return;
    if (const auto status = MoveShard(move); !status.ok()) {
      common::Logger::Instance().Warn("Drain: {}. The next pass tries again", status.message());
    }
  }
}

}  // namespace gvdb::cluster
