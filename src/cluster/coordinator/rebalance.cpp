// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Moves shards from the data nodes with more data to the ones with less.

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <shared_mutex>
#include <thread>
#include <vector>
#include "absl/strings/str_cat.h"
#include "cluster/coordinator/coordinator.h"
#include "cluster/rebalance_plan.h"
#include "common/logger.h"
#include "common/metrics.h"
#include "core/status.h"

namespace gvdb::cluster {

namespace {

// Each shard counts at least this much, so shards without data also spread
// over the nodes. Their next vectors then do not all go to the same node.
constexpr uint64_t kMinShardBytes = uint64_t{1024} * 1024;

// A plan has at most this many moves. The next plan uses new sizes.
constexpr size_t kMaxMovesPerPlan = 4;

}  // namespace

void Coordinator::RebalanceLoop() {
  auto next = std::chrono::steady_clock::now() + rebalance_interval_;
  while (running_.load(std::memory_order_acquire)) {
    std::this_thread::sleep_for(std::min(kSleepStep, rebalance_interval_));
    if (std::chrono::steady_clock::now() < next) continue;
    // Only the Raft leader acts.
    if (CheckLeader().ok()) RebalanceShards();
    next = std::chrono::steady_clock::now() + rebalance_interval_;
  }
}

Coordinator::RebalanceResult Coordinator::RebalanceShards() {
  if (!client_factory_) return {};
  auto shards = shard_manager_->GetAllShards();
  std::erase_if(shards,
                [](const ShardInfo& shard) { return shard.primary_node == core::kInvalidNodeId; });
  std::vector<core::NodeId> nodes;
  for (const auto& node : GetHealthyNodes(meta::NodeType::DATA_NODE)) {
    nodes.push_back(node.node_id);
  }
  // The node comes back with its shards, or other nodes get them. Both change
  // the loads.
  const auto away = [&](core::NodeId node) { return !std::ranges::contains(nodes, node); };
  const bool wait = std::ranges::any_of(shards, [&](const ShardInfo& shard) {
    return away(shard.primary_node) || std::ranges::any_of(shard.replica_nodes, away);
  });
  if (wait) {
    common::Logger::Instance().Info(
        "Rebalance: no shard moves while a data node with shards is not available");
    return {};
  }

  RebalanceResult result;
  const auto sizes = ShardSizes(shards);
  if (!sizes.ok()) {
    result.status = sizes.status();
  } else {
    for (const auto& move : PlanRebalance(shards, nodes, *sizes, kMaxMovesPerPlan)) {
      if (stopping_.load(std::memory_order_acquire) || !CheckLeader().ok()) break;
      const auto status = MoveShard(move);
      result.status.Update(status);
      if (status.ok()) ++result.moves;
    }
  }

  if (!result.status.ok()) {
    common::Logger::Instance().Warn("Rebalance: {}. The next rebalance tries again",
                                    result.status.message());
    common::MetricsRegistry::Instance().IncRebalanceFailures();
  }
  if (result.moves > 0) {
    common::MetricsRegistry::Instance().AddRebalanceMoves(result.moves);
    last_rebalance_unix_ms_ = static_cast<int64_t>(GetCurrentTimestamp());
  }
  return result;
}

absl::StatusOr<std::map<core::ShardId, uint64_t>> Coordinator::ShardSizes(
    const std::vector<ShardInfo>& shards) {
  std::map<core::ShardId, uint64_t> sizes;
  std::map<core::NodeId, std::set<core::ShardId>> primaries;
  for (const auto& shard : shards) {
    sizes[shard.shard_id] = kMinShardBytes;
    primaries[shard.primary_node].insert(shard.shard_id);
  }
  for (const auto& [node_id, own_shards] : primaries) {
    ASSIGN_OR_RETURN(const auto listed,
                     ListSegmentsOnNode(core::MakeCollectionId(0), std::nullopt, node_id));
    const std::shared_lock lock(collection_mutex_);
    for (const auto& segment : listed.segments()) {
      const auto it = collections_.find(core::MakeCollectionId(segment.collection_id()));
      if (it == collections_.end()) continue;
      const auto& metadata = it->second;
      if (segment.shard_id() >= metadata.shard_ids.size()) continue;
      const core::ShardId shard_id = metadata.shard_ids[segment.shard_id()];
      // The node can also have replicas and leftover segments.
      if (!own_shards.contains(shard_id)) continue;
      sizes[shard_id] += segment.vector_count() * metadata.dimension * sizeof(float);
    }
  }
  return sizes;
}

absl::Status Coordinator::MoveShard(const RebalanceMove& move) {
  common::Logger::Instance().Info("Rebalance: the {} of shard {} moves from node {} to node {}",
                                  move.is_primary ? "primary" : "replica",
                                  core::ToUInt16(move.shard_id), core::ToUInt32(move.source_node),
                                  core::ToUInt32(move.target_node));
  auto status = move.is_primary ? TransferPrimary(move.shard_id, move.source_node, move.target_node)
                                : MoveReplica(move.shard_id, move.source_node, move.target_node);
  // The source keeps its segments for the searches that got their route before
  // the move. DeleteLeftoverSegments deletes them.
  if (status.ok()) return status;
  return absl::Status(
      status.code(), absl::StrCat("shard ", core::ToUInt16(move.shard_id), " did not move to node ",
                                  core::ToUInt32(move.target_node), ": ", status.message()));
}

absl::Status Coordinator::MoveReplica(core::ShardId shard_id, core::NodeId source,
                                      core::NodeId target) {
  const std::scoped_lock copy_lock(CopyMutex(shard_id));
  ASSIGN_OR_RETURN(const auto primary, shard_manager_->GetPrimaryNode(shard_id));
  std::map<core::CollectionId, uint32_t> collections;
  for (const auto& shard : ReplicatedShards()) {
    if (shard.shard_id == shard_id) collections[shard.collection_id] = shard.shard_index;
  }
  RETURN_IF_ERROR(CopyShards(collections, primary, target, std::nullopt));
  absl::Status removed;
  RETURN_IF_ERROR(ChangeShards([&](ShardManager& shards) {
    RETURN_IF_ERROR(shards.AddReplica(shard_id, target));
    // The new replica is good also when the source is no replica any more.
    removed = shards.RemoveReplica(shard_id, source);
    return absl::OkStatus();
  }));
  return removed;
}

}  // namespace gvdb::cluster
