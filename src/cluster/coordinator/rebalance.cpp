// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Moves shards between the data nodes: from the ones with more data to the ones
// with less, and off the ones that drain (drain.cpp).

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

// A node that drains waits only for a limited time.
constexpr std::chrono::seconds kDrainInterval{1};

}  // namespace

void Coordinator::RebalanceLoop() {
  auto next_drain = std::chrono::steady_clock::now();
  auto next = next_drain + rebalance_interval_;
  while (running_.load(std::memory_order_acquire)) {
    std::this_thread::sleep_for(std::min(kSleepStep, rebalance_interval_));
    // Only the Raft leader acts. The moves off a draining node run here and not
    // in the health check, because the copy of a large shard takes long and the
    // detection of failed nodes must not wait for it.
    if (std::chrono::steady_clock::now() >= next_drain) {
      if (CheckLeader().ok()) MoveShardsOffDrainingNodes();
      next_drain = std::chrono::steady_clock::now() + kDrainInterval;
    }
    if (std::chrono::steady_clock::now() < next) continue;
    if (CheckLeader().ok()) RebalanceShards();
    next = std::chrono::steady_clock::now() + rebalance_interval_;
  }
}

std::vector<ShardInfo> Coordinator::AssignedShards() const {
  auto shards = shard_manager_->GetAllShards();
  std::erase_if(shards,
                [](const ShardInfo& shard) { return shard.primary_node == core::kInvalidNodeId; });
  return shards;
}

std::vector<core::NodeId> Coordinator::RoutableDataNodes() const {
  const auto infos = GetHealthyNodes(meta::NodeType::DATA_NODE);
  std::vector<core::NodeId> nodes;
  nodes.reserve(infos.size());
  for (const auto& info : infos) nodes.push_back(info.node_id);
  return nodes;
}

Coordinator::RebalanceResult Coordinator::RebalanceShards() {
  if (!client_factory_) return {};
  const auto shards = AssignedShards();
  const auto nodes = RoutableDataNodes();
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
      // A shard on a node that drains cannot wait for the rest of this plan.
      if (!ShardsThatNeedANode().empty()) break;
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
  common::Logger::Instance().Info("The {} of shard {} moves from node {} to node {}",
                                  move.is_primary ? "primary" : "replica",
                                  core::ToUInt16(move.shard_id), core::ToUInt32(move.source_node),
                                  core::ToUInt32(move.target_node));
  auto status = move.is_primary ? TransferPrimary(move.shard_id, move.source_node, move.target_node)
                                : MoveReplica(move.shard_id, move.source_node, move.target_node);
  // The source keeps its segments for the searches that got their route before
  // the move. DeleteLeftoverSegments deletes them.
  if (status.ok()) {
    common::MetricsRegistry::Instance().AddRebalanceMoves(1);
    last_rebalance_unix_ms_ = static_cast<int64_t>(GetCurrentTimestamp());
    return status;
  }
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
