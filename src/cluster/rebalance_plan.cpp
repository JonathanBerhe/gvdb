// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "cluster/rebalance_plan.h"
#include <algorithm>
#include <optional>
#include <utility>

namespace gvdb::cluster {

namespace {

// Both are parts of the average load.
constexpr double kTolerance = 0.2;
// The least distance that a move leaves between the two loads. A smaller one
// means that the target gets the load that the source had, so the copy of the
// data changes nothing.
constexpr double kMinDistance = 0.1;

double Weight(uint64_t size, bool is_primary) {
  return is_primary ? static_cast<double>(size) : static_cast<double>(size) / 2;
}

bool HasShard(const ShardInfo& shard, core::NodeId node) {
  return shard.primary_node == node || std::ranges::contains(shard.replica_nodes, node);
}

// The load of each node of `nodes`. Every shard has a size.
std::map<core::NodeId, double> Loads(const std::vector<ShardInfo>& shards,
                                     const std::vector<core::NodeId>& nodes,
                                     const std::map<core::ShardId, uint64_t>& sizes) {
  std::map<core::NodeId, double> loads;
  for (const auto& node : nodes) loads[node] = 0;
  const auto add = [&](core::NodeId node, double weight) {
    if (const auto it = loads.find(node); it != loads.end()) it->second += weight;
  };
  for (const auto& shard : shards) {
    const uint64_t size = sizes.at(shard.shard_id);
    add(shard.primary_node, Weight(size, true));
    for (const auto& replica : shard.replica_nodes) add(replica, Weight(size, false));
  }
  return loads;
}

}  // namespace

std::vector<RebalanceMove> PlanRebalance(std::vector<ShardInfo> shards,
                                         const std::vector<core::NodeId>& nodes,
                                         const std::map<core::ShardId, uint64_t>& sizes,
                                         size_t max_moves) {
  std::vector<RebalanceMove> moves;
  std::erase_if(shards, [&](const ShardInfo& shard) { return !sizes.contains(shard.shard_id); });

  auto loads = Loads(shards, nodes, sizes);
  double average = 0;
  for (const auto& [node, load] : loads) average += load / static_cast<double>(loads.size());
  const auto balanced = [&](double load) {
    return load >= (1 - kTolerance) * average && load <= (1 + kTolerance) * average;
  };

  while (moves.size() < max_moves) {
    std::optional<RebalanceMove> best;
    double best_gain = 0;
    double best_weight = 0;
    const auto look_at = [&](const ShardInfo& shard, core::NodeId source, bool is_primary) {
      const auto from = loads.find(source);
      if (from == loads.end()) return;
      const double weight = Weight(sizes.at(shard.shard_id), is_primary);
      for (const auto& [target, load] : loads) {
        if (HasShard(shard, target) || (balanced(from->second) && balanced(load))) continue;
        const double distance = from->second - weight - load;
        if (distance < kMinDistance * average) continue;
        // Half of what the move takes off the sum of the squares of the loads.
        const double gain = weight * distance;
        if (gain <= best_gain) continue;
        best = {.shard_id = shard.shard_id,
                .source_node = source,
                .target_node = target,
                .is_primary = is_primary};
        best_gain = gain;
        best_weight = weight;
      }
    };
    for (const auto& shard : shards) {
      look_at(shard, shard.primary_node, true);
      for (const auto& replica : shard.replica_nodes) look_at(shard, replica, false);
    }
    if (!best) break;

    loads.at(best->source_node) -= best_weight;
    loads.at(best->target_node) += best_weight;
    std::erase_if(shards, [&](const ShardInfo& s) { return s.shard_id == best->shard_id; });
    moves.push_back(*best);
  }
  return moves;
}

std::vector<RebalanceMove> PlanDrain(std::vector<ShardInfo> shards,
                                     const std::vector<core::NodeId>& nodes,
                                     const std::map<core::ShardId, uint64_t>& sizes,
                                     const std::set<core::ShardId>& leaving) {
  std::vector<RebalanceMove> moves;
  if (nodes.empty()) return moves;
  std::erase_if(shards, [&](const ShardInfo& shard) { return !sizes.contains(shard.shard_id); });
  auto loads = Loads(shards, nodes, sizes);
  std::erase_if(shards, [&](const ShardInfo& shard) { return !leaving.contains(shard.shard_id); });
  std::ranges::sort(shards, {}, [&](const ShardInfo& shard) {
    return std::pair(sizes.at(shard.shard_id), shard.shard_id);
  });

  moves.reserve(shards.size());
  for (const auto& shard : shards) {
    const auto target =
        std::ranges::min_element(loads, {}, [](const auto& load) { return load.second; });
    moves.push_back({.shard_id = shard.shard_id,
                     .source_node = shard.primary_node,
                     .target_node = target->first,
                     .is_primary = true});
    target->second += Weight(sizes.at(shard.shard_id), true);
  }
  return moves;
}

}  // namespace gvdb::cluster
