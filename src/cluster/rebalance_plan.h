// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <set>
#include <vector>
#include "cluster/shard_manager.h"
#include "core/types.h"

namespace gvdb::cluster {

// One copy of a shard goes to a data node that does not have the shard.
struct RebalanceMove {
  core::ShardId shard_id{core::kInvalidShardId};
  core::NodeId source_node{core::kInvalidNodeId};
  core::NodeId target_node{core::kInvalidNodeId};
  bool is_primary = false;  // or a replica
};

// The moves that bring the loads of the data nodes closer together, the best
// one first and at most `max_moves`. A shard moves once at most.
//
// The load of a node is the size of its primary shards and half the size of
// its replicas, because the primary also takes the writes and most reads. The
// plan is empty when the load of each node is within 20% of the average, or
// when no move makes the loads clearly better.
//
// `sizes` has the size of each shard. A shard without a size does not count.
std::vector<RebalanceMove> PlanRebalance(std::vector<ShardInfo> shards,
                                         const std::vector<core::NodeId>& nodes,
                                         const std::map<core::ShardId, uint64_t>& sizes,
                                         size_t max_moves);

// The moves that give each shard in `leaving` a new primary, because its node
// drains. The target is always the node of `nodes` with the least load. The
// smallest shards come first, so most shards are safe when the node stops
// before the end. Without `nodes`, the plan is empty.
std::vector<RebalanceMove> PlanDrain(std::vector<ShardInfo> shards,
                                     const std::vector<core::NodeId>& nodes,
                                     const std::map<core::ShardId, uint64_t>& sizes,
                                     const std::set<core::ShardId>& leaving);

}  // namespace gvdb::cluster
