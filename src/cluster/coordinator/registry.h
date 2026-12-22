// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <set>
#include <string>

#include "absl/status/statusor.h"
#include "cluster/shard_manager.h"
#include "core/types.h"
#include "meta/collection_metadata.h"

namespace gvdb::cluster {

// What all the coordinators of a cluster must know. The Raft leader changes
// it, and the Raft group keeps it as one JSON document.
struct Registry {
  uint32_t next_collection_id = 1;
  std::map<core::CollectionId, meta::CollectionMetadata> collections{};
  // A data node that was down during a drop can still have segments of these.
  std::set<core::CollectionId> dropped_collections{};
  ShardManager shards;
  // The gRPC address of each node that has a shard. A new leader can need them
  // before the nodes send it a heartbeat.
  std::map<core::NodeId, std::string> node_addresses{};
  // The nodes of Coordinator::SetDrainingNodes.
  std::set<core::NodeId> draining_nodes{};
};

// How many data nodes must have each shard that a collection uses. The
// collections of a shard are on the same nodes, so the highest replication
// factor of them counts.
std::map<core::ShardId, size_t> CopiesOfShards(
    const std::map<core::CollectionId, meta::CollectionMetadata>& collections);

std::string ToJson(const Registry& registry);

// Reads the document of ToJson. `shards` gives the number of shards, and its
// assignments do not count. DataLoss when a part of the document does not
// parse.
absl::StatusOr<Registry> ParseRegistry(const std::string& document, const ShardManager& shards);

}  // namespace gvdb::cluster
