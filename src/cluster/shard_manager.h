// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <functional>
#include <map>
#include <memory>
#include <shared_mutex>
#include <vector>
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "core/types.h"

namespace gvdb::cluster {

// Information about a single shard assignment
struct ShardInfo {
  core::ShardId shard_id{core::kInvalidShardId};
  core::NodeId primary_node{core::kInvalidNodeId};
  std::vector<core::NodeId> replica_nodes{};

  // Monotonic generation number, bumped on every primary change. Anchors
  // write linearizability across primary swaps: the proxy stamps
  // `gvdb-shard-term` on every write call from the value it learned via
  // RouteQuery, and the data-node rejects writes whose term doesn't
  // match its locally-recorded term. Without this, a write routed to
  // the old primary just before a swap would commit silently and leak
  // out of consensus.
  uint64_t primary_term{0};

  // The highest term that a data node can know for this shard, at least
  // primary_term. It is higher during a primary swap (see ReserveTerm).
  uint64_t max_term{0};

  // Range: which vectors belong to this shard
  // For simple hash-based sharding, this can be empty
  // For range-based sharding, stores [start, end) ranges
  std::vector<std::pair<uint64_t, uint64_t>> key_ranges{};
};

// Shard assignment strategy
enum class ShardingStrategy {
  HASH,        // Consistent hashing
  RANGE,       // Range-based partitioning
  ROUND_ROBIN  // Simple round-robin assignment
};

// The shard map: which data nodes have each shard
class ShardManager {
 public:
  ShardManager(size_t num_shards, ShardingStrategy strategy);
  // A copy lets the coordinator prepare a change that nobody sees yet.
  ShardManager(const ShardManager& other);
  ShardManager& operator=(const ShardManager&) = delete;
  ~ShardManager() = default;

  // Replaces all assignments. A shard that is not in the list has none.
  void SetShards(const std::vector<ShardInfo>& shards);

  // Shard assignment
  core::ShardId AssignShard(core::VectorId vector_id) const;
  core::ShardId AssignShard(const std::string& key) const;

  // Get shard information
  std::vector<ShardInfo> GetAllShards() const;
  std::vector<ShardInfo> GetShardsForNode(core::NodeId node_id) const;

  // Shard-to-node mapping
  absl::StatusOr<core::NodeId> GetPrimaryNode(core::ShardId shard_id) const;

  // Returns (primary_node, primary_term) atomically. Use this when both
  // pieces are needed, calling GetPrimaryNode() then GetPrimaryTerm()
  // would race against a concurrent SetPrimaryNode and could pair an
  // old node with a new term (or vice versa).
  struct PrimaryView {
    core::NodeId node_id;
    uint64_t term;
  };
  absl::StatusOr<PrimaryView> GetPrimaryNodeAndTerm(core::ShardId shard_id) const;

  absl::StatusOr<std::vector<core::NodeId>> GetReplicaNodes(core::ShardId shard_id) const;

  // Sets the primary for a shard. The single-arg form auto-increments
  // primary_term, preserves callers that don't pin a term explicitly
  // (rebalance plan, drain handler before they're refactored to the
  // two-phase swap). The three-arg form is for the orchestrated swap
  // path (Coordinator::TransferPrimary): the caller has computed the
  // term on its own and wants the term written exactly. Both forms
  // reject term regressions (writing a term ≤ existing primary_term)
  // because primary_term is monotonic by contract. Both take the node out of
  // the replicas of the shard. The first form also skips the reserved terms.
  absl::Status SetPrimaryNode(core::ShardId shard_id, core::NodeId node_id);
  absl::Status SetPrimaryNode(core::ShardId shard_id, core::NodeId node_id, uint64_t primary_term);

  // Takes the next term of a shard for a primary swap, before a data node
  // hears of it. The primary and its term stay. A coordinator that does not
  // finish the swap leaves data nodes that know the term, so nobody can use it
  // again.
  absl::StatusOr<uint64_t> ReserveTerm(core::ShardId shard_id);

  // Ends the swaps that another coordinator did not finish: their shards stay
  // on their primary, at a term that is new for every data node.
  void EndUnfinishedSwaps();

  // Fails when the node is the primary or already a replica of the shard.
  absl::Status AddReplica(core::ShardId shard_id, core::NodeId node_id);
  absl::Status RemoveReplica(core::ShardId shard_id, core::NodeId node_id);

  size_t GetTotalShards() const { return num_shards_; }

 private:
  size_t num_shards_;
  ShardingStrategy strategy_;

  // Shard information (shard_id -> ShardInfo)
  mutable std::shared_mutex shard_mutex_;
  std::map<core::ShardId, ShardInfo> shards_;

  // Hashing
  size_t HashKey(uint64_t key) const;
  size_t HashKey(const std::string& key) const;

  // Consistent hash ring (virtual nodes)
  static constexpr int kVirtualNodesPerShard = 150;
  std::map<uint64_t, core::ShardId> hash_ring_;
  void RebuildHashRing();
  core::ShardId LookupRing(uint64_t hash) const;

  // Helper methods
  void InitializeShards();
};

}  // namespace gvdb::cluster
