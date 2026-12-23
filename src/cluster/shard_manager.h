// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <cstddef>
#include <cstdint>
#include <map>
#include <shared_mutex>
#include <vector>
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "core/types.h"

namespace gvdb::cluster {

// Segment versions from `first` up to `end`, without `end`
struct VersionRange {
  uint64_t first{0};
  uint64_t end{0};
};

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

  // The writes that the shard lost in its last failovers, the latest one last.
  // The new primary does not have them, but a node that comes back can.
  std::vector<VersionRange> lost_writes{};

  // Whether a segment with this first version has only lost writes.
  bool IsLost(uint64_t first_version) const;
};

// The shard map: which data nodes have each shard
class ShardManager {
 public:
  explicit ShardManager(size_t num_shards);
  // A copy lets the coordinator prepare a change that nobody sees yet.
  ShardManager(const ShardManager& other);
  ShardManager& operator=(const ShardManager&) = delete;
  ~ShardManager() = default;

  // Replaces all assignments. A shard that is not in the list has none.
  void SetShards(const std::vector<ShardInfo>& shards);

  // Get shard information
  std::vector<ShardInfo> GetAllShards() const;
  std::vector<ShardInfo> GetShardsForNode(core::NodeId node_id) const;
  absl::StatusOr<ShardInfo> GetShard(core::ShardId shard_id) const;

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

  // The segments that a new primary starts have at least this first version, so
  // no write from then on is a lost one.
  absl::Status EndLostWrites(core::ShardId shard_id, uint64_t first_version);
  // A shard keeps the last kLostWriteRanges ranges.
  absl::Status AddLostWrites(core::ShardId shard_id, VersionRange lost);
  static constexpr size_t kLostWriteRanges = 8;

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

  // Shard information (shard_id -> ShardInfo)
  mutable std::shared_mutex shard_mutex_;
  std::map<core::ShardId, ShardInfo> shards_;

  // Helper methods
  void InitializeShards();
};

}  // namespace gvdb::cluster
