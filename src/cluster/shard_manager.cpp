// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "cluster/shard_manager.h"
#include <algorithm>
#include <mutex>
#include <ranges>
#include <utility>
#include "absl/strings/str_cat.h"
#include "common/logger.h"

namespace gvdb::cluster {

namespace {
// FNV-1a hash function for consistent hashing
constexpr uint64_t kFNVOffsetBasis = 14695981039346656037ULL;
constexpr uint64_t kFNVPrime = 1099511628211ULL;

uint64_t FNV1aHash(const void* data, size_t len) {
  uint64_t hash = kFNVOffsetBasis;
  const auto* bytes = static_cast<const uint8_t*>(data);
  for (size_t i = 0; i < len; ++i) {
    hash ^= bytes[i];
    hash *= kFNVPrime;
  }
  return hash;
}

}  // anonymous namespace

ShardManager::ShardManager(size_t num_shards, ShardingStrategy strategy)
    : num_shards_(num_shards), strategy_(strategy) {
  InitializeShards();
  common::Logger::Instance().Info("ShardManager initialized with {} shards, strategy: {}",
                                  num_shards, std::to_underlying(strategy));
}

ShardManager::ShardManager(const ShardManager& other)
    : num_shards_(other.num_shards_), strategy_(other.strategy_) {
  const std::shared_lock lock(other.shard_mutex_);
  shards_ = other.shards_;
  hash_ring_ = other.hash_ring_;
}

void ShardManager::SetShards(const std::vector<ShardInfo>& shards) {
  const std::unique_lock lock(shard_mutex_);
  for (auto& [shard_id, info] : shards_) info = ShardInfo{.shard_id = shard_id};
  for (const auto& shard : shards) {
    const auto it = shards_.find(shard.shard_id);
    if (it != shards_.end()) it->second = shard;
  }
}

void ShardManager::InitializeShards() {
  std::unique_lock lock(shard_mutex_);
  for (size_t i = 0; i < num_shards_; ++i) {
    ShardInfo info;
    info.shard_id = core::MakeShardId(static_cast<uint16_t>(i));
    shards_[info.shard_id] = info;
  }
  RebuildHashRing();
}

void ShardManager::RebuildHashRing() {
  // Must be called with shard_mutex_ held
  hash_ring_.clear();
  for (const auto& [shard_id, info] : shards_) {
    uint16_t sid = core::ToUInt16(shard_id);
    for (int v = 0; v < kVirtualNodesPerShard; ++v) {
      // Create unique key for each virtual node: shard_id * 10000 + v
      uint64_t vnode_key = static_cast<uint64_t>(sid) * 10000 + v;
      uint64_t hash = FNV1aHash(&vnode_key, sizeof(vnode_key));
      hash_ring_[hash] = shard_id;
    }
  }
}

core::ShardId ShardManager::LookupRing(uint64_t hash) const {
  // Find the first virtual node with hash >= input hash (clockwise walk)
  auto it = hash_ring_.lower_bound(hash);
  if (it == hash_ring_.end()) {
    it = hash_ring_.begin();  // Wrap around
  }
  return it->second;
}

size_t ShardManager::HashKey(uint64_t key) const {
  return FNV1aHash(&key, sizeof(key)) % num_shards_;
}

size_t ShardManager::HashKey(const std::string& key) const {
  return FNV1aHash(key.data(), key.size()) % num_shards_;
}

core::ShardId ShardManager::AssignShard(core::VectorId vector_id) const {
  uint64_t id = core::ToUInt64(vector_id);

  switch (strategy_) {
    case ShardingStrategy::HASH: {
      // Use consistent hash ring
      std::shared_lock lock(shard_mutex_);
      if (!hash_ring_.empty()) {
        uint64_t hash = FNV1aHash(&id, sizeof(id));
        return LookupRing(hash);
      }
      return core::MakeShardId(static_cast<uint16_t>(HashKey(id)));
    }

    case ShardingStrategy::ROUND_ROBIN:
      return core::MakeShardId(static_cast<uint16_t>(id % num_shards_));

    case ShardingStrategy::RANGE:
    default:
      return core::MakeShardId(static_cast<uint16_t>(HashKey(id)));
  }
}

core::ShardId ShardManager::AssignShard(const std::string& key) const {
  // Every strategy hashes a string key. Round robin and ranges have no
  // meaning for strings.
  return core::MakeShardId(static_cast<uint16_t>(HashKey(key)));
}

std::vector<ShardInfo> ShardManager::GetAllShards() const {
  std::shared_lock lock(shard_mutex_);
  return shards_ | std::views::values | std::ranges::to<std::vector>();
}

std::vector<ShardInfo> ShardManager::GetShardsForNode(core::NodeId node_id) const {
  std::shared_lock lock(shard_mutex_);
  std::vector<ShardInfo> result;

  for (const auto& [shard_id, info] : shards_) {
    if (info.primary_node == node_id) {
      result.push_back(info);
    } else {
      for (const auto& replica : info.replica_nodes) {
        if (replica == node_id) {
          result.push_back(info);
          break;
        }
      }
    }
  }

  return result;
}

absl::StatusOr<core::NodeId> ShardManager::GetPrimaryNode(core::ShardId shard_id) const {
  std::shared_lock lock(shard_mutex_);
  auto it = shards_.find(shard_id);
  if (it == shards_.end()) {
    return absl::NotFoundError(absl::StrCat("Shard not found: ", core::ToUInt16(shard_id)));
  }

  if (it->second.primary_node == core::kInvalidNodeId) {
    return absl::FailedPreconditionError(
        absl::StrCat("Shard has no primary node: ", core::ToUInt16(shard_id)));
  }

  return it->second.primary_node;
}

absl::StatusOr<std::vector<core::NodeId>> ShardManager::GetReplicaNodes(
    core::ShardId shard_id) const {
  std::shared_lock lock(shard_mutex_);
  auto it = shards_.find(shard_id);
  if (it == shards_.end()) {
    return absl::NotFoundError(absl::StrCat("Shard not found: ", core::ToUInt16(shard_id)));
  }
  return it->second.replica_nodes;
}

absl::StatusOr<ShardManager::PrimaryView> ShardManager::GetPrimaryNodeAndTerm(
    core::ShardId shard_id) const {
  std::shared_lock lock(shard_mutex_);
  auto it = shards_.find(shard_id);
  if (it == shards_.end()) {
    return absl::NotFoundError(absl::StrCat("Shard not found: ", core::ToUInt16(shard_id)));
  }
  if (it->second.primary_node == core::kInvalidNodeId) {
    return absl::FailedPreconditionError(
        absl::StrCat("Shard has no primary node: ", core::ToUInt16(shard_id)));
  }
  return PrimaryView{it->second.primary_node, it->second.primary_term};
}

namespace {

// A shard counts its copies as the primary plus the replicas, so the primary
// is not one of the replicas.
void MakePrimary(ShardInfo& shard, core::NodeId node_id, uint64_t primary_term) {
  shard.primary_node = node_id;
  shard.primary_term = primary_term;
  shard.max_term = std::max(shard.max_term, primary_term);
  std::erase(shard.replica_nodes, node_id);
}

}  // namespace

// Single-arg setter: auto-increments primary_term. The new term is always
// higher than every term that a data node can know. Callers that want full
// control over the term value (e.g. the two-phase swap orchestrator) use the
// explicit-term overload.
absl::Status ShardManager::SetPrimaryNode(core::ShardId shard_id, core::NodeId node_id) {
  std::unique_lock lock(shard_mutex_);
  auto it = shards_.find(shard_id);
  if (it == shards_.end()) {
    return absl::NotFoundError(absl::StrCat("Shard not found: ", core::ToUInt16(shard_id)));
  }

  // Bump term unconditionally so any in-flight write tagged with the
  // pre-call term is rejected on arrival at the data-node side. We do
  // not skip the bump when node_id matches the current primary because
  // term is also used by drain-and-restore-on-same-node paths to reset
  // the stale-write rejection horizon.
  MakePrimary(it->second, node_id, it->second.max_term + 1);
  common::Logger::Instance().Info("Set primary node for shard {} to node {} (term={})",
                                  core::ToUInt16(shard_id), core::ToUInt32(node_id),
                                  it->second.primary_term);
  return absl::OkStatus();
}

// Explicit-term setter for the two-phase swap orchestrator. Rejects
// term regressions: primary_term is monotonic per shard by contract,
// so writing a term ≤ existing term is a coordinator bug, never
// silently apply it (would let a stale-routing client win against a
// later promotion).
absl::Status ShardManager::SetPrimaryNode(core::ShardId shard_id, core::NodeId node_id,
                                          uint64_t primary_term) {
  std::unique_lock lock(shard_mutex_);
  auto it = shards_.find(shard_id);
  if (it == shards_.end()) {
    return absl::NotFoundError(absl::StrCat("Shard not found: ", core::ToUInt16(shard_id)));
  }

  if (primary_term <= it->second.primary_term) {
    return absl::FailedPreconditionError(absl::StrCat(
        "Refusing to set primary for shard ", core::ToUInt16(shard_id), ": new term ", primary_term,
        " must be strictly greater than current term ", it->second.primary_term));
  }

  MakePrimary(it->second, node_id, primary_term);
  common::Logger::Instance().Info("Set primary node for shard {} to node {} (explicit term={})",
                                  core::ToUInt16(shard_id), core::ToUInt32(node_id), primary_term);
  return absl::OkStatus();
}

absl::StatusOr<uint64_t> ShardManager::ReserveTerm(core::ShardId shard_id) {
  const std::unique_lock lock(shard_mutex_);
  const auto it = shards_.find(shard_id);
  if (it == shards_.end()) {
    return absl::NotFoundError(absl::StrCat("Shard not found: ", core::ToUInt16(shard_id)));
  }
  return ++it->second.max_term;
}

void ShardManager::EndUnfinishedSwaps() {
  const std::unique_lock lock(shard_mutex_);
  for (auto& [shard_id, info] : shards_) {
    if (info.max_term > info.primary_term) info.primary_term = ++info.max_term;
  }
}

absl::Status ShardManager::AddReplica(core::ShardId shard_id, core::NodeId node_id) {
  std::unique_lock lock(shard_mutex_);
  auto it = shards_.find(shard_id);
  if (it == shards_.end()) {
    return absl::NotFoundError(absl::StrCat("Shard not found: ", core::ToUInt16(shard_id)));
  }

  if (node_id == it->second.primary_node) {
    return absl::FailedPreconditionError(absl::StrCat(
        "Node ", core::ToUInt32(node_id), " is the primary of shard ", core::ToUInt16(shard_id)));
  }

  // Check if already a replica
  for (const auto& replica : it->second.replica_nodes) {
    if (replica == node_id) {
      return absl::AlreadyExistsError(absl::StrCat("Node ", core::ToUInt32(node_id),
                                                   " is already a replica for shard ",
                                                   core::ToUInt16(shard_id)));
    }
  }

  it->second.replica_nodes.push_back(node_id);
  common::Logger::Instance().Info("Added replica node {} for shard {}", core::ToUInt32(node_id),
                                  core::ToUInt16(shard_id));
  return absl::OkStatus();
}

absl::Status ShardManager::RemoveReplica(core::ShardId shard_id, core::NodeId node_id) {
  std::unique_lock lock(shard_mutex_);
  auto it = shards_.find(shard_id);
  if (it == shards_.end()) {
    return absl::NotFoundError(absl::StrCat("Shard not found: ", core::ToUInt16(shard_id)));
  }

  auto& replicas = it->second.replica_nodes;
  auto replica_it = std::ranges::find(replicas, node_id);
  if (replica_it == replicas.end()) {
    return absl::NotFoundError(absl::StrCat("Node ", core::ToUInt32(node_id),
                                            " is not a replica for shard ",
                                            core::ToUInt16(shard_id)));
  }

  replicas.erase(replica_it);
  common::Logger::Instance().Info("Removed replica node {} from shard {}", core::ToUInt32(node_id),
                                  core::ToUInt16(shard_id));
  return absl::OkStatus();
}

}  // namespace gvdb::cluster
