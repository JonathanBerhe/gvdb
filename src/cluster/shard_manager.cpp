// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "cluster/shard_manager.h"
#include <algorithm>
#include <mutex>
#include <ranges>
#include "absl/strings/str_cat.h"
#include "common/logger.h"

namespace gvdb::cluster {

bool ShardInfo::IsLost(uint64_t first_version) const {
  return std::ranges::any_of(lost_writes, [&](const VersionRange& lost) {
    return lost.first <= first_version && first_version < lost.end;
  });
}

ShardManager::ShardManager(size_t num_shards) : num_shards_(num_shards) {
  InitializeShards();
  common::Logger::Instance().Info("ShardManager initialized with {} shards", num_shards);
}

ShardManager::ShardManager(const ShardManager& other) : num_shards_(other.num_shards_) {
  const std::shared_lock lock(other.shard_mutex_);
  shards_ = other.shards_;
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

absl::StatusOr<ShardInfo> ShardManager::GetShard(core::ShardId shard_id) const {
  const std::shared_lock lock(shard_mutex_);
  const auto it = shards_.find(shard_id);
  if (it == shards_.end()) {
    return absl::NotFoundError(absl::StrCat("Shard not found: ", core::ToUInt16(shard_id)));
  }
  return it->second;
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

absl::Status ShardManager::EndLostWrites(core::ShardId shard_id, uint64_t first_version) {
  const std::unique_lock lock(shard_mutex_);
  const auto it = shards_.find(shard_id);
  if (it == shards_.end()) {
    return absl::NotFoundError(absl::StrCat("Shard not found: ", core::ToUInt16(shard_id)));
  }
  auto& ranges = it->second.lost_writes;
  for (auto& lost : ranges) lost.end = std::min(lost.end, first_version);
  std::erase_if(ranges, [](const VersionRange& lost) { return lost.first >= lost.end; });
  return absl::OkStatus();
}

absl::Status ShardManager::AddLostWrites(core::ShardId shard_id, VersionRange lost) {
  const std::unique_lock lock(shard_mutex_);
  const auto it = shards_.find(shard_id);
  if (it == shards_.end()) {
    return absl::NotFoundError(absl::StrCat("Shard not found: ", core::ToUInt16(shard_id)));
  }
  if (lost.first >= lost.end) return absl::OkStatus();
  auto& ranges = it->second.lost_writes;
  if (ranges.size() == kLostWriteRanges) ranges.erase(ranges.begin());
  ranges.push_back(lost);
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
