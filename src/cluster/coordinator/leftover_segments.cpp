// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Deletes the segments that a data node does not need any more.

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <map>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <utility>
#include "cluster/coordinator/coordinator.h"
#include "cluster/coordinator/registry.h"
#include "common/logger.h"

namespace gvdb::cluster {

Coordinator::SegmentCheck Coordinator::CheckSegment(
    core::NodeId node_id, const proto::internal::SegmentInfo& segment,
    const std::map<core::NodeId, NodeSegments>& nodes) const {
  const std::shared_lock lock(collection_mutex_);
  const auto collection_id = core::MakeCollectionId(segment.collection_id());
  if (dropped_collections_.contains(collection_id)) return {.use = SegmentUse::kLeftover};
  const auto collection = collections_.find(collection_id);
  if (collection == collections_.end()) return {};
  const auto& metadata = collection->second;
  if (segment.shard_id() >= metadata.shard_ids.size()) return {};

  const core::ShardId shard_id = metadata.shard_ids[segment.shard_id()];
  SegmentCheck result{.use = SegmentUse::kNeeded, .shard_id = shard_id};
  const auto primary = shard_manager_->GetPrimaryNode(shard_id);
  const auto replicas = shard_manager_->GetReplicaNodes(shard_id);
  if (!primary.ok() || !replicas.ok()) return result;
  if (*primary == node_id || std::ranges::contains(*replicas, node_id)) return result;
  // The next replica can be this node, and then it needs no copy.
  if (replicas->size() + 1 < CopiesOfShards(collections_).at(shard_id)) return result;

  const auto of_primary = nodes.find(*primary);
  if (of_primary == nodes.end()) return result;
  const auto current = of_primary->second.find(segment.segment_id());
  // Version 0 means that the segment never had data.
  const bool primary_has_data =
      current != of_primary->second.end() && current->second.version() != 0;
  result.use =
      primary_has_data || segment.version() == 0 ? SegmentUse::kLeftover : SegmentUse::kOnlyCopy;
  return result;
}

void Coordinator::DeleteLeftoverSegments() {
  if (!client_factory_) return;
  if (const uint64_t term = loaded_term_; term != leftovers_term_) {
    leftovers_.clear();
    leftovers_term_ = term;
  }

  std::map<core::NodeId, NodeSegments> nodes;
  for (const auto& node : GetHealthyNodes(meta::NodeType::DATA_NODE)) {
    const auto listed = ListSegmentsOnNode(core::MakeCollectionId(0), std::nullopt, node.node_id);
    if (!listed.ok()) {
      common::Logger::Instance().Warn("Cannot look for leftover segments on node {}: {}",
                                      core::ToUInt32(node.node_id), listed.status().message());
      continue;
    }
    auto& segments = nodes[node.node_id];
    for (const auto& segment : listed->segments()) segments[segment.segment_id()] = segment;
  }

  const auto now = std::chrono::steady_clock::now();
  decltype(leftovers_) leftovers;
  for (const auto& [node_id, segments] : nodes) {
    size_t only_copies = 0;
    for (const auto& [segment_id, segment] : segments) {
      const auto use = CheckSegment(node_id, segment, nodes).use;
      if (use == SegmentUse::kOnlyCopy) ++only_copies;
      if (use != SegmentUse::kLeftover) continue;
      const auto key = std::pair(node_id, segment_id);
      const auto seen = leftovers_.find(key);
      leftovers[key] = seen == leftovers_.end() ? now : seen->second;
    }
    if (only_copies > 0) {
      common::Logger::Instance().Warn(
          "Node {} has {} segments of shards that other nodes have now, but the primary nodes of "
          "the shards do not have these segments. The data stays",
          core::ToUInt32(node_id), only_copies);
    }
  }
  leftovers_ = std::move(leftovers);

  for (const auto& [key, first_seen] : leftovers_) {
    const auto& [node_id, segment_id] = key;
    if (now - first_seen < leftover_time_) continue;
    if (std::chrono::steady_clock::now() >= now + repair_time_) return;
    const auto& segment = nodes.at(node_id).at(segment_id);
    // A copy of the shard to this node can run now, and the shard map names
    // the node only at its end. The next pass looks at the segment again.
    std::unique_lock<std::mutex> copy_lock;
    if (const auto shard_id = CheckSegment(node_id, segment, nodes).shard_id) {
      copy_lock = std::unique_lock(CopyMutex(*shard_id), std::try_to_lock);
      if (!copy_lock) continue;
    }
    // A new leader can give the shard to this node.
    if (!CheckLeader().ok()) return;
    if (CheckSegment(node_id, segment, nodes).use != SegmentUse::kLeftover) continue;

    const auto status = DeleteSegmentOnNode(segment_id, node_id);
    if (!status.ok()) {
      common::Logger::Instance().Warn("Cannot delete the leftover segment {} on node {}: {}",
                                      segment_id, core::ToUInt32(node_id), status.message());
      continue;
    }
    common::Logger::Instance().Info(
        "Deleted segment {} of collection {} on node {}, which does not need it any more",
        segment_id, segment.collection_id(), core::ToUInt32(node_id));
  }
}

}  // namespace gvdb::cluster
