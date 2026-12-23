// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Read repair (the consistency check across replicas) and segment copies
// between data nodes.

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <map>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>
#include "absl/strings/str_cat.h"
#include "cluster/coordinator/coordinator.h"
#include "cluster/coordinator/internal_client.h"
#include "cluster/coordinator/registry.h"
#include "common/logger.h"
#include "core/status.h"

namespace gvdb::cluster {

namespace {

// The time for the copy of one segment between two nodes. A node that hangs
// must not stop the health checks of the coordinator for ever.
constexpr std::chrono::minutes kSegmentCopyDeadline{10};

}  // namespace

// ============================================================================
// Read Repair: Consistency Checking
// ============================================================================

void Coordinator::RunConsistencyCheck() { CheckConsistency(); }

std::vector<Coordinator::ReplicatedShard> Coordinator::ReplicatedShards() const {
  std::shared_lock lock(collection_mutex_);
  const auto copies = CopiesOfShards(collections_);
  std::vector<ReplicatedShard> shards;
  for (const auto& [collection_id, metadata] : collections_) {
    for (uint32_t i = 0; i < metadata.shard_ids.size(); ++i) {
      if (copies.at(metadata.shard_ids[i]) <= 1) continue;
      shards.push_back(
          {.collection_id = collection_id, .shard_index = i, .shard_id = metadata.shard_ids[i]});
    }
  }
  return shards;
}

void Coordinator::CheckConsistency() {
  if (!client_factory_) return;

  const auto position = [](const ReplicatedShard& shard) {
    return std::pair(shard.collection_id, shard.shard_index);
  };
  auto shards = ReplicatedShards();
  if (next_repair_) {
    // A shard that changes all the time must not keep the others waiting.
    const auto next = std::ranges::lower_bound(shards, *next_repair_, {}, position);
    std::ranges::rotate(shards, next);
    next_repair_.reset();
  }

  const auto end = std::chrono::steady_clock::now() + repair_time_;
  for (size_t i = 0; i < shards.size(); ++i) {
    RepairReplicas(shards[i]);
    if (std::chrono::steady_clock::now() >= end && i + 1 < shards.size()) {
      next_repair_ = position(shards[i + 1]);
      return;
    }
  }
}

void Coordinator::RepairReplicas(const ReplicatedShard& shard) {
  const auto primary = shard_manager_->GetPrimaryNode(shard.shard_id);
  if (!primary.ok() || *primary == core::kInvalidNodeId) return;
  const auto replicas = shard_manager_->GetReplicaNodes(shard.shard_id);
  if (!replicas.ok()) return;
  // The shard moves to another node. The next check repairs it.
  const std::unique_lock copy_lock(CopyMutex(shard.shard_id), std::try_to_lock);
  if (!copy_lock) return;

  for (const auto& replica : *replicas) {
    if (replica == core::kInvalidNodeId) continue;
    const auto copied = CopyShard(shard, *primary, replica);
    if (!copied.ok()) {
      common::Logger::Instance().Error(
          "ReadRepair: node {} does not have all data of shard {} of collection {}: {}",
          core::ToUInt32(replica), shard.shard_index, core::ToUInt32(shard.collection_id),
          copied.status().message());
    } else if (*copied > 0) {
      common::Logger::Instance().Info(
          "ReadRepair: copied {} segments of shard {} of collection {} to node {}", *copied,
          shard.shard_index, core::ToUInt32(shard.collection_id), core::ToUInt32(replica));
    }
  }
}

absl::StatusOr<size_t> Coordinator::CopyShard(
    const ReplicatedShard& shard, core::NodeId source, core::NodeId target,
    std::optional<std::chrono::system_clock::time_point> end) {
  const auto [collection_id, shard_index, shard_id] = shard;
  ASSIGN_OR_RETURN(const auto source_segments,
                   ListSegmentsOnNode(collection_id, shard_index, source));
  if (source_segments.segments().empty()) {
    return absl::NotFoundError(absl::StrCat("node ", core::ToUInt32(source),
                                            " has no segment of shard ", shard_index,
                                            " of collection ", core::ToUInt32(collection_id)));
  }
  ASSIGN_OR_RETURN(const auto target_segments,
                   ListSegmentsOnNode(collection_id, shard_index, target));
  NodeSegments of_target;
  for (const auto& segment : target_segments.segments()) of_target[segment.segment_id()] = segment;
  ASSIGN_OR_RETURN(const auto shard_info, shard_manager_->GetShard(shard_id));

  size_t copied = 0;
  absl::Status result;
  for (const auto& segment : source_segments.segments()) {
    uint64_t known_version = 0;
    if (const auto old = of_target.extract(segment.segment_id())) {
      // The index build of the source does not change the version. The target
      // builds an index only for a copy that is not growing.
      const bool needs_index = old.mapped().growing() && !segment.growing();
      if (old.mapped().version() == segment.version() && !needs_index) continue;
      if (segment.version() == 0 && !shard_info.IsLost(old.mapped().first_version())) {
        // The source lost the content of the segment.
        common::Logger::Instance().Warn(
            "Segment {} is new and empty on node {}, but node {} has data for it. The data stays",
            segment.segment_id(), core::ToUInt32(source), core::ToUInt32(target));
        continue;
      }
      known_version = KnownVersion(old.mapped());
    }
    const auto status = ReplicateSegmentData(core::MakeSegmentId(segment.segment_id()), source,
                                             target, end, known_version);
    result.Update(status);
    if (status.ok()) ++copied;
  }

  size_t only_on_target = 0;
  for (const auto& [segment_id, segment] : of_target) {
    if (!shard_info.IsLost(segment.first_version())) {
      ++only_on_target;
      continue;
    }
    const auto status = DeleteSegmentOnNode(segment_id, target);
    result.Update(status);
    if (!status.ok()) continue;
    common::Logger::Instance().Warn(
        "Deleted segment {} of shard {} of collection {} on node {}: its {} vectors came just "
        "before a failure, and no other node got them",
        segment_id, shard_index, core::ToUInt32(collection_id), core::ToUInt32(target),
        segment.vector_count());
  }
  if (only_on_target > 0) {
    // They can be the only good copies, so nothing deletes them.
    common::Logger::Instance().Warn(
        "Node {} has {} segments of shard {} of collection {} that node {} does not have",
        core::ToUInt32(target), only_on_target, shard_index, core::ToUInt32(collection_id),
        core::ToUInt32(source));
  }
  if (!result.ok()) return result;
  return copied;
}

absl::Status Coordinator::ReplicateSegmentData(
    core::SegmentId segment_id, core::NodeId source_node, core::NodeId target_node,
    std::optional<std::chrono::system_clock::time_point> end, uint64_t known_version) {
  if (!client_factory_) {
    return absl::FailedPreconditionError("Distributed mode not enabled");
  }

  auto* source_client = GetOrCreateDataNodeClient(source_node);
  if (!source_client) {
    return absl::UnavailableError(
        absl::StrCat("Cannot reach source node ", core::ToUInt32(source_node)));
  }
  auto* target_client = GetOrCreateDataNodeClient(target_node);
  if (!target_client) {
    return absl::UnavailableError(
        absl::StrCat("Cannot reach target node ", core::ToUInt32(target_node)));
  }

  std::chrono::system_clock::time_point deadline =
      std::chrono::system_clock::now() + kSegmentCopyDeadline;
  if (end) deadline = std::min(deadline, *end);
  const auto source_error = [&](const grpc::Status& status) {
    return absl::InternalError(absl::StrCat("GetSegment from node ", core::ToUInt32(source_node),
                                            " failed: ", status.error_message()));
  };

  proto::internal::GetSegmentRequest request;
  request.set_segment_id(core::ToUInt64(segment_id));
  request.set_known_version(known_version);
  grpc::ClientContext source_context;
  source_context.set_deadline(deadline);
  auto source = source_client->GetSegment(&source_context, request);

  // The call to the target starts when the source has the segment.
  proto::internal::SegmentPart part;
  if (!source->Read(&part)) {
    auto status = source->Finish();
    if (!status.ok()) return source_error(status);
    return absl::InternalError("Segment data is empty on source node");
  }
  const bool only_changes = part.changes_after() != 0;

  proto::internal::ReplicateSegmentResponse response;
  grpc::ClientContext target_context;
  target_context.set_deadline(deadline);
  auto target = target_client->ReplicateSegment(&target_context, &response);

  // The coordinator holds one part at a time.
  bool target_open = true;
  do {
    target_open = target->Write(part);
  } while (target_open && source->Read(&part));

  if (target_open) {
    if (auto status = source->Finish(); !status.ok()) {
      // The target must not take the parts so far for the whole segment.
      target_context.TryCancel();
      (void)target->Finish();
      return source_error(status);
    }
    target->WritesDone();
  } else {
    // The target ended the call before the last part. Its status says why.
    source_context.TryCancel();
    (void)source->Finish();
  }

  if (auto status = target->Finish(); !status.ok()) {
    return absl::InternalError(absl::StrCat("ReplicateSegment to node ",
                                            core::ToUInt32(target_node),
                                            " failed: ", status.error_message()));
  }
  if (!response.success()) {
    if (!only_changes) return absl::InternalError(response.message());
    // For example, the log of its copy is damaged. A whole copy replaces it.
    common::Logger::Instance().Warn(
        "Node {} does not take the changes of segment {} and gets the whole segment: {}",
        core::ToUInt32(target_node), core::ToUInt64(segment_id), response.message());
    return ReplicateSegmentData(segment_id, source_node, target_node, end);
  }

  common::Logger::Instance().Info("Replicated segment {} from node {} to node {}",
                                  core::ToUInt64(segment_id), core::ToUInt32(source_node),
                                  core::ToUInt32(target_node));
  return absl::OkStatus();
}

}  // namespace gvdb::cluster
