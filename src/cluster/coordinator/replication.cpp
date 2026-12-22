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
  std::vector<ReplicatedShard> shards;
  for (const auto& [collection_id, metadata] : collections_) {
    if (metadata.replication_factor <= 1) continue;
    for (uint32_t i = 0; i < metadata.shard_ids.size(); ++i) {
      shards.push_back({.collection_id = collection_id,
                        .shard_index = i,
                        .shard_id = metadata.shard_ids[i],
                        .replication_factor = metadata.replication_factor});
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
    const auto copied = CopyShard(shard.collection_id, shard.shard_index, *primary, replica);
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
    core::CollectionId collection_id, uint32_t shard_index, core::NodeId source,
    core::NodeId target, std::optional<std::chrono::system_clock::time_point> end) {
  ASSIGN_OR_RETURN(const auto source_segments,
                   ListSegmentsOnNode(collection_id, shard_index, source));
  if (source_segments.segments().empty()) {
    return absl::NotFoundError(absl::StrCat("node ", core::ToUInt32(source),
                                            " has no segment of shard ", shard_index,
                                            " of collection ", core::ToUInt32(collection_id)));
  }
  ASSIGN_OR_RETURN(const auto target_segments,
                   ListSegmentsOnNode(collection_id, shard_index, target));
  std::map<uint64_t, uint64_t> target_versions;
  for (const auto& segment : target_segments.segments()) {
    target_versions[segment.segment_id()] = segment.version();
  }

  size_t copied = 0;
  absl::Status result;
  for (const auto& segment : source_segments.segments()) {
    if (const auto old = target_versions.find(segment.segment_id()); old != target_versions.end()) {
      const uint64_t old_version = old->second;
      target_versions.erase(old);
      if (old_version == segment.version()) continue;
      if (segment.version() == 0) {
        // The source lost the content of the segment.
        common::Logger::Instance().Warn(
            "Segment {} is new and empty on node {}, but node {} has data for it. The data stays",
            segment.segment_id(), core::ToUInt32(source), core::ToUInt32(target));
        continue;
      }
    }
    const auto status = ReplicateSegmentData(
        core::MakeSegmentId(static_cast<uint32_t>(segment.segment_id())), source, target, end);
    result.Update(status);
    if (status.ok()) ++copied;
  }

  if (!target_versions.empty()) {
    // They can be the only good copies, so nothing deletes them.
    common::Logger::Instance().Warn(
        "Node {} has {} segments of shard {} of collection {} that node {} does not have",
        core::ToUInt32(target), target_versions.size(), shard_index, core::ToUInt32(collection_id),
        core::ToUInt32(source));
  }
  if (!result.ok()) return result;
  return copied;
}

absl::Status Coordinator::ReplicateSegmentData(
    core::SegmentId segment_id, core::NodeId source_node, core::NodeId target_node,
    std::optional<std::chrono::system_clock::time_point> end) {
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
  request.set_segment_id(static_cast<uint64_t>(core::ToUInt32(segment_id)));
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
    return absl::InternalError(response.message());
  }

  common::Logger::Instance().Info("Replicated segment {} from node {} to node {}",
                                  core::ToUInt32(segment_id), core::ToUInt32(source_node),
                                  core::ToUInt32(target_node));
  return absl::OkStatus();
}

}  // namespace gvdb::cluster
