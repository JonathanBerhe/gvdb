// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "storage/segment/index_builder.h"

#include <algorithm>
#include <map>
#include <utility>

#include "absl/strings/str_cat.h"
#include "common/logger.h"
#include "common/metrics.h"
#include "common/stop_wait.h"
#include "core/config.h"

namespace gvdb::storage {

IndexBuilder::IndexBuilder(std::shared_ptr<ISegmentStore> store) : store_(std::move(store)) {}

std::shared_ptr<IndexBuilder> IndexBuilder::Create(std::shared_ptr<ISegmentStore> store) {
  auto& segments = *store;
  const std::shared_ptr<IndexBuilder> builder(new IndexBuilder(std::move(store)));
  segments.SetSealCallback(
      [weak = std::weak_ptr(builder)](core::SegmentId segment_id, core::IndexType index_type) {
        if (const auto locked = weak.lock()) locked->Schedule(segment_id, index_type);
      });
  builder->ScheduleFullSegments();
  {
    // The metric is there from the start, also when no segment waits.
    const std::scoped_lock lock(builder->mutex_);
    builder->ExportPendingCountLocked();
  }
  return builder;
}

void IndexBuilder::ScheduleFullSegments() {
  // A shard needs one growing segment for its writes. It gets a second one
  // only when the first one is full, so the one with the most room stays.
  std::map<std::pair<core::CollectionId, uint32_t>, ISegmentStore::SegmentSummary> writable;
  for (const auto& segment : store_->ListSegments()) {
    if (!segment.growing) continue;
    const auto [entry, first] =
        writable.try_emplace({segment.collection_id, segment.shard_index}, segment);
    if (first) continue;
    auto full = segment;
    if (full.vectors < entry->second.vectors) std::swap(full, entry->second);
    if (full.vectors == 0) continue;
    const auto found = store_->GetSegment(full.segment_id);
    if (found.ok()) Schedule(full.segment_id, (*found)->GetIndexType());
  }
}

void IndexBuilder::Schedule(core::SegmentId segment_id, core::IndexType index_type) {
  const auto found = store_->GetSegment(segment_id);
  if (!found.ok()) return;
  const auto collection_id = (*found)->GetCollectionId();
  size_t waiting = 0;
  {
    const std::scoped_lock lock(mutex_);
    // The store names a full segment again at each rotation of its shard
    // until the build starts.
    if (std::ranges::contains(tasks_, segment_id, &Task::segment_id)) return;
    tasks_.push_back({.segment_id = segment_id,
                      .index_type = index_type,
                      .collection_id = collection_id,
                      .bytes = (*found)->GetMemoryUsage()});
    ExportPendingCountLocked();
    waiting = WaitingSegmentsLocked(collection_id);
  }
  scheduled_.notify_one();
  common::Logger::Instance().Info("Segment {} is full and waits for its index",
                                  core::ToUInt64(segment_id));
  if (waiting == kSlowWritesFrom) {
    common::Logger::Instance().Warn(
        "{} segments of collection {} wait for their index. New vectors for this collection now "
        "wait for the index builds",
        waiting, core::ToUInt32(collection_id));
  }
}

size_t IndexBuilder::WaitingSegmentsLocked(core::CollectionId collection_id) const {
  return static_cast<size_t>(std::ranges::count(tasks_, collection_id, &Task::collection_id));
}

void IndexBuilder::ExportPendingCountLocked() const {
  common::MetricsRegistry::Instance().SetPendingIndexBuilds(tasks_.size());
}

void IndexBuilder::PaceWrite(core::CollectionId collection_id, size_t bytes) {
  std::unique_lock lock(mutex_);
  const auto may_write = [&] {
    return stopped_ || WaitingSegmentsLocked(collection_id) < kSlowWritesFrom;
  };
  if (may_write()) return;
  const auto now = WritePace::Clock::now();
  progress_.wait_until(lock, now + pace_.TakeTurn(bytes, now), may_write);
}

size_t IndexBuilder::PendingCount() const {
  const std::scoped_lock lock(mutex_);
  return tasks_.size();
}

absl::Status IndexBuilder::Build(core::SegmentId segment_id, core::IndexType index_type) {
  ASSIGN_OR_RETURN(const auto segment, store_->GetSegment(segment_id));

  if (segment->GetState() != core::SegmentState::GROWING) {
    return absl::FailedPreconditionError(absl::StrCat(
        "Segment ", core::ToUInt64(segment_id),
        " is not in GROWING state (current: ", std::to_underlying(segment->GetState()), ")"));
  }
  if (segment->GetVectorCount() == 0) {
    return absl::FailedPreconditionError(
        absl::StrCat("Segment ", core::ToUInt64(segment_id), " is empty"));
  }

  // Resolve AUTO to a concrete index type and its parameters.
  const auto config = core::ResolveAutoIndexConfig(index_type, segment->GetVectorCount(),
                                                   segment->GetDimension(), segment->GetMetric());
  common::Logger::Instance().Info("Building {} index for segment {} ({} vectors, dim={})",
                                  std::to_underlying(config.index_type), core::ToUInt64(segment_id),
                                  segment->GetVectorCount(), segment->GetDimension());
  RETURN_IF_ERROR(store_->SealSegment(segment_id, config));

  // The plain manager writes the segment to the local disk. The tiered manager
  // also schedules the upload to the object store. The segment has its index
  // and answers searches, so a failed flush does not fail the build.
  if (auto flushed = store_->FlushSegment(segment_id); !flushed.ok()) {
    common::Logger::Instance().Error("Failed to flush segment {} after seal: {}",
                                     core::ToUInt64(segment_id), flushed.message());
  }

  common::Logger::Instance().Info("Index built for segment {} (type={}, vectors={})",
                                  core::ToUInt64(segment_id), std::to_underlying(config.index_type),
                                  segment->GetVectorCount());
  return absl::OkStatus();
}

bool IndexBuilder::BuildNext() {
  Task task;
  {
    const std::scoped_lock lock(mutex_);
    if (tasks_.empty()) return false;
    task = tasks_.front();
    pace_.BuildStarts(task.bytes, WritePace::Clock::now());
  }
  const auto status = Build(task.segment_id, task.index_type);
  if (absl::IsNotFound(status) || absl::IsFailedPrecondition(status)) {
    // In the meantime, a client dropped the collection or deleted the vectors.
    common::Logger::Instance().Info("Segment {} needs no index now: {}",
                                    core::ToUInt64(task.segment_id), status.message());
  } else if (!status.ok()) {
    common::Logger::Instance().Error("Failed to build the index of segment {}: {}",
                                     core::ToUInt64(task.segment_id), status.message());
  }
  {
    const std::scoped_lock lock(mutex_);
    pace_.BuildEnds(status.ok(), WritePace::Clock::now());
    tasks_.pop_front();
    ExportPendingCountLocked();
  }
  progress_.notify_all();
  return true;
}

bool IndexBuilder::RebuildSegments(const std::atomic<bool>& stop) {
  bool succeeded = true;
  for (const auto id : store_->SegmentsToRebuild()) {
    if (stop.load() || PendingCount() > 0) break;
    const auto status = store_->RebuildSegment(id);
    if (status.ok()) continue;
    if (absl::IsNotFound(status) || absl::IsAborted(status) || absl::IsUnavailable(status) ||
        absl::IsFailedPrecondition(status)) {
      common::Logger::Instance().Info("Segment {} is not rebuilt now: {}", core::ToUInt64(id),
                                      status.message());
      continue;
    }
    common::Logger::Instance().Error("Failed to rebuild segment {}: {}", core::ToUInt64(id),
                                     status.message());
    succeeded = false;
  }
  return succeeded;
}

void IndexBuilder::Run(const std::atomic<bool>& stop, std::chrono::milliseconds rebuild_interval) {
  using Clock = std::chrono::steady_clock;
  auto next_rebuild = Clock::now() + rebuild_interval;
  while (!stop.load()) {
    if (BuildNext()) continue;
    if (Clock::now() >= next_rebuild) {
      const bool succeeded = RebuildSegments(stop);
      next_rebuild = Clock::now() + rebuild_interval * (succeeded ? 1 : kRebuildRetryIntervals);
      continue;
    }
    std::unique_lock lock(mutex_);
    // A new task wakes the loop at once. The stop flag has no notification
    // (common/stop_wait.h), so the wait ends after kStopCheckInterval at most.
    scheduled_.wait_for(lock, common::kStopCheckInterval,
                        [&] { return stop.load() || !tasks_.empty(); });
  }
  {
    const std::scoped_lock lock(mutex_);
    stopped_ = true;
  }
  progress_.notify_all();
}

}  // namespace gvdb::storage
