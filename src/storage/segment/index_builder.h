// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <memory>
#include <mutex>

#include "core/status.h"
#include "core/types.h"
#include "storage/segment/segment_store.h"
#include "storage/segment/write_pace.h"

namespace gvdb::storage {

// Seals the full segments of a store, builds their indexes and flushes them,
// one after another in the thread that calls `Run`. A write that fills a
// segment does not wait for the build. Until the build, the segment stays
// GROWING: searches scan its vectors, and its log keeps them on the disk. When
// no segment waits, it rebuilds the segments that have many old vectors.
class IndexBuilder {
 public:
  // From this number of waiting segments in a collection, its writes slow down.
  static constexpr size_t kSlowWritesFrom = 4;

  // After a rebuild that failed, the next look for segments to rebuild comes
  // after this many intervals, because each try builds an index.
  static constexpr int kRebuildRetryIntervals = 20;

  // The store then schedules each segment that becomes full. The builder also
  // schedules the full segments that the store has already, because the
  // process can stop before their builds. The store does not keep the builder
  // alive.
  [[nodiscard]] static std::shared_ptr<IndexBuilder> Create(std::shared_ptr<ISegmentStore> store);

  // Does nothing for a segment that already waits for its build, or that is
  // gone.
  void Schedule(core::SegmentId segment_id, core::IndexType index_type);

  // The number of segments that wait for their build, with the one that the
  // builder builds now.
  [[nodiscard]] size_t PendingCount() const;

  // A write of new vectors calls this before it starts. When many segments of
  // the collection wait for their index, the function waits too, so that all
  // writes together are as fast as the builds. Without this, a client that
  // writes faster makes each search of the collection slower and slower. The
  // wait ends after WritePace::kLongestWait, or when enough builds end.
  void PaceWrite(core::CollectionId collection_id, size_t bytes);

  // Builds the next scheduled segment. False when there is none. Only one
  // thread can call this function, `RebuildSegments` or `Run`.
  bool BuildNext();

  // Rebuilds the segments with many old vectors (Segment::NeedsRebuild), until
  // a full segment waits for its index or `stop` is true. False when a rebuild
  // failed.
  bool RebuildSegments(const std::atomic<bool>& stop);

  // Builds the scheduled segments until `stop` is true. When there is none, it
  // calls `RebuildSegments` once per `rebuild_interval`. It ends after the build
  // that runs. The next `Create` schedules the other ones again.
  void Run(const std::atomic<bool>& stop,
           std::chrono::milliseconds rebuild_interval = std::chrono::seconds(30));

  // Seals and flushes a growing segment in the calling thread.
  [[nodiscard]] absl::Status Build(core::SegmentId segment_id, core::IndexType index_type);

 private:
  struct Task {
    core::SegmentId segment_id;
    core::IndexType index_type;
    core::CollectionId collection_id;
    size_t bytes;
  };

  explicit IndexBuilder(std::shared_ptr<ISegmentStore> store);

  void ScheduleFullSegments();

  // The caller of these functions holds the mutex.
  [[nodiscard]] size_t WaitingSegmentsLocked(core::CollectionId collection_id) const;
  void ExportPendingCountLocked() const;

  std::shared_ptr<ISegmentStore> store_;

  mutable std::mutex mutex_;
  std::condition_variable scheduled_;
  // The segment that the builder builds now stays at the front.
  std::deque<Task> tasks_;

  // The end of a build, or of `Run`.
  std::condition_variable progress_;
  WritePace pace_;
  // `Run` ended, so nothing builds the segments that wait.
  bool stopped_ = false;
};

}  // namespace gvdb::storage
