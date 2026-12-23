// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <memory>
#include <mutex>

#include "core/status.h"
#include "core/types.h"
#include "storage/segment/segment_store.h"

namespace gvdb::storage {

// Seals the full segments of a store, builds their indexes and flushes them,
// one after another in the thread that calls `Run`. A write that fills a
// segment does not wait for the build. Until the build, the segment stays
// GROWING: searches scan its vectors, and its log keeps them on the disk.
class IndexBuilder {
 public:
  // The store then schedules each segment that becomes full. The builder also
  // schedules the full segments that the store has already, because the
  // process can stop before their builds. The store does not keep the builder
  // alive.
  [[nodiscard]] static std::shared_ptr<IndexBuilder> Create(std::shared_ptr<ISegmentStore> store);

  // Does nothing for a segment that already waits for its build.
  void Schedule(core::SegmentId segment_id, core::IndexType index_type);

  // The number of segments that wait for their build, with the one that the
  // builder builds now.
  [[nodiscard]] size_t PendingCount() const;

  // Builds the next scheduled segment. False when there is none. Only one
  // thread can call this function or `Run`.
  bool BuildNext();

  // Builds the scheduled segments until `stop` is true. It ends after the
  // build that runs. The next `Create` schedules the other ones again.
  void Run(const std::atomic<bool>& stop);

  // Seals and flushes a growing segment in the calling thread.
  [[nodiscard]] absl::Status Build(core::SegmentId segment_id, core::IndexType index_type);

 private:
  struct Task {
    core::SegmentId segment_id;
    core::IndexType index_type;
  };

  explicit IndexBuilder(std::shared_ptr<ISegmentStore> store);

  void ScheduleFullSegments();

  std::shared_ptr<ISegmentStore> store_;

  mutable std::mutex mutex_;
  std::condition_variable scheduled_;
  // The segment that the builder builds now stays at the front.
  std::deque<Task> tasks_;
};

}  // namespace gvdb::storage
