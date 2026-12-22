// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <atomic>
#include <functional>
#include <memory>
#include <vector>

#include "absl/functional/function_ref.h"
#include "core/status.h"
#include "core/types.h"
#include "core/vector.h"
#include "storage/segment/segment.h"

namespace gvdb::storage {

// ============================================================================
// ISegmentStore - Abstract interface for segment storage backends
// ============================================================================
// All segment operations go through this interface. Implementations:
//   - SegmentManager: local disk only (existing)
//   - TieredSegmentManager: local disk + S3/MinIO object storage (future)
//
// Thread-safety: Implementations must be thread-safe.
class ISegmentStore {
 public:
  struct SegmentSummary {
    core::SegmentId segment_id{};
    core::CollectionId collection_id{};
    uint32_t shard_index = 0;
    uint64_t vectors = 0;
    // See Segment::GetVersion.
    uint64_t version = 0;
  };

  virtual ~ISegmentStore() = default;

  // Disable copy and move
  ISegmentStore(const ISegmentStore&) = delete;
  ISegmentStore& operator=(const ISegmentStore&) = delete;
  ISegmentStore(ISegmentStore&&) = delete;
  ISegmentStore& operator=(ISegmentStore&&) = delete;

  // ========== Segment Lifecycle ==========

  // Create a new growing segment (auto-assigns segment_id)
  [[nodiscard]] virtual absl::StatusOr<core::SegmentId> CreateSegment(
      core::CollectionId collection_id, core::Dimension dimension, core::MetricType metric) = 0;

  // Create segment with specific ID (for distributed mode - called via RPC)
  [[nodiscard]] virtual absl::Status CreateSegmentWithId(core::SegmentId segment_id,
                                                         core::CollectionId collection_id,
                                                         core::Dimension dimension,
                                                         core::MetricType metric,
                                                         core::IndexType index_type) = 0;

  // Get a segment by ID (returns nullptr if not found). The caller shares the
  // segment with the store, so the segment stays valid when the store drops
  // it in the meantime.
  [[nodiscard]] virtual std::shared_ptr<Segment> GetSegment(core::SegmentId id) = 0;
  [[nodiscard]] virtual std::shared_ptr<const Segment> GetSegment(core::SegmentId id) const = 0;

  // Seal a segment (build index, make immutable)
  [[nodiscard]] virtual absl::Status SealSegment(core::SegmentId id,
                                                 const core::IndexConfig& index_config) = 0;

  // Flush a segment to persistent storage
  [[nodiscard]] virtual absl::Status FlushSegment(core::SegmentId id) = 0;

  // Drop a segment (remove from memory and optionally delete from disk)
  [[nodiscard]] virtual absl::Status DropSegment(core::SegmentId id, bool delete_files = false) = 0;

  // Adds a segment that another store made. AlreadyExists when this store has
  // a segment with its id.
  [[nodiscard]] virtual absl::Status AddReplicatedSegment(std::unique_ptr<Segment> segment) = 0;

  // Installs a copy of a segment from another node, in place of the segment
  // with its id if there is one. A reader that already has the old segment can
  // go on with it. The store calls `check` just before the install, while no
  // one can get a segment from it, and it changes nothing when `check` fails.
  [[nodiscard]] virtual absl::Status ReplaceSegment(std::unique_ptr<Segment> segment,
                                                    absl::FunctionRef<absl::Status()> check) = 0;

  // An id that no segment of this store has, for a segment that
  // AddReplicatedSegment installs next.
  [[nodiscard]] virtual core::SegmentId NewSegmentId() = 0;

  // ========== Data Operations ==========

  // Write vectors to a segment
  [[nodiscard]] virtual absl::Status WriteVectors(core::SegmentId segment_id,
                                                  const std::vector<core::Vector>& vectors,
                                                  const std::vector<core::VectorId>& ids) = 0;

  // Search across all segments in a collection
  [[nodiscard]] virtual absl::StatusOr<core::SearchResult> SearchCollection(
      core::CollectionId collection_id, const core::Vector& query, int k) const = 0;

  // ========== Active Segment Rotation ==========

  // Callback invoked when a segment is rotated out (full).
  // Parameters: (old_segment_id, index_type_to_build)
  using SealCallback = std::function<void(core::SegmentId, core::IndexType)>;

  // Register a callback for segment rotation events. The store owns the
  // callback, so the callback must not own the store: such a cycle keeps the
  // store and its threads alive until the process ends.
  virtual void SetSealCallback(SealCallback callback) = 0;

  // Get a writable GROWING segment for one shard of a collection. The caller
  // writes only vectors of that shard to it, because the cluster copies,
  // moves and deletes the segments of a shard together.
  // If the active segment is full, rotates: creates a new segment,
  // invokes the seal callback for the old one, and returns the new one.
  [[nodiscard]] virtual std::shared_ptr<Segment> GetWritableSegment(
      core::CollectionId collection_id, uint32_t shard_index, size_t required_bytes) = 0;

  // ========== Segments of an import ==========

  // Makes a growing segment for one shard, with the configuration of the
  // collection. The store does not have it yet: the caller fills it and gives
  // it to AddSegments. NotFound when the store has no segment of the
  // collection.
  [[nodiscard]] virtual absl::StatusOr<std::unique_ptr<Segment>> MakeSegment(
      core::CollectionId collection_id, uint32_t shard_index) = 0;

  // Adds segments from MakeSegment, all of them or none. NotFound when the
  // collection is gone. If the list has more than one segment of a shard,
  // only the last one stays writable. The others are full, so the store
  // invokes the seal callback for them.
  [[nodiscard]] virtual absl::Status AddSegments(
      std::vector<std::unique_ptr<Segment>> segments) = 0;

  // Run TTL sweep loop: blocks until shutdown. Sweeps expired vectors from
  // GROWING segments at periodic interval.
  virtual void RunTTLSweepLoop(const std::atomic<bool>& shutdown) = 0;

  // ========== Management ==========

  // Load all segments from persistent storage (startup): the flushed ones, and
  // the growing ones from their logs.
  [[nodiscard]] virtual absl::Status LoadAllSegments() = 0;

  // Get all segment IDs for a collection
  [[nodiscard]] virtual std::vector<core::SegmentId> GetCollectionSegments(
      core::CollectionId collection_id) const = 0;

  // Get the segment IDs of one shard of a collection
  [[nodiscard]] virtual std::vector<core::SegmentId> GetShardSegments(
      core::CollectionId collection_id, uint32_t shard_index) const = 0;

  // Every segment. It does not load a segment that is only in object storage
  // and does not wait for an index build.
  [[nodiscard]] virtual std::vector<SegmentSummary> ListSegments() const = 0;

  // Get segment count
  [[nodiscard]] virtual size_t GetSegmentCount() const = 0;

  // Size cap applied to every segment this store creates. Writers use this
  // to split batches that could never fit a single segment.
  [[nodiscard]] virtual size_t GetMaxSegmentSize() const = 0;

  // Clear all segments
  virtual void Clear() = 0;

 protected:
  ISegmentStore() = default;
};

}  // namespace gvdb::storage
