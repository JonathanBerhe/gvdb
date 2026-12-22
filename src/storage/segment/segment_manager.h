// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "core/interfaces.h"
#include "core/status.h"
#include "core/types.h"
#include "core/vector.h"
#include "storage/segment/segment.h"
#include "storage/segment/segment_store.h"

namespace gvdb::storage {

// ============================================================================
// SegmentManager - Manages lifecycle of multiple segments
// ============================================================================
// Coordinates segment creation, sealing, flushing, and garbage collection
// Thread-safety: All operations are thread-safe using shared_mutex
class SegmentManager : public ISegmentStore {
 public:
  // What a restart does to the growing segments.
  enum class GrowingSegments {
    // Each growing segment has a log on disk, and LoadAllSegments makes the
    // segment again from it.
    kKeep,
    // They are in memory only. For a store of copies, which gets them again
    // from another node.
    kForget,
  };

  // The longest time between a change of a growing segment and its sync to
  // the disk. A power loss can lose the changes of this time. The end of the
  // process loses nothing.
  static constexpr std::chrono::seconds kLogSyncInterval{1};

  // Constructor
  explicit SegmentManager(std::string base_path, core::IIndexFactory* index_factory,
                          size_t max_segment_size = Segment::kMaxSegmentSize,
                          GrowingSegments growing = GrowingSegments::kKeep);

  // Disable copy and move (contains mutex and unique_ptr)
  SegmentManager(const SegmentManager&) = delete;
  SegmentManager& operator=(const SegmentManager&) = delete;
  SegmentManager(SegmentManager&&) = delete;
  SegmentManager& operator=(SegmentManager&&) = delete;

  ~SegmentManager() override;

  // ========== Segment Lifecycle ==========

  [[nodiscard]] absl::StatusOr<core::SegmentId> CreateSegment(core::CollectionId collection_id,
                                                              core::Dimension dimension,
                                                              core::MetricType metric) override;

  [[nodiscard]] absl::Status CreateSegmentWithId(core::SegmentId segment_id,
                                                 core::CollectionId collection_id,
                                                 core::Dimension dimension, core::MetricType metric,
                                                 core::IndexType index_type) override;

  [[nodiscard]] std::shared_ptr<Segment> GetSegment(core::SegmentId id) override;
  [[nodiscard]] std::shared_ptr<const Segment> GetSegment(core::SegmentId id) const override;

  [[nodiscard]] absl::Status SealSegment(core::SegmentId id,
                                         const core::IndexConfig& index_config) override;

  [[nodiscard]] absl::Status FlushSegment(core::SegmentId id) override;

  [[nodiscard]] absl::Status DropSegment(core::SegmentId id, bool delete_files = false) override;

  [[nodiscard]] absl::Status LoadSegment(core::SegmentId id);

  [[nodiscard]] absl::Status AddReplicatedSegment(std::unique_ptr<Segment> segment) override;

  [[nodiscard]] absl::Status ReplaceSegment(std::unique_ptr<Segment> segment,
                                            absl::FunctionRef<absl::Status()> check) override;

  [[nodiscard]] core::SegmentId NewSegmentId() override;

  // ========== Data Operations ==========

  [[nodiscard]] absl::Status WriteVectors(core::SegmentId segment_id,
                                          const std::vector<core::Vector>& vectors,
                                          const std::vector<core::VectorId>& ids) override;

  [[nodiscard]] absl::StatusOr<core::SearchResult> SearchCollection(
      core::CollectionId collection_id, const core::Vector& query, int k) const override;

  // ========== Active Segment Rotation ==========

  void SetSealCallback(SealCallback callback) override;

  [[nodiscard]] std::shared_ptr<Segment> GetWritableSegment(core::CollectionId collection_id,
                                                            uint32_t shard_index,
                                                            size_t required_bytes) override;

  [[nodiscard]] absl::StatusOr<std::unique_ptr<Segment>> MakeSegment(
      core::CollectionId collection_id, uint32_t shard_index) override;

  [[nodiscard]] absl::Status AddSegments(std::vector<std::unique_ptr<Segment>> segments) override;

  [[nodiscard]] std::vector<core::SegmentId> GetAllSegmentIds() const;

  // Never gives `id` to a new segment. A store with a second tier calls this
  // for the segments that exist only there.
  void ReserveSegmentId(core::SegmentId id);

  void RunTTLSweepLoop(const std::atomic<bool>& shutdown) override;

  // ========== Management ==========

  [[nodiscard]] absl::Status LoadAllSegments() override;

  [[nodiscard]] std::vector<core::SegmentId> GetCollectionSegments(
      core::CollectionId collection_id) const override;

  [[nodiscard]] std::vector<core::SegmentId> GetShardSegments(core::CollectionId collection_id,
                                                              uint32_t shard_index) const override;

  [[nodiscard]] std::vector<SegmentSummary> ListSegments() const override;

  [[nodiscard]] size_t GetSegmentCount() const override;

  [[nodiscard]] size_t GetMaxSegmentSize() const override { return max_segment_size_; }

  void Clear() override;

  // Get the base path for segment storage on local disk
  [[nodiscard]] const std::string& GetBasePath() const { return base_path_; }

 private:
  // Gives `segment` the index that Segment::Flush saved on local disk. Does
  // nothing when there is no file, or when the file cannot be read or does
  // not fit the vectors of the segment. Then RebuildIndexIfMissing builds it.
  void LoadSavedIndex(Segment& segment);

  // Rebuild the in-memory index of a sealed/flushed segment that carries
  // vectors but no live index (a disk load without a usable index file and
  // restore/replication imports). Failures are logged, not fatal: the segment
  // stays visible, just not index-searchable.
  void RebuildIndexIfMissing(Segment* segment);

  // Gives a growing segment its log, before the segment takes its first
  // change in this store. Does nothing for a segment in another state, or
  // when the store forgets growing segments.
  //
  // WriteLog writes the log under a temporary name, and ActivateLog gives it
  // the name that a load reads. Between the two, the log of an older segment
  // with the same id is still there. StartLog does both.
  [[nodiscard]] absl::Status StartLog(Segment& segment);
  [[nodiscard]] absl::Status WriteLog(Segment& segment);
  [[nodiscard]] absl::Status ActivateLog(Segment& segment);

  // Deletes the log of a segment that did not get into the store.
  void DiscardLog(Segment& segment);

  // Puts the changes of all growing segments on the disk.
  void SyncLogs();
  void RunLogSyncLoop();

  // Storage path
  std::string base_path_;

  // Index factory for creating indexes when sealing
  core::IIndexFactory* index_factory_;

  // Segment storage (keyed by SegmentId)
  std::unordered_map<core::SegmentId, std::shared_ptr<Segment>> segments_;

  // Collection to segments mapping (for efficient collection queries)
  std::unordered_map<core::CollectionId, std::vector<core::SegmentId>> collection_segments_;

  // Thread safety
  mutable std::shared_mutex mutex_;
  // One segment is installed at a time, because two copies of a segment write
  // the same temporary log. Taken before mutex_.
  std::mutex install_mutex_;

  // The id of the next segment that this store makes itself.
  uint32_t next_segment_id_;

  // Maximum segment size (passed to new segments)
  size_t max_segment_size_;

  // Seal callback (invoked on rotation)
  SealCallback seal_callback_;

  // The thread that calls SyncLogs. It runs only when the store keeps logs.
  GrowingSegments growing_;
  std::mutex log_sync_mutex_;
  std::condition_variable log_sync_wakeup_;
  bool stop_log_sync_ = false;
  std::thread log_sync_thread_;

  // Helper methods
  // Both need the exclusive lock.
  [[nodiscard]] core::SegmentId AllocateSegmentId();
  void ReserveSegmentIdLocked(core::SegmentId id);
  [[nodiscard]] std::string GetSegmentPath(core::SegmentId id) const;

  // A new segment with the configuration of the collection, or null when the
  // collection has no segment. Needs the exclusive lock.
  [[nodiscard]] std::unique_ptr<Segment> MakeSegmentLocked(core::CollectionId collection_id,
                                                           uint32_t shard_index);

  // The segments of one shard, oldest first. Needs the lock.
  [[nodiscard]] std::vector<core::SegmentId> ShardSegmentsLocked(core::CollectionId collection_id,
                                                                 uint32_t shard_index) const;
};

}  // namespace gvdb::storage
