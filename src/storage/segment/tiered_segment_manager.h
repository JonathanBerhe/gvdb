// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <array>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>

#include "absl/functional/function_ref.h"
#include "common/thread_pool.h"
#include "storage/objstore/object_store.h"
#include "storage/segment/segment_cache.h"
#include "storage/segment/segment_manager.h"
#include "storage/segment/segment_manifest.h"
#include "storage/segment/segment_store.h"

namespace gvdb::storage {

// ============================================================================
// TieredSegmentManager - Local disk + object storage tiered backend
// ============================================================================
// Composes a local SegmentManager with an IObjectStore backend. GROWING
// segments live on local disk. Sealed segments are uploaded to object storage
// asynchronously after local flush. Remote segments are discovered via manifest
// on startup and lazily downloaded on first access.
//
// All ISegmentStore methods are implemented via delegation to the local
// SegmentManager, with S3 upload/download/discovery added on top.
class TieredSegmentManager : public ISegmentStore {
 public:
  TieredSegmentManager(std::unique_ptr<SegmentManager> local,
                       std::unique_ptr<IObjectStore> object_store,
                       std::unique_ptr<SegmentCache> cache, std::string prefix,
                       int upload_threads = 2,
                       // Base delay before the first upload retry. Doubles per attempt up to a
                       // hard cap. Kept configurable so tests can drive retries in milliseconds.
                       std::chrono::milliseconds retry_base_delay = std::chrono::seconds(3),
                       // How long a changed segment waits for more changes before its upload.
                       std::chrono::milliseconds changes_upload_delay = std::chrono::seconds(30));

  ~TieredSegmentManager() override;

  // ── ISegmentStore implementation ──

  [[nodiscard]] absl::StatusOr<core::SegmentId> CreateSegment(core::CollectionId collection_id,
                                                              core::Dimension dimension,
                                                              core::MetricType metric) override;

  [[nodiscard]] absl::Status CreateSegmentWithId(core::SegmentId segment_id,
                                                 core::CollectionId collection_id,
                                                 core::Dimension dimension, core::MetricType metric,
                                                 core::IndexType index_type) override;

  [[nodiscard]] absl::StatusOr<std::shared_ptr<Segment>> GetSegment(core::SegmentId id) override;

  [[nodiscard]] absl::Status SealSegment(core::SegmentId id,
                                         const core::IndexConfig& index_config) override;

  [[nodiscard]] absl::Status FlushSegment(core::SegmentId id) override;

  [[nodiscard]] absl::Status DropSegment(core::SegmentId id, bool delete_files = false) override;

  [[nodiscard]] absl::Status AddReplicatedSegment(std::unique_ptr<Segment> segment) override;

  [[nodiscard]] absl::Status ReplaceSegment(std::unique_ptr<Segment> segment,
                                            absl::FunctionRef<absl::Status()> check) override;

  [[nodiscard]] absl::Status WriteVectors(core::SegmentId segment_id,
                                          const std::vector<core::Vector>& vectors,
                                          const std::vector<core::VectorId>& ids) override;

  [[nodiscard]] absl::Status ChangeSegment(
      core::SegmentId id, absl::FunctionRef<absl::Status(Segment&)> change) override;

  void SetSealCallback(SealCallback callback) override;

  [[nodiscard]] std::shared_ptr<Segment> GetWritableSegment(core::CollectionId collection_id,
                                                            uint32_t shard_index,
                                                            size_t required_bytes) override;

  [[nodiscard]] absl::StatusOr<std::unique_ptr<Segment>> MakeSegment(
      core::CollectionId collection_id, uint32_t shard_index) override;

  [[nodiscard]] absl::Status AddSegments(std::vector<std::unique_ptr<Segment>> segments) override;

  [[nodiscard]] std::vector<core::SegmentId> SegmentsToRebuild() const override;

  [[nodiscard]] absl::Status RebuildSegment(core::SegmentId id) override;

  void RunTTLSweepLoop(const std::atomic<bool>& shutdown) override;

  [[nodiscard]] absl::Status LoadAllSegments() override;

  [[nodiscard]] std::vector<core::SegmentId> GetCollectionSegments(
      core::CollectionId collection_id) const override;

  [[nodiscard]] std::vector<core::SegmentId> GetShardSegments(core::CollectionId collection_id,
                                                              uint32_t shard_index) const override;

  [[nodiscard]] std::vector<SegmentSummary> ListSegments() const override;

  [[nodiscard]] size_t GetSegmentCount() const override;

  [[nodiscard]] size_t GetMaxSegmentSize() const override { return local_->GetMaxSegmentSize(); }

  void Clear() override;

  // ── S3-specific accessors (for testing / diagnostics) ──

  // Segment IDs whose S3 upload failed (for monitoring / retry)
  [[nodiscard]] std::vector<core::SegmentId> GetFailedUploads() const;

 private:
  // Files produced by Segment::Flush(), used for object store upload,
  // download and delete.
  static constexpr std::string_view kIndexFile = "index.faiss";
  static constexpr std::string_view kChangesFile = "changes.log";
  static constexpr std::array<std::string_view, 4> kSegmentFiles = {"metadata.txt", "vectors.bin",
                                                                    kIndexFile, kChangesFile};

  std::unique_ptr<SegmentManager> local_;
  std::unique_ptr<IObjectStore> object_store_;
  std::unique_ptr<SegmentCache> cache_;
  std::string prefix_;

  // Async upload pool
  std::unique_ptr<common::ThreadPool> upload_pool_;

  // An upload that failed and waits for its retry, or the upload of a changed
  // segment, which waits for more changes. The retry thread starts it.
  struct WaitingUpload {
    uint32_t attempts = 0;  // consecutive failed attempts so far
    std::chrono::steady_clock::time_point start;
  };

  // Track in-flight and waiting uploads. uploading_ and waiting_uploads_ are
  // mutually exclusive. A thread that holds upload_mutex_ can take
  // remote_mutex_, and not the other way round.
  mutable std::mutex upload_mutex_;
  std::unordered_set<uint64_t> uploading_;
  std::unordered_map<uint64_t, WaitingUpload> waiting_uploads_;
  // Segments that a drop or a new copy removes from the object store. No
  // upload starts for them, a running upload stops between two files, and
  // StopUploads waits on upload_done_cv_ until their upload ends, because an
  // upload records its segment as remote at its end.
  std::unordered_set<uint64_t> dropping_;
  std::condition_variable upload_done_cv_;

  // Background start of waiting uploads. The thread sleeps on retry_cv_ until
  // it is time for one of them (or a new one waits) and shuts down cleanly when
  // retry_stop_ is set in the destructor.
  std::chrono::milliseconds retry_base_delay_;
  std::chrono::milliseconds changes_upload_delay_;
  std::condition_variable retry_cv_;
  bool retry_stop_ = false;  // guarded by upload_mutex_
  std::thread retry_thread_;

  // The segments in object storage. A segment can be local too.
  struct RemoteSegmentInfo {
    core::CollectionId collection_id;
    uint32_t shard_index;
    core::Dimension dimension;
    core::MetricType metric;
    core::IndexType index_type;
    uint64_t vector_count;
    uint64_t version;
    uint64_t first_version;
    uint64_t base_version;
    uint64_t size_bytes;
    // The local segment has later changes, so it must not leave this node.
    bool changed;
  };
  mutable std::shared_mutex remote_mutex_;
  std::unordered_map<uint64_t, RemoteSegmentInfo> remote_segments_;
  [[nodiscard]] bool IsRemote(core::SegmentId id) const;
  // True when the object store has the segment with all of its changes.
  [[nodiscard]] bool IsUploaded(core::SegmentId id) const;

  // A load, a drop and a new copy of a segment all change its folder, so each
  // of them holds the mutex of the segment. Two segments can share a mutex: do
  // not lock a second one.
  std::array<std::mutex, 16> folder_mutexes_;
  std::mutex& FolderMutex(core::SegmentId id) {
    return folder_mutexes_[core::ToUInt64(id) % folder_mutexes_.size()];
  }

  // Stops the uploads of a segment and waits until a running one ends. True
  // when an upload ran or waited for its retry. Then AllowUploads ends it.
  bool StopUploads(core::SegmentId id);
  void AllowUploads(core::SegmentId id);

  // Deletes a segment from the object store, the manifest and the cache. A
  // stopped upload can leave files of a segment that is not in the manifest.
  // `collection_id` names them, when the caller knows it. True when the
  // manifest had the segment.
  bool DeleteRemoteCopy(core::SegmentId id, std::optional<core::CollectionId> collection_id);

  // `ids` and the segments that `matches` accepts and that are only in object
  // storage.
  [[nodiscard]] std::vector<core::SegmentId> WithRemoteSegments(
      std::vector<core::SegmentId> ids,
      absl::FunctionRef<bool(const RemoteSegmentInfo&)> matches) const;

  // The manifest in the object store lists the uploaded segments. Only this
  // store writes it, so the copy here is current once it is loaded.
  mutable std::mutex manifest_mutex_;
  std::string manifest_json_;
  bool manifest_loaded_ = false;

  // ── Internal methods ──

  // Upload a flushed segment's files to object storage
  absl::Status UploadSegmentToS3(core::SegmentId id);
  // For an object that need not be there.
  absl::Status DeleteObjectIfExists(const std::string& key);

  // Run one upload attempt on the pool and update in-flight/failed tracking.
  // prior_failures is the number of times this segment's upload has already
  // failed (0 for the first attempt from FlushSegment).
  void RunUpload(core::SegmentId id, uint32_t prior_failures);

  // Background loop that re-enqueues failed uploads once their backoff elapses.
  void RetryLoop();

  // Uploads the changes or the new base of an uploaded segment later. It waits,
  // because more changes can follow. ScheduleChangesUploadLocked needs
  // upload_mutex_.
  void UploadChanges(const Segment& segment);
  void ScheduleChangesUploadLocked(core::SegmentId id);

  // Backoff before the next attempt given the number of failures so far.
  [[nodiscard]] std::chrono::steady_clock::duration BackoffDelay(uint32_t attempts) const;

  // Re-enqueue uploads for segments that are FLUSHED locally but absent from
  // the remote manifest (their original upload never reached the cold tier).
  void RedriveUnuploadedSegments();

  // Publish the current pending-failed-upload count to the metrics registry.
  // Caller must hold upload_mutex_.
  void UpdateFailedUploadsMetricLocked() const;

  // True while DropSegment drops the segment with this key.
  [[nodiscard]] bool IsDropping(uint64_t seg_key) const;

  // Downloads the files of a segment and loads it into the local store. The
  // caller holds the folder mutex of the segment.
  absl::StatusOr<std::shared_ptr<Segment>> LoadRemoteSegment(core::SegmentId id,
                                                             core::CollectionId collection_id);

  // Adds a loaded segment to the cache, and drops the local copies of the
  // segments that it has no room for. The caller holds no folder mutex.
  void AddToCache(core::SegmentId id, size_t size_bytes);

  // Reads the manifest and tracks its segments as remote, also those that are
  // on local disk. Does nothing after the first success. LoadManifestLocked
  // needs manifest_mutex_ and takes remote_mutex_.
  absl::Status LoadManifest();
  absl::Status LoadManifestLocked();

  // Update manifest in object storage after upload/delete
  absl::Status UpdateManifest(const ManifestEntry& entry, bool remove = false);

  [[nodiscard]] std::string ManifestKey() const;

  // Loads one segment of the collection when no segment of it is local. The
  // local store takes the configuration of a new segment from another one.
  absl::Status EnsureCollectionIsLocal(core::CollectionId collection_id);

  // Build S3 key for a segment file
  [[nodiscard]] std::string MakeS3Key(uint32_t collection_id, uint64_t segment_id,
                                      std::string_view filename) const;
};

}  // namespace gvdb::storage
