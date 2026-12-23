// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <atomic>
#include <chrono>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/thread_pool.h"
#include "core/status.h"
#include "core/types.h"
#include "storage/backup/backup_manifest.h"
#include "storage/backup/backup_target.h"
#include "storage/backup/segment_export.h"
#include "storage/backup/shard_write_gate.h"
#include "storage/objstore/object_store.h"
#include "storage/segment/segment_store.h"

namespace gvdb::storage {

// Progress of one backup job. The atomics have the same shape as the
// RestoreJob and BulkImporter jobs.
struct BackupJob {
  std::string id;
  std::string collection_name;
  uint32_t collection_id = 0;
  BackupTarget target;
  std::atomic<BackupState> state{BackupState::PENDING};
  std::atomic<uint32_t> shards_total{0};
  std::atomic<uint32_t> shards_completed{0};
  std::atomic<uint64_t> bytes_uploaded{0};
  std::atomic<bool> cancelled{false};
  std::chrono::steady_clock::time_point start_time;

  // The worker thread writes the error and the manifest URI while GetStatus
  // reads them, so both go through these functions and their mutex.
  void SetError(const std::string& msg) {
    std::scoped_lock lk(text_mutex_);
    error_message_ = msg;
  }
  std::string GetError() const {
    std::scoped_lock lk(text_mutex_);
    return error_message_;
  }
  // Set when the backup completes.
  void SetManifestUri(const std::string& uri) {
    std::scoped_lock lk(text_mutex_);
    manifest_uri_ = uri;
  }
  std::string GetManifestUri() const {
    std::scoped_lock lk(text_mutex_);
    return manifest_uri_;
  }

 private:
  mutable std::mutex text_mutex_;
  std::string error_message_;
  std::string manifest_uri_;
};

struct BackupJobStatus {
  std::string backup_id;
  // The collection that the backup copies. The status and cancel RPCs check
  // the permission of the caller on it.
  std::string collection_name;
  BackupState state = BackupState::PENDING;
  uint32_t shards_total = 0;
  uint32_t shards_completed = 0;
  uint64_t bytes_uploaded = 0;
  std::string error_message;
  float elapsed_seconds = 0.0f;
  std::string manifest_uri;
};

// ============================================================================
// BackupManagerOptions
// ============================================================================
//
// One BackupManager (and one RestoreManager) runs per server. It
// is configured at startup; per-request behavior is parameterized by the
// BackupTarget on each call.
//
// `default_object_store` is the IObjectStore the server uses for S3
// targets. The pointer is owned by the caller (typically the same
// object the segment manager uses) and must outlive the manager. May
// be nullptr: then requests with S3BackupTarget are rejected.
//
// `local_root_allowlist` gates LocalBackupTarget requests: a request
// whose path does not lie under this root is rejected. Empty disables
// local targets entirely.
//
// `flushed_segments_root` points at the directory where the segment
// manager flushes sealed segments, that is the value such that flushed
// segment N lives under <flushed_segments_root>/segment_N/.
//
// `tmp_dir` holds the snapshots of the running backups. It belongs to the
// manager, which deletes the content of the folder when it starts.
//
// `running_write_limit` is how long a backup waits for the running writes to
// a shard. New writes to the shard wait in the meantime.
struct BackupManagerOptions {
  IObjectStore* default_object_store = nullptr;
  std::string s3_bucket;  // server's configured bucket (for validation)
  std::string local_root_allowlist;
  std::string flushed_segments_root;
  std::string tmp_dir;
  std::chrono::milliseconds running_write_limit{20'000};
  int max_concurrent_jobs = 2;
  std::string gvdb_version;
  uint32_t node_id = 0;
};

// Per-shard backup results.
struct ShardBackupSegmentResult {
  uint64_t segment_id = 0;
  bool is_growing = false;
  uint64_t vector_count = 0;
  uint64_t size_bytes = 0;
  std::vector<std::string> object_keys;
};

struct ShardBackupResult {
  std::vector<ShardBackupSegmentResult> segments;
  std::string shard_manifest_key;
  uint64_t bytes_uploaded = 0;
};

// ============================================================================
// BackupManager
// ============================================================================
//
// Runs backups into one IObjectStore target. StartBackupLocal backs up
// the local segment store of a single node. StartBackupDistributed runs
// one executor call per shard: the coordinator passes a call to the
// BackupShard RPC, and each data node runs RunShardBackup.
class BackupManager {
 public:
  explicit BackupManager(BackupManagerOptions opts);
  ~BackupManager() = default;

  BackupManager(const BackupManager&) = delete;
  BackupManager& operator=(const BackupManager&) = delete;

  // Schedule a backup of every shard of a collection from the segment store
  // of this process. Returns the assigned backup_id immediately; caller polls
  // GetStatus.
  // `requested_backup_id` lets the caller supply an idempotency key; if
  // a job for the same id already exists in PENDING/RUNNING/COMPLETED
  // state, the existing id is returned.
  [[nodiscard]] absl::StatusOr<std::string> StartBackupLocal(
      const std::string& collection_name, core::CollectionId collection_id,
      core::Dimension dimension, core::MetricType metric, core::IndexType index_type,
      uint32_t num_shards, const BackupTarget& target,
      const std::shared_ptr<ISegmentStore>& segment_store,
      const std::string& requested_backup_id = "");

  // Per-shard executor used by the multi-shard orchestration path. The
  // caller (Coordinator) supplies a callable that runs the equivalent
  // of RunShardBackup on a remote data-node (via the BackupShard RPC)
  // and returns the per-shard result. The manager handles job tracking,
  // sequencing across shards, top-manifest write, and cleanup-on-failure.
  using ShardBackupExecutor = std::function<absl::StatusOr<ShardBackupResult>(
      const std::string& backup_id, core::ShardId shard_id, uint64_t primary_term,
      const BackupTarget& target)>;

  // Schedule a distributed (multi-shard) backup asynchronously. Each
  // shard's primary is called via `executor` in sequence; on failure
  // the partial backup is cleaned up under the target prefix. The
  // top-level manifest is written ONLY after every shard succeeds,
  // so a restore that cannot find it treats the backup as nonexistent.
  [[nodiscard]] absl::StatusOr<std::string> StartBackupDistributed(
      const std::string& collection_name, core::CollectionId collection_id,
      core::Dimension dimension, core::MetricType metric, core::IndexType index_type,
      uint32_t replication_factor, const std::vector<core::ShardId>& shard_ids,
      const std::vector<uint64_t>& primary_terms,  // parallel to shard_ids
      const BackupTarget& target, const ShardBackupExecutor& executor,
      const std::string& requested_backup_id = "");

  [[nodiscard]] absl::StatusOr<BackupJobStatus> GetStatus(const std::string& backup_id) const;

  [[nodiscard]] absl::Status Cancel(const std::string& backup_id);

  // Pure synchronous per-shard executor. Uploads every segment of
  // `shard_id`, writes a per-shard manifest, and returns the manifest's
  // object key. Does NOT write the top-level manifest.
  //
  // The backup has the content of the shard at one moment, with all of each
  // write or nothing of it. Writes wait only while the function copies the
  // segments that they can change to `tmp_dir`, and not during the uploads.
  // Unavailable when a write still runs after `running_write_limit`.
  [[nodiscard]] absl::StatusOr<ShardBackupResult> RunShardBackup(
      const std::string& backup_id, core::CollectionId collection_id, core::ShardId shard_id,
      uint64_t primary_term, const BackupTarget& target,
      const std::shared_ptr<ISegmentStore>& segment_store);

  // Every client write to a shard of this process must hold a RunningWrite of
  // this gate.
  [[nodiscard]] ShardWriteGate& WriteGate() { return write_gate_; }

  // Test helper: list all known job ids (deterministic order).
  std::vector<std::string> JobIds() const;

 private:
  // Bundles an IObjectStore handle, optional owner (for transient stores
  // like a per-request FilesystemObjectStore), and a printable URI prefix
  // used in the manifest_uri.
  struct ResolvedTarget {
    IObjectStore* store = nullptr;
    std::unique_ptr<IObjectStore> owned;
    std::string display_prefix;  // e.g. "s3://bucket/prefix" or "file:///path"
  };
  [[nodiscard]] absl::StatusOr<ResolvedTarget> ResolveTarget(const BackupTarget& target);

  // The part of a segment that the next write can change. A flushed segment has
  // a copy of its changes, when it has some. The rest of its files stay the
  // same, so the writes do not have to wait for them. Any other segment has a
  // snapshot.
  struct ChangingPart {
    std::shared_ptr<const Segment> segment;
    uint64_t vector_count = 0;
    std::optional<SegmentExport> snapshot{};
    // For a flushed segment. No rebuild replaces its files until the end of the
    // part.
    Segment::FlushedFiles files{};
    std::filesystem::path changes{};
  };
  // Writes the files of the part to `folder`.
  [[nodiscard]] static absl::StatusOr<ChangingPart> CopyChangingPart(
      std::shared_ptr<const Segment> segment, const std::filesystem::path& folder);

  // Every segment of the shard, all from the same moment. A segment that is
  // only in object storage has no value, because its load takes time.
  using ShardSegments = std::map<core::SegmentId, std::optional<ChangingPart>>;
  [[nodiscard]] absl::StatusOr<ShardSegments> CopyChangingParts(
      core::CollectionId collection_id, core::ShardId shard_id, ISegmentStore& segment_store,
      const std::filesystem::path& folder);

  void ExecuteDistributedJob(const std::shared_ptr<BackupJob>& job, core::Dimension dimension,
                             core::MetricType metric, core::IndexType index_type,
                             uint32_t replication_factor, std::vector<core::ShardId> shard_ids,
                             std::vector<uint64_t> primary_terms,
                             const ShardBackupExecutor& executor);

  // Write the top-level manifest after every shard succeeded. Sets the
  // manifest URI of the job and returns OK on success; on failure the partial upload is cleaned up
  // and the job is marked FAILED.
  absl::Status FinalizeTopManifest(const std::shared_ptr<BackupJob>& job, const ResolvedTarget& rt,
                                   core::Dimension dimension, core::MetricType metric,
                                   core::IndexType index_type, uint32_t num_shards,
                                   uint32_t replication_factor,
                                   const std::vector<BackupShardRef>& shard_refs,
                                   uint64_t vector_count, uint64_t size_bytes);

  void CleanupOnFailure(const ResolvedTarget& target, const std::string& backup_id);

  static std::string AllocateBackupId();

  BackupManagerOptions opts_;
  ShardWriteGate write_gate_;
  std::unique_ptr<common::ThreadPool> pool_;
  mutable std::mutex jobs_mutex_;
  std::unordered_map<std::string, std::shared_ptr<BackupJob>> jobs_;
};

}  // namespace gvdb::storage
