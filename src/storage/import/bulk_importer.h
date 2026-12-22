// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/thread_pool.h"
#include "core/status.h"
#include "core/types.h"
#include "storage/objstore/object_store.h"
#include "storage/segment/segment_store.h"

namespace gvdb::storage {

// ============================================================================
// Import job state (mirrors proto ImportState)
// ============================================================================
enum class ImportState {
  PENDING = 0,
  RUNNING = 1,
  COMPLETED = 2,
  FAILED = 3,
  CANCELLED = 4,
};

// ============================================================================
// ImportJob - Tracks the lifecycle of a single bulk import operation
// ============================================================================
struct ImportJob {
  std::string id;
  std::string collection_name;
  std::string source_uri;
  std::string fingerprint;

  std::atomic<ImportState> state{ImportState::PENDING};
  std::atomic<uint64_t> total_vectors{0};
  std::atomic<uint64_t> imported_vectors{0};
  std::atomic<uint32_t> segments_created{0};

  mutable std::mutex error_mutex;
  std::string error_message;

  std::atomic<bool> cancelled{false};

  std::chrono::steady_clock::time_point start_time;

  // Track created segments for cleanup on failure
  std::mutex segments_mutex;
  std::vector<core::SegmentId> created_segment_ids;

  void SetError(const std::string& msg) {
    std::scoped_lock lock(error_mutex);
    error_message = msg;
  }

  std::string GetError() const {
    std::scoped_lock lock(error_mutex);
    return error_message;
  }

  void AddSegment(core::SegmentId id) {
    std::scoped_lock lock(segments_mutex);
    if (std::ranges::find(created_segment_ids, id) == created_segment_ids.end()) {
      created_segment_ids.push_back(id);
      segments_created.fetch_add(1);
    }
  }
};

// ============================================================================
// ImportJobStatus - Snapshot of job state for RPC responses
// ============================================================================
struct ImportJobStatus {
  std::string import_id;
  std::string collection_name;
  ImportState state;
  uint64_t total_vectors;
  uint64_t imported_vectors;
  float progress_percent;
  std::string error_message;
  float elapsed_seconds;
  uint32_t segments_created;
};

// ============================================================================
// BulkImporter - Async engine for server-side bulk import from object storage
// ============================================================================
// Downloads a float32 NumPy file (.npy) from S3/MinIO and writes its rows
// into the segments of a collection through ISegmentStore. Row r gets the
// id r + 1. Jobs run asynchronously on a thread pool
// with cancellation support and failure cleanup.
//
// Thread-safety: All public methods are thread-safe.
class BulkImporter {
 public:
  // object_store may be nullptr (import will fail with UNIMPLEMENTED).
  // max_concurrent controls how many imports can run simultaneously.
  BulkImporter(std::shared_ptr<ISegmentStore> segment_store, IObjectStore* object_store,
               std::string temp_dir, int max_concurrent = 2);

  ~BulkImporter() = default;

  // Start an async import job. Returns job_id immediately.
  // The collection must already exist. The caller resolves metadata.
  [[nodiscard]] absl::StatusOr<std::string> StartImport(const std::string& collection_name,
                                                        core::CollectionId collection_id,
                                                        core::Dimension dimension,
                                                        uint32_t num_shards,
                                                        const std::string& source_uri);

  // Get current job status snapshot.
  [[nodiscard]] absl::StatusOr<ImportJobStatus> GetStatus(const std::string& import_id) const;

  // Cancel a running or pending import. Idempotent.
  [[nodiscard]] absl::Status CancelImport(const std::string& import_id);

  // Number of batch vectors to add per AddVectorsWithMetadata call
  static constexpr size_t kImportBatchSize = 10000;

 private:
  // Execute the import (runs on thread pool)
  void ExecuteImport(const std::shared_ptr<ImportJob>& job, core::CollectionId collection_id,
                     core::Dimension dimension, uint32_t num_shards);

  // Import a NumPy .npy file
  absl::Status ImportNpy(const std::shared_ptr<ImportJob>& job, const std::string& local_path,
                         core::CollectionId collection_id, core::Dimension expected_dim,
                         uint32_t num_shards);

  // Writes the vectors of one shard to its segments.
  absl::Status WriteShard(const std::shared_ptr<ImportJob>& job, core::CollectionId collection_id,
                          uint32_t shard_index, const std::vector<core::Vector>& vectors,
                          const std::vector<core::VectorId>& ids);

  // Parse s3://bucket/key URI into object store key
  static absl::StatusOr<std::string> ParseS3Uri(const std::string& uri);

  // Download file from object store to local temp path
  absl::StatusOr<std::string> DownloadToTemp(const std::string& s3_key, const std::string& job_id);

  // A unique import id of the form of FormatImportId (storage/import/import_id.h).
  static std::string GenerateImportId(const std::string& collection_name);

  // Compute fingerprint for idempotency
  static std::string ComputeFingerprint(const std::string& source_uri,
                                        const std::string& collection_name);

  // Cleanup partially-created segments and temp file on failure
  void CleanupOnFailure(const std::shared_ptr<ImportJob>& job, const std::string& temp_path);

  std::shared_ptr<ISegmentStore> segment_store_;
  IObjectStore* object_store_;
  std::string temp_dir_;

  // Job tracking
  mutable std::mutex jobs_mutex_;
  std::unordered_map<std::string, std::shared_ptr<ImportJob>> jobs_;
  std::unordered_map<std::string, std::string> fingerprint_to_job_;

  // Concurrency control
  std::unique_ptr<common::ThreadPool> import_pool_;
  int max_concurrent_;
  std::atomic<int> active_imports_{0};
};

}  // namespace gvdb::storage
