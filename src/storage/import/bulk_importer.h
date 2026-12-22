// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "absl/functional/function_ref.h"
#include "common/thread_pool.h"
#include "core/status.h"
#include "core/types.h"
#include "storage/objstore/object_store.h"
#include "storage/segment/segment.h"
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

// Gives the segments of an import to the collection with a call of `add`. The
// function can wait before the call, or return an error without the call: the
// collection then stays as it is. While it waits it looks at `cancelled`, and
// returns CancelledError when that is true.
using ImportCommit = std::function<absl::Status(absl::FunctionRef<absl::Status()> add,
                                                const std::atomic<bool>& cancelled)>;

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
  // The collection gets the vectors and the segments when the job completes.
  // A job that fails or is cancelled sets both counts back to 0.
  std::atomic<uint64_t> imported_vectors{0};
  std::atomic<uint32_t> segments_created{0};

  mutable std::mutex error_mutex;
  std::string error_message;

  std::atomic<bool> cancelled{false};

  ImportCommit commit;

  std::chrono::steady_clock::time_point start_time;

  void SetError(const std::string& msg) {
    std::scoped_lock lock(error_mutex);
    error_message = msg;
  }

  std::string GetError() const {
    std::scoped_lock lock(error_mutex);
    return error_message;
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
// into new segments. The collection gets these segments after the last row,
// so a job that fails or is cancelled changes nothing. Row r gets the id
// r + 1. Jobs run asynchronously on a thread pool.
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
  // The collection must already exist. The caller resolves metadata. Without a
  // `commit`, the job adds the segments at once.
  [[nodiscard]] absl::StatusOr<std::string> StartImport(const std::string& collection_name,
                                                        core::CollectionId collection_id,
                                                        core::Dimension dimension,
                                                        uint32_t num_shards,
                                                        const std::string& source_uri,
                                                        ImportCommit commit = {});

  // Get current job status snapshot.
  [[nodiscard]] absl::StatusOr<ImportJobStatus> GetStatus(const std::string& import_id) const;

  // Cancel a running or pending import. Idempotent.
  [[nodiscard]] absl::Status CancelImport(const std::string& import_id);

  // Number of batch vectors to add per AddVectorsWithMetadata call
  static constexpr size_t kImportBatchSize = 10000;

 private:
  // Segments that the store does not have yet, by shard.
  using ShardSegments = std::vector<std::vector<std::unique_ptr<Segment>>>;

  // Execute the import (runs on thread pool)
  void ExecuteImport(const std::shared_ptr<ImportJob>& job, core::CollectionId collection_id,
                     core::Dimension dimension, uint32_t num_shards);

  // Downloads and imports the file. CancelledError when a client cancelled
  // the job.
  absl::Status DownloadAndImport(const std::shared_ptr<ImportJob>& job,
                                 core::CollectionId collection_id, core::Dimension dimension,
                                 uint32_t num_shards);

  // Import a NumPy .npy file
  absl::Status ImportNpy(const std::shared_ptr<ImportJob>& job, const std::string& local_path,
                         core::CollectionId collection_id, core::Dimension expected_dim,
                         uint32_t num_shards);

  // Writes the vectors of one shard to the last segment in `segments`, and
  // makes a new one when it is full.
  absl::Status WriteShard(const std::shared_ptr<ImportJob>& job, core::CollectionId collection_id,
                          uint32_t shard_index, const std::vector<core::Vector>& vectors,
                          const std::vector<core::VectorId>& ids,
                          std::vector<std::unique_ptr<Segment>>& segments);

  // Parse s3://bucket/key URI into object store key
  static absl::StatusOr<std::string> ParseS3Uri(const std::string& uri);

  // A unique import id of the form of FormatImportId (storage/import/import_id.h).
  static std::string GenerateImportId(const std::string& collection_name);

  // Compute fingerprint for idempotency
  static std::string ComputeFingerprint(const std::string& source_uri,
                                        const std::string& collection_name);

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
