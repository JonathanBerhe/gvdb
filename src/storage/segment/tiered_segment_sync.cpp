// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// TieredSegmentManager, object store side: upload with retry and
// backoff, download, discovery and the manifest.

#include <algorithm>
#include <array>
#include <filesystem>
#include <mutex>
#include <ranges>
#include <string>
#include <system_error>
#include <vector>
#include "absl/cleanup/cleanup.h"
#include "absl/strings/str_cat.h"
#include "common/logger.h"
#include "common/metrics.h"
#include "core/status.h"
#include "storage/segment/tiered_segment_manager.h"

namespace gvdb::storage {

namespace {

// Upload retry backoff cap. Failures retry forever with exponential backoff up
// to this ceiling so a long object-store outage does not spin the retry thread.
constexpr auto kMaxRetryDelay = std::chrono::minutes(5);

// After this many consecutive failures a stuck upload is logged at Error rather
// than Warn so operators notice segments that are not reaching the cold tier.
constexpr uint32_t kUploadErrorThreshold = 5;

// True when the entry describes this segment.
bool DescribesSegment(const ManifestEntry& entry, const Segment& segment) {
  return entry.collection_id == core::ToUInt32(segment.GetCollectionId()) &&
         entry.shard_index == segment.GetShardIndex() &&
         static_cast<core::Dimension>(entry.dimension) == segment.GetDimension() &&
         static_cast<core::MetricType>(entry.metric) == segment.GetMetric() &&
         entry.version == segment.GetVersion();
}

}  // namespace

// ============================================================================
// S3-specific accessors
// ============================================================================

std::vector<core::SegmentId> TieredSegmentManager::GetFailedUploads() const {
  std::scoped_lock lock(upload_mutex_);
  return failed_uploads_ | std::views::keys |
         std::views::transform([](auto key) { return static_cast<core::SegmentId>(key); }) |
         std::ranges::to<std::vector>();
}

// ============================================================================
// Internal S3 methods
// ============================================================================

bool TieredSegmentManager::IsRemote(core::SegmentId id) const {
  std::shared_lock lock(remote_mutex_);
  return remote_segments_.contains(core::ToUInt64(id));
}

bool TieredSegmentManager::IsDropping(uint64_t seg_key) const {
  std::scoped_lock lock(upload_mutex_);
  return dropping_.contains(seg_key);
}

absl::Status TieredSegmentManager::UploadSegmentToS3(core::SegmentId id) {
  auto seg_key = core::ToUInt64(id);
  const auto dropped = [&] {
    return absl::AbortedError(absl::StrCat("Segment ", seg_key, " is dropped; upload stopped"));
  };
  if (IsDropping(seg_key)) return dropped();
  ASSIGN_OR_RETURN(const auto seg, local_->GetSegment(id));

  auto col_id = core::ToUInt32(seg->GetCollectionId());
  auto seg_path = absl::StrCat(local_->GetBasePath(), "/segment_", seg_key);

  // Upload each file
  for (const auto& filename : kSegmentFiles) {
    if (IsDropping(seg_key)) return dropped();
    auto local_file = absl::StrCat(seg_path, "/", filename);
    if (!std::filesystem::exists(local_file)) continue;

    auto s3_key = MakeS3Key(col_id, seg_key, filename);
    RETURN_IF_ERROR(object_store_->PutObjectFromFile(s3_key, local_file));
  }

  if (IsDropping(seg_key)) return dropped();

  // Update manifest
  ManifestEntry entry;
  entry.segment_id = seg_key;
  entry.collection_id = col_id;
  entry.shard_index = seg->GetShardIndex();
  entry.dimension = seg->GetDimension();
  entry.metric = static_cast<int32_t>(seg->GetMetric());
  entry.index_type = static_cast<int32_t>(seg->GetIndexType());
  entry.vector_count = seg->GetVectorCount();
  entry.version = seg->GetVersion();
  entry.first_version = seg->GetFirstVersion();
  // Approximate size
  entry.size_bytes = seg->GetVectorCount() * seg->GetDimension() * sizeof(float);

  // A restart finds an uploaded segment only through the manifest. So an
  // upload without its entry is a failed upload, and the retry repeats it.
  RETURN_IF_ERROR(UpdateManifest(entry));

  // Track as remote
  {
    std::unique_lock lock(remote_mutex_);
    remote_segments_[seg_key] =
        RemoteSegmentInfo{seg->GetCollectionId(), seg->GetShardIndex(), seg->GetDimension(),
                          seg->GetMetric(),       seg->GetIndexType(),  entry.vector_count,
                          entry.version,          entry.first_version,  entry.size_bytes};
  }

  // From here on, an eviction can drop the local copy.
  if (cache_) {
    (void)cache_->RegisterSegment(id, entry.size_bytes);
  }

  // Segment uploaded successfully
  return absl::OkStatus();
}

void TieredSegmentManager::RunUpload(core::SegmentId id, uint32_t prior_failures) {
  auto upload_status = UploadSegmentToS3(id);
  auto seg_key = core::ToUInt64(id);

  std::scoped_lock lock(upload_mutex_);
  uploading_.erase(seg_key);
  upload_done_cv_.notify_all();

  // A dropped segment needs no upload and no retry.
  if (dropping_.contains(seg_key)) return;

  if (upload_status.ok()) {
    if (prior_failures > 0) {
      common::Logger::Instance().Info(
          "Object storage upload recovered for segment {} after {} failed "
          "attempt(s)",
          seg_key, prior_failures);
    }
    UpdateFailedUploadsMetricLocked();
    return;
  }

  // Record the failure with a fresh backoff so the retry thread re-drives it.
  uint32_t attempts = prior_failures + 1;
  failed_uploads_[seg_key] =
      FailedUploadState{attempts, std::chrono::steady_clock::now() + BackoffDelay(attempts)};

  if (attempts >= kUploadErrorThreshold) {
    common::Logger::Instance().Error(
        "Object storage upload still failing for segment {} after {} "
        "attempts: {}",
        seg_key, attempts, upload_status.message());
  } else {
    common::Logger::Instance().Warn("Object storage upload failed for segment {} (attempt {}): {}",
                                    seg_key, attempts, upload_status.message());
  }

  UpdateFailedUploadsMetricLocked();
  retry_cv_.notify_one();
}

std::chrono::steady_clock::duration TieredSegmentManager::BackoffDelay(uint32_t attempts) const {
  // Exponential: base * 2^(attempts-1), capped at kMaxRetryDelay.
  auto delay = std::chrono::duration_cast<std::chrono::steady_clock::duration>(retry_base_delay_);
  const auto cap = std::chrono::duration_cast<std::chrono::steady_clock::duration>(kMaxRetryDelay);
  for (uint32_t i = 1; i < attempts; ++i) {
    delay *= 2;
    if (delay >= cap) return cap;
  }
  return std::min(delay, cap);
}

void TieredSegmentManager::RetryLoop() {
  std::unique_lock<std::mutex> lock(upload_mutex_);
  while (!retry_stop_) {
    auto now = std::chrono::steady_clock::now();

    // Collect segments whose backoff has elapsed and find the next wake time.
    std::vector<std::pair<core::SegmentId, uint32_t>> ready;
    bool have_pending = false;
    auto next_wake = now + kMaxRetryDelay;
    for (const auto& [key, state] : failed_uploads_) {
      if (state.next_retry <= now) {
        ready.emplace_back(static_cast<core::SegmentId>(key), state.attempts);
      } else {
        have_pending = true;
        next_wake = std::min(next_wake, state.next_retry);
      }
    }

    if (!ready.empty()) {
      // Move each eligible segment back to in-flight and re-enqueue. The pool is
      // guaranteed alive here: the destructor joins this thread before resetting
      // it. RunUpload will re-add to failed_uploads_ if the attempt fails again.
      for (const auto& entry : ready) {
        core::SegmentId seg_id = entry.first;
        uint32_t attempts = entry.second;
        failed_uploads_.erase(core::ToUInt64(seg_id));
        if (dropping_.contains(core::ToUInt64(seg_id))) continue;
        uploading_.insert(core::ToUInt64(seg_id));
        upload_pool_->Enqueue([this, seg_id, attempts]() { RunUpload(seg_id, attempts); });
      }
      UpdateFailedUploadsMetricLocked();
      continue;  // re-evaluate immediately
    }

    if (have_pending) {
      retry_cv_.wait_until(lock, next_wake);
    } else {
      retry_cv_.wait(lock);
    }
  }
}

void TieredSegmentManager::RedriveUnuploadedSegments() {
  // Segments recovered from local disk report SEALED once their index is
  // rebuilt on load (or FLUSHED if the rebuild was skipped); either way their
  // flush files exist on disk. Any such segment that the remote manifest does
  // not describe never reached the cold tier (the process died or the
  // object store was unreachable during the original upload), so re-enqueue
  // it to restore durability. Only called from LoadAllSegments, where every
  // in-memory segment came from disk; a SEALED-but-never-flushed segment
  // cannot appear here.
  auto local_ids = local_->GetAllSegmentIds();

  std::vector<core::SegmentId> to_upload;
  {
    std::shared_lock rlock(remote_mutex_);
    for (auto id : local_ids) {
      if (remote_segments_.contains(core::ToUInt64(id))) continue;
      const auto seg = local_->GetSegment(id);
      if (!seg.ok()) continue;
      auto state = (*seg)->GetState();
      if (state != core::SegmentState::FLUSHED && state != core::SegmentState::SEALED) {
        continue;
      }
      to_upload.push_back(id);
    }
  }

  for (auto id : to_upload) {
    auto seg_key = core::ToUInt64(id);
    {
      std::scoped_lock lock(upload_mutex_);
      // Skip if already tracked to avoid enqueuing a segment twice.
      if (uploading_.contains(seg_key) || failed_uploads_.contains(seg_key) ||
          dropping_.contains(seg_key)) {
        continue;
      }
      uploading_.insert(seg_key);
    }
    common::Logger::Instance().Info(
        "Re-driving segment {} to object storage (flushed locally but missing "
        "from remote manifest)",
        seg_key);
    upload_pool_->Enqueue([this, id]() { RunUpload(id, 0); });
  }
}

void TieredSegmentManager::UpdateFailedUploadsMetricLocked() const {
  common::MetricsRegistry::Instance().SetPendingFailedUploads(failed_uploads_.size());
}

absl::StatusOr<std::shared_ptr<Segment>> TieredSegmentManager::LoadRemoteSegment(
    core::SegmentId id, core::CollectionId collection_id) {
  const auto seg_key = core::ToUInt64(id);
  // A restart loads every segment folder. So the files get their own folder,
  // and it becomes the segment folder only when it is complete.
  const auto download_path = absl::StrCat(local_->GetBasePath(), "/download_", seg_key);
  const auto segment_path = absl::StrCat(local_->GetBasePath(), "/segment_", seg_key);
  std::error_code ec;
  const absl::Cleanup remove_download = [&] { std::filesystem::remove_all(download_path, ec); };
  std::filesystem::remove_all(download_path, ec);
  std::filesystem::create_directories(download_path, ec);
  if (ec) {
    return absl::InternalError(
        absl::StrCat("Cannot make the folder ", download_path, ": ", ec.message()));
  }

  for (const std::string filename : kSegmentFiles) {
    const auto status =
        object_store_->GetObjectToFile(MakeS3Key(core::ToUInt32(collection_id), seg_key, filename),
                                       absl::StrCat(download_path, "/", filename));
    // The local store builds a missing index again.
    if (absl::IsNotFound(status) && filename == "index.faiss") continue;
    RETURN_IF_ERROR(status);
  }

  std::filesystem::remove_all(segment_path, ec);
  std::filesystem::rename(download_path, segment_path, ec);
  if (ec) {
    return absl::InternalError(
        absl::StrCat("Cannot rename ", download_path, " to ", segment_path, ": ", ec.message()));
  }
  return local_->LoadSegment(id);
}

void TieredSegmentManager::AddToCache(core::SegmentId id, size_t size_bytes) {
  if (!cache_) return;
  if (cache_->GetCachedSize() + size_bytes > cache_->GetMaxCacheBytes()) {
    const auto evicted = cache_->Evict(size_bytes);
    if (evicted.ok()) {
      for (const auto evicted_id : *evicted) {
        const std::scoped_lock lock(FolderMutex(evicted_id));
        // The cache can list a segment that was dropped or replaced during its
        // load. The local copy of the new segment can be the only one.
        if (!IsRemote(evicted_id)) continue;
        (void)local_->DropSegment(evicted_id, /*delete_files=*/true);
      }
    }
  }
  (void)cache_->RegisterSegment(id, size_bytes);
}

absl::Status TieredSegmentManager::LoadManifest() {
  std::scoped_lock lock(manifest_mutex_);
  return LoadManifestLocked();
}

absl::Status TieredSegmentManager::LoadManifestLocked() {
  if (manifest_loaded_) return absl::OkStatus();

  auto manifest = object_store_->GetObject(ManifestKey());
  // The first upload of a new store makes the manifest.
  if (absl::IsNotFound(manifest.status())) {
    manifest_loaded_ = true;
    return absl::OkStatus();
  }
  if (!manifest.ok()) return manifest.status();
  ASSIGN_OR_RETURN(const auto entries, SegmentManifest::Deserialize(*manifest));

  std::unique_lock lock(remote_mutex_);
  for (const auto& e : entries) {
    const auto segment_id = static_cast<core::SegmentId>(e.segment_id);
    if (const auto segment = local_->GetSegment(segment_id); segment.ok()) {
      // A segment that differs from its entry needs a new upload, so it
      // does not count as remote.
      if (!DescribesSegment(e, **segment)) continue;
      if (cache_) (void)cache_->RegisterSegment(segment_id, e.size_bytes);
    }
    remote_segments_[e.segment_id] =
        RemoteSegmentInfo{static_cast<core::CollectionId>(e.collection_id),
                          e.shard_index,
                          static_cast<core::Dimension>(e.dimension),
                          static_cast<core::MetricType>(e.metric),
                          static_cast<core::IndexType>(e.index_type),
                          e.vector_count,
                          e.version,
                          e.first_version,
                          e.size_bytes};
  }
  manifest_json_ = std::move(*manifest);
  manifest_loaded_ = true;
  return absl::OkStatus();
}

absl::Status TieredSegmentManager::UpdateManifest(const ManifestEntry& entry, bool remove) {
  std::scoped_lock lock(manifest_mutex_);
  // A manifest that starts empty here would replace the stored one and drop
  // its entries.
  RETURN_IF_ERROR(LoadManifestLocked());

  if (remove) {
    manifest_json_ = SegmentManifest::RemoveEntry(manifest_json_, entry.segment_id);
  } else {
    manifest_json_ = SegmentManifest::AddEntry(manifest_json_, entry);
  }
  return object_store_->PutObject(ManifestKey(), manifest_json_);
}

std::string TieredSegmentManager::ManifestKey() const {
  return absl::StrCat(prefix_, "/manifest.json");
}

std::string TieredSegmentManager::MakeS3Key(uint32_t collection_id, uint64_t segment_id,
                                            const std::string& filename) const {
  return absl::StrCat(prefix_, "/collections/", collection_id, "/segments/", segment_id, "/",
                      filename);
}

}  // namespace gvdb::storage
