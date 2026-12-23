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
  return waiting_uploads_ |
         std::views::filter([](const auto& upload) { return upload.second.attempts > 0; }) |
         std::views::keys |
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

bool TieredSegmentManager::IsUploaded(core::SegmentId id) const {
  std::shared_lock lock(remote_mutex_);
  const auto it = remote_segments_.find(core::ToUInt64(id));
  return it != remote_segments_.end() && !it->second.changed;
}

void TieredSegmentManager::UploadChanges(const Segment& segment) {
  const auto id = segment.GetId();
  {
    std::unique_lock lock(remote_mutex_);
    const auto it = remote_segments_.find(core::ToUInt64(id));
    // The first upload of the segment did not end yet. It sees the change.
    if (it == remote_segments_.end()) return;
    if (it->second.version == segment.GetVersion() &&
        it->second.base_version == segment.GetBaseVersion()) {
      return;
    }
    it->second.changed = true;
  }
  const std::scoped_lock lock(upload_mutex_);
  ScheduleChangesUploadLocked(id);
}

void TieredSegmentManager::ScheduleChangesUploadLocked(core::SegmentId id) {
  const auto seg_key = core::ToUInt64(id);
  // When a running upload ends, it looks for changes. A waiting one takes them.
  if (uploading_.contains(seg_key) || waiting_uploads_.contains(seg_key) ||
      dropping_.contains(seg_key)) {
    return;
  }
  waiting_uploads_[seg_key] = {.start = std::chrono::steady_clock::now() + changes_upload_delay_};
  retry_cv_.notify_one();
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

  // A client can change the segment during the upload. The files then have more
  // than this version, and the segment needs another upload.
  const uint64_t version = seg->GetVersion();
  const uint64_t base_version = seg->GetBaseVersion();
  bool has_base = false;
  {
    std::shared_lock lock(remote_mutex_);
    const auto it = remote_segments_.find(seg_key);
    has_base = it != remote_segments_.end() && it->second.base_version == base_version;
  }

  const auto changes_copy = absl::StrCat(seg_path, "/changes.upload");
  const absl::Cleanup remove_copy = [&] {
    std::error_code ec;
    std::filesystem::remove(changes_copy, ec);
  };
  ASSIGN_OR_RETURN(const auto files, seg->KeepFiles(changes_copy));

  // The object store can have the files of an older base. Its index must not be
  // there with the new vectors, also when this upload stops in the middle.
  if (!has_base) {
    RETURN_IF_ERROR(DeleteObjectIfExists(MakeS3Key(col_id, seg_key, kIndexFile)));
  }
  // Upload each file. Only the changes are new after the upload of the base.
  for (const auto filename : kSegmentFiles) {
    if (IsDropping(seg_key)) return dropped();
    auto s3_key = MakeS3Key(col_id, seg_key, filename);
    if (filename == kChangesFile) {
      RETURN_IF_ERROR(files.has_changes ? object_store_->PutObjectFromFile(s3_key, changes_copy)
                                        : DeleteObjectIfExists(s3_key));
      continue;
    }
    if (has_base) continue;
    auto local_file = absl::StrCat(seg_path, "/", filename);
    if (!std::filesystem::exists(local_file)) continue;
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
  entry.version = version;
  entry.first_version = seg->GetFirstVersion();
  entry.base_version = base_version;
  // Approximate size
  entry.size_bytes = seg->GetVectorCount() * seg->GetDimension() * sizeof(float);

  // A restart finds an uploaded segment only through the manifest. So an
  // upload without its entry is a failed upload, and the retry repeats it.
  RETURN_IF_ERROR(UpdateManifest(entry));

  // Track as remote
  {
    std::unique_lock lock(remote_mutex_);
    remote_segments_[seg_key] = {.collection_id = seg->GetCollectionId(),
                                 .shard_index = seg->GetShardIndex(),
                                 .dimension = seg->GetDimension(),
                                 .metric = seg->GetMetric(),
                                 .index_type = seg->GetIndexType(),
                                 .vector_count = entry.vector_count,
                                 .version = entry.version,
                                 .first_version = entry.first_version,
                                 .base_version = entry.base_version,
                                 .size_bytes = entry.size_bytes,
                                 .changed = seg->GetVersion() != entry.version};
  }

  // From here on, an eviction can drop the local copy.
  if (cache_) {
    (void)cache_->RegisterSegment(id, entry.size_bytes);
  }

  // Segment uploaded successfully
  return absl::OkStatus();
}

absl::Status TieredSegmentManager::DeleteObjectIfExists(const std::string& key) {
  auto status = object_store_->DeleteObject(key);
  return absl::IsNotFound(status) ? absl::OkStatus() : status;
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
    if (!IsUploaded(id)) ScheduleChangesUploadLocked(id);
    UpdateFailedUploadsMetricLocked();
    return;
  }

  // Record the failure with a fresh backoff so the retry thread re-drives it.
  uint32_t attempts = prior_failures + 1;
  waiting_uploads_[seg_key] = {.attempts = attempts,
                               .start = std::chrono::steady_clock::now() + BackoffDelay(attempts)};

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

    // Collect the uploads that can start now and find the next wake time.
    std::vector<std::pair<core::SegmentId, uint32_t>> ready;
    bool have_pending = false;
    auto next_wake = now + kMaxRetryDelay;
    for (const auto& [key, upload] : waiting_uploads_) {
      if (upload.start <= now) {
        ready.emplace_back(static_cast<core::SegmentId>(key), upload.attempts);
      } else {
        have_pending = true;
        next_wake = std::min(next_wake, upload.start);
      }
    }

    if (!ready.empty()) {
      // Move each eligible segment back to in-flight and re-enqueue. The pool is
      // guaranteed alive here: the destructor joins this thread before resetting
      // it. RunUpload will re-add to waiting_uploads_ if the attempt fails again.
      for (const auto& entry : ready) {
        core::SegmentId seg_id = entry.first;
        uint32_t attempts = entry.second;
        waiting_uploads_.erase(core::ToUInt64(seg_id));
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
  // flush files exist on disk. The cold tier does not have such a segment, or
  // not its last changes, when the remote manifest does not describe it (the
  // process died or the object store was unreachable during the upload), so
  // re-enqueue it to restore durability. Only called from LoadAllSegments, where every
  // in-memory segment came from disk; a SEALED-but-never-flushed segment
  // cannot appear here.
  auto local_ids = local_->GetAllSegmentIds();

  std::vector<core::SegmentId> to_upload;
  {
    std::shared_lock rlock(remote_mutex_);
    for (auto id : local_ids) {
      const auto remote = remote_segments_.find(core::ToUInt64(id));
      if (remote != remote_segments_.end() && !remote->second.changed) continue;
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
      if (uploading_.contains(seg_key) || waiting_uploads_.contains(seg_key) ||
          dropping_.contains(seg_key)) {
        continue;
      }
      uploading_.insert(seg_key);
    }
    common::Logger::Instance().Info(
        "Re-driving segment {} to object storage (the remote manifest does not "
        "have it or its last changes)",
        seg_key);
    upload_pool_->Enqueue([this, id]() { RunUpload(id, 0); });
  }
}

void TieredSegmentManager::UpdateFailedUploadsMetricLocked() const {
  common::MetricsRegistry::Instance().SetPendingFailedUploads(
      static_cast<size_t>(std::ranges::count_if(
          waiting_uploads_, [](const auto& upload) { return upload.second.attempts > 0; })));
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

  for (const auto filename : kSegmentFiles) {
    const auto status =
        object_store_->GetObjectToFile(MakeS3Key(core::ToUInt32(collection_id), seg_key, filename),
                                       absl::StrCat(download_path, "/", filename));
    // The local store builds a missing index again, and a segment without
    // changes has no changes.log.
    if (absl::IsNotFound(status) && (filename == kIndexFile || filename == kChangesFile)) {
      continue;
    }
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
        // load. The local copy of the new segment can be the only one, and so
        // can the changes of a segment.
        if (!IsUploaded(evicted_id)) continue;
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
    // A local segment that differs from its entry needs a new upload.
    const auto segment = local_->GetSegment(segment_id);
    const bool changed = segment.ok() && !DescribesSegment(e, **segment);
    if (segment.ok() && !changed && cache_) {
      (void)cache_->RegisterSegment(segment_id, e.size_bytes);
    }
    remote_segments_[e.segment_id] = {
        .collection_id = static_cast<core::CollectionId>(e.collection_id),
        .shard_index = e.shard_index,
        .dimension = static_cast<core::Dimension>(e.dimension),
        .metric = static_cast<core::MetricType>(e.metric),
        .index_type = static_cast<core::IndexType>(e.index_type),
        .vector_count = e.vector_count,
        .version = e.version,
        .first_version = e.first_version,
        .base_version = e.base_version,
        .size_bytes = e.size_bytes,
        .changed = changed};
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
                                            std::string_view filename) const {
  return absl::StrCat(prefix_, "/collections/", collection_id, "/segments/", segment_id, "/",
                      filename);
}

}  // namespace gvdb::storage
