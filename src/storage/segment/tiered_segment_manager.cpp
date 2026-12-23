// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// TieredSegmentManager: segment lifecycle and data operations, delegated
// to the local segment manager. tiered_segment_sync.cpp holds the object
// store side: upload with retry, download and discovery.

#include "storage/segment/tiered_segment_manager.h"

#include <algorithm>
#include <array>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>
#include "absl/container/flat_hash_set.h"
#include "absl/strings/str_cat.h"
#include "common/logger.h"
#include "core/status.h"

namespace gvdb::storage {

TieredSegmentManager::TieredSegmentManager(std::unique_ptr<SegmentManager> local,
                                           std::unique_ptr<IObjectStore> object_store,
                                           std::unique_ptr<SegmentCache> cache, std::string prefix,
                                           int upload_threads,
                                           std::chrono::milliseconds retry_base_delay,
                                           std::chrono::milliseconds changes_upload_delay)
    : local_(std::move(local)),
      object_store_(std::move(object_store)),
      cache_(std::move(cache)),
      prefix_(std::move(prefix)),
      upload_pool_(std::make_unique<common::ThreadPool>(std::max(1, upload_threads))),
      retry_base_delay_(retry_base_delay),
      changes_upload_delay_(changes_upload_delay) {
  retry_thread_ = std::thread([this]() { RetryLoop(); });
}

TieredSegmentManager::~TieredSegmentManager() {
  // Stop the retry thread before draining the pool: signal, wake, join. Once it
  // has exited no new upload tasks can be enqueued, so the pool can drain any
  // in-flight upload cleanly (ThreadPool destructor waits for pending tasks).
  {
    std::scoped_lock lock(upload_mutex_);
    retry_stop_ = true;
  }
  retry_cv_.notify_all();
  if (retry_thread_.joinable()) retry_thread_.join();
  upload_pool_.reset();
}

// ============================================================================
// Segment Lifecycle: delegate to local, add S3 on top
// ============================================================================

absl::StatusOr<core::SegmentId> TieredSegmentManager::CreateSegment(
    core::CollectionId collection_id, core::Dimension dimension, core::MetricType metric) {
  return local_->CreateSegment(collection_id, dimension, metric);
}

absl::Status TieredSegmentManager::CreateSegmentWithId(core::SegmentId segment_id,
                                                       core::CollectionId collection_id,
                                                       core::Dimension dimension,
                                                       core::MetricType metric,
                                                       core::IndexType index_type) {
  return local_->CreateSegmentWithId(segment_id, collection_id, dimension, metric, index_type);
}

absl::StatusOr<std::shared_ptr<Segment>> TieredSegmentManager::GetSegment(core::SegmentId id) {
  if (auto local = local_->GetSegment(id); local.ok()) {
    if (cache_) cache_->Touch(id);
    return local;
  }

  std::shared_ptr<Segment> segment;
  size_t size_bytes = 0;
  {
    // The first caller loads the segment, and the others wait for it here.
    const std::scoped_lock lock(FolderMutex(id));
    if (auto local = local_->GetSegment(id); local.ok()) return local;

    const auto seg_key = core::ToUInt64(id);
    core::CollectionId collection_id{};
    {
      std::shared_lock remote_lock(remote_mutex_);
      const auto it = remote_segments_.find(seg_key);
      if (it == remote_segments_.end()) {
        return absl::NotFoundError(absl::StrCat("Segment not found: ", seg_key));
      }
      collection_id = it->second.collection_id;
      size_bytes = it->second.size_bytes;
    }

    auto loaded = LoadRemoteSegment(id, collection_id);
    if (!loaded.ok()) {
      return absl::UnavailableError(absl::StrCat(
          "Segment ", seg_key, " did not load from the object store: ", loaded.status().message()));
    }
    segment = *std::move(loaded);
  }
  AddToCache(id, size_bytes);
  return segment;
}

absl::Status TieredSegmentManager::SealSegment(core::SegmentId id,
                                               const core::IndexConfig& index_config) {
  return local_->SealSegment(id, index_config);
}

absl::Status TieredSegmentManager::FlushSegment(core::SegmentId id) {
  // 1. Flush to local disk
  RETURN_IF_ERROR(local_->FlushSegment(id));

  // 2. Async upload to object storage. A failed upload is not dropped: RunUpload
  //    records it in waiting_uploads_ and the retry thread re-drives it.
  auto seg_id = id;
  {
    std::scoped_lock lock(upload_mutex_);
    if (dropping_.contains(core::ToUInt64(seg_id))) return absl::OkStatus();
    uploading_.insert(core::ToUInt64(seg_id));
  }

  upload_pool_->Enqueue([this, seg_id]() { RunUpload(seg_id, 0); });

  return absl::OkStatus();
}

std::vector<core::SegmentId> TieredSegmentManager::SegmentsToRebuild() const {
  return local_->SegmentsToRebuild();
}

absl::Status TieredSegmentManager::RebuildSegment(core::SegmentId id) {
  RETURN_IF_ERROR(local_->RebuildSegment(id));
  // Until the upload, the object store has the old files. They have the same
  // current vectors, so nothing is lost if an eviction drops the new segment.
  if (const auto segment = local_->GetSegment(id); segment.ok()) UploadChanges(**segment);
  return absl::OkStatus();
}

absl::Status TieredSegmentManager::DropSegment(core::SegmentId id, bool delete_files) {
  // A load that ends after the drop would bring the segment back.
  const std::scoped_lock lock(FolderMutex(id));
  StopUploads(id);
  std::optional<core::CollectionId> collection_id;
  if (const auto local = local_->GetSegment(id); local.ok()) {
    collection_id = (*local)->GetCollectionId();
  }
  auto status = local_->DropSegment(id, delete_files);
  const bool was_remote = DeleteRemoteCopy(id, collection_id);
  AllowUploads(id);
  if (was_remote && absl::IsNotFound(status)) return absl::OkStatus();
  return status;
}

bool TieredSegmentManager::StopUploads(core::SegmentId id) {
  const auto seg_key = core::ToUInt64(id);
  std::unique_lock lock(upload_mutex_);
  dropping_.insert(seg_key);
  const bool waited = waiting_uploads_.erase(seg_key) > 0;
  if (waited) UpdateFailedUploadsMetricLocked();
  const bool running = uploading_.contains(seg_key);
  upload_done_cv_.wait(lock, [&] { return !uploading_.contains(seg_key); });
  return waited || running;
}

void TieredSegmentManager::AllowUploads(core::SegmentId id) {
  std::scoped_lock lock(upload_mutex_);
  dropping_.erase(core::ToUInt64(id));
}

bool TieredSegmentManager::DeleteRemoteCopy(core::SegmentId id,
                                            std::optional<core::CollectionId> collection_id) {
  const auto seg_key = core::ToUInt64(id);

  // The calls to the object store run without the lock, because they can be
  // slow.
  bool is_remote = false;
  {
    std::shared_lock lock(remote_mutex_);
    auto it = remote_segments_.find(seg_key);
    if (it != remote_segments_.end()) {
      collection_id = it->second.collection_id;
      is_remote = true;
    }
  }

  if (collection_id) {
    auto col_id = core::ToUInt32(*collection_id);

    // Delete files from S3 (best-effort, don't block on failure)
    for (const auto& filename : kSegmentFiles) {
      (void)object_store_->DeleteObject(MakeS3Key(col_id, seg_key, filename));
    }
  }

  if (is_remote) {
    // Update manifest (best-effort)
    ManifestEntry dummy;
    dummy.segment_id = seg_key;
    (void)UpdateManifest(dummy, /*remove=*/true);
  }

  {
    std::unique_lock lock(remote_mutex_);
    remote_segments_.erase(seg_key);
  }
  if (cache_) cache_->Remove(id);
  return is_remote;
}

absl::Status TieredSegmentManager::AddReplicatedSegment(std::unique_ptr<Segment> segment) {
  return local_->AddReplicatedSegment(std::move(segment));
}

absl::Status TieredSegmentManager::ReplaceSegment(std::unique_ptr<Segment> segment,
                                                  absl::FunctionRef<absl::Status()> check) {
  if (!segment) {
    return absl::InvalidArgumentError("Segment is null");
  }
  const auto id = segment->GetId();
  const auto collection_id = segment->GetCollectionId();

  const std::scoped_lock lock(FolderMutex(id));
  // The object store can have the old segment. An eviction would delete the
  // new one, and a restart would load the old one.
  const bool had_upload = StopUploads(id);
  const auto status = local_->ReplaceSegment(std::move(segment), check);
  if (status.ok()) {
    if (had_upload || IsRemote(id)) DeleteRemoteCopy(id, collection_id);
  }
  AllowUploads(id);

  // The old segment stays, so it needs its upload.
  if (!status.ok() && had_upload) {
    {
      std::scoped_lock lock(upload_mutex_);
      uploading_.insert(core::ToUInt64(id));
    }
    upload_pool_->Enqueue([this, id]() { RunUpload(id, 0); });
  }
  return status;
}

// ============================================================================
// Data Operations: pure delegation
// ============================================================================

absl::Status TieredSegmentManager::WriteVectors(core::SegmentId segment_id,
                                                const std::vector<core::Vector>& vectors,
                                                const std::vector<core::VectorId>& ids) {
  return local_->WriteVectors(segment_id, vectors, ids);
}

absl::Status TieredSegmentManager::ChangeSegment(core::SegmentId id,
                                                 absl::FunctionRef<absl::Status(Segment&)> change) {
  while (true) {
    // Loads a segment that is only in object storage.
    RETURN_IF_ERROR(GetSegment(id).status());
    // No eviction can drop the segment before UploadChanges.
    const std::scoped_lock lock(FolderMutex(id));
    // An eviction dropped it before the lock.
    if (!local_->GetSegment(id).ok()) continue;
    auto status = local_->ChangeSegment(id, change);
    // A rebuild can replace the segment at any time, so this is the latest one.
    ASSIGN_OR_RETURN(const auto segment, local_->GetSegment(id));
    UploadChanges(*segment);
    return status;
  }
}

// ============================================================================
// Active Segment Rotation: pure delegation
// ============================================================================

void TieredSegmentManager::SetSealCallback(SealCallback callback) {
  local_->SetSealCallback(std::move(callback));
}

std::shared_ptr<Segment> TieredSegmentManager::GetWritableSegment(core::CollectionId collection_id,
                                                                  uint32_t shard_index,
                                                                  size_t required_bytes) {
  return local_->GetWritableSegment(collection_id, shard_index, required_bytes);
}

absl::StatusOr<std::unique_ptr<Segment>> TieredSegmentManager::MakeSegment(
    core::CollectionId collection_id, uint32_t shard_index) {
  RETURN_IF_ERROR(EnsureCollectionIsLocal(collection_id));
  return local_->MakeSegment(collection_id, shard_index);
}

absl::Status TieredSegmentManager::AddSegments(std::vector<std::unique_ptr<Segment>> segments) {
  for (const auto& segment : segments) {
    RETURN_IF_ERROR(EnsureCollectionIsLocal(segment->GetCollectionId()));
  }
  return local_->AddSegments(std::move(segments));
}

absl::Status TieredSegmentManager::EnsureCollectionIsLocal(core::CollectionId collection_id) {
  if (!local_->GetCollectionSegments(collection_id).empty()) return absl::OkStatus();
  const auto status = GetAnySegment(GetCollectionSegments(collection_id)).status();
  // The local store gives the error for a collection without segments.
  return absl::IsNotFound(status) ? absl::OkStatus() : status;
}

void TieredSegmentManager::RunTTLSweepLoop(const std::atomic<bool>& shutdown) {
  local_->RunTTLSweepLoop(shutdown);
}

// ============================================================================
// Management
// ============================================================================

absl::Status TieredSegmentManager::LoadAllSegments() {
  // 1. Load local segments
  RETURN_IF_ERROR(local_->LoadAllSegments());

  // 2. Discover remote segments from the manifest. The local segments work
  //    without it, and the next upload reads it again.
  if (auto status = LoadManifest(); !status.ok()) {
    common::Logger::Instance().Warn(
        "Cannot read the segment manifest '{}': {}. The segments that are only in object storage "
        "are missing until the next upload reads it.",
        ManifestKey(), status.message());
  }

  // 3. Re-drive segments that are FLUSHED locally but missing from the remote
  //    manifest: their original upload never reached the cold tier.
  RedriveUnuploadedSegments();

  return absl::OkStatus();
}

std::vector<core::SegmentId> TieredSegmentManager::GetCollectionSegments(
    core::CollectionId collection_id) const {
  return WithRemoteSegments(
      local_->GetCollectionSegments(collection_id),
      [&](const RemoteSegmentInfo& info) { return info.collection_id == collection_id; });
}

std::vector<core::SegmentId> TieredSegmentManager::GetShardSegments(
    core::CollectionId collection_id, uint32_t shard_index) const {
  return WithRemoteSegments(
      local_->GetShardSegments(collection_id, shard_index), [&](const RemoteSegmentInfo& info) {
        return info.collection_id == collection_id && info.shard_index == shard_index;
      });
}

std::vector<core::SegmentId> TieredSegmentManager::WithRemoteSegments(
    std::vector<core::SegmentId> ids,
    absl::FunctionRef<bool(const RemoteSegmentInfo&)> matches) const {
  const absl::flat_hash_set<core::SegmentId> local_ids(ids.begin(), ids.end());

  std::shared_lock lock(remote_mutex_);
  for (const auto& [seg_key, info] : remote_segments_) {
    const auto id = core::MakeSegmentId(seg_key);
    if (matches(info) && !local_ids.contains(id)) ids.push_back(id);
  }
  return ids;
}

std::vector<ISegmentStore::SegmentSummary> TieredSegmentManager::ListSegments() const {
  auto summaries = local_->ListSegments();
  absl::flat_hash_set<uint64_t> local_ids;
  local_ids.reserve(summaries.size());
  for (const auto& summary : summaries) local_ids.insert(core::ToUInt64(summary.segment_id));

  std::shared_lock lock(remote_mutex_);
  for (const auto& [id, info] : remote_segments_) {
    if (local_ids.contains(id)) continue;
    summaries.push_back({.segment_id = core::MakeSegmentId(id),
                         .collection_id = info.collection_id,
                         .shard_index = info.shard_index,
                         .vectors = info.vector_count,
                         .version = info.version,
                         .first_version = info.first_version,
                         .only_remote = true});
  }
  return summaries;
}

size_t TieredSegmentManager::GetSegmentCount() const {
  auto local_count = local_->GetSegmentCount();
  std::shared_lock lock(remote_mutex_);
  // Count remote segments not loaded locally
  size_t remote_only = 0;
  for (const auto& [seg_key, _] : remote_segments_) {
    if (!local_->GetSegment(static_cast<core::SegmentId>(seg_key)).ok()) {
      ++remote_only;
    }
  }
  return local_count + remote_only;
}

void TieredSegmentManager::Clear() {
  local_->Clear();
  std::unique_lock lock(remote_mutex_);
  remote_segments_.clear();
}

}  // namespace gvdb::storage
