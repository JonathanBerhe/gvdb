// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "storage/segment/segment_manager.h"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <iterator>
#include <mutex>
#include <ranges>
#include <system_error>
#include <thread>
#include <utility>

#include "absl/strings/str_cat.h"
#include "common/file_util.h"
#include "common/logger.h"
#include "common/stop_wait.h"
#include "core/config.h"
#include "core/status.h"

namespace gvdb::storage {

namespace {

// The first id that a store gives to its own segments in this run. A store
// cannot always read the ids that it gave before: the disk can be new, or the
// object store can be down. So the first id comes from the clock, and it is
// higher than the ids of the runs before. The limit keeps one billion ids
// free when the clock is wrong.
uint32_t FirstSegmentIdOfThisRun() {
  using std::chrono::seconds;
  using std::chrono::system_clock;
  constexpr auto kStart = std::chrono::sys_days{std::chrono::January / 1 / 2026};
  const int64_t age = std::chrono::duration_cast<seconds>(system_clock::now() - kStart).count();
  return core::kFirstStoreSegmentId +
         static_cast<uint32_t>(std::clamp<int64_t>(age, 0, 1'000'000'000));
}

// The type, dimension and metric of the segment, with the default
// parameters of the index type.
core::IndexConfig DefaultIndexConfig(const Segment& segment) {
  core::IndexConfig config;
  config.index_type = segment.GetIndexType();
  config.dimension = segment.GetDimension();
  config.metric_type = segment.GetMetric();
  return config;
}

// Reads the index file of a segment into `index` and makes sure that the
// result fits the segment.
absl::Status ReadIndexFile(const std::string& path, const Segment& segment,
                           core::IVectorIndex& index) {
  // The sizes in a damaged file can make an allocation throw.
  try {
    RETURN_IF_ERROR(index.Deserialize(path));
  } catch (const std::exception& e) {
    return absl::DataLossError(e.what());
  }
  if (index.GetVectorCount() != segment.GetVectorCount() ||
      index.GetDimension() != segment.GetDimension() ||
      index.GetMetricType() != segment.GetMetric()) {
    return absl::DataLossError(absl::StrCat(
        "the index has ", index.GetVectorCount(), " vectors of dimension ", index.GetDimension(),
        ", the segment has ", segment.GetVectorCount(), " of dimension ", segment.GetDimension()));
  }
  return absl::OkStatus();
}

}  // namespace

SegmentManager::SegmentManager(std::string base_path, core::IIndexFactory* index_factory,
                               size_t max_segment_size, GrowingSegments growing)
    : base_path_(std::move(base_path)),
      index_factory_(index_factory),
      next_segment_id_(FirstSegmentIdOfThisRun()),
      max_segment_size_(max_segment_size),
      growing_(growing) {
  // Create base directory if it doesn't exist
  std::filesystem::create_directories(base_path_);
  if (growing_ == GrowingSegments::kKeep) {
    log_sync_thread_ = std::thread([this] { RunLogSyncLoop(); });
  }
}

SegmentManager::~SegmentManager() {
  if (!log_sync_thread_.joinable()) return;
  {
    std::scoped_lock lock(log_sync_mutex_);
    stop_log_sync_ = true;
  }
  log_sync_wakeup_.notify_all();
  log_sync_thread_.join();
  SyncLogs();
}

// ========== Logs of growing segments ==========

absl::Status SegmentManager::StartLog(Segment& segment) {
  RETURN_IF_ERROR(WriteLog(segment));
  RETURN_IF_ERROR(ActivateLog(segment));
  const auto log = segment.GetLog();
  return log != nullptr ? log->Sync() : absl::OkStatus();
}

absl::Status SegmentManager::WriteLog(Segment& segment) {
  if (growing_ == GrowingSegments::kForget || segment.GetState() != core::SegmentState::GROWING) {
    return absl::OkStatus();
  }
  const std::string segment_path = GetSegmentPath(segment.GetId());
  std::error_code ec;
  std::filesystem::create_directories(segment_path, ec);
  if (ec) {
    return absl::InternalError(
        absl::StrCat("Cannot create the folder ", segment_path, ": ", ec.message()));
  }
  RETURN_IF_ERROR(common::SyncDirectory(base_path_));
  return segment.StartLog(segment_path + "/wal.log.new");
}

absl::Status SegmentManager::ActivateLog(Segment& segment) {
  const auto log = segment.GetLog();
  if (log == nullptr) return absl::OkStatus();
  const std::string segment_path = GetSegmentPath(segment.GetId());
  RETURN_IF_ERROR(log->Rename(segment_path + "/wal.log"));
  // A load takes flushed files before a log. If the folder has the files of
  // an older segment, they must not win.
  std::error_code ec;
  std::filesystem::remove(segment_path + "/metadata.txt", ec);
  if (ec) {
    return absl::InternalError(
        absl::StrCat("Cannot delete the old files in ", segment_path, ": ", ec.message()));
  }
  return absl::OkStatus();
}

void SegmentManager::DiscardLog(Segment& segment) {
  segment.DeleteLog();
  const std::string segment_path = GetSegmentPath(segment.GetId());
  std::error_code ec;
  // A write that failed leaves a part of the log.
  std::filesystem::remove(segment_path + "/wal.log.new", ec);
  // Deletes only an empty folder.
  std::filesystem::remove(segment_path, ec);
}

void SegmentManager::SyncLogs() {
  // A sync can take long, so it runs without the lock.
  std::vector<std::shared_ptr<SegmentLog>> logs;
  {
    std::shared_lock lock(mutex_);
    logs.reserve(segments_.size());
    for (const auto& [id, segment] : segments_) {
      if (auto log = segment->GetLog()) logs.push_back(std::move(log));
    }
  }
  for (const auto& log : logs) {
    if (auto status = log->Sync(); !status.ok()) {
      common::Logger::Instance().Error("A power loss can lose the last changes of a segment: {}",
                                       status.message());
    }
  }
}

void SegmentManager::RunLogSyncLoop() {
  std::unique_lock lock(log_sync_mutex_);
  while (!log_sync_wakeup_.wait_for(lock, kLogSyncInterval, [this] { return stop_log_sync_; })) {
    lock.unlock();
    SyncLogs();
    lock.lock();
  }
}

// ========== Segment Lifecycle ==========

absl::StatusOr<core::SegmentId> SegmentManager::CreateSegment(core::CollectionId collection_id,
                                                              core::Dimension dimension,
                                                              core::MetricType metric) {
  std::unique_lock lock(mutex_);

  // Allocate segment ID
  auto segment_id = AllocateSegmentId();

  // Create segment
  auto segment =
      std::make_unique<Segment>(segment_id, collection_id, dimension, metric, max_segment_size_);
  RETURN_IF_ERROR(StartLog(*segment));

  // Store segment
  segments_[segment_id] = std::move(segment);

  // Add to collection mapping
  collection_segments_[collection_id].push_back(segment_id);

  return segment_id;
}

absl::Status SegmentManager::CreateSegmentWithId(core::SegmentId segment_id,
                                                 core::CollectionId collection_id,
                                                 core::Dimension dimension, core::MetricType metric,
                                                 core::IndexType index_type) {
  std::unique_lock lock(mutex_);

  // Check if segment already exists
  if (segments_.contains(segment_id)) {
    return absl::AlreadyExistsError(
        absl::StrCat("Segment already exists: ", core::ToUInt32(segment_id)));
  }

  // Create segment with provided ID
  auto segment =
      std::make_unique<Segment>(segment_id, collection_id, dimension, metric, max_segment_size_);
  segment->index_type_ = index_type;
  RETURN_IF_ERROR(StartLog(*segment));
  ReserveSegmentIdLocked(segment_id);

  // Store segment
  segments_[segment_id] = std::move(segment);

  // Add to collection mapping
  collection_segments_[collection_id].push_back(segment_id);

  common::Logger::Instance().Info(
      "Created segment {} for collection {} (dimension: {}, metric: {}, "
      "index: {})",
      core::ToUInt32(segment_id), core::ToUInt32(collection_id), dimension,
      static_cast<int>(metric), static_cast<int>(index_type));

  return absl::OkStatus();
}

std::shared_ptr<Segment> SegmentManager::GetSegment(core::SegmentId id) {
  std::shared_lock lock(mutex_);

  auto it = segments_.find(id);
  if (it == segments_.end()) {
    return nullptr;
  }
  return it->second;
}

std::shared_ptr<const Segment> SegmentManager::GetSegment(core::SegmentId id) const {
  std::shared_lock lock(mutex_);

  auto it = segments_.find(id);
  if (it == segments_.end()) {
    return nullptr;
  }
  return it->second;
}

absl::Status SegmentManager::SealSegment(core::SegmentId id,
                                         const core::IndexConfig& index_config) {
  // The build runs without the lock.
  std::shared_ptr<Segment> segment;
  {
    std::shared_lock lock(mutex_);
    auto it = segments_.find(id);
    if (it == segments_.end()) {
      return absl::NotFoundError(absl::StrCat("Segment not found: ", core::ToUInt32(id)));
    }
    segment = it->second;
  }

  // Create index
  auto index_result = index_factory_->CreateIndex(index_config);
  if (!index_result.ok()) {
    return index_result.status();
  }

  // Seal segment (transfers ownership of index to segment)
  return segment->Seal(index_result.value().release());
}

absl::Status SegmentManager::FlushSegment(core::SegmentId id) {
  std::shared_lock lock(mutex_);

  auto it = segments_.find(id);
  if (it == segments_.end()) {
    return absl::NotFoundError(absl::StrCat("Segment not found: ", core::ToUInt32(id)));
  }

  std::string segment_path = GetSegmentPath(id);
  std::filesystem::create_directories(segment_path);
  RETURN_IF_ERROR(common::SyncDirectory(base_path_));

  RETURN_IF_ERROR(it->second->Flush(base_path_));
  it->second->DeleteLog();
  return absl::OkStatus();
}

absl::Status SegmentManager::DropSegment(core::SegmentId id, bool delete_files) {
  std::unique_lock lock(mutex_);

  auto it = segments_.find(id);
  if (it == segments_.end()) {
    return absl::NotFoundError(absl::StrCat("Segment not found: ", core::ToUInt32(id)));
  }

  // Get collection ID for cleanup
  auto collection_id = it->second->GetCollectionId();

  // A segment that is gone must not come back at the next start.
  it->second->DeleteLog();

  // Remove from segments map
  segments_.erase(it);

  // Remove from collection mapping
  auto& coll_segments = collection_segments_[collection_id];
  coll_segments.erase(std::ranges::remove(coll_segments, id).begin(), coll_segments.end());

  const std::string segment_path = GetSegmentPath(id);
  std::error_code ec;
  if (delete_files) {
    std::filesystem::remove_all(segment_path, ec);
    if (ec) {
      return absl::InternalError(absl::StrCat("Failed to delete segment files: ", ec.message()));
    }
  } else {
    // Deletes only an empty folder, the one of a segment that had a log only.
    std::filesystem::remove(segment_path, ec);
  }

  return absl::OkStatus();
}

void SegmentManager::LoadSavedIndex(Segment& segment) {
  const std::string path = GetSegmentPath(segment.GetId()) + "/index.faiss";
  std::error_code ec;
  if (!index_factory_ || segment.GetVectorCount() == 0 || !std::filesystem::exists(path, ec)) {
    return;
  }
  auto index = index_factory_->CreateIndex(DefaultIndexConfig(segment));
  auto status = index.ok() ? ReadIndexFile(path, segment, **index) : index.status();
  if (!status.ok()) {
    common::Logger::Instance().Warn("Cannot use the saved index of segment {}, building it: {}",
                                    core::ToUInt32(segment.GetId()), status.message());
    return;
  }
  // The state is the same as after a rebuild.
  segment.index_ = std::move(*index);
  segment.state_ = core::SegmentState::SEALED;
}

void SegmentManager::RebuildIndexIfMissing(Segment* segment) {
  if (!segment || !index_factory_) return;
  if (segment->GetVectorCount() == 0 || segment->HasIndex()) return;
  // Only sealed/flushed segments are supposed to carry an index; a GROWING
  // segment (e.g. a replicated in-flight one) legitimately has none.
  auto state = segment->GetState();
  if (state != core::SegmentState::SEALED && state != core::SegmentState::FLUSHED) {
    return;
  }

  auto index_result = index_factory_->CreateIndex(DefaultIndexConfig(*segment));
  if (!index_result.ok()) {
    common::Logger::Instance().Warn("Failed to create index for segment {}: {}",
                                    core::ToUInt32(segment->GetId()),
                                    index_result.status().message());
    return;
  }

  // Seal rebuilds the index from the in-memory vectors. Temporarily set
  // state to GROWING so Seal accepts it, then Seal restores SEALED.
  segment->state_ = core::SegmentState::GROWING;
  auto seal_status = segment->Seal(index_result.value().release());
  if (!seal_status.ok()) {
    common::Logger::Instance().Warn("Failed to rebuild index for segment {}: {}",
                                    core::ToUInt32(segment->GetId()), seal_status.message());
  }
}

absl::Status SegmentManager::LoadSegment(core::SegmentId id) {
  // The folder of a segment has the flushed files or the log. It has both
  // when the process stopped after a flush and before the delete of the log.
  // The flushed files are complete then.
  const std::string log_path = GetSegmentPath(id) + "/wal.log";
  const bool flushed = std::filesystem::exists(GetSegmentPath(id) + "/metadata.txt");
  std::unique_ptr<Segment> segment;
  if (!flushed && growing_ == GrowingSegments::kKeep && std::filesystem::exists(log_path)) {
    ASSIGN_OR_RETURN(segment, Segment::LoadFromLog(base_path_, id, max_segment_size_));
  } else {
    ASSIGN_OR_RETURN(segment, Segment::Load(base_path_, id));
    LoadSavedIndex(*segment);
    RebuildIndexIfMissing(segment.get());
    std::error_code ec;
    std::filesystem::remove(log_path, ec);
  }

  std::unique_lock lock(mutex_);

  // Check if already loaded
  if (segments_.contains(id)) {
    return absl::AlreadyExistsError(absl::StrCat("Segment already loaded: ", core::ToUInt32(id)));
  }

  auto collection_id = segment->GetCollectionId();

  ReserveSegmentIdLocked(id);

  // Store segment
  segments_[id] = std::move(segment);

  // Add to collection mapping
  collection_segments_[collection_id].push_back(id);

  return absl::OkStatus();
}

absl::Status SegmentManager::LoadAllSegments() {
  if (!std::filesystem::exists(base_path_)) {
    return absl::OkStatus();  // Nothing to load
  }

  int loaded = 0;
  for (const auto& entry : std::filesystem::directory_iterator(base_path_)) {
    if (!entry.is_directory()) continue;

    std::string dir_name = entry.path().filename().string();
    // Look for directories named "segment_N"
    if (!dir_name.starts_with("segment_")) continue;

    // The process can stop before a segment with this log is in the store.
    std::error_code ec;
    if (std::filesystem::remove(entry.path() / "wal.log.new", ec) &&
        std::filesystem::is_empty(entry.path(), ec)) {
      std::filesystem::remove(entry.path(), ec);
      continue;
    }

    try {
      uint32_t seg_id_raw = std::stoul(dir_name.substr(8));
      auto seg_id = static_cast<core::SegmentId>(seg_id_raw);

      // Skip if already loaded
      {
        std::shared_lock lock(mutex_);
        if (segments_.contains(seg_id)) continue;
      }

      auto status = LoadSegment(seg_id);
      if (status.ok()) {
        loaded++;
      } else {
        common::Logger::Instance().Warn("Failed to load segment {}: {}", seg_id_raw,
                                        status.message());
      }
    } catch (const std::exception& e) {
      common::Logger::Instance().Warn("Skipping directory '{}': {}", dir_name, e.what());
    }
  }

  if (loaded > 0) {
    common::Logger::Instance().Info("Recovered {} segments from {}", loaded, base_path_);
  }

  return absl::OkStatus();
}

absl::Status SegmentManager::AddReplicatedSegment(std::unique_ptr<Segment> segment) {
  if (!segment) {
    return absl::InvalidArgumentError("Segment is null");
  }

  const auto id = segment->GetId();
  return ReplaceSegment(std::move(segment), [&]() -> absl::Status {
    if (!segments_.contains(id)) return absl::OkStatus();
    return absl::AlreadyExistsError(absl::StrCat("Segment already exists: ", core::ToUInt32(id)));
  });
}

absl::Status SegmentManager::ReplaceSegment(std::unique_ptr<Segment> copy,
                                            absl::FunctionRef<absl::Status()> check) {
  if (!copy) {
    return absl::InvalidArgumentError("Segment is null");
  }
  const std::shared_ptr<Segment> segment = std::move(copy);
  const auto id = segment->GetId();
  const auto collection_id = segment->GetCollectionId();

  // Segments arriving from restore staging (SegmentExporter::Import) or a
  // sealed-layout deserialization carry vectors but no live index; without a
  // rebuild every search against them fails with "has no index".
  RebuildIndexIfMissing(segment.get());

  // The log of a large segment takes time, so the store writes it without the
  // lock that the searches need.
  std::scoped_lock install_lock(install_mutex_);
  if (auto status = WriteLog(*segment); !status.ok()) {
    DiscardLog(*segment);
    return status;
  }
  {
    std::unique_lock lock(mutex_);
    const auto old = segments_.find(id);
    const auto activate = [&] { return ActivateLog(*segment); };
    auto status = check();
    if (status.ok()) {
      status = old != segments_.end() ? old->second->HandOverLog(activate) : activate();
    }
    if (!status.ok()) {
      DiscardLog(*segment);
      return status;
    }

    if (segment->GetLog() == nullptr) {
      // The files on disk are the ones of the old segment. After a restart,
      // this node must not have old content, so it gets the copy again.
      std::error_code ec;
      std::filesystem::remove(GetSegmentPath(id) + "/metadata.txt", ec);
      std::filesystem::remove(GetSegmentPath(id) + "/wal.log", ec);
    }
    if (old != segments_.end()) {
      old->second = segment;
    } else {
      ReserveSegmentIdLocked(id);
      segments_[id] = segment;
      collection_segments_[collection_id].push_back(id);
    }
  }

  common::Logger::Instance().Info("Installed a copy of segment {} of collection {}",
                                  core::ToUInt32(id), core::ToUInt32(collection_id));
  const auto log = segment->GetLog();
  return log != nullptr ? log->Sync() : absl::OkStatus();
}

// ========== Data Operations ==========

absl::Status SegmentManager::WriteVectors(core::SegmentId segment_id,
                                          const std::vector<core::Vector>& vectors,
                                          const std::vector<core::VectorId>& ids) {
  std::shared_lock lock(mutex_);

  auto it = segments_.find(segment_id);
  if (it == segments_.end()) {
    return absl::NotFoundError(absl::StrCat("Segment not found: ", core::ToUInt32(segment_id)));
  }

  return it->second->AddVectors(vectors, ids);
}

absl::StatusOr<core::SearchResult> SegmentManager::SearchCollection(
    core::CollectionId collection_id, const core::Vector& query, int k) const {
  std::shared_lock lock(mutex_);

  // Get all segments for collection
  auto coll_it = collection_segments_.find(collection_id);
  if (coll_it == collection_segments_.end()) {
    return absl::NotFoundError(
        absl::StrCat("Collection not found: ", core::ToUInt32(collection_id)));
  }

  const auto& segment_ids = coll_it->second;
  if (segment_ids.empty()) {
    return core::SearchResult{};  // Empty result
  }

  // Search each segment and merge results
  core::SearchResult result;
  auto& all_results = result.entries;

  for (const auto& segment_id : segment_ids) {
    auto it = segments_.find(segment_id);
    if (it == segments_.end()) {
      continue;  // Skip missing segments
    }

    // Search sealed, flushed, and growing segments (for real-time queries)
    // Skip only DROPPED segments
    if (it->second->GetState() == core::SegmentState::DROPPED) {
      continue;
    }

    // A result without the vectors of this segment would look complete.
    ASSIGN_OR_RETURN(const auto search_result, it->second->Search(query, k));
    all_results.insert(all_results.end(), search_result.entries.begin(),
                       search_result.entries.end());
    result.ExpireAt(search_result.expires_at);
  }

  // Sort by distance and take top k
  std::partial_sort(
      all_results.begin(), all_results.begin() + std::min(k, static_cast<int>(all_results.size())),
      all_results.end(), [](const core::SearchResultEntry& a, const core::SearchResultEntry& b) {
        return a.distance < b.distance;
      });

  // Keep only top k
  if (all_results.size() > static_cast<size_t>(k)) {
    all_results.resize(k);
  }
  return result;
}

// ========== Management ==========

std::vector<core::SegmentId> SegmentManager::GetCollectionSegments(
    core::CollectionId collection_id) const {
  std::shared_lock lock(mutex_);

  auto it = collection_segments_.find(collection_id);
  if (it == collection_segments_.end()) {
    return {};
  }
  return it->second;
}

std::vector<core::SegmentId> SegmentManager::GetShardSegments(core::CollectionId collection_id,
                                                              uint32_t shard_index) const {
  std::shared_lock lock(mutex_);
  return ShardSegmentsLocked(collection_id, shard_index);
}

std::vector<core::SegmentId> SegmentManager::ShardSegmentsLocked(core::CollectionId collection_id,
                                                                 uint32_t shard_index) const {
  std::vector<core::SegmentId> ids;
  const auto collection = collection_segments_.find(collection_id);
  if (collection == collection_segments_.end()) return ids;
  std::ranges::copy_if(collection->second, std::back_inserter(ids), [&](core::SegmentId id) {
    const auto it = segments_.find(id);
    return it != segments_.end() && it->second->GetShardIndex() == shard_index;
  });
  return ids;
}

std::vector<ISegmentStore::SegmentSummary> SegmentManager::ListSegments() const {
  std::shared_lock lock(mutex_);
  std::vector<SegmentSummary> summaries;
  summaries.reserve(segments_.size());
  for (const auto& [id, segment] : segments_) {
    summaries.push_back({.segment_id = id,
                         .collection_id = segment->GetCollectionId(),
                         .shard_index = segment->GetShardIndex(),
                         .vectors = segment->GetVectorCount(),
                         .version = segment->GetVersion()});
  }
  return summaries;
}

size_t SegmentManager::GetSegmentCount() const {
  std::shared_lock lock(mutex_);
  return segments_.size();
}

void SegmentManager::Clear() {
  std::unique_lock lock(mutex_);
  segments_.clear();
  collection_segments_.clear();
  next_segment_id_ = FirstSegmentIdOfThisRun();
}

// ========== Private Methods ==========

// ========== Active Segment Rotation ==========

void SegmentManager::SetSealCallback(SealCallback callback) {
  std::unique_lock lock(mutex_);
  seal_callback_ = std::move(callback);
}

std::shared_ptr<Segment> SegmentManager::GetWritableSegment(core::CollectionId collection_id,
                                                            uint32_t shard_index,
                                                            size_t required_bytes) {
  std::unique_lock lock(mutex_);

  const auto accepts_batch = [required_bytes](const Segment& segment) {
    return segment.CanAcceptWrites() && (required_bytes == 0 || segment.CanFit(required_bytes));
  };
  // The newest segment of the shard that has room for the batch, or null.
  const auto find_writable = [&]() -> std::shared_ptr<Segment> {
    for (const auto id : std::views::reverse(ShardSegmentsLocked(collection_id, shard_index))) {
      const auto& segment = segments_.at(id);
      if (accepts_batch(*segment)) return segment;
    }
    return nullptr;
  };
  if (auto segment = find_writable()) return segment;

  // No writable segment: need to rotate.
  if (seal_callback_) {
    // The callback runs without the lock, so another thread can drop a
    // segment of this list before its turn.
    for (const auto id : ShardSegmentsLocked(collection_id, shard_index)) {
      auto it = segments_.find(id);
      if (it == segments_.end()) continue;
      const auto& segment = *it->second;
      if (segment.GetState() == core::SegmentState::GROWING && segment.GetVectorCount() > 0 &&
          !accepts_batch(segment)) {
        const auto index_type = segment.GetIndexType();
        lock.unlock();
        seal_callback_(id, index_type);
        lock.lock();
      }
    }
  }

  // Another thread can drop the collection or make a writable segment while
  // the callback runs.
  if (auto segment = find_writable()) return segment;

  // Create new GROWING segment
  std::shared_ptr<Segment> new_seg = MakeSegmentLocked(collection_id, shard_index);
  if (new_seg == nullptr) return nullptr;
  if (auto status = StartLog(*new_seg); !status.ok()) {
    common::Logger::Instance().Error("Cannot make a new segment for collection {}: {}",
                                     core::ToUInt32(collection_id), status.message());
    return nullptr;
  }
  segments_[new_seg->GetId()] = new_seg;
  collection_segments_[collection_id].push_back(new_seg->GetId());

  common::Logger::Instance().Info(
      "Rotated: created new segment {} for collection {} shard {} (dim={}, metric={})",
      core::ToUInt32(new_seg->GetId()), core::ToUInt32(collection_id), shard_index,
      new_seg->GetDimension(), static_cast<int>(new_seg->GetMetric()));

  return new_seg;
}

std::unique_ptr<Segment> SegmentManager::MakeSegmentLocked(core::CollectionId collection_id,
                                                           uint32_t shard_index) {
  const auto collection = collection_segments_.find(collection_id);
  if (collection == collection_segments_.end() || collection->second.empty()) return nullptr;
  // Any segment of the collection has the configuration for the new one.
  const auto& model = *segments_.at(collection->second.front());
  auto segment = std::make_unique<Segment>(AllocateSegmentId(), collection_id, model.GetDimension(),
                                           model.GetMetric(), max_segment_size_);
  segment->shard_index_ = shard_index;
  segment->index_type_ = model.GetIndexType();
  return segment;
}

absl::StatusOr<std::unique_ptr<Segment>> SegmentManager::MakeSegment(
    core::CollectionId collection_id, uint32_t shard_index) {
  std::unique_lock lock(mutex_);
  auto segment = MakeSegmentLocked(collection_id, shard_index);
  if (segment == nullptr) {
    return absl::NotFoundError(
        absl::StrCat("No segment of collection ", core::ToUInt32(collection_id)));
  }
  return segment;
}

absl::Status SegmentManager::AddSegments(std::vector<std::unique_ptr<Segment>> added) {
  const std::vector<std::shared_ptr<Segment>> segments(std::make_move_iterator(added.begin()),
                                                       std::make_move_iterator(added.end()));
  const auto discard = [&](absl::Status status) {
    for (const auto& segment : segments) DiscardLog(*segment);
    return status;
  };

  // The logs of large segments take time, so the store writes them without
  // the lock that the searches need.
  for (const auto& segment : segments) {
    if (auto status = WriteLog(*segment); !status.ok()) return discard(status);
    if (const auto log = segment->GetLog()) {
      if (auto status = log->Sync(); !status.ok()) return discard(status);
    }
  }

  SealCallback seal;
  {
    std::unique_lock lock(mutex_);
    for (const auto& segment : segments) {
      const auto collection = collection_segments_.find(segment->GetCollectionId());
      if (collection == collection_segments_.end() || collection->second.empty()) {
        return discard(absl::NotFoundError(absl::StrCat("Collection ",
                                                        core::ToUInt32(segment->GetCollectionId()),
                                                        " does not exist any more")));
      }
    }
    for (const auto& segment : segments) {
      if (auto status = ActivateLog(*segment); !status.ok()) return discard(status);
    }
    for (const auto& segment : segments) {
      segments_[segment->GetId()] = segment;
      collection_segments_[segment->GetCollectionId()].push_back(segment->GetId());
    }
    seal = seal_callback_;
  }

  if (!seal) return absl::OkStatus();
  for (auto it = segments.begin(); it != segments.end(); ++it) {
    const auto& segment = **it;
    const bool full = std::any_of(std::next(it), segments.end(), [&](const auto& later) {
      return later->GetCollectionId() == segment.GetCollectionId() &&
             later->GetShardIndex() == segment.GetShardIndex();
    });
    if (full) seal(segment.GetId(), segment.GetIndexType());
  }
  return absl::OkStatus();
}

std::vector<core::SegmentId> SegmentManager::GetAllSegmentIds() const {
  std::shared_lock lock(mutex_);
  return segments_ | std::views::keys | std::ranges::to<std::vector>();
}

void SegmentManager::RunTTLSweepLoop(const std::atomic<bool>& shutdown) {
  common::Logger::Instance().Info("TTL sweep loop started");
  while (!shutdown.load(std::memory_order_relaxed)) {
    if (common::SleepUnlessStopped(shutdown,
                                   std::chrono::seconds(Segment::kTTLSweepIntervalSeconds))) {
      break;
    }

    auto all_seg_ids = GetAllSegmentIds();
    for (auto seg_id : all_seg_ids) {
      auto seg = GetSegment(seg_id);
      if (!seg || seg->GetState() != core::SegmentState::GROWING) continue;
      size_t swept = seg->SweepExpired();
      if (swept > 0) {
        common::Logger::Instance().Info("TTL sweep: deleted {} expired vectors from segment {}",
                                        swept, core::ToUInt32(seg_id));
      }
    }
  }
  common::Logger::Instance().Info("TTL sweep loop stopped");
}

core::SegmentId SegmentManager::AllocateSegmentId() {
  return core::MakeSegmentId(next_segment_id_++);
}

core::SegmentId SegmentManager::NewSegmentId() {
  std::unique_lock lock(mutex_);
  return AllocateSegmentId();
}

void SegmentManager::ReserveSegmentId(core::SegmentId id) {
  std::unique_lock lock(mutex_);
  ReserveSegmentIdLocked(id);
}

void SegmentManager::ReserveSegmentIdLocked(core::SegmentId id) {
  next_segment_id_ = std::max(next_segment_id_, core::ToUInt32(id) + 1);
}

std::string SegmentManager::GetSegmentPath(core::SegmentId id) const {
  return absl::StrCat(base_path_, "/segment_", core::ToUInt32(id));
}

}  // namespace gvdb::storage
