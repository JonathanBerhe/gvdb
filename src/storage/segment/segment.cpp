// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Segment: construction, writes, deletes, metadata, TTL, upsert, sealing
// and accessors. segment_search.cpp holds the searches and
// segment_io.cpp the disk and wire formats.

#include "storage/segment/segment.h"
#include <algorithm>
#include <chrono>
#include <functional>
#include <iterator>
#include <limits>
#include <mutex>
#include <utility>
#include "absl/cleanup/cleanup.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/strings/str_cat.h"
#include "common/logger.h"
#include "common/random.h"
#include "core/status.h"

namespace gvdb::storage {

Segment::Segment(core::SegmentId id, core::CollectionId collection_id, core::Dimension dimension,
                 core::MetricType metric, size_t max_segment_size)
    : id_(id),
      collection_id_(collection_id),
      shard_index_(core::ShardIndexOfSegment(collection_id, id)),
      dimension_(dimension),
      metric_(metric),
      max_segment_size_(max_segment_size) {}

core::SegmentId Segment::NewId() {
  return core::MakeSegmentId(core::kFirstStoreSegmentId | common::RandomNumber());
}

// ========== Data Operations ==========

int64_t Segment::NowEpochSeconds() {
  return std::chrono::duration_cast<std::chrono::seconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

absl::Status Segment::AddVectors(const std::vector<core::Vector>& vectors,
                                 const std::vector<core::VectorId>& ids,
                                 const std::unordered_map<uint64_t, int64_t>& expiry_entries) {
  return Add(vectors, ids, {}, nullptr, expiry_entries);
}

absl::Status Segment::AddVectorsWithMetadata(
    const std::vector<core::Vector>& vectors, const std::vector<core::VectorId>& ids,
    const std::vector<core::Metadata>& metadata,
    const std::unordered_map<uint64_t, int64_t>& expiry_entries) {
  return AddVectorsWithSparse(vectors, ids, metadata, {}, expiry_entries);
}

absl::Status Segment::AddVectorsWithSparse(
    const std::vector<core::Vector>& vectors, const std::vector<core::VectorId>& ids,
    const std::vector<core::Metadata>& metadata,
    const std::unordered_map<uint64_t, core::SparseVector>& sparse,
    const std::unordered_map<uint64_t, int64_t>& expiry_entries) {
  if (metadata.size() != vectors.size()) {
    return absl::InvalidArgumentError("Metadata size must match vector count");
  }
  return Add(vectors, ids, metadata, &sparse, expiry_entries);
}

absl::Status Segment::Add(const std::vector<core::Vector>& vectors,
                          const std::vector<core::VectorId>& ids,
                          std::span<const core::Metadata> metadata, const SparseVectorMap* sparse,
                          const ExpiryMap& expiry_entries) {
  std::unique_lock lock(mutex_);

  // Validate state
  if (state_ != core::SegmentState::GROWING) {
    return absl::FailedPreconditionError(absl::StrCat("Cannot add vectors to segment in state: ",
                                                      std::to_underlying(state_.load())));
  }

  // Validate inputs
  RETURN_IF_ERROR(ValidateVectors(vectors, ids));
  RETURN_IF_ERROR(ValidateMetadataList(metadata));

  // Check if segment would exceed size limit. The size of the metadata is a
  // rough, conservative estimate.
  size_t additional_size = metadata.size() * kMetadataBytesEstimate;
  for (const auto& vec : vectors) {
    additional_size += vec.byte_size();
  }

  if (memory_usage_ + additional_size > max_segment_size_) {
    return absl::ResourceExhaustedError(absl::StrCat("Segment ", core::ToUInt64(id_),
                                                     " would exceed max size ", max_segment_size_));
  }

  // For a client, an expired vector does not exist. When its id comes back
  // before the sweep, the old vector and its expiry time must go first.
  std::vector<core::VectorId> expired;
  const int64_t now = NowEpochSeconds();
  std::ranges::copy_if(ids, std::back_inserter(expired),
                       [&](core::VectorId id) { return IsExpired(core::ToUInt64(id), now); });
  if (!expired.empty()) {
    RETURN_IF_ERROR(CommitUnlocked({.kind = SegmentChangeKind::kDelete, .ids = expired}));
  }

  return CommitUnlocked({.kind = SegmentChangeKind::kAdd,
                         .ids = ids,
                         .vectors = vectors,
                         .metadata = metadata,
                         .sparse = sparse,
                         .expiry = &expiry_entries});
}

// ========== Changes ==========

namespace {
constexpr unsigned kRandomVersionBits = 22;
}  // namespace

uint64_t Segment::VersionAt(std::chrono::system_clock::time_point time) {
  const auto since_epoch =
      std::chrono::duration_cast<std::chrono::milliseconds>(time.time_since_epoch());
  return static_cast<uint64_t>(since_epoch.count()) << kRandomVersionBits;
}

uint64_t Segment::NextVersion(uint64_t version, std::chrono::system_clock::time_point now) {
  // The time in milliseconds, and then random bits. Two nodes can change their
  // copies of a segment at the same time, for example around a failover, and
  // the versions must differ then.
  const uint64_t random = common::RandomNumber();
  const uint64_t by_time = VersionAt(now) | (random >> (64U - kRandomVersionBits));
  // The last change can be from the same millisecond, or from a node whose
  // clock is ahead.
  constexpr uint64_t kLargestStep = 1U << 16U;
  return std::max(by_time, version + 1 + (random % kLargestStep));
}

absl::Status Segment::CommitUnlocked(SegmentChange change) {
  if (change.version == 0) {
    change.version = NextVersion(version_, std::chrono::system_clock::now());
  }
  return CommitAllUnlocked({&change, 1});
}

absl::Status Segment::CommitAllUnlocked(std::span<const SegmentChange> changes) {
  const Content content = flushed_folder_.empty() ? Content::kAll : Content::kChanges;
  if (log_ == nullptr && content == Content::kChanges) {
    ASSIGN_OR_RETURN(log_,
                     WriteLogUnlocked(absl::StrCat(flushed_folder_, "/changes.log"), content));
  }
  if (log_ != nullptr) RETURN_IF_ERROR(log_->Append(changes));
  for (const auto& change : changes) ApplyUnlocked(change);

  if (log_ != nullptr && log_->NeedsRewrite()) {
    const auto old_size = log_->size();
    auto log = WriteLogUnlocked(log_->path(), content);
    if (log.ok()) {
      log_ = std::move(*log);
      common::Logger::Instance().Info("Rewrote the log of segment {}: {} bytes, {} before",
                                      core::ToUInt64(id_), log_->size(), old_size);
    } else {
      // The old log is complete, so the segment continues with it.
      log_->PostponeRewrite();
      common::Logger::Instance().Warn("Cannot rewrite the log of segment {}: {}",
                                      core::ToUInt64(id_), log.status().message());
    }
  }
  return absl::OkStatus();
}

const Segment* Segment::PartWithUnlocked(core::VectorId id) const {
  if (positions_.contains(id) && !changed_.contains(id)) return this;
  if (patch_ != nullptr && patch_->positions_.contains(id)) return patch_.get();
  return nullptr;
}

void Segment::ApplyUnlocked(const SegmentChange& change) {
  version_ = change.version;
  if (first_version_ == 0) first_version_ = change.version;
  if (state_ != core::SegmentState::GROWING) {
    PatchUnlocked(change);
    return;
  }

  hybrid_indexes_.Clear();
  switch (change.kind) {
    case SegmentChangeKind::kAdd:
      if (!change.metadata.empty()) memory_usage_ += change.ids.size() * kMetadataBytesEstimate;
      InsertUnlocked(change);
      break;
    case SegmentChangeKind::kUpsert:
      RemoveUnlocked(change.ids);
      InsertUnlocked(change);
      break;
    case SegmentChangeKind::kDelete:
      RemoveUnlocked(change.ids);
      break;
    case SegmentChangeKind::kSetMetadata:
      // The scalar indexes list the vector under the values of its metadata.
      // Take it out under the old values and add it under the new ones, or a
      // filtered search does not find it by a new value.
      for (size_t i = 0; i < change.ids.size(); ++i) {
        const uint64_t id_uint = core::ToUInt64(change.ids[i]);
        core::Metadata& stored = metadata_map_[id_uint];
        scalar_indexes_.RemoveVector(id_uint, stored);
        stored = change.metadata[i];
        scalar_indexes_.IndexVector(id_uint, stored);
      }
      break;
  }
  vector_count_ = vectors_.size();
}

void Segment::PatchUnlocked(const SegmentChange& change) {
  for (const auto& id : change.ids) {
    const bool first_change = changed_.insert_or_assign(id, change.version).second;
    const auto positions = positions_.find(id);
    if (first_change && positions != positions_.end()) hidden_count_ += positions->second.size();
  }
  if (patch_ == nullptr && !change.vectors.empty()) {
    patch_ = std::make_unique<Segment>(id_, collection_id_, dimension_, metric_,
                                       std::numeric_limits<size_t>::max());
  }
  if (patch_ != nullptr) patch_->ApplyUnlocked(change);
  vector_count_ =
      vectors_.size() - hidden_count_ + (patch_ != nullptr ? patch_->vectors_.size() : 0);
}

void Segment::MergePatchUnlocked() {
  if (changed_.empty()) return;
  std::vector<core::VectorId> changed;
  changed.reserve(changed_.size());
  for (const auto& [id, version] : changed_) changed.push_back(id);
  RemoveUnlocked(changed);
  changed_.clear();
  hidden_count_ = 0;
  if (const auto patch = std::move(patch_); patch != nullptr) {
    patch
        ->VisitVectorsUnlocked(
            SegmentChangeKind::kUpsert, [](core::VectorId) { return false; },
            [&](const SegmentChange& change) {
              InsertUnlocked(change);
              return absl::OkStatus();
            })
        .IgnoreError();
  }
  hybrid_indexes_.Clear();
  vector_count_ = vectors_.size();
}

void Segment::InsertUnlocked(const SegmentChange& change) {
  // An upsert can name an id more than once. Its last vector counts.
  absl::flat_hash_map<uint64_t, size_t> last;
  if (change.kind == SegmentChangeKind::kUpsert) {
    for (size_t i = 0; i < change.ids.size(); ++i) last[core::ToUInt64(change.ids[i])] = i;
  }

  for (size_t i = 0; i < change.ids.size(); ++i) {
    const uint64_t id_uint = core::ToUInt64(change.ids[i]);
    if (!last.empty() && last[id_uint] != i) continue;
    positions_[change.ids[i]].push_back(vectors_.size());
    vectors_.push_back(change.vectors[i]);
    vector_ids_.push_back(change.ids[i]);
    memory_usage_ += change.vectors[i].byte_size();
    if (!change.metadata.empty()) {
      metadata_map_[id_uint] = change.metadata[i];
      scalar_indexes_.IndexVector(id_uint, change.metadata[i]);
    }
  }

  if (change.sparse != nullptr) {
    for (const auto& [id, sparse] : *change.sparse) SetSparseUnlocked(id, sparse);
  }
  if (change.expiry != nullptr) {
    for (const auto& [id, expiry] : *change.expiry) expiry_map_[id] = expiry;
  }
}

void Segment::RemoveUnlocked(std::span<const core::VectorId> ids) {
  for (const auto& id : ids) {
    const auto entry = positions_.find(id);
    if (entry == positions_.end()) continue;
    auto positions = std::move(entry->second);
    positions_.erase(entry);

    const uint64_t id_uint = core::ToUInt64(id);
    if (auto it = metadata_map_.find(id_uint); it != metadata_map_.end()) {
      scalar_indexes_.RemoveVector(id_uint, it->second);
      metadata_map_.erase(it);
    }
    EraseSparseUnlocked(id_uint);
    expiry_map_.erase(id_uint);

    // The last vector takes the place of the vector that goes away. From the
    // back to the front, so that the last vector never has this id.
    std::ranges::sort(positions, std::greater{});
    for (const size_t position : positions) {
      memory_usage_ -= vectors_[position].byte_size();
      if (const size_t last = vectors_.size() - 1; position != last) {
        *std::ranges::find(positions_.at(vector_ids_[last]), last) = position;
        vectors_[position] = std::move(vectors_[last]);
        vector_ids_[position] = vector_ids_[last];
      }
      vectors_.pop_back();
      vector_ids_.pop_back();
    }
  }
}

absl::StatusOr<std::vector<core::Vector>> Segment::ReadVectors(
    const std::vector<core::VectorId>& ids) const {
  std::shared_lock lock(mutex_);

  std::vector<core::Vector> result;
  result.reserve(ids.size());

  for (const auto& query_id : ids) {
    const auto* part = PartWithUnlocked(query_id);
    if (part == nullptr) {
      return absl::NotFoundError(absl::StrCat("Vector ID ", core::ToUInt64(query_id),
                                              " not found in segment ", core::ToUInt64(id_)));
    }
    result.push_back(part->vectors_[part->positions_.at(query_id).front()]);
  }

  return result;
}

Segment::GetVectorsResult Segment::GetVectors(const std::vector<core::VectorId>& ids,
                                              bool include_metadata) const {
  std::shared_lock lock(mutex_);

  GetVectorsResult result;
  result.found_ids.reserve(ids.size());
  result.found_vectors.reserve(ids.size());
  if (include_metadata) {
    result.found_metadata.reserve(ids.size());
  }

  int64_t now = NowEpochSeconds();

  for (const auto& query_id : ids) {
    const uint64_t id_uint = core::ToUInt64(query_id);
    const auto* part = PartWithUnlocked(query_id);
    if (part == nullptr || part->IsExpired(id_uint, now)) {
      result.not_found_ids.push_back(query_id);
      continue;
    }
    result.found_ids.push_back(query_id);
    result.found_vectors.push_back(part->vectors_[part->positions_.at(query_id).front()]);
    if (include_metadata) {
      const auto metadata = part->metadata_map_.find(id_uint);
      result.found_metadata.push_back(metadata == part->metadata_map_.end() ? core::Metadata{}
                                                                            : metadata->second);
    }
  }

  return result;
}

std::vector<core::VectorId> Segment::HeldIds(const std::unordered_set<uint64_t>& ids) const {
  std::shared_lock lock(mutex_);

  const int64_t now = NowEpochSeconds();
  std::vector<core::VectorId> held;
  for (const uint64_t id : ids) {
    const auto* part = PartWithUnlocked(core::MakeVectorId(id));
    if (part != nullptr && !part->IsExpired(id, now)) held.push_back(core::MakeVectorId(id));
  }
  return held;
}

absl::StatusOr<Segment::DeleteVectorsResult> Segment::DeleteVectorsUnlocked(
    const std::vector<core::VectorId>& ids) {
  // Each id counts once, also when the call has it two times.
  DeleteVectorsResult result;
  std::vector<core::VectorId> held;
  absl::flat_hash_set<core::VectorId> seen;
  for (const auto& id : ids) {
    if (!seen.insert(id).second) continue;
    (PartWithUnlocked(id) != nullptr ? held : result.not_found_ids).push_back(id);
  }
  if (!held.empty()) {
    RETURN_IF_ERROR(CommitUnlocked({.kind = SegmentChangeKind::kDelete, .ids = held}));
  }
  result.deleted_count = held.size();
  return result;
}

absl::StatusOr<Segment::DeleteVectorsResult> Segment::DeleteVectors(
    const std::vector<core::VectorId>& ids) {
  std::unique_lock lock(mutex_);
  return DeleteVectorsUnlocked(ids);
}

absl::Status Segment::UpdateMetadata(core::VectorId id, const core::Metadata& metadata,
                                     bool merge) {
  std::unique_lock lock(mutex_);

  const auto* part = PartWithUnlocked(id);
  if (part == nullptr) {
    return absl::NotFoundError(absl::StrCat("Vector ID ", core::ToUInt64(id),
                                            " not found in segment ", core::ToUInt64(id_)));
  }

  // A merge updates the existing fields and adds the new ones.
  const uint64_t id_uint = core::ToUInt64(id);
  core::Metadata updated = metadata;
  if (merge) {
    if (auto it = part->metadata_map_.find(id_uint); it != part->metadata_map_.end()) {
      updated.insert(it->second.begin(), it->second.end());
    }
  }
  // A merge can have too many fields although each part has not.
  RETURN_IF_ERROR(core::ValidateMetadata(updated));

  if (state_ == core::SegmentState::GROWING) {
    return CommitUnlocked(
        {.kind = SegmentChangeKind::kSetMetadata, .ids = {&id, 1}, .metadata = {&updated, 1}});
  }

  // The base does not change, so the whole vector goes to the patch.
  const core::Vector vector = part->vectors_[part->positions_.at(id).front()];
  SparseVectorMap sparse;
  if (auto it = part->sparse_vectors_.find(id_uint); it != part->sparse_vectors_.end()) {
    sparse.insert(*it);
  }
  ExpiryMap expiry;
  if (auto it = part->expiry_map_.find(id_uint); it != part->expiry_map_.end()) {
    expiry.insert(*it);
  }
  return CommitUnlocked({.kind = SegmentChangeKind::kUpsert,
                         .ids = {&id, 1},
                         .vectors = {&vector, 1},
                         .metadata = {&updated, 1},
                         .sparse = &sparse,
                         .expiry = &expiry});
}

// ========== Sparse Vectors ==========

void Segment::SetSparseUnlocked(uint64_t id, core::SparseVector sparse) {
  EraseSparseUnlocked(id);
  memory_usage_ += sparse.byte_size();
  sparse_vectors_.emplace(id, std::move(sparse));
}

void Segment::EraseSparseUnlocked(uint64_t id) {
  auto it = sparse_vectors_.find(id);
  if (it == sparse_vectors_.end()) return;
  memory_usage_ -= it->second.byte_size();
  sparse_vectors_.erase(it);
}

// ========== TTL ==========

std::vector<core::VectorId> Segment::ExpiredUnlocked() const {
  const int64_t now = NowEpochSeconds();
  std::vector<core::VectorId> expired;
  for (const auto& [vid, expiry] : expiry_map_) {
    const auto id = core::MakeVectorId(vid);
    if (now >= expiry && positions_.contains(id)) expired.push_back(id);
  }
  return expired;
}

size_t Segment::SweepExpired() {
  std::unique_lock lock(mutex_);
  if (state_ != core::SegmentState::GROWING) return 0;

  const auto to_delete = ExpiredUnlocked();
  if (to_delete.empty()) return 0;

  // The other copies of the segment sweep the same vectors, so the version
  // stays the same.
  const auto status = CommitUnlocked(
      {.kind = SegmentChangeKind::kDelete, .ids = to_delete, .version = version_.load()});
  if (!status.ok()) {
    common::Logger::Instance().Error("TTL sweep delete failed for segment {}: {}",
                                     core::ToUInt64(id_), status.message());
    return 0;
  }
  return to_delete.size();
}

// ========== Upsert ==========

absl::StatusOr<Segment::UpsertResult> Segment::UpsertVectors(
    const std::vector<core::Vector>& vectors, const std::vector<core::VectorId>& ids,
    const std::vector<core::Metadata>& metadata,
    const std::unordered_map<uint64_t, core::SparseVector>& sparse,
    const std::unordered_map<uint64_t, int64_t>& expiry_entries) {
  std::unique_lock lock(mutex_);

  RETURN_IF_ERROR(ValidateVectors(vectors, ids));

  if (!metadata.empty() && metadata.size() != vectors.size()) {
    return absl::InvalidArgumentError("Metadata size must match vector count");
  }

  RETURN_IF_ERROR(ValidateMetadataList(metadata));

  // An id that is new and that the call has two times counts as an insert and
  // an update.
  const absl::flat_hash_set<core::VectorId> distinct(ids.begin(), ids.end());
  const auto inserted = static_cast<uint64_t>(std::ranges::count_if(
      distinct, [&](core::VectorId id) { return PartWithUnlocked(id) == nullptr; }));
  if (inserted > 0 && state_ != core::SegmentState::GROWING) {
    return absl::FailedPreconditionError(absl::StrCat("Cannot add vectors to segment in state: ",
                                                      std::to_underlying(state_.load())));
  }

  RETURN_IF_ERROR(CommitUnlocked({.kind = SegmentChangeKind::kUpsert,
                                  .ids = ids,
                                  .vectors = vectors,
                                  .metadata = metadata,
                                  .sparse = &sparse,
                                  .expiry = &expiry_entries}));
  return UpsertResult{.inserted_count = inserted, .updated_count = ids.size() - inserted};
}

absl::StatusOr<core::Metadata> Segment::GetMetadata(core::VectorId id) const {
  std::shared_lock lock(mutex_);

  const uint64_t id_uint = core::ToUInt64(id);
  if (const auto* part = PartWithUnlocked(id);
      part != nullptr && !part->IsExpired(id_uint, NowEpochSeconds())) {
    if (auto it = part->metadata_map_.find(id_uint); it != part->metadata_map_.end()) {
      return it->second;
    }
  }
  return absl::NotFoundError(
      absl::StrCat("Metadata for vector ", id_uint, " not found in segment ", core::ToUInt64(id_)));
}

// ========== State Management ==========

absl::Status Segment::Seal(std::unique_ptr<core::IVectorIndex> index) {
  {
    std::unique_lock lock(mutex_);
    if (state_ != core::SegmentState::GROWING) {
      return absl::FailedPreconditionError(
          absl::StrCat("Cannot seal segment in state: ", std::to_underlying(state_.load())));
    }
    state_ = core::SegmentState::SEALING;
    base_version_ = version_.load();
  }
  absl::Cleanup accept_writes_again = [this] {
    std::unique_lock lock(mutex_);
    state_ = core::SegmentState::GROWING;
    MergePatchUnlocked();
  };
  RETURN_IF_ERROR(BuildIndex(std::move(index)));
  std::move(accept_writes_again).Cancel();
  return absl::OkStatus();
}

absl::Status Segment::BuildMissingIndex(std::unique_ptr<core::IVectorIndex> index) {
  const auto state = GetState();
  if (state == core::SegmentState::GROWING || state == core::SegmentState::SEALING) {
    return absl::FailedPreconditionError(
        absl::StrCat("Segment ", core::ToUInt64(id_), " is not sealed and has no index"));
  }
  return BuildIndex(std::move(index));
}

absl::Status Segment::BuildIndex(std::unique_ptr<core::IVectorIndex> index) {
  if (vectors_.empty()) {
    return absl::FailedPreconditionError(
        absl::StrCat("Cannot seal empty segment ", core::ToUInt64(id_)));
  }

  if (index == nullptr) {
    return absl::InvalidArgumentError("Index pointer is null");
  }

  RETURN_IF_ERROR(index->Build(vectors_, vector_ids_));

  // COMPACTION STRATEGY: Keep vectors in memory for fast compaction
  // Memory overhead: 2x (vectors + index both in RAM)
  // Trade-off: Optimized for 4GB pods with fast compaction requirements

  std::unique_lock lock(mutex_);
  index_ = std::move(index);
  state_ = core::SegmentState::SEALED;
  return absl::OkStatus();
}

std::vector<core::VectorId> Segment::GetAllVectorIds() const {
  std::shared_lock lock(mutex_);
  if (changed_.empty()) return vector_ids_;
  std::vector<core::VectorId> ids;
  ids.reserve(vector_count_);
  std::ranges::copy_if(vector_ids_, std::back_inserter(ids),
                       [&](core::VectorId id) { return !changed_.contains(id); });
  if (patch_ != nullptr) std::ranges::copy(patch_->vector_ids_, std::back_inserter(ids));
  return ids;
}

// ========== Accessors ==========

void Segment::SetCollectionIdForRestore(core::CollectionId collection_id) {
  // Mutates a member that's normally immutable post-construction. Only
  // the restore path uses this: see the header for the precondition.
  std::unique_lock lock(mutex_);
  collection_id_ = collection_id;
  if (version_ == 0) return;
  version_ = NextVersion(version_, std::chrono::system_clock::now());
  first_version_ = version_.load();
  base_version_ = version_.load();
  if (changed_.empty()) return;
  // The changes are newer than the base.
  version_ = NextVersion(version_, std::chrono::system_clock::now());
  for (auto& [id, version] : changed_) version = version_;
}

void Segment::SetSegmentIdForRestore(core::SegmentId segment_id) {
  std::unique_lock lock(mutex_);
  id_ = segment_id;
}

size_t Segment::GetMemoryUsage() const {
  std::shared_lock lock(mutex_);

  return (index_ ? index_->GetMemoryUsage() : memory_usage_) +
         (patch_ != nullptr ? patch_->memory_usage_ : 0);
}

size_t Segment::GetIndexedCount() const {
  std::shared_lock lock(mutex_);
  return vectors_.size();
}

bool Segment::CanAcceptWrites() const {
  std::shared_lock lock(mutex_);
  return state_ == core::SegmentState::GROWING && !IsFull();
}

bool Segment::CanFit(size_t additional_bytes) const {
  std::shared_lock lock(mutex_);
  return state_ == core::SegmentState::GROWING &&
         memory_usage_ + additional_bytes <= max_segment_size_;
}

bool Segment::HasIndex() const {
  std::shared_lock lock(mutex_);
  return index_ != nullptr;
}

// ========== Private Methods ==========

bool Segment::IsFull() const {
  // Must be called with lock held
  return memory_usage_ >= max_segment_size_;
}

absl::Status Segment::ValidateMetadataList(std::span<const core::Metadata> metadata) {
  for (size_t i = 0; i < metadata.size(); ++i) {
    if (auto status = core::ValidateMetadata(metadata[i]); !status.ok()) {
      return absl::InvalidArgumentError(
          absl::StrCat("Invalid metadata at index ", i, ": ", status.message()));
    }
  }
  return absl::OkStatus();
}

absl::Status Segment::ValidateVectors(const std::vector<core::Vector>& vectors,
                                      const std::vector<core::VectorId>& ids) const {
  // Must be called with lock held

  if (vectors.empty()) {
    return absl::InvalidArgumentError("Empty vectors array");
  }

  if (vectors.size() != ids.size()) {
    return absl::InvalidArgumentError(
        absl::StrCat("Vector and ID array size mismatch: ", vectors.size(), " vs ", ids.size()));
  }

  // Validate dimension
  for (const auto& vec : vectors) {
    if (vec.dimension() != dimension_) {
      return absl::InvalidArgumentError(absl::StrCat("Vector dimension mismatch: expected ",
                                                     dimension_, " got ", vec.dimension()));
    }
    RETURN_IF_ERROR(core::CheckVectorForMetric(metric_, vec));
  }

  return absl::OkStatus();
}

}  // namespace gvdb::storage
