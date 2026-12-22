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
#include <mutex>
#include <utility>
#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/strings/str_cat.h"
#include "common/logger.h"
#include "core/status.h"

namespace gvdb::storage {

Segment::Segment(core::SegmentId id, core::CollectionId collection_id, core::Dimension dimension,
                 core::MetricType metric, size_t max_segment_size)
    : id_(id),
      collection_id_(collection_id),
      dimension_(dimension),
      metric_(metric),

      max_segment_size_(max_segment_size) {}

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
    return absl::FailedPreconditionError(
        absl::StrCat("Cannot add vectors to segment in state: ", std::to_underlying(state_)));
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
    return absl::ResourceExhaustedError(absl::StrCat("Segment ", core::ToUInt32(id_),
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

absl::Status Segment::CommitUnlocked(const SegmentChange& change) {
  if (log_ != nullptr) RETURN_IF_ERROR(log_->Append(change));
  ApplyUnlocked(change);

  if (log_ != nullptr && log_->NeedsRewrite()) {
    const auto old_size = log_->size();
    auto log = WriteLogUnlocked(log_->path());
    if (log.ok()) {
      log_ = std::move(*log);
      common::Logger::Instance().Info("Rewrote the log of segment {}: {} bytes, {} before",
                                      core::ToUInt32(id_), log_->size(), old_size);
    } else {
      // The old log is complete, so the segment continues with it.
      log_->PostponeRewrite();
      common::Logger::Instance().Warn("Cannot rewrite the log of segment {}: {}",
                                      core::ToUInt32(id_), log.status().message());
    }
  }
  return absl::OkStatus();
}

void Segment::ApplyUnlocked(const SegmentChange& change) {
  switch (change.kind) {
    case SegmentChangeKind::kAdd:
      if (!change.metadata.empty()) memory_usage_ += change.ids.size() * kMetadataBytesEstimate;
      InsertUnlocked(change);
      return;
    case SegmentChangeKind::kUpsert:
      RemoveUnlocked(change.ids);
      InsertUnlocked(change);
      return;
    case SegmentChangeKind::kDelete:
      RemoveUnlocked(change.ids);
      return;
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
      return;
  }
  std::unreachable();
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
    const auto it = positions_.find(query_id);
    if (it == positions_.end()) {
      return absl::NotFoundError(absl::StrCat("Vector ID ", core::ToUInt64(query_id),
                                              " not found in segment ", core::ToUInt32(id_)));
    }
    result.push_back(vectors_[it->second.front()]);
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
    const auto position = positions_.find(query_id);
    if (position == positions_.end() || IsExpired(id_uint, now)) {
      result.not_found_ids.push_back(query_id);
      continue;
    }
    result.found_ids.push_back(query_id);
    result.found_vectors.push_back(vectors_[position->second.front()]);
    if (include_metadata) {
      const auto metadata = metadata_map_.find(id_uint);
      result.found_metadata.push_back(metadata == metadata_map_.end() ? core::Metadata{}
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
    if (positions_.contains(core::MakeVectorId(id)) && !IsExpired(id, now)) {
      held.push_back(core::MakeVectorId(id));
    }
  }
  return held;
}

absl::StatusOr<Segment::DeleteVectorsResult> Segment::DeleteVectorsUnlocked(
    const std::vector<core::VectorId>& ids) {
  // Validate state - can only delete from GROWING segments
  if (state_ != core::SegmentState::GROWING) {
    return absl::FailedPreconditionError(
        absl::StrCat("Cannot delete vectors from segment in state: ", std::to_underlying(state_)));
  }

  // Each id counts once, also when the call has it two times.
  DeleteVectorsResult result;
  std::vector<core::VectorId> held;
  absl::flat_hash_set<core::VectorId> seen;
  for (const auto& id : ids) {
    if (!seen.insert(id).second) continue;
    (positions_.contains(id) ? held : result.not_found_ids).push_back(id);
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

  // Validate state - can only update metadata in GROWING segments
  if (state_ != core::SegmentState::GROWING) {
    return absl::FailedPreconditionError(
        absl::StrCat("Cannot update metadata in segment state: ", std::to_underlying(state_)));
  }

  if (!positions_.contains(id)) {
    return absl::NotFoundError(absl::StrCat("Vector ID ", core::ToUInt64(id),
                                            " not found in segment ", core::ToUInt32(id_)));
  }

  // A merge updates the existing fields and adds the new ones.
  core::Metadata updated = metadata;
  if (merge) {
    if (auto it = metadata_map_.find(core::ToUInt64(id)); it != metadata_map_.end()) {
      updated.insert(it->second.begin(), it->second.end());
    }
  }
  // A merge can have too many fields although each part has not.
  RETURN_IF_ERROR(core::ValidateMetadata(updated));

  return CommitUnlocked(
      {.kind = SegmentChangeKind::kSetMetadata, .ids = {&id, 1}, .metadata = {&updated, 1}});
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

size_t Segment::SweepExpired() {
  std::unique_lock lock(mutex_);
  if (state_ != core::SegmentState::GROWING) return 0;

  int64_t now = NowEpochSeconds();

  std::vector<core::VectorId> to_delete;
  for (const auto& [vid, expiry] : expiry_map_) {
    if (now >= expiry) {
      to_delete.push_back(core::MakeVectorId(vid));
    }
  }

  if (to_delete.empty()) return 0;

  auto result = DeleteVectorsUnlocked(to_delete);
  if (!result.ok()) {
    common::Logger::Instance().Error("TTL sweep delete failed for segment {}: {}",
                                     core::ToUInt32(id_), result.status().message());
    return 0;
  }
  return result->deleted_count;
}

// ========== Upsert ==========

absl::StatusOr<Segment::UpsertResult> Segment::UpsertVectors(
    const std::vector<core::Vector>& vectors, const std::vector<core::VectorId>& ids,
    const std::vector<core::Metadata>& metadata,
    const std::unordered_map<uint64_t, core::SparseVector>& sparse,
    const std::unordered_map<uint64_t, int64_t>& expiry_entries) {
  std::unique_lock lock(mutex_);

  if (state_ != core::SegmentState::GROWING) {
    return absl::FailedPreconditionError(
        absl::StrCat("Cannot upsert in segment state: ", std::to_underlying(state_)));
  }

  RETURN_IF_ERROR(ValidateVectors(vectors, ids));

  if (!metadata.empty() && metadata.size() != vectors.size()) {
    return absl::InvalidArgumentError("Metadata size must match vector count");
  }

  RETURN_IF_ERROR(ValidateMetadataList(metadata));

  // An id that is new and that the call has two times counts as an insert and
  // an update.
  const absl::flat_hash_set<core::VectorId> distinct(ids.begin(), ids.end());
  const auto inserted = static_cast<uint64_t>(
      std::ranges::count_if(distinct, [&](core::VectorId id) { return !positions_.contains(id); }));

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

  auto it = metadata_map_.find(core::ToUInt64(id));
  if (it == metadata_map_.end() || IsExpired(core::ToUInt64(id), NowEpochSeconds())) {
    return absl::NotFoundError(absl::StrCat("Metadata for vector ", core::ToUInt64(id),
                                            " not found in segment ", core::ToUInt32(id_)));
  }

  return it->second;
}

// ========== State Management ==========

absl::Status Segment::Seal(core::IVectorIndex* index) {
  std::unique_lock lock(mutex_);

  // Validate state transition
  if (state_ != core::SegmentState::GROWING) {
    return absl::FailedPreconditionError(
        absl::StrCat("Cannot seal segment in state: ", std::to_underlying(state_)));
  }

  if (vectors_.empty()) {
    return absl::FailedPreconditionError(
        absl::StrCat("Cannot seal empty segment ", core::ToUInt32(id_)));
  }

  if (index == nullptr) {
    return absl::InvalidArgumentError("Index pointer is null");
  }

  // Build the index
  RETURN_IF_ERROR(index->Build(vectors_, vector_ids_));

  // Take ownership of the index
  index_.reset(index);

  // COMPACTION STRATEGY: Keep vectors in memory for fast compaction
  // Memory overhead: 2x (vectors + index both in RAM)
  // Trade-off: Optimized for 4GB pods with fast compaction requirements

  // Build scalar indexes from all metadata (ensures full coverage after seal)
  if (!metadata_map_.empty()) {
    scalar_indexes_.BuildFromMetadata(metadata_map_);
  }

  // Update state
  state_ = core::SegmentState::SEALED;

  return absl::OkStatus();
}

std::vector<core::VectorId> Segment::GetAllVectorIds() const {
  std::shared_lock lock(mutex_);
  return vector_ids_;
}

// ========== Accessors ==========

void Segment::SetCollectionIdForRestore(core::CollectionId collection_id) {
  // Mutates a member that's normally immutable post-construction. Only
  // the restore path uses this: see the header for the precondition.
  std::unique_lock lock(mutex_);
  collection_id_ = collection_id;
}

void Segment::SetSegmentIdForRestore(core::SegmentId segment_id) {
  std::unique_lock lock(mutex_);
  id_ = segment_id;
}

void Segment::KeepShardForRestore(const core::ShardScope& shard) {
  std::unique_lock lock(mutex_);
  size_t kept = 0;
  size_t kept_bytes = 0;
  for (size_t i = 0; i < vector_ids_.size(); ++i) {
    const uint64_t id = core::ToUInt64(vector_ids_[i]);
    if (shard.Contains(id)) {
      kept_bytes += vectors_[i].byte_size();
      if (auto it = sparse_vectors_.find(id); it != sparse_vectors_.end()) {
        kept_bytes += it->second.byte_size();
      }
      if (kept != i) {
        vectors_[kept] = std::move(vectors_[i]);
        vector_ids_[kept] = vector_ids_[i];
      }
      ++kept;
      continue;
    }
    if (auto it = metadata_map_.find(id); it != metadata_map_.end()) {
      scalar_indexes_.RemoveVector(id, it->second);
      metadata_map_.erase(it);
    }
    sparse_vectors_.erase(id);
    expiry_map_.erase(id);
  }
  if (kept == vector_ids_.size()) return;

  vectors_.erase(vectors_.begin() + static_cast<std::ptrdiff_t>(kept), vectors_.end());
  vector_ids_.erase(vector_ids_.begin() + static_cast<std::ptrdiff_t>(kept), vector_ids_.end());
  memory_usage_ = kept_bytes;
  index_.reset();
  text_index_.reset();
  sparse_index_.reset();
}

core::SegmentState Segment::GetState() const {
  std::shared_lock lock(mutex_);
  return state_;
}

size_t Segment::GetVectorCount() const {
  std::shared_lock lock(mutex_);

  if (index_) {
    return index_->GetVectorCount();
  }
  return vectors_.size();
}

size_t Segment::GetMemoryUsage() const {
  std::shared_lock lock(mutex_);

  if (state_ == core::SegmentState::GROWING) {
    return memory_usage_;
  } else if (index_) {
    return index_->GetMemoryUsage();
  }
  return 0;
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
