// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Segment flush to disk, load from disk, the log of a growing segment, and
// the byte format for replication.

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <shared_mutex>
#include <sstream>
#include <string_view>
#include <system_error>
#include <utility>
#include "absl/strings/str_cat.h"
#include "common/file_util.h"
#include "common/logger.h"
#include "core/status.h"
#include "storage/segment/segment.h"

namespace gvdb::storage {

namespace {

// The start of the byte format of a segment. Change it when the format
// changes, so that no file or copy is read with the wrong layout.
constexpr std::string_view kBytesMagic = "GVDBSEG5";

// Deletes the file if it is there.
absl::Status RemoveFile(const std::string& path) {
  std::error_code ec;
  std::filesystem::remove(path, ec);
  if (!ec) return absl::OkStatus();
  return absl::InternalError(absl::StrCat("Cannot delete ", path, ": ", ec.message()));
}

}  // namespace

absl::Status Segment::Flush(const std::string& base_path) {
  // A copy from another node keeps the state FLUSHED, but it is not on the
  // disk of this node.
  if (const auto state = GetState();
      state == core::SegmentState::GROWING || state == core::SegmentState::SEALING) {
    return absl::FailedPreconditionError(
        absl::StrCat("Cannot flush segment ", core::ToUInt64(id_), ", because it is not sealed"));
  }

  // Segment directory (must be created by SegmentManager before calling Flush)
  const std::string segment_path = absl::StrCat(base_path, "/segment_", core::ToUInt64(id_));
  const auto is_flushed = [&] {
    std::shared_lock lock(mutex_);
    return flushed_folder_ == segment_path;
  };
  // Without this, the flush waits for a backup that reads the files.
  if (is_flushed()) return absl::OkStatus();
  const std::scoped_lock files_lock(files_mutex_);
  // Another flush was faster.
  if (is_flushed()) return absl::OkStatus();

  // The clients can go on with changes and searches during this write.
  RETURN_IF_ERROR(WriteBase(segment_path));

  std::unique_lock lock(mutex_);
  ASSIGN_OR_RETURN(auto changes, WriteChangesUnlocked(segment_path));
  if (changes != nullptr) RETURN_IF_ERROR(changes->Sync());
  // The flushed segment is valid when metadata.txt is there, so that file
  // comes last.
  RETURN_IF_ERROR(WriteMetadataFile(segment_path));
  if (log_ != nullptr) {
    // The next load takes the flushed files and deletes a log that is left.
    if (auto status = RemoveFile(log_->path()); !status.ok()) {
      common::Logger::Instance().Warn("{}", status.message());
    }
  }
  log_ = std::move(changes);
  flushed_folder_ = segment_path;
  return absl::OkStatus();
}

absl::Status Segment::WriteBase(const std::string& segment_path) const {
  // The folder can have the index of an older base. After a power loss, an index
  // must not be there with the vectors of another base, so it goes away first
  // and comes last. A load builds an index that is not there.
  const std::string index_path = absl::StrCat(segment_path, "/index.faiss");
  RETURN_IF_ERROR(RemoveFile(index_path));
  RETURN_IF_ERROR(common::SyncDirectory(segment_path));

  // Persist vectors, ids, metadata, sparse vectors and expiry times to
  // vectors.bin, in the byte format of SerializeToBytes.
  RETURN_IF_ERROR(common::ReplaceFile(
      absl::StrCat(segment_path, "/vectors.bin"), [&](const std::string& tmp_path) -> absl::Status {
        std::ofstream vectors_file(tmp_path, std::ios::binary | std::ios::trunc);
        WriteBytes(vectors_file, Content::kBase);
        vectors_file.close();
        if (!vectors_file) {
          return absl::InternalError(absl::StrCat("Failed to write vectors file: ", tmp_path));
        }
        return absl::OkStatus();
      }));
  RETURN_IF_ERROR(common::SyncDirectory(segment_path));

  if (index_ == nullptr) return absl::OkStatus();
  RETURN_IF_ERROR(common::ReplaceFile(
      index_path, [&](const std::string& tmp_path) { return index_->Serialize(tmp_path); }));
  return common::SyncDirectory(segment_path);
}

absl::StatusOr<std::shared_ptr<SegmentLog>> Segment::WriteChangesUnlocked(
    const std::string& segment_path) const {
  const std::string path = absl::StrCat(segment_path, "/changes.log");
  if (!changed_.empty()) return WriteLogUnlocked(path, Content::kChanges);
  RETURN_IF_ERROR(RemoveFile(path));
  return nullptr;
}

absl::Status Segment::WriteMetadataFile(const std::string& segment_path) const {
  return common::WriteFileAtomically(
      absl::StrCat(segment_path, "/metadata.txt"),
      absl::StrCat("segment_id=", core::ToUInt64(id_), "\n",                //
                   "collection_id=", core::ToUInt32(collection_id_), "\n",  //
                   "shard_index=", shard_index_, "\n",                      //
                   "dimension=", dimension_, "\n",                          //
                   "metric=", std::to_underlying(metric_), "\n",            //
                   "vector_count=", vectors_.size(), "\n",                  //
                   "index_type=", std::to_underlying(index_ ? index_->GetIndexType() : index_type_),
                   "\n"));
}

absl::StatusOr<Segment::FlushedFiles> Segment::KeepFiles(const std::string& changes_path) const {
  std::shared_lock lock(mutex_);
  FlushedFiles files{.lock = std::shared_lock(files_mutex_, std::try_to_lock),
                     .has_changes = !changed_.empty()};
  if (flushed_folder_.empty() || !files.lock.owns_lock()) {
    return absl::NotFoundError(
        absl::StrCat("Segment ", core::ToUInt64(id_), " has no flushed files now"));
  }
  if (files.has_changes) {
    RETURN_IF_ERROR(WriteLogUnlocked(changes_path, Content::kChanges).status());
  }
  return files;
}

bool Segment::IsFlushed() const {
  std::shared_lock lock(mutex_);
  return !flushed_folder_.empty();
}

// ========== Rebuild ==========

bool Segment::NeedsRebuild() const {
  std::shared_lock lock(mutex_);
  if (flushed_folder_.empty()) return false;
  const auto expired = ExpiredUnlocked();
  const auto old_vectors =
      hidden_count_ + static_cast<size_t>(std::ranges::count_if(
                          expired, [&](core::VectorId id) { return !changed_.contains(id); }));
  return old_vectors * 100 > vectors_.size() * kRebuildPercent;
}

std::unique_ptr<Segment> Segment::CopyCurrent() const {
  std::shared_lock lock(mutex_);
  auto copy =
      std::make_unique<Segment>(id_, collection_id_, dimension_, metric_, max_segment_size_);
  copy->shard_index_ = shard_index_;
  copy->index_type_ = index_type_;
  VisitCurrentUnlocked([&](const SegmentChange& change) {
    copy->ApplyUnlocked(change);
    return absl::OkStatus();
  }).IgnoreError();
  copy->ApplyUnlocked({.kind = SegmentChangeKind::kDelete,
                       .ids = copy->ExpiredUnlocked(),
                       .version = version_.load()});
  copy->first_version_ = first_version_.load();
  copy->base_version_ = version_.load();
  copy->state_ = core::SegmentState::FLUSHED;
  return copy;
}

absl::Status Segment::ReplaceBaseFiles(const Segment& old) const {
  std::string segment_path;
  {
    std::shared_lock lock(old.mutex_);
    segment_path = old.flushed_folder_;
  }
  // A load makes the changes in changes.log that are newer than vectors.bin, so
  // it does not matter which of the two bases it finds.
  RETURN_IF_ERROR(WriteBase(segment_path));
  return WriteMetadataFile(segment_path);
}

absl::Status Segment::TakeOver(Segment& old) {
  const std::scoped_lock lock(old.mutex_, mutex_);
  RETURN_IF_ERROR(old.VisitChangesUnlocked(
      base_version_, [&](const SegmentChange& change) { return CommitUnlocked(change); }));
  ASSIGN_OR_RETURN(log_, WriteChangesUnlocked(old.flushed_folder_));
  copied_versions_ = old.copied_versions_;
  flushed_folder_ = std::exchange(old.flushed_folder_, {});
  old.log_ = nullptr;
  return absl::OkStatus();
}

// ========== Logs ==========

absl::Status Segment::StartLog(const std::string& path) {
  std::unique_lock lock(mutex_);
  ASSIGN_OR_RETURN(auto log, WriteLogUnlocked(path, Content::kAll));
  log_ = std::move(log);
  return absl::OkStatus();
}

absl::StatusOr<std::shared_ptr<SegmentLog>> Segment::WriteLogUnlocked(const std::string& path,
                                                                      Content content) const {
  const bool only_changes = content == Content::kChanges;
  const SegmentLogHeader header{.segment_id = id_,
                                .collection_id = collection_id_,
                                .shard_index = shard_index_,
                                .dimension = dimension_,
                                .metric = metric_,
                                .index_type = index_type_,
                                .version = only_changes ? base_version_.load() : version_.load(),
                                .first_version = first_version_.load()};
  return SegmentLog::Create(path, header, [&](SegmentLog& log) -> absl::Status {
    const auto append = [&](const SegmentChange& change) { return log.Append({&change, 1}); };
    return only_changes ? VisitChangesUnlocked(base_version_, append)
                        : VisitCurrentUnlocked(append);
  });
}

absl::Status Segment::VisitCurrentUnlocked(ChangeVisitor visit) const {
  RETURN_IF_ERROR(VisitVectorsUnlocked(
      SegmentChangeKind::kAdd, [&](core::VectorId id) { return changed_.contains(id); }, visit));
  if (patch_ == nullptr) return absl::OkStatus();
  return patch_->VisitVectorsUnlocked(
      SegmentChangeKind::kAdd, [](core::VectorId) { return false; },
      [&](SegmentChange change) {
        change.version = version_.load();
        return visit(change);
      });
}

absl::Status Segment::VisitChangesUnlocked(uint64_t version, ChangeVisitor visit) const {
  std::vector<core::VectorId> changed;
  for (const auto& [id, last_change] : changed_) {
    if (last_change > version) changed.push_back(id);
  }
  if (changed.empty()) return absl::OkStatus();
  RETURN_IF_ERROR(
      visit({.kind = SegmentChangeKind::kDelete, .ids = changed, .version = version_.load()}));
  if (patch_ == nullptr) return absl::OkStatus();
  return patch_->VisitVectorsUnlocked(
      SegmentChangeKind::kUpsert, [&](core::VectorId id) { return changed_.at(id) <= version; },
      [&](SegmentChange change) {
        change.version = version_.load();
        return visit(change);
      });
}

absl::Status Segment::VisitVectorsUnlocked(SegmentChangeKind kind,
                                           absl::FunctionRef<bool(core::VectorId)> skip,
                                           ChangeVisitor visit) const {
  // The vectors of one change, copied so that they follow each other.
  struct Batch {
    std::vector<core::VectorId> ids;
    std::vector<core::Vector> vectors;
    std::vector<core::Metadata> metadata;
    SparseVectorMap sparse;
    ExpiryMap expiry;
  };
  constexpr size_t kBatchSize = 1024;

  const auto give = [&](Batch& batch) -> absl::Status {
    if (batch.ids.empty()) return absl::OkStatus();
    RETURN_IF_ERROR(visit({.kind = kind,
                           .ids = batch.ids,
                           .vectors = batch.vectors,
                           .metadata = batch.metadata,
                           .sparse = &batch.sparse,
                           .expiry = &batch.expiry,
                           .version = version_.load()}));
    batch = {};
    return absl::OkStatus();
  };

  // A change has metadata for all of its vectors or for none.
  Batch with_metadata;
  Batch without_metadata;
  for (size_t i = 0; i < vector_ids_.size(); ++i) {
    if (skip(vector_ids_[i])) continue;
    const uint64_t id = core::ToUInt64(vector_ids_[i]);
    const auto metadata = metadata_map_.find(id);
    Batch& batch = metadata != metadata_map_.end() ? with_metadata : without_metadata;
    batch.ids.push_back(vector_ids_[i]);
    batch.vectors.push_back(vectors_[i]);
    if (metadata != metadata_map_.end()) batch.metadata.push_back(metadata->second);
    if (auto it = sparse_vectors_.find(id); it != sparse_vectors_.end()) batch.sparse.insert(*it);
    if (auto it = expiry_map_.find(id); it != expiry_map_.end()) batch.expiry.insert(*it);
    if (batch.ids.size() == kBatchSize) RETURN_IF_ERROR(give(batch));
  }
  RETURN_IF_ERROR(give(with_metadata));
  return give(without_metadata);
}

absl::Status Segment::LoadChanges() {
  const std::string path = absl::StrCat(flushed_folder_, "/changes.log");
  std::error_code ec;
  if (!std::filesystem::exists(path, ec)) return absl::OkStatus();
  ASSIGN_OR_RETURN(
      auto log,
      SegmentLog::Open(
          path,
          [&](const SegmentLogHeader& header) -> absl::Status {
            if (header.segment_id != id_ || header.version > base_version_.load()) {
              return absl::DataLossError(absl::StrCat(path, " has the changes of another segment"));
            }
            return absl::OkStatus();
          },
          // The file is older than the base when a rebuild did not end. The base
          // then has the older changes.
          [&](const SegmentChange& change) {
            if (change.version > base_version_) ApplyUnlocked(change);
          }));
  if (changed_.empty()) return RemoveFile(path);
  log_ = std::move(log);
  return absl::OkStatus();
}

absl::StatusOr<std::unique_ptr<Segment>> Segment::LoadFromLog(const std::string& base_path,
                                                              core::SegmentId id,
                                                              size_t max_segment_size) {
  const std::string path = absl::StrCat(base_path, "/segment_", core::ToUInt64(id), "/wal.log");
  std::unique_ptr<Segment> segment;
  ASSIGN_OR_RETURN(auto log,
                   SegmentLog::Open(
                       path,
                       [&](const SegmentLogHeader& header) -> absl::Status {
                         if (header.segment_id != id) {
                           return absl::DataLossError(absl::StrCat(
                               path, " is the log of segment ", core::ToUInt64(header.segment_id)));
                         }
                         segment =
                             std::make_unique<Segment>(id, header.collection_id, header.dimension,
                                                       header.metric, max_segment_size);
                         segment->shard_index_ = header.shard_index;
                         segment->index_type_ = header.index_type;
                         segment->version_ = header.version;
                         segment->first_version_ = header.first_version;
                         return absl::OkStatus();
                       },
                       [&](const SegmentChange& change) { segment->ApplyUnlocked(change); }));
  segment->log_ = std::move(log);
  return segment;
}

std::shared_ptr<SegmentLog> Segment::GetLog() const {
  std::shared_lock lock(mutex_);
  return log_;
}

void Segment::DeleteLog() {
  std::unique_lock lock(mutex_);
  if (log_ != nullptr && flushed_folder_.empty()) {
    if (auto status = RemoveFile(log_->path()); !status.ok()) {
      common::Logger::Instance().Warn("{}", status.message());
    }
  }
  log_ = nullptr;
  flushed_folder_.clear();
}

void Segment::ForgetFiles() {
  std::unique_lock lock(mutex_);
  log_ = nullptr;
  flushed_folder_.clear();
}

absl::Status Segment::HandOverFolder(absl::FunctionRef<absl::Status()> take_folder) {
  std::unique_lock lock(mutex_);
  RETURN_IF_ERROR(take_folder());
  log_ = nullptr;
  flushed_folder_.clear();
  return absl::OkStatus();
}

absl::StatusOr<std::unique_ptr<Segment>> Segment::Load(const std::string& base_path,
                                                       core::SegmentId id) {
  // Read metadata
  std::string segment_path = absl::StrCat(base_path, "/segment_", core::ToUInt64(id));
  std::string metadata_path = absl::StrCat(segment_path, "/metadata.txt");

  std::ifstream metadata_file(metadata_path);
  if (!metadata_file.is_open()) {
    return absl::NotFoundError(absl::StrCat("Metadata file not found: ", metadata_path));
  }

  // vectors.bin has the other values too, and the index type of the
  // collection. The index type here is the one of the saved index.
  uint32_t shard_index = 0;
  int index_type_raw = 0;

  std::string line;
  while (std::getline(metadata_file, line)) {
    size_t pos = line.find('=');
    if (pos == std::string::npos) continue;

    std::string key = line.substr(0, pos);
    std::string value = line.substr(pos + 1);

    if (key == "shard_index") {
      shard_index = std::stoul(value);
    } else if (key == "index_type") {
      index_type_raw = std::stoi(value);
    }
  }

  metadata_file.close();

  // vectors.bin holds the vectors, ids, metadata, sparse vectors and expiry
  // times. Every flush writes it, also for a segment without vectors.
  std::string vectors_path = absl::StrCat(segment_path, "/vectors.bin");
  std::ifstream vectors_file(vectors_path, std::ios::binary);
  if (!vectors_file.is_open()) {
    return absl::NotFoundError(absl::StrCat("Vectors file not found: ", vectors_path));
  }
  std::stringstream bytes;
  bytes << vectors_file.rdbuf();
  ASSIGN_OR_RETURN(auto segment, DeserializeFromBytes(bytes.str()));
  segment->shard_index_ = shard_index;
  segment->saved_index_type_ = static_cast<core::IndexType>(index_type_raw);
  segment->state_ = core::SegmentState::FLUSHED;
  segment->flushed_folder_ = segment_path;
  RETURN_IF_ERROR(segment->LoadChanges());
  // Other nodes can have copies from before the restart.
  segment->NoteCopyUnlocked();

  return segment;
}

// ========== Serialization for Replication ==========

void Segment::WriteBytes(std::ostream& ss, Content content) const {
  // Simple binary format for segment data
  // Format: [magic][header][vector_count][vectors_data][ids_data][metadata_data]

  // Header: segment_id, collection_id, shard_index, dimension, metric,
  // index_type, state, version, first_version
  uint64_t seg_id = core::ToUInt64(id_);
  uint32_t coll_id = core::ToUInt32(collection_id_);
  uint32_t dim = dimension_;
  auto metric = static_cast<int32_t>(metric_);
  auto index_type = static_cast<int32_t>(index_type_);
  // The reader of the bytes has no index build that runs. For it, the segment
  // is a sealed one without an index.
  auto state = static_cast<int32_t>(
      state_ == core::SegmentState::SEALING ? core::SegmentState::SEALED : state_.load());
  const bool only_base = content == Content::kBase;
  const uint64_t version = only_base ? base_version_.load() : version_.load();
  const uint64_t first_version = first_version_.load();

  ss << kBytesMagic;
  ss.write(reinterpret_cast<const char*>(&seg_id), sizeof(seg_id));
  ss.write(reinterpret_cast<const char*>(&coll_id), sizeof(coll_id));
  ss.write(reinterpret_cast<const char*>(&shard_index_), sizeof(shard_index_));
  ss.write(reinterpret_cast<const char*>(&dim), sizeof(dim));
  ss.write(reinterpret_cast<const char*>(&metric), sizeof(metric));
  ss.write(reinterpret_cast<const char*>(&index_type), sizeof(index_type));
  ss.write(reinterpret_cast<const char*>(&state), sizeof(state));
  ss.write(reinterpret_cast<const char*>(&version), sizeof(version));
  ss.write(reinterpret_cast<const char*>(&first_version), sizeof(first_version));

  // The vectors come from this segment and from its patch. The base alone still
  // has the vectors that the changes hide.
  std::vector<const Segment*> parts{this};
  if (!only_base && patch_ != nullptr) parts.push_back(patch_.get());
  const auto is_hidden = [&](const Segment* part, core::VectorId id) {
    return !only_base && part->changed_.contains(id);
  };
  // Writes the number of values that the maps of the parts have, and then each
  // of them with its vector ID.
  const auto write_map = [&](auto map, const auto& write_value) {
    const auto for_each = [&](const auto& visit) {
      for (const auto* part : parts) {
        for (const auto& [id, value] : part->*map) {
          if (!is_hidden(part, core::MakeVectorId(id))) visit(id, value);
        }
      }
    };
    uint64_t count = 0;
    for_each([&](uint64_t, const auto&) { ++count; });
    ss.write(reinterpret_cast<const char*>(&count), sizeof(count));
    for_each([&](uint64_t id, const auto& value) {
      ss.write(reinterpret_cast<const char*>(&id), sizeof(id));
      write_value(value);
    });
  };

  // Vector count
  const uint64_t vector_count = only_base ? vectors_.size() : vector_count_.load();
  ss.write(reinterpret_cast<const char*>(&vector_count), sizeof(vector_count));

  // Vector IDs
  for (const auto* part : parts) {
    for (const auto& vid : part->vector_ids_) {
      if (is_hidden(part, vid)) continue;
      const uint64_t id_val = core::ToUInt64(vid);
      ss.write(reinterpret_cast<const char*>(&id_val), sizeof(id_val));
    }
  }

  // Vector data
  for (const auto* part : parts) {
    for (size_t i = 0; i < part->vectors_.size(); ++i) {
      if (is_hidden(part, part->vector_ids_[i])) continue;
      const auto& vec = part->vectors_[i];
      ss.write(reinterpret_cast<const char*>(vec.data()),
               static_cast<std::streamsize>(vec.byte_size()));
    }
  }

  write_map(&Segment::metadata_map_, [&](const core::Metadata& metadata) {
    core::MetadataSerializer::Serialize(metadata, ss);
  });

  write_map(&Segment::sparse_vectors_, [&](const core::SparseVector& sparse) {
    auto nnz = static_cast<uint32_t>(sparse.nnz());
    ss.write(reinterpret_cast<const char*>(&nnz), sizeof(nnz));
    for (const auto& [idx, val] : sparse.entries()) {
      ss.write(reinterpret_cast<const char*>(&idx), sizeof(idx));
      ss.write(reinterpret_cast<const char*>(&val), sizeof(val));
    }
  });

  // Expiry map (TTL)
  write_map(&Segment::expiry_map_, [&](int64_t expiry) {
    ss.write(reinterpret_cast<const char*>(&expiry), sizeof(expiry));
  });
}

absl::StatusOr<std::string> Segment::SerializeToBytes() const {
  std::shared_lock lock(mutex_);
  std::stringstream ss;
  WriteBytes(ss, Content::kAll);
  NoteCopyUnlocked();
  const uint64_t vector_count = vector_count_.load();

  common::Logger::Instance().Info("Serialized segment {} ({} vectors, {} bytes)",
                                  core::ToUInt64(id_), vector_count, ss.str().size());

  return ss.str();
}

void Segment::NoteCopyUnlocked() const {
  const std::scoped_lock lock(copied_versions_mutex_);
  if (std::ranges::contains(copied_versions_, version_.load())) return;
  if (copied_versions_.size() == kMaxCopiedVersions) {
    copied_versions_.erase(copied_versions_.begin());
  }
  copied_versions_.push_back(version_.load());
}

std::optional<std::string> Segment::SerializeChanges(uint64_t version) const {
  std::shared_lock lock(mutex_);
  if (version < base_version_) return std::nullopt;
  if (version != base_version_) {
    const std::scoped_lock versions_lock(copied_versions_mutex_);
    if (!std::ranges::contains(copied_versions_, version)) return std::nullopt;
  }

  std::ostringstream out;
  VisitChangesUnlocked(version, [&](const SegmentChange& change) {
    EncodeChange(change, out);
    return absl::OkStatus();
  }).IgnoreError();
  auto bytes = std::move(out).str();
  // A growing segment does not know its changes.
  if (bytes.empty()) return std::nullopt;
  NoteCopyUnlocked();
  common::Logger::Instance().Info("Serialized the changes of segment {} ({} bytes)",
                                  core::ToUInt64(id_), bytes.size());
  return bytes;
}

absl::Status Segment::ApplyCopiedChanges(uint64_t version, std::string bytes) {
  ASSIGN_OR_RETURN(const auto owned, DecodeChanges(std::move(bytes), dimension_));
  std::vector<SegmentChange> changes;
  changes.reserve(owned.size());
  for (const auto& change : owned) changes.push_back(change.View());
  const auto is_later = [&](const SegmentChange& change) {
    return change.version > version && change.version == changes.front().version;
  };
  if (changes.empty() || !std::ranges::all_of(changes, is_later)) {
    return absl::DataLossError("the changes do not have one later version");
  }

  std::unique_lock lock(mutex_);
  if (state_ == core::SegmentState::GROWING || version_ != version) {
    return absl::FailedPreconditionError(
        absl::StrCat("segment ", core::ToUInt64(id_), " is not a sealed segment with the version ",
                     version, ", it has the version ", version_.load()));
  }
  RETURN_IF_ERROR(CommitAllUnlocked(changes));
  NoteCopyUnlocked();
  return absl::OkStatus();
}

absl::StatusOr<std::unique_ptr<Segment>> Segment::DeserializeFromBytes(
    const std::string& bytes_data) {
  if (!bytes_data.starts_with(kBytesMagic)) {
    return absl::InvalidArgumentError(
        "Not segment data, or segment data of another version of GVDB");
  }

  std::stringstream ss(bytes_data);
  ss.seekg(kBytesMagic.size());

  // Read header
  uint64_t seg_id;
  uint32_t coll_id, shard_index, dim;
  int32_t metric, index_type, state;
  uint64_t version, first_version;

  ss.read(reinterpret_cast<char*>(&seg_id), sizeof(seg_id));
  ss.read(reinterpret_cast<char*>(&coll_id), sizeof(coll_id));
  ss.read(reinterpret_cast<char*>(&shard_index), sizeof(shard_index));
  ss.read(reinterpret_cast<char*>(&dim), sizeof(dim));
  ss.read(reinterpret_cast<char*>(&metric), sizeof(metric));
  ss.read(reinterpret_cast<char*>(&index_type), sizeof(index_type));
  ss.read(reinterpret_cast<char*>(&state), sizeof(state));
  ss.read(reinterpret_cast<char*>(&version), sizeof(version));
  ss.read(reinterpret_cast<char*>(&first_version), sizeof(first_version));

  if (ss.fail()) {
    return absl::InvalidArgumentError("Failed to read segment header");
  }

  // Validate dimension
  if (dim == 0 || dim > 100000) {
    return absl::InvalidArgumentError(absl::StrCat("Invalid dimension: ", dim));
  }

  // Create segment
  auto segment =
      std::make_unique<Segment>(core::MakeSegmentId(seg_id), core::MakeCollectionId(coll_id), dim,
                                static_cast<core::MetricType>(metric));

  segment->shard_index_ = shard_index;
  segment->index_type_ = static_cast<core::IndexType>(index_type);
  segment->state_ = static_cast<core::SegmentState>(state);
  segment->version_ = version;
  segment->base_version_ = version;
  segment->first_version_ = first_version;

  // Read vector count
  uint64_t vector_count;
  ss.read(reinterpret_cast<char*>(&vector_count), sizeof(vector_count));

  if (ss.fail()) {
    return absl::InvalidArgumentError("Failed to read vector count");
  }

  // Validate vector count (max 100M vectors)
  if (vector_count > 100000000) {
    return absl::InvalidArgumentError(absl::StrCat("Invalid vector count: ", vector_count));
  }

  // Read vector IDs
  std::vector<core::VectorId> ids;
  ids.reserve(vector_count);
  for (uint64_t i = 0; i < vector_count; ++i) {
    uint64_t id_val;
    ss.read(reinterpret_cast<char*>(&id_val), sizeof(id_val));
    if (ss.fail()) {
      return absl::InvalidArgumentError(absl::StrCat("Failed to read vector ID at index ", i));
    }
    ids.push_back(core::MakeVectorId(id_val));
  }

  // Read vector data
  std::vector<core::Vector> vectors;
  vectors.reserve(vector_count);
  for (uint64_t i = 0; i < vector_count; ++i) {
    std::vector<float> values(dim);
    ss.read(reinterpret_cast<char*>(values.data()), dim * sizeof(float));
    if (ss.fail()) {
      return absl::InvalidArgumentError(absl::StrCat("Failed to read vector data at index ", i));
    }
    vectors.emplace_back(std::move(values));
  }

  // Set vectors directly (bypass state checks for deserialization)
  segment->positions_.reserve(ids.size());
  for (size_t i = 0; i < ids.size(); ++i) segment->positions_[ids[i]].push_back(i);
  segment->vectors_ = std::move(vectors);
  segment->vector_count_ = segment->vectors_.size();
  segment->vector_ids_ = std::move(ids);
  segment->memory_usage_ = vector_count * dim * sizeof(float);

  // Read metadata count
  uint64_t metadata_count;
  ss.read(reinterpret_cast<char*>(&metadata_count), sizeof(metadata_count));

  if (ss.fail() || ss.eof()) {
    return absl::InvalidArgumentError("Failed to read metadata count");
  }

  // Validate metadata count (max 100M entries)
  if (metadata_count > 100000000) {
    return absl::InvalidArgumentError(absl::StrCat("Invalid metadata count: ", metadata_count));
  }

  // Check if stream has enough remaining data for metadata entries
  // Each entry needs at minimum: vid (8 bytes) + count (8 bytes) = 16 bytes
  std::streampos current_pos = ss.tellg();
  ss.seekg(0, std::ios::end);
  std::streampos end_pos = ss.tellg();
  ss.seekg(current_pos);  // Restore position

  size_t bytes_remaining = end_pos - current_pos;
  size_t min_bytes_needed = metadata_count * 16;  // Minimum per entry

  if (bytes_remaining < min_bytes_needed) {
    return absl::InvalidArgumentError(absl::StrCat("Insufficient data for metadata: need at least ",
                                                   min_bytes_needed, " bytes, have ",
                                                   bytes_remaining));
  }

  // Read metadata entries
  for (uint64_t i = 0; i < metadata_count; ++i) {
    uint64_t vid_raw;
    ss.read(reinterpret_cast<char*>(&vid_raw), sizeof(vid_raw));
    if (ss.fail()) {
      return absl::InvalidArgumentError(
          absl::StrCat("Failed to read metadata vector ID at index ", i));
    }

    // Deserialize metadata using MetadataSerializer
    auto metadata_result = core::MetadataSerializer::Deserialize(ss);
    if (!metadata_result.ok()) {
      return metadata_result.status();
    }

    segment->metadata_map_[vid_raw] = std::move(metadata_result.value());
  }

  // Sparse vectors (optional section, old segments may not have it)
  if (!ss.eof() && ss.good()) {
    uint64_t sparse_count = 0;
    ss.read(reinterpret_cast<char*>(&sparse_count), sizeof(sparse_count));
    if (ss.good()) {
      for (uint64_t i = 0; i < sparse_count && ss.good(); ++i) {
        uint64_t vid_raw = 0;
        ss.read(reinterpret_cast<char*>(&vid_raw), sizeof(vid_raw));
        uint32_t nnz = 0;
        ss.read(reinterpret_cast<char*>(&nnz), sizeof(nnz));

        std::vector<core::SparseVector::Entry> entries;
        entries.reserve(nnz);
        for (uint32_t j = 0; j < nnz && ss.good(); ++j) {
          uint32_t idx = 0;
          float val = 0.0f;
          ss.read(reinterpret_cast<char*>(&idx), sizeof(idx));
          ss.read(reinterpret_cast<char*>(&val), sizeof(val));
          entries.emplace_back(idx, val);
        }
        segment->SetSparseUnlocked(vid_raw, core::SparseVector(std::move(entries)));
      }
    }
  }

  // Expiry map (optional, old segments may not have it)
  if (!ss.eof() && ss.good()) {
    uint64_t expiry_count = 0;
    ss.read(reinterpret_cast<char*>(&expiry_count), sizeof(expiry_count));
    if (ss.good()) {
      for (uint64_t i = 0; i < expiry_count && ss.good(); ++i) {
        uint64_t vid = 0;
        int64_t expiry = 0;
        ss.read(reinterpret_cast<char*>(&vid), sizeof(vid));
        ss.read(reinterpret_cast<char*>(&expiry), sizeof(expiry));
        segment->expiry_map_[vid] = expiry;
      }
    }
  }

  // A filtered search takes its candidates from the scalar indexes, so they
  // must list every loaded vector. A replicated or restored growing segment
  // takes writes, and each write adds to these indexes.
  segment->scalar_indexes_.BuildFromMetadata(segment->metadata_map_);

  common::Logger::Instance().Info("Deserialized segment {} ({} vectors, {} bytes)", seg_id,
                                  vector_count, bytes_data.size());

  return segment;
}

}  // namespace gvdb::storage
