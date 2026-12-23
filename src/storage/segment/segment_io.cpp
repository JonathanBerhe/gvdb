// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Segment flush to disk, load from disk, the log of a growing segment, and
// the byte format for replication.

#include <filesystem>
#include <fstream>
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

}  // namespace

absl::Status Segment::Flush(const std::string& base_path) {
  std::shared_lock lock(mutex_);

  // A copy from another node keeps the state FLUSHED, but it is not on the
  // disk of this node.
  if (state_ == core::SegmentState::GROWING || state_ == core::SegmentState::SEALING) {
    return absl::FailedPreconditionError(
        absl::StrCat("Cannot flush segment ", core::ToUInt64(id_), ", because it is not sealed"));
  }

  // Segment directory (must be created by SegmentManager before calling Flush)
  std::string segment_path = absl::StrCat(base_path, "/segment_", core::ToUInt64(id_));

  // The flushed segment is valid when metadata.txt is there, so that file
  // comes last.
  const std::string index_path = absl::StrCat(segment_path, "/index.faiss");
  if (index_) {
    RETURN_IF_ERROR(common::ReplaceFile(
        index_path, [&](const std::string& tmp_path) { return index_->Serialize(tmp_path); }));
  } else {
    // The folder can have the index of an older copy of this segment.
    std::error_code ec;
    std::filesystem::remove(index_path, ec);
    if (ec) {
      return absl::InternalError(absl::StrCat("Cannot delete ", index_path, ": ", ec.message()));
    }
  }

  // Persist vectors, ids, metadata, sparse vectors and expiry times to
  // vectors.bin, in the byte format of SerializeToBytes.
  RETURN_IF_ERROR(common::ReplaceFile(
      absl::StrCat(segment_path, "/vectors.bin"), [&](const std::string& tmp_path) -> absl::Status {
        std::ofstream vectors_file(tmp_path, std::ios::binary | std::ios::trunc);
        WriteBytes(vectors_file);
        vectors_file.close();
        if (!vectors_file) {
          return absl::InternalError(absl::StrCat("Failed to write vectors file: ", tmp_path));
        }
        return absl::OkStatus();
      }));
  RETURN_IF_ERROR(common::SyncDirectory(segment_path));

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

// ========== Log of a growing segment ==========

absl::Status Segment::StartLog(const std::string& path) {
  std::unique_lock lock(mutex_);
  ASSIGN_OR_RETURN(auto log, WriteLogUnlocked(path));
  log_ = std::move(log);
  return absl::OkStatus();
}

absl::StatusOr<std::shared_ptr<SegmentLog>> Segment::WriteLogUnlocked(
    const std::string& path) const {
  // The vectors of one record, copied so that they follow each other.
  struct Batch {
    std::vector<core::VectorId> ids;
    std::vector<core::Vector> vectors;
    std::vector<core::Metadata> metadata;
    SparseVectorMap sparse;
    ExpiryMap expiry;
  };
  constexpr size_t kBatchSize = 1024;

  const SegmentLogHeader header{.segment_id = id_,
                                .collection_id = collection_id_,
                                .shard_index = shard_index_,
                                .dimension = dimension_,
                                .metric = metric_,
                                .index_type = index_type_,
                                .version = version_.load(),
                                .first_version = first_version_.load()};
  return SegmentLog::Create(path, header, [&](SegmentLog& log) -> absl::Status {
    const auto append = [&](Batch& batch) -> absl::Status {
      if (batch.ids.empty()) return absl::OkStatus();
      RETURN_IF_ERROR(log.Append({.kind = SegmentChangeKind::kAdd,
                                  .ids = batch.ids,
                                  .vectors = batch.vectors,
                                  .metadata = batch.metadata,
                                  .sparse = &batch.sparse,
                                  .expiry = &batch.expiry,
                                  .version = version_.load()}));
      batch = {};
      return absl::OkStatus();
    };

    // A record has metadata for all of its vectors or for none.
    Batch with_metadata;
    Batch without_metadata;
    for (size_t i = 0; i < vector_ids_.size(); ++i) {
      const uint64_t id = core::ToUInt64(vector_ids_[i]);
      const auto metadata = metadata_map_.find(id);
      Batch& batch = metadata != metadata_map_.end() ? with_metadata : without_metadata;
      batch.ids.push_back(vector_ids_[i]);
      batch.vectors.push_back(vectors_[i]);
      if (metadata != metadata_map_.end()) batch.metadata.push_back(metadata->second);
      if (auto it = sparse_vectors_.find(id); it != sparse_vectors_.end()) batch.sparse.insert(*it);
      if (auto it = expiry_map_.find(id); it != expiry_map_.end()) batch.expiry.insert(*it);
      if (batch.ids.size() == kBatchSize) RETURN_IF_ERROR(append(batch));
    }
    RETURN_IF_ERROR(append(with_metadata));
    return append(without_metadata);
  });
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
  if (log_ == nullptr) return;
  std::error_code ec;
  std::filesystem::remove(log_->path(), ec);
  if (ec) {
    common::Logger::Instance().Warn("Cannot delete {}: {}", log_->path(), ec.message());
  }
  log_ = nullptr;
}

absl::Status Segment::HandOverLog(absl::FunctionRef<absl::Status()> take_path) {
  std::unique_lock lock(mutex_);
  RETURN_IF_ERROR(take_path());
  log_ = nullptr;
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

  return segment;
}

// ========== Serialization for Replication ==========

void Segment::WriteBytes(std::ostream& ss) const {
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
  const uint64_t version = version_.load();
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

  // Vector count
  uint64_t vector_count = vectors_.size();
  ss.write(reinterpret_cast<const char*>(&vector_count), sizeof(vector_count));

  // Vector IDs
  for (const auto& vid : vector_ids_) {
    uint64_t id_val = core::ToUInt64(vid);
    ss.write(reinterpret_cast<const char*>(&id_val), sizeof(id_val));
  }

  // Vector data
  for (const auto& vec : vectors_) {
    ss.write(reinterpret_cast<const char*>(vec.data()), vec.size() * sizeof(float));
  }

  // Metadata: write count then serialize each metadata map
  uint64_t metadata_count = metadata_map_.size();
  ss.write(reinterpret_cast<const char*>(&metadata_count), sizeof(metadata_count));

  for (const auto& [vid_raw, metadata] : metadata_map_) {
    // Write vector ID
    ss.write(reinterpret_cast<const char*>(&vid_raw), sizeof(vid_raw));

    // Serialize metadata using MetadataSerializer
    core::MetadataSerializer::Serialize(metadata, ss);
  }

  // Sparse vectors
  uint64_t sparse_count = sparse_vectors_.size();
  ss.write(reinterpret_cast<const char*>(&sparse_count), sizeof(sparse_count));
  for (const auto& [vid_raw, sparse] : sparse_vectors_) {
    ss.write(reinterpret_cast<const char*>(&vid_raw), sizeof(vid_raw));
    auto nnz = static_cast<uint32_t>(sparse.nnz());
    ss.write(reinterpret_cast<const char*>(&nnz), sizeof(nnz));
    for (const auto& [idx, val] : sparse.entries()) {
      ss.write(reinterpret_cast<const char*>(&idx), sizeof(idx));
      ss.write(reinterpret_cast<const char*>(&val), sizeof(val));
    }
  }

  // Expiry map (TTL)
  uint64_t expiry_count = expiry_map_.size();
  ss.write(reinterpret_cast<const char*>(&expiry_count), sizeof(expiry_count));
  for (const auto& [vid, expiry] : expiry_map_) {
    ss.write(reinterpret_cast<const char*>(&vid), sizeof(vid));
    ss.write(reinterpret_cast<const char*>(&expiry), sizeof(expiry));
  }
}

absl::StatusOr<std::string> Segment::SerializeToBytes() const {
  std::shared_lock lock(mutex_);
  std::stringstream ss;
  WriteBytes(ss);
  const uint64_t vector_count = vectors_.size();

  common::Logger::Instance().Info("Serialized segment {} ({} vectors, {} bytes)",
                                  core::ToUInt64(id_), vector_count, ss.str().size());

  return ss.str();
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
