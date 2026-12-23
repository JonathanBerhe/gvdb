// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "storage/segment/segment_log.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <sstream>
#include <string_view>
#include <type_traits>
#include <utility>

#include "absl/crc/crc32c.h"
#include "absl/strings/str_cat.h"
#include "common/file_util.h"
#include "common/logger.h"

namespace gvdb::storage {

namespace {

// The last character is the version of the format.
constexpr std::string_view kMark = "GVDBLOG5";
constexpr size_t kFrameBytes = sizeof(uint64_t) + sizeof(uint32_t);

absl::Status FileError(std::string_view what, const std::string& path) {
  return absl::InternalError(absl::StrCat(what, " ", path, ": ", std::strerror(errno)));
}

// ---------- Values in a payload ----------

template <typename T>
void Write(std::ostream& out, const T& value) {
  static_assert(std::is_trivially_copyable_v<T>);
  out.write(reinterpret_cast<const char*>(&value), sizeof(value));
}

template <typename T>
T Read(std::istream& in) {
  static_assert(std::is_trivially_copyable_v<T>);
  T value{};
  in.read(reinterpret_cast<char*>(&value), sizeof(value));
  return value;
}

// The number of items that follow. Each item has at least `item_bytes`, so a
// number that does not fit the rest of the payload makes the stream fail.
size_t ReadCount(std::istream& in, size_t payload_bytes, size_t item_bytes) {
  const auto count = Read<uint64_t>(in);
  if (!in || count > payload_bytes / item_bytes) {
    in.setstate(std::ios::failbit);
    return 0;
  }
  return static_cast<size_t>(count);
}

std::string EncodeHeader(const SegmentLogHeader& header) {
  std::ostringstream out;
  Write(out, header.segment_id);
  Write(out, header.collection_id);
  Write(out, header.shard_index);
  Write(out, header.dimension);
  Write(out, header.metric);
  Write(out, header.index_type);
  Write(out, header.version);
  Write(out, header.first_version);
  return std::move(out).str();
}

absl::StatusOr<SegmentLogHeader> DecodeHeader(std::string payload) {
  std::istringstream in(std::move(payload));
  SegmentLogHeader header;
  header.segment_id = Read<core::SegmentId>(in);
  header.collection_id = Read<core::CollectionId>(in);
  header.shard_index = Read<uint32_t>(in);
  header.dimension = Read<core::Dimension>(in);
  header.metric = Read<core::MetricType>(in);
  header.index_type = Read<core::IndexType>(in);
  header.version = Read<uint64_t>(in);
  header.first_version = Read<uint64_t>(in);
  if (!in || header.dimension == 0) return absl::DataLossError("the header is not valid");
  return header;
}

// Reads the next change of a payload with `payload_bytes` bytes.
absl::StatusOr<OwnedSegmentChange> DecodeChange(std::istream& in, size_t payload_bytes,
                                                core::Dimension dimension) {
  OwnedSegmentChange change;
  const auto kind = Read<uint8_t>(in);
  change.version = Read<uint64_t>(in);

  change.ids.resize(ReadCount(in, payload_bytes, sizeof(core::VectorId)));
  in.read(reinterpret_cast<char*>(change.ids.data()),
          static_cast<std::streamsize>(change.ids.size() * sizeof(core::VectorId)));

  const size_t vector_count = ReadCount(in, payload_bytes, dimension * sizeof(float));
  change.vectors.reserve(vector_count);
  std::vector<float> values(dimension);
  for (size_t i = 0; i < vector_count; ++i) {
    in.read(reinterpret_cast<char*>(values.data()),
            static_cast<std::streamsize>(values.size() * sizeof(float)));
    change.vectors.emplace_back(values);
  }

  const size_t metadata_count = ReadCount(in, payload_bytes, 1);
  change.metadata.reserve(metadata_count);
  for (size_t i = 0; i < metadata_count; ++i) {
    ASSIGN_OR_RETURN(auto metadata, core::MetadataSerializer::Deserialize(in));
    change.metadata.push_back(std::move(metadata));
  }

  const size_t sparse_count = ReadCount(in, payload_bytes, 2 * sizeof(uint64_t));
  for (size_t i = 0; i < sparse_count; ++i) {
    const auto id = Read<uint64_t>(in);
    const size_t entry_count = ReadCount(in, payload_bytes, sizeof(uint32_t) + sizeof(float));
    std::vector<core::SparseVector::Entry> entries;
    entries.reserve(entry_count);
    for (size_t j = 0; j < entry_count; ++j) {
      const auto index = Read<uint32_t>(in);
      entries.emplace_back(index, Read<float>(in));
    }
    change.sparse.emplace(id, core::SparseVector(std::move(entries)));
  }

  const size_t expiry_count = ReadCount(in, payload_bytes, 2 * sizeof(uint64_t));
  for (size_t i = 0; i < expiry_count; ++i) {
    const auto id = Read<uint64_t>(in);
    change.expiry.emplace(id, Read<int64_t>(in));
  }

  if (!in || kind < std::to_underlying(SegmentChangeKind::kAdd) ||
      kind > std::to_underlying(SegmentChangeKind::kSetMetadata)) {
    return absl::DataLossError("a change is not valid");
  }
  change.kind = static_cast<SegmentChangeKind>(kind);
  const bool has_vectors =
      change.kind == SegmentChangeKind::kAdd || change.kind == SegmentChangeKind::kUpsert;
  const bool needs_metadata = change.kind == SegmentChangeKind::kSetMetadata;
  if (change.vectors.size() != (has_vectors ? change.ids.size() : 0) ||
      (change.metadata.size() != change.ids.size() &&
       (needs_metadata || !change.metadata.empty()))) {
    return absl::DataLossError("a change does not have one value for each id");
  }
  return change;
}

// ---------- Records in the file ----------

absl::Status WriteAt(int fd, uint64_t offset, std::string_view bytes, const std::string& path) {
  while (!bytes.empty()) {
    const ssize_t written = ::pwrite(fd, bytes.data(), bytes.size(), static_cast<off_t>(offset));
    if (written < 0) {
      if (errno == EINTR) continue;
      return FileError("Cannot write", path);
    }
    offset += static_cast<uint64_t>(written);
    bytes.remove_prefix(static_cast<size_t>(written));
  }
  return absl::OkStatus();
}

uint32_t Checksum(std::string_view payload) {
  return static_cast<uint32_t>(absl::ComputeCrc32c(payload));
}

// Reads the payload of the next record. False when the bytes that follow are
// not a complete, good record. An empty record is not good, because a power
// loss can leave zeros at the end of a file.
bool ReadRecord(std::istream& in, uint64_t bytes_left, std::string& payload) {
  if (bytes_left < kFrameBytes) return false;
  const auto length = Read<uint64_t>(in);
  const auto checksum = Read<uint32_t>(in);
  if (!in || length == 0 || length > bytes_left - kFrameBytes) return false;
  payload.resize(static_cast<size_t>(length));
  in.read(payload.data(), static_cast<std::streamsize>(length));
  return in && Checksum(payload) == checksum;
}

// Moves the bytes of `path` from `end` on to the file <path>.cut.
absl::Status CutEnd(const std::string& path, uint64_t end) {
  const std::string cut_path = path + ".cut";
  std::ifstream in(path, std::ios::binary);
  std::ofstream out(cut_path, std::ios::binary | std::ios::trunc);
  in.seekg(static_cast<std::streamoff>(end));
  out << in.rdbuf();
  out.close();
  if (!in || !out) return absl::InternalError(absl::StrCat("Cannot write ", cut_path));
  if (::truncate(path.c_str(), static_cast<off_t>(end)) != 0) {
    return FileError("Cannot shorten", path);
  }
  return absl::OkStatus();
}

}  // namespace

SegmentChange OwnedSegmentChange::View() const {
  return {.kind = kind,
          .ids = ids,
          .vectors = vectors,
          .metadata = metadata,
          .sparse = &sparse,
          .expiry = &expiry,
          .version = version};
}

void EncodeChange(const SegmentChange& change, std::ostream& out) {
  Write(out, change.kind);
  Write(out, change.version);
  Write(out, uint64_t{change.ids.size()});
  out.write(reinterpret_cast<const char*>(change.ids.data()),
            static_cast<std::streamsize>(change.ids.size_bytes()));

  Write(out, uint64_t{change.vectors.size()});
  for (const auto& vector : change.vectors) {
    out.write(reinterpret_cast<const char*>(vector.data()),
              static_cast<std::streamsize>(vector.byte_size()));
  }

  Write(out, uint64_t{change.metadata.size()});
  for (const auto& metadata : change.metadata) core::MetadataSerializer::Serialize(metadata, out);

  Write(out, uint64_t{change.sparse != nullptr ? change.sparse->size() : 0});
  if (change.sparse != nullptr) {
    for (const auto& [id, sparse] : *change.sparse) {
      Write(out, id);
      Write(out, uint64_t{sparse.nnz()});
      for (const auto& [index, value] : sparse.entries()) {
        Write(out, index);
        Write(out, value);
      }
    }
  }

  Write(out, uint64_t{change.expiry != nullptr ? change.expiry->size() : 0});
  if (change.expiry != nullptr) {
    for (const auto& [id, expiry] : *change.expiry) {
      Write(out, id);
      Write(out, expiry);
    }
  }
}

absl::StatusOr<std::vector<OwnedSegmentChange>> DecodeChanges(std::string bytes,
                                                              core::Dimension dimension) {
  const size_t size = bytes.size();
  std::istringstream in(std::move(bytes));
  std::vector<OwnedSegmentChange> changes;
  while (in.peek() != std::istringstream::traits_type::eof()) {
    ASSIGN_OR_RETURN(auto change, DecodeChange(in, size, dimension));
    changes.push_back(std::move(change));
  }
  return changes;
}

SegmentLog::SegmentLog(std::string path, int fd, uint64_t size)
    : path_(std::move(path)), fd_(fd), size_(size) {}

SegmentLog::~SegmentLog() {
  if (fd_ >= 0) ::close(fd_);
}

absl::StatusOr<std::shared_ptr<SegmentLog>> SegmentLog::Create(
    const std::string& path, const SegmentLogHeader& header,
    absl::FunctionRef<absl::Status(SegmentLog&)> fill) {
  std::shared_ptr<SegmentLog> log;
  RETURN_IF_ERROR(common::ReplaceFile(path, [&](const std::string& tmp_path) -> absl::Status {
    const int fd = ::open(tmp_path.c_str(), O_RDWR | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) return FileError("Cannot create", tmp_path);
    // The descriptor stays good when the file gets its name `path`.
    log.reset(new SegmentLog(path, fd, 0));
    RETURN_IF_ERROR(WriteAt(fd, 0, kMark, tmp_path));
    log->size_ = kMark.size();
    RETURN_IF_ERROR(log->AppendRecord(EncodeHeader(header)));
    return fill(*log);
  }));
  // ReplaceFile put the content on the disk.
  log->dirty_ = false;
  log->name_dirty_ = true;
  log->replaces_records_ = false;
  log->base_size_ = log->size_;
  return log;
}

absl::StatusOr<std::shared_ptr<SegmentLog>> SegmentLog::Open(
    const std::string& path, absl::FunctionRef<absl::Status(const SegmentLogHeader&)> on_header,
    absl::FunctionRef<void(const SegmentChange&)> on_change) {
  uint64_t end = kMark.size();
  uint64_t file_size = 0;
  std::shared_ptr<SegmentLog> log(new SegmentLog(path, -1, 0));
  {
    std::ifstream in(path, std::ios::binary | std::ios::ate);
    if (!in.is_open()) return absl::NotFoundError(absl::StrCat("Cannot open ", path));
    file_size = static_cast<uint64_t>(in.tellg());
    in.seekg(0);
    std::array<char, kMark.size()> mark{};
    in.read(mark.data(), mark.size());
    if (!in || std::string_view(mark.data(), mark.size()) != kMark) {
      return absl::DataLossError(absl::StrCat(path, " is not a segment log of this version"));
    }

    std::string payload;
    if (!ReadRecord(in, file_size - end, payload)) {
      return absl::DataLossError(absl::StrCat("Cannot read the header of ", path));
    }
    end += kFrameBytes + payload.size();
    ASSIGN_OR_RETURN(const auto header, DecodeHeader(std::move(payload)));
    RETURN_IF_ERROR(on_header(header));

    while (end < file_size && ReadRecord(in, file_size - end, payload)) {
      end += kFrameBytes + payload.size();
      ASSIGN_OR_RETURN(const auto changes, DecodeChanges(std::move(payload), header.dimension));
      for (const auto& change : changes) {
        log->CountChange(change.kind, end);
        on_change(change.View());
      }
    }
  }

  if (end < file_size) {
    RETURN_IF_ERROR(CutEnd(path, end));
    common::Logger::Instance().Warn(
        "The last {} bytes of {} are not a complete record, because the process or the machine "
        "stopped during a write. They are now in {}.cut",
        file_size - end, path, path);
  }

  log->fd_ = ::open(path.c_str(), O_RDWR | O_CLOEXEC);
  if (log->fd_ < 0) return FileError("Cannot open", path);
  log->size_ = end;
  // The process that wrote the records can have stopped before its last Sync.
  log->dirty_ = true;
  return log;
}

absl::Status SegmentLog::AppendRecord(const std::string& payload) {
  if (broken_) {
    return absl::InternalError(absl::StrCat("An earlier write to ", path_, " failed"));
  }
  const uint64_t length = payload.size();
  const uint32_t checksum = Checksum(payload);
  std::array<char, kFrameBytes> frame{};
  std::memcpy(frame.data(), &length, sizeof(length));
  std::memcpy(frame.data() + sizeof(length), &checksum, sizeof(checksum));

  auto status = WriteAt(fd_, size_, {frame.data(), frame.size()}, path_);
  if (status.ok()) status = WriteAt(fd_, size_ + kFrameBytes, payload, path_);
  if (!status.ok()) {
    // Remove the part of the record that is there, or the next record comes
    // after bytes that end the log for a reader.
    broken_ = ::ftruncate(fd_, static_cast<off_t>(size_)) != 0;
    return status;
  }
  size_ += kFrameBytes + length;
  dirty_ = true;
  return absl::OkStatus();
}

absl::Status SegmentLog::Append(std::span<const SegmentChange> changes) {
  std::ostringstream payload;
  for (const auto& change : changes) EncodeChange(change, payload);
  RETURN_IF_ERROR(AppendRecord(std::move(payload).str()));
  for (const auto& change : changes) CountChange(change.kind, size_);
  return absl::OkStatus();
}

void SegmentLog::CountChange(SegmentChangeKind kind, uint64_t size) {
  replaces_records_ |= kind != SegmentChangeKind::kAdd;
  if (!replaces_records_) base_size_ = size;
}

absl::Status SegmentLog::Sync() {
  if (name_dirty_.exchange(false)) {
    if (auto status = common::SyncDirectory(std::filesystem::path(path_).parent_path());
        !status.ok()) {
      name_dirty_ = true;
      return status;
    }
  }
  if (dirty_.exchange(false) && ::fsync(fd_) != 0) {
    dirty_ = true;
    return FileError("Cannot sync", path_);
  }
  return absl::OkStatus();
}

absl::Status SegmentLog::Rename(const std::string& path) {
  std::error_code ec;
  std::filesystem::rename(path_, path, ec);
  if (ec) {
    return absl::InternalError(
        absl::StrCat("Cannot rename ", path_, " to ", path, ": ", ec.message()));
  }
  path_ = path;
  name_dirty_ = true;
  return absl::OkStatus();
}

bool SegmentLog::NeedsRewrite() const {
  return replaces_records_ && size_ > std::max(kMinRewriteBytes, 2 * base_size_);
}

}  // namespace gvdb::storage
