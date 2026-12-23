// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <iosfwd>
#include <memory>
#include <span>
#include <string>
#include <unordered_map>
#include <vector>

#include "absl/functional/function_ref.h"
#include "core/metadata.h"
#include "core/sparse_vector.h"
#include "core/status.h"
#include "core/types.h"
#include "core/vector.h"

namespace gvdb::storage {

using SparseVectorMap = std::unordered_map<uint64_t, core::SparseVector>;
using ExpiryMap = std::unordered_map<uint64_t, int64_t>;

enum class SegmentChangeKind : uint8_t {
  // Adds vectors, with their metadata, sparse vectors and expiry times.
  kAdd = 1,
  // The same, but a vector replaces the vector that has its id.
  kUpsert = 2,
  // Removes the vectors of the ids.
  kDelete = 3,
  // Gives each id its new metadata.
  kSetMetadata = 4,
};

// One change of a segment. It refers to the data of the caller.
struct SegmentChange {
  SegmentChangeKind kind;
  std::span<const core::VectorId> ids;
  // One for each id, or empty for a change without vectors.
  std::span<const core::Vector> vectors{};
  // One for each id, or empty.
  std::span<const core::Metadata> metadata{};
  // By vector id. Null means that there are none.
  const SparseVectorMap* sparse = nullptr;
  const ExpiryMap* expiry = nullptr;
  // The version of the segment after the change, see Segment::GetVersion.
  uint64_t version = 0;
};

// A change with its own data.
struct OwnedSegmentChange {
  SegmentChangeKind kind = SegmentChangeKind::kAdd;
  uint64_t version = 0;
  std::vector<core::VectorId> ids;
  std::vector<core::Vector> vectors;
  std::vector<core::Metadata> metadata;
  SparseVectorMap sparse;
  ExpiryMap expiry;

  // The result refers to this object.
  [[nodiscard]] SegmentChange View() const;
};

// Writes the bytes of a change to `out`. The bytes of several changes can
// follow each other, in a record of a log or in a copy for another node.
void EncodeChange(const SegmentChange& change, std::ostream& out);
// Reads all changes in `bytes`. DataLoss when one of them is not valid.
[[nodiscard]] absl::StatusOr<std::vector<OwnedSegmentChange>> DecodeChanges(
    std::string bytes, core::Dimension dimension);

// What a log says about its segment.
struct SegmentLogHeader {
  core::SegmentId segment_id{};
  core::CollectionId collection_id{};
  uint32_t shard_index = 0;
  core::Dimension dimension = 0;
  core::MetricType metric = core::MetricType::L2;
  core::IndexType index_type = core::IndexType::FLAT;
  // The version of the segment that the log starts with.
  uint64_t version = 0;
  uint64_t first_version = 0;  // Segment::GetFirstVersion
};

// ============================================================================
// SegmentLog: the changes of one growing segment, in a file
// ============================================================================
// The vectors of a growing segment are in memory only. The log keeps each
// change on disk until the segment is flushed, so that a restart can make the
// segment again.
//
// The file starts with an 8-byte mark. Then it has records of the form
// [length:8][crc32c:4][payload:length]. The first record is the header, each
// other record has the changes of one call of Append.
//
// When Append returns, the operating system has the record, so the end of the
// process does not lose it. After Sync, the disk has it, so a power loss does
// not lose it either.
//
// Thread-safety: one thread at a time can call Append. Sync can run at the
// same time.
class SegmentLog {
 public:
  // The log is rewritten only when it is larger than this.
  static constexpr uint64_t kMinRewriteBytes = uint64_t{64} * 1024 * 1024;

  // Makes a new log. `fill` appends the changes that the log starts with. The
  // file gets its name `path` when it is complete and on the disk, and it
  // replaces a log that has the name. When it fails, the old log is still
  // there. The name is safe from a power loss after the first Sync.
  [[nodiscard]] static absl::StatusOr<std::shared_ptr<SegmentLog>> Create(
      const std::string& path, const SegmentLogHeader& header,
      absl::FunctionRef<absl::Status(SegmentLog&)> fill);

  // Reads the log at `path`: calls `on_header` once and then `on_change` for
  // each change, and returns the log, ready for more changes. A crash can cut
  // the last records. The log then ends at the last good record, and the
  // bytes after it move to the file <path>.cut.
  [[nodiscard]] static absl::StatusOr<std::shared_ptr<SegmentLog>> Open(
      const std::string& path, absl::FunctionRef<absl::Status(const SegmentLogHeader&)> on_header,
      absl::FunctionRef<void(const SegmentChange&)> on_change);

  SegmentLog(const SegmentLog&) = delete;
  SegmentLog& operator=(const SegmentLog&) = delete;
  SegmentLog(SegmentLog&&) = delete;
  SegmentLog& operator=(SegmentLog&&) = delete;
  ~SegmentLog();

  // Adds changes in one record: after a crash, the log has all of them or none.
  // If it fails, the log is the same as before.
  [[nodiscard]] absl::Status Append(std::span<const SegmentChange> changes);

  // Puts all records on the disk. Does nothing when they are there already.
  [[nodiscard]] absl::Status Sync();

  // True when the log is much larger than its segment can be, because many
  // records replace or remove older ones. The owner then makes a new log from
  // the segment. The size doubles between two calls that return true.
  [[nodiscard]] bool NeedsRewrite() const;

  // Gives the file another name in the same folder, and replaces a file that
  // has the name. The name is safe from a power loss after the next Sync. No
  // other thread can use the log during the call.
  [[nodiscard]] absl::Status Rename(const std::string& path);

  // Waits until the log doubles again, after a rewrite that failed.
  void PostponeRewrite() { base_size_ = size_; }

  [[nodiscard]] const std::string& path() const { return path_; }
  [[nodiscard]] uint64_t size() const { return size_; }

 private:
  SegmentLog(std::string path, int fd, uint64_t size);

  [[nodiscard]] absl::Status AppendRecord(const std::string& payload);

  // Counts a change in a record that ends at `size` for NeedsRewrite.
  void CountChange(SegmentChangeKind kind, uint64_t size);

  std::string path_;
  int fd_;
  // The end of the last good record.
  uint64_t size_;
  // The size before the first record that replaces or removes data of an older
  // one. Up to there, the log holds only data that the segment has too.
  uint64_t base_size_ = 0;
  bool replaces_records_ = false;
  // A failed write left bytes after `size_` that nothing can remove.
  bool broken_ = false;
  std::atomic<bool> dirty_{false};
  // The name of a new file is not on the disk yet.
  std::atomic<bool> name_dirty_{false};
};

}  // namespace gvdb::storage
