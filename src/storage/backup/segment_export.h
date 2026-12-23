// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "core/status.h"
#include "core/types.h"
#include "storage/segment/segment.h"

namespace gvdb::storage {

// ============================================================================
// SegmentExporter - the files of one segment in a backup
// ============================================================================
//
// A segment has one of two layouts in a backup:
//   - The files of a flush: metadata.txt, vectors.bin and, for a segment with
//     an index, index.faiss. `ExportFlushed` finds them on the disk of the
//     node and copies nothing. A segment with changes after its seal also has
//     changes.log.
//   - A snapshot: growing.bin with the bytes of Segment::SerializeToBytes, and
//     a metadata.txt for people. `Snapshot` writes these files, for a segment
//     whose flush did not run yet.
//
// `Import` makes a segment from the files of either layout. It keeps the
// segment ID and the collection ID. RestoreManager changes them when the
// target needs other ones.

struct SegmentExportFile {
  // Display name of the file as it appears in the backup manifest:
  // one of "metadata.txt", "vectors.bin", "index.faiss", "changes.log",
  // "growing.bin".
  std::string name;
  // Absolute path on this host to read the file from for upload.
  std::filesystem::path source_path;
  uint64_t size = 0;
};

struct SegmentExport {
  bool is_growing = false;
  uint64_t vector_count = 0;
  uint64_t total_size_bytes = 0;
  std::vector<SegmentExportFile> files{};
};

class SegmentExporter {
 public:
  // The files that Segment::Flush wrote to
  // <flushed_segments_root>/segment_<id>/. The segment is sealed. NotFound
  // when the folder has no complete flush. `changes` is the file from
  // Segment::CopyChanges, for a segment that has changes.
  [[nodiscard]] static absl::StatusOr<SegmentExport> ExportFlushed(
      const Segment& segment, const std::filesystem::path& flushed_segments_root,
      const std::optional<std::filesystem::path>& changes);

  // Writes the content that the segment has now to <folder>/segment_<id>/.
  [[nodiscard]] static absl::StatusOr<SegmentExport> Snapshot(const Segment& segment,
                                                              const std::filesystem::path& folder);

  // Makes the segment from the files of an export. The caller hands it to
  // ISegmentStore::AddReplicatedSegment.
  [[nodiscard]] static absl::StatusOr<std::unique_ptr<Segment>> Import(
      const std::filesystem::path& segment_dir, core::SegmentId segment_id);
};

}  // namespace gvdb::storage
