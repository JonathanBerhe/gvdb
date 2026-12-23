// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "storage/backup/segment_export.h"

#include <fstream>
#include <system_error>
#include <utility>

#include "absl/strings/str_cat.h"
#include "common/file_util.h"
#include "core/status.h"

namespace gvdb::storage {

namespace {

constexpr const char* kMetadataFile = "metadata.txt";
constexpr const char* kVectorsFile = "vectors.bin";
constexpr const char* kIndexFile = "index.faiss";
constexpr const char* kChangesFile = "changes.log";
constexpr const char* kGrowingFile = "growing.bin";

std::filesystem::path SegmentFolder(const std::filesystem::path& root, const Segment& segment) {
  return root / absl::StrCat("segment_", core::ToUInt64(segment.GetId()));
}

absl::Status AddFile(SegmentExport& out, const char* name, const std::filesystem::path& path) {
  std::error_code ec;
  const uint64_t size = std::filesystem::file_size(path, ec);
  if (ec) {
    return absl::NotFoundError(absl::StrCat("Cannot read ", path.string(), ": ", ec.message()));
  }
  out.files.push_back({.name = name, .source_path = path, .size = size});
  out.total_size_bytes += size;
  return absl::OkStatus();
}

// A companion of growing.bin for people. Import does not read it. It has the
// key=value format of the metadata.txt that Segment::Flush writes.
std::string RenderSnapshotMetadata(const Segment& segment, bool growing) {
  return absl::StrCat("segment_id=", core::ToUInt64(segment.GetId()), "\n",               //
                      "collection_id=", core::ToUInt32(segment.GetCollectionId()), "\n",  //
                      "shard_index=", segment.GetShardIndex(), "\n",                      //
                      "dimension=", segment.GetDimension(), "\n",                         //
                      "metric=", std::to_underlying(segment.GetMetric()), "\n",           //
                      "vector_count=", segment.GetVectorCount(), "\n",                    //
                      "index_type=", std::to_underlying(segment.GetIndexType()), "\n",    //
                      "state=", growing ? "growing" : "sealed", "\n");
}

}  // namespace

// ============================================================================
// Export
// ============================================================================

absl::StatusOr<SegmentExport> SegmentExporter::ExportFlushed(
    const Segment& segment, const std::filesystem::path& flushed_segments_root,
    const std::optional<std::filesystem::path>& changes) {
  SegmentExport out{.vector_count = segment.GetVectorCount()};
  const auto folder = SegmentFolder(flushed_segments_root, segment);
  // A flush writes metadata.txt last, so the other files are complete when it
  // is there.
  RETURN_IF_ERROR(AddFile(out, kMetadataFile, folder / kMetadataFile));
  RETURN_IF_ERROR(AddFile(out, kVectorsFile, folder / kVectorsFile));
  std::error_code ec;
  if (std::filesystem::exists(folder / kIndexFile, ec)) {
    RETURN_IF_ERROR(AddFile(out, kIndexFile, folder / kIndexFile));
  }
  if (changes) RETURN_IF_ERROR(AddFile(out, kChangesFile, *changes));
  return out;
}

absl::StatusOr<SegmentExport> SegmentExporter::Snapshot(const Segment& segment,
                                                        const std::filesystem::path& folder) {
  SegmentExport out{.is_growing = segment.GetState() == core::SegmentState::GROWING,
                    .vector_count = segment.GetVectorCount()};
  ASSIGN_OR_RETURN(const auto bytes, segment.SerializeToBytes());

  const auto segment_folder = SegmentFolder(folder, segment);
  std::error_code ec;
  std::filesystem::create_directories(segment_folder, ec);
  if (ec) {
    return absl::InternalError(
        absl::StrCat("Failed to create ", segment_folder.string(), ": ", ec.message()));
  }
  const auto write = [&](const char* name, const std::string& content) -> absl::Status {
    const auto path = segment_folder / name;
    std::ofstream file(path, std::ios::binary);
    file.write(content.data(), static_cast<std::streamsize>(content.size()));
    file.close();
    if (!file) return absl::InternalError(absl::StrCat("Failed to write ", path.string()));
    return AddFile(out, name, path);
  };
  RETURN_IF_ERROR(write(kGrowingFile, bytes));
  RETURN_IF_ERROR(write(kMetadataFile, RenderSnapshotMetadata(segment, out.is_growing)));
  return out;
}

// ============================================================================
// Import
// ============================================================================

absl::StatusOr<std::unique_ptr<Segment>> SegmentExporter::Import(
    const std::filesystem::path& segment_dir, core::SegmentId segment_id) {
  std::error_code ec;
  if (!std::filesystem::is_directory(segment_dir, ec)) {
    return absl::NotFoundError(
        absl::StrCat("Segment import directory not found: ", segment_dir.string()));
  }

  auto growing_path = segment_dir / kGrowingFile;
  auto vectors_path = segment_dir / kVectorsFile;

  const bool has_growing = std::filesystem::exists(growing_path, ec);
  const bool has_vectors = std::filesystem::exists(vectors_path, ec);

  if (has_growing) {
    auto bytes_or = common::ReadFileToString(growing_path.string());
    if (!bytes_or.ok()) return bytes_or.status();
    auto seg_or = Segment::DeserializeFromBytes(*bytes_or);
    if (!seg_or.ok()) return seg_or.status();
    return std::move(*seg_or);
  }

  if (!has_vectors) {
    return absl::InvalidArgumentError(absl::StrCat("Segment import directory ",
                                                   segment_dir.string(),
                                                   " has neither growing.bin nor vectors.bin"));
  }

  // Sealed-layout: Segment::Load expects <base>/segment_<id>/<files>.
  // The caller is responsible for staging the files under that name
  // (typically the RestoreManager places them at
  //   <staging>/shard_<shard_id>/segment_<segment_id>/...).
  // Recover the base path = parent of segment_dir; Load wants the
  // *parent* of segment_<id>/.
  auto base_path = segment_dir.parent_path();
  return Segment::Load(base_path.string(), segment_id);
}

}  // namespace gvdb::storage
