// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "storage/segment/segment_store.h"

#include <algorithm>
#include <cstddef>

namespace gvdb::storage {

absl::StatusOr<std::shared_ptr<Segment>> ISegmentStore::GetAnySegment(
    std::span<const core::SegmentId> ids) {
  absl::Status error = absl::NotFoundError("Segment not found");
  for (const auto id : ids) {
    auto segment = GetSegment(id);
    if (segment.ok()) return segment;
    if (!absl::IsNotFound(segment.status())) error = segment.status();
  }
  return error;
}

absl::Status ISegmentStore::ForEachSegment(
    std::span<const core::SegmentId> ids,
    absl::FunctionRef<absl::Status(const std::shared_ptr<Segment>&)> visit) {
  for (const auto id : ids) {
    const auto segment = GetSegment(id);
    if (absl::IsNotFound(segment.status())) continue;
    if (!segment.ok()) return segment.status();
    RETURN_IF_ERROR(visit(*segment));
  }
  return absl::OkStatus();
}

absl::StatusOr<core::SearchResult> ISegmentStore::SearchCollection(core::CollectionId collection_id,
                                                                   const core::Vector& query,
                                                                   int k) {
  core::SearchResult result;
  auto& entries = result.entries;
  RETURN_IF_ERROR(ForEachSegment(
      GetCollectionSegments(collection_id), [&](const auto& segment) -> absl::Status {
        ASSIGN_OR_RETURN(const auto found, segment->Search(query, k));
        entries.insert(entries.end(), found.entries.begin(), found.entries.end());
        result.ExpireAt(found.expires_at);
        return absl::OkStatus();
      }));

  const auto keep = std::min(entries.size(), static_cast<size_t>(std::max(k, 0)));
  std::ranges::partial_sort(entries, entries.begin() + static_cast<std::ptrdiff_t>(keep),
                            [](const auto& a, const auto& b) { return a.distance < b.distance; });
  entries.resize(keep);
  return result;
}

}  // namespace gvdb::storage
