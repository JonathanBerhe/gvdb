// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "service/vectordb/segment_locator.h"

#include <span>
#include <utility>

#include "absl/container/flat_hash_set.h"
#include "absl/strings/str_cat.h"
#include "core/status.h"

namespace gvdb::service {

namespace {

using Segments = std::vector<std::shared_ptr<storage::Segment>>;

// Adds the segments `ids` of the store to `segments`.
absl::Status AppendSegments(storage::ISegmentStore& store, std::span<const core::SegmentId> ids,
                            Segments& segments) {
  segments.reserve(segments.size() + ids.size());
  return store.ForEachSegment(ids, [&](const auto& segment) {
    segments.push_back(segment);
    return absl::OkStatus();
  });
}

}  // namespace

SegmentLocator::SegmentLocator(std::shared_ptr<storage::ISegmentStore> segment_store,
                               ICollectionResolver& resolver)
    : segment_store_(std::move(segment_store)), resolver_(resolver) {}

absl::StatusOr<std::vector<std::shared_ptr<storage::Segment>>> SegmentLocator::CollectionSegments(
    const std::string& collection_name, std::optional<uint32_t> shard_index) {
  if (shard_index) return ShardSegments(collection_name, *shard_index);

  // The resolver knows the shard-primary segments but not the rotated ones
  // auto-seal created; those live in the store keyed by collection id. Start
  // from the primaries, then add every segment the store tracks for the
  // collection.
  auto segment_ids_result = resolver_.GetSegmentIds(collection_name);
  if (!segment_ids_result.ok()) {
    return segment_ids_result.status();
  }
  const auto& shard_segment_ids = *segment_ids_result;
  if (shard_segment_ids.empty()) {
    return absl::NotFoundError("Segment not found");
  }

  Segments segments;
  RETURN_IF_ERROR(AppendSegments(*segment_store_, shard_segment_ids, segments));
  if (segments.empty()) {
    return absl::NotFoundError("Segment not found");
  }

  absl::flat_hash_set<core::SegmentId> seen;
  for (const auto& segment : segments) seen.insert(segment->GetId());
  auto rotated_ids = segment_store_->GetCollectionSegments(segments.front()->GetCollectionId());
  std::erase_if(rotated_ids, [&](core::SegmentId id) { return seen.contains(id); });
  RETURN_IF_ERROR(AppendSegments(*segment_store_, rotated_ids, segments));

  return segments;
}

absl::StatusOr<std::vector<std::shared_ptr<storage::Segment>>> SegmentLocator::ShardSegments(
    const std::string& collection_name, uint32_t shard_index) {
  ASSIGN_OR_RETURN(const core::CollectionId collection_id,
                   resolver_.GetCollectionId(collection_name));
  ASSIGN_OR_RETURN(auto segments, LocalShardSegments(*segment_store_, collection_id, shard_index));
  if (segments.empty()) {
    return absl::NotFoundError(absl::StrCat("This node has no segment of shard ", shard_index,
                                            " of collection '", collection_name, "'"));
  }
  return segments;
}

absl::StatusOr<std::vector<std::shared_ptr<storage::Segment>>> SegmentLocator::LocalShardSegments(
    storage::ISegmentStore& segment_store, core::CollectionId collection_id, uint32_t shard_index) {
  Segments segments;
  RETURN_IF_ERROR(AppendSegments(
      segment_store, segment_store.GetShardSegments(collection_id, shard_index), segments));
  return segments;
}

absl::StatusOr<std::vector<std::shared_ptr<storage::Segment>>>
SegmentLocator::LocalCollectionSegments(core::CollectionId collection_id) const {
  Segments segments;
  RETURN_IF_ERROR(AppendSegments(*segment_store_,
                                 segment_store_->GetCollectionSegments(collection_id), segments));
  return segments;
}

std::optional<core::Metadata> SegmentLocator::FindMetadata(
    core::VectorId id, const std::vector<std::shared_ptr<storage::Segment>>& segments) {
  for (const auto& segment : segments) {
    auto meta = segment->GetMetadata(id);
    if (meta.ok()) return std::move(*meta);
  }
  return std::nullopt;
}

}  // namespace gvdb::service
