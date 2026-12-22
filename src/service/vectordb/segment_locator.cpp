// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "service/vectordb/segment_locator.h"

#include <unordered_set>
#include <utility>

namespace gvdb::service {

SegmentLocator::SegmentLocator(std::shared_ptr<storage::ISegmentStore> segment_store,
                               ICollectionResolver& resolver)
    : segment_store_(std::move(segment_store)), resolver_(resolver) {}

absl::StatusOr<std::vector<std::shared_ptr<storage::Segment>>> SegmentLocator::CollectionSegments(
    const std::string& collection_name) {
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

  std::vector<std::shared_ptr<storage::Segment>> segments;
  std::unordered_set<uint32_t> seen;
  bool have_collection = false;
  core::CollectionId collection_id{};

  for (const auto& seg_id : shard_segment_ids) {
    auto segment = segment_store_->GetSegment(seg_id);
    if (!segment) continue;
    if (!have_collection) {
      collection_id = segment->GetCollectionId();
      have_collection = true;
    }
    if (seen.insert(core::ToUInt32(seg_id)).second) {
      segments.push_back(segment);
    }
  }

  if (!have_collection) {
    return absl::NotFoundError("Segment not found");
  }

  for (const auto& seg_id : segment_store_->GetCollectionSegments(collection_id)) {
    if (!seen.insert(core::ToUInt32(seg_id)).second) continue;
    auto segment = segment_store_->GetSegment(seg_id);
    if (segment) segments.push_back(segment);
  }

  return segments;
}

std::vector<std::shared_ptr<storage::Segment>> SegmentLocator::LocalCollectionSegments(
    core::CollectionId collection_id) const {
  std::vector<std::shared_ptr<storage::Segment>> segments;
  for (const auto& seg_id : segment_store_->GetCollectionSegments(collection_id)) {
    if (auto segment = segment_store_->GetSegment(seg_id)) segments.push_back(segment);
  }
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
