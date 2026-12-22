// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "absl/status/statusor.h"
#include "core/metadata.h"
#include "core/types.h"
#include "service/vectordb/collection_resolver.h"
#include "storage/segment/segment.h"
#include "storage/segment/segment_store.h"

namespace gvdb::service {

// Finds the segments of a collection on this node, for the read and write
// handlers. The resolver must outlive the locator.
class SegmentLocator {
 public:
  SegmentLocator(std::shared_ptr<storage::ISegmentStore> segment_store,
                 ICollectionResolver& resolver);

  // Every segment on this node that may hold vectors of the collection: the
  // shard-primary segments of the resolver, then every rotated segment that
  // the store tracks for the collection, without duplicates and with the
  // shard primaries first. NotFound when this node has no shard-primary
  // segment of the collection.
  absl::StatusOr<std::vector<std::shared_ptr<storage::Segment>>> CollectionSegments(
      const std::string& collection_name);

  // Every segment of the collection in the local store, with the rotated
  // ones.
  [[nodiscard]] std::vector<std::shared_ptr<storage::Segment>> LocalCollectionSegments(
      core::CollectionId collection_id) const;

  // The metadata of `id` from the first segment in `segments` that has it,
  // or nullopt when no segment has it.
  [[nodiscard]] static std::optional<core::Metadata> FindMetadata(
      core::VectorId id, const std::vector<std::shared_ptr<storage::Segment>>& segments);

 private:
  std::shared_ptr<storage::ISegmentStore> segment_store_;
  ICollectionResolver& resolver_;
};

}  // namespace gvdb::service
