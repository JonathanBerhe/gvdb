// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "cluster/datanode/vector_counts.h"

#include <cstdint>

#include <algorithm>
#include <cstdint>
#include "core/types.h"

namespace gvdb::cluster {

proto::internal::VectorCounts CountPrimaryVectors(const storage::ISegmentStore& store,
                                                  const PrimaryTermTracker& tracker) {
  proto::internal::VectorCounts counts;
  auto& by_collection = *counts.mutable_by_collection();
  for (const auto& segment : store.ListSegments()) {
    const uint32_t collection_id = core::ToUInt32(segment.collection_id);
    counts.set_highest_collection_id(std::max(counts.highest_collection_id(), collection_id));
    if (!tracker.Get(segment.shard_index).is_primary) continue;
    by_collection[collection_id] += segment.vectors;
  }
  return counts;
}

}  // namespace gvdb::cluster
