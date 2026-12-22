// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "cluster/datanode/vector_counts.h"

#include <cstdint>

#include "core/types.h"

namespace gvdb::cluster {

proto::internal::VectorCounts CountPrimaryVectors(const storage::ISegmentStore& store,
                                                  const PrimaryTermTracker& tracker) {
  proto::internal::VectorCounts counts;
  auto& by_collection = *counts.mutable_by_collection();
  for (const auto& segment : store.CountVectors()) {
    const uint32_t segment_id = core::ToUInt32(segment.segment_id);
    if (segment_id < core::kFirstStoreSegmentId) {
      const uint32_t shard =
          segment_id - core::ToUInt32(core::ShardSegmentId(segment.collection_id, 0));
      if (!tracker.Get(shard).is_primary) continue;
    }
    by_collection[core::ToUInt32(segment.collection_id)] += segment.vectors;
  }
  return counts;
}

}  // namespace gvdb::cluster
