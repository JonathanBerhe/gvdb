// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include "cluster/datanode/primary_term_tracker.h"
#include "internal.pb.h"
#include "storage/segment/segment_store.h"

namespace gvdb::cluster {

// Counts the vectors of each collection for the heartbeat of a data node. A
// replica is a copy of the segment of a shard, so the segment of a shard
// counts only on the primary node of the shard. Every other segment comes
// from writes, and only a primary node accepts writes.
proto::internal::VectorCounts CountPrimaryVectors(const storage::ISegmentStore& store,
                                                  const PrimaryTermTracker& tracker);

}  // namespace gvdb::cluster
