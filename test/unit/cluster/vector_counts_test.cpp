// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "cluster/datanode/vector_counts.h"

#include <doctest/doctest.h>

#include <cstddef>
#include <cstdint>
#include <utility>

#include "cluster/datanode/primary_term_tracker.h"
#include "core/types.h"
#include "index/index_factory.h"
#include "storage/segment/segment_manager.h"
#include "support/temp_dir.h"
#include "support/vectors.h"

namespace gvdb::cluster {
namespace {

TEST_CASE("CountPrimaryVectors leaves out the replicas of other nodes") {
  constexpr core::Dimension kDimension = 4;
  test::ScopedTempDir temp_dir("gvdb_vector_counts_test");
  index::IndexFactory index_factory;
  storage::SegmentManager store(temp_dir.str(), &index_factory);

  const auto write = [&](core::SegmentId segment, size_t count) {
    REQUIRE(store
                .WriteVectors(segment, test::RandomVectors(count, kDimension),
                              test::SequentialIds(count))
                .ok());
  };
  const auto add_shard = [&](core::CollectionId collection, uint32_t shard, size_t count) {
    const auto id = core::ShardSegmentId(collection, shard);
    REQUIRE(store
                .CreateSegmentWithId(id, collection, kDimension, core::MetricType::L2,
                                     core::IndexType::FLAT)
                .ok());
    write(id, count);
  };

  // This node is the primary of shard 0 and has a replica of shard 1. It
  // does not know shard 2 yet.
  const auto docs = core::MakeCollectionId(1);
  const auto images = core::MakeCollectionId(2);
  add_shard(docs, 0, 10);
  add_shard(docs, 1, 20);
  add_shard(docs, 2, 40);
  add_shard(images, 1, 80);
  // Shards 0 and 1 also have a second segment, because their first one is
  // sealed.
  core::IndexConfig flat;
  flat.index_type = core::IndexType::FLAT;
  flat.dimension = kDimension;
  for (const auto& [shard, count] : {std::pair{0U, 5UL}, std::pair{1U, 160UL}}) {
    REQUIRE(store.SealSegment(core::ShardSegmentId(docs, shard), flat).ok());
    const auto second = store.GetWritableSegment(docs, shard, 0);
    REQUIRE(second != nullptr);
    write(second->GetId(), count);
  }

  PrimaryTermTracker tracker;
  REQUIRE(tracker.RecordPrimary(0, 1));
  REQUIRE(tracker.RecordNotPrimary(1, 1));

  const auto counts = CountPrimaryVectors(store, tracker);
  REQUIRE_EQ(counts.by_collection().size(), 1);
  CHECK_EQ(counts.by_collection().at(core::ToUInt32(docs)), 15);
  CHECK_EQ(counts.highest_collection_id(), core::ToUInt32(images));
}

}  // namespace
}  // namespace gvdb::cluster
