// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "server/builders.h"

#include <doctest/doctest.h>

#include <cstddef>
#include <filesystem>
#include <memory>
#include <string>
#include <utility>

#include "config/config.h"
#include "core/config.h"
#include "core/types.h"
#include "support/temp_dir.h"
#include "support/vectors.h"
#include "support/wait.h"

namespace gvdb {
namespace {

// The data nodes of a cluster have the same object store configuration. Two
// nodes can hold a segment with the same id, for example the primary and the
// replica of a shard.
TEST_CASE("Data nodes that share a bucket keep their segments apart") {
  constexpr core::Dimension kDimension = 4;
  const auto collection = core::MakeCollectionId(1);
  const auto shard = core::ShardSegmentId(collection, 0);

  test::ScopedTempDir temp_dir("gvdb_builders_test");
  config::StorageConfig storage;
  storage.object_store.type = "filesystem";
  storage.object_store.bucket = (temp_dir / "bucket").string();
  storage.object_store.prefix = "gvdb";
  std::filesystem::create_directories(storage.object_store.bucket);

  const auto build = [&](const std::string& node, const std::string& disk) {
    return server::BuildSegmentStore(storage, (temp_dir / disk).string(),
                                     server::ObjectStoreFailure::kStop, node);
  };
  const auto upload_shard = [&](const std::string& node, size_t vectors) {
    auto parts = build(node, node);
    REQUIRE(parts.ok());
    auto& store = *parts->segment_store;
    REQUIRE(store
                .CreateSegmentWithId(shard, collection, kDimension, core::MetricType::L2,
                                     core::IndexType::FLAT)
                .ok());
    REQUIRE(store
                .WriteVectors(shard, test::RandomVectors(vectors, kDimension, 42),
                              test::SequentialIds(vectors, 1))
                .ok());
    core::IndexConfig flat;
    flat.index_type = core::IndexType::FLAT;
    flat.dimension = kDimension;
    REQUIRE(store.SealSegment(shard, flat).ok());
    REQUIRE(store.FlushSegment(shard).ok());
    const auto manifest =
        std::filesystem::path(storage.object_store.bucket) / "gvdb" / node / "manifest.json";
    REQUIRE(test::WaitFor([&] { return std::filesystem::exists(manifest); }));
  };
  upload_shard("node-101", 10);
  upload_shard("node-102", 20);

  // Each node loses its disk and loads its own segment from the bucket.
  const auto count_after_disk_loss = [&](const std::string& node) -> size_t {
    auto parts = build(node, node + "-new-disk");
    REQUIRE(parts.ok());
    const auto segment = parts->segment_store->GetSegment(shard).value_or(nullptr);
    return segment == nullptr ? 0 : segment->GetVectorCount();
  };
  CHECK_EQ(count_after_disk_loss("node-101"), 10);
  CHECK_EQ(count_after_disk_loss("node-102"), 20);
}

// The end of the store syncs the logs of the segments and waits for the uploads
// that run. Thus the program must not keep the store alive after its last user.
TEST_CASE("A program that seals full segments inline can end its store") {
  constexpr core::Dimension kDimension = 256;
  const auto collection = core::MakeCollectionId(1);
  const auto shard = core::ShardSegmentId(collection, 0);

  test::ScopedTempDir temp_dir("gvdb_builders_test");
  config::StorageConfig storage;
  storage.segment_max_size_mb = 1;
  auto parts =
      server::BuildSegmentStore(storage, temp_dir.str(), server::ObjectStoreFailure::kStop);
  REQUIRE(parts.ok());
  auto store = std::move(parts->segment_store);
  server::SealFullSegmentsInline(*store);

  // 1000 vectors of 1 KB leave no room for 100 KB more.
  REQUIRE(store
              ->CreateSegmentWithId(shard, collection, kDimension, core::MetricType::L2,
                                    core::IndexType::FLAT)
              .ok());
  REQUIRE(store
              ->WriteVectors(shard, test::RandomVectors(1000, kDimension, 42),
                             test::SequentialIds(1000, 1))
              .ok());
  const auto next = store->GetWritableSegment(collection, 0, size_t{100} * 1024);
  REQUIRE(next != nullptr);
  CHECK(next->GetId() != shard);
  const auto full = store->GetSegment(shard).value_or(nullptr);
  REQUIRE(full != nullptr);
  CHECK_EQ(full->GetState(), core::SegmentState::SEALED);

  const std::weak_ptr<storage::ISegmentStore> weak = store;
  store.reset();
  CHECK(weak.expired());
}

}  // namespace
}  // namespace gvdb
