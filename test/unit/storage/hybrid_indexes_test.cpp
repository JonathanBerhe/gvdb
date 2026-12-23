// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "storage/segment/hybrid_indexes.h"

#include <doctest/doctest.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <set>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "core/types.h"
#include "core/vector.h"
#include "storage/segment/segment.h"

namespace gvdb::storage {
namespace {

core::VectorId Id(uint64_t id) { return core::MakeVectorId(id); }

core::Metadata Text(const std::string& field, const std::string& text) {
  return {{field, core::MetadataValue(text)}};
}

TEST_CASE("The hybrid indexes are built once for each content") {
  std::unordered_map<uint64_t, core::Metadata> metadata = {{1, Text("title", "red shoes")},
                                                           {2, Text("body", "red shoes")}};
  std::unordered_map<uint64_t, core::SparseVector> vectors = {{1, core::SparseVector({{5, 1.0F}})}};
  HybridIndexes indexes;
  const auto matches = [&](const std::string& field) {
    const auto index = indexes.Text(field, metadata);
    REQUIRE(index.ok());
    REQUIRE(*index != nullptr);
    const auto found = (*index)->Search("shoes", 10);
    REQUIRE(found.ok());
    std::set<uint64_t> ids;
    for (const auto& entry : found->entries) ids.insert(core::ToUInt64(entry.id));
    return ids;
  };
  CHECK_EQ(matches("title"), std::set<uint64_t>{1});
  CHECK_EQ(matches("body"), std::set<uint64_t>{2});

  // The maps change without a Clear, so a second build would show.
  metadata[3] = Text("title", "blue shoes");
  vectors.emplace(2, core::SparseVector({{5, 2.0F}}));
  const auto* sparse = *indexes.Sparse(vectors);
  vectors.erase(1);
  CHECK_EQ(matches("title"), std::set<uint64_t>{1});
  CHECK_EQ(*indexes.Sparse(vectors), sparse);

  indexes.Clear();
  CHECK_EQ(matches("title"), std::set<uint64_t>{1, 3});
  const core::SparseVector query({{5, 1.0F}});
  CHECK_EQ((*indexes.Sparse(vectors))->Search(query, 10)->entries.size(), 1);
}

TEST_CASE("A field without text has no text index") {
  const std::unordered_map<uint64_t, core::Metadata> metadata = {
      {1, {{"price", core::MetadataValue(int64_t{5})}}}};
  HybridIndexes indexes;
  for (const std::string field : {"price", "unknown"}) {
    const auto index = indexes.Text(field, metadata);
    REQUIRE(index.ok());
    CHECK(*index == nullptr);
  }
}

TEST_CASE("A hybrid search sees each change of the segment") {
  Segment segment(core::MakeSegmentId(1), core::MakeCollectionId(1), 2, core::MetricType::L2);
  const core::Vector vector(std::vector<float>{1, 0});
  const core::SparseVector sparse({{5, 1.0F}});
  const Segment::TextQuery text{.field = "text", .text = "shoes"};
  using Ids = std::set<uint64_t>;
  const auto check_matches = [&](const Ids& text_ids, const Ids& sparse_ids) {
    const auto found = segment.SearchHybrid(nullptr, &text, &sparse, 10);
    REQUIRE(found.ok());
    Ids found_text;
    Ids found_sparse;
    for (const auto& entry : found->text) found_text.insert(core::ToUInt64(entry.id));
    for (const auto& entry : found->sparse) found_sparse.insert(core::ToUInt64(entry.id));
    CHECK_EQ(found_text, text_ids);
    CHECK_EQ(found_sparse, sparse_ids);
  };
  check_matches({}, {});

  const std::vector<core::Metadata> shoes = {Text("text", "shoes"), Text("text", "shoes")};
  REQUIRE(
      segment
          .AddVectorsWithSparse({vector, vector}, {Id(1), Id(2)}, shoes, {{1, sparse}, {2, sparse}})
          .ok());
  check_matches({1, 2}, {1, 2});

  // An upsert without a sparse vector takes the old one away.
  REQUIRE(segment.UpsertVectors({vector}, {Id(2)}, {Text("text", "boots")}).ok());
  check_matches({1}, {1});

  REQUIRE(segment.UpdateMetadata(Id(2), Text("text", "new shoes"), /*merge=*/true).ok());
  check_matches({1, 2}, {1});

  REQUIRE(segment.DeleteVectors({Id(1)}).ok());
  check_matches({2}, {});

  // The sweep does not change the version of the segment, but the swept
  // vector has no expiry time after it that hides it.
  REQUIRE(segment
              .AddVectorsWithSparse({vector}, {Id(3)}, {Text("text", "shoes")}, {{3, sparse}},
                                    {{3, Segment::NowEpochSeconds() - 10}})
              .ok());
  check_matches({2}, {});
  REQUIRE_EQ(segment.SweepExpired(), 1);
  check_matches({2}, {});
}

TEST_CASE("Hybrid searches run while the segment changes") {
  Segment segment(core::MakeSegmentId(1), core::MakeCollectionId(1), 2, core::MetricType::L2);
  const core::Vector vector(std::vector<float>{1, 0});
  const core::SparseVector sparse({{5, 1.0F}});
  REQUIRE(
      segment.AddVectorsWithSparse({vector}, {Id(1)}, {Text("text", "shoes")}, {{1, sparse}}).ok());

  std::vector<std::thread> threads;
  threads.reserve(4);
  std::atomic<int> failed = 0;
  for (int i = 0; i < 4; ++i) {
    threads.emplace_back([&] {
      const Segment::TextQuery text{.field = "text", .text = "shoes"};
      size_t last = 1;
      for (int n = 0; n < 200; ++n) {
        const auto found = segment.SearchHybrid(nullptr, &text, &sparse, 1000);
        // No delete runs, so a later search never finds less.
        if (!found.ok() || found->text.size() < last ||
            found->text.size() != found->sparse.size()) {
          ++failed;
          break;
        }
        last = found->text.size();
      }
    });
  }
  for (uint64_t id = 2; id <= 100; ++id) {
    REQUIRE(
        segment.AddVectorsWithSparse({vector}, {Id(id)}, {Text("text", "shoes")}, {{id, sparse}})
            .ok());
  }
  for (auto& thread : threads) thread.join();
  CHECK_EQ(failed.load(), 0);
}

}  // namespace
}  // namespace gvdb::storage
