// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "core/rank_fusion.h"

#include <cstdint>
#include <limits>
#include <vector>

#include <doctest/doctest.h>

namespace {

using namespace gvdb::core;

SearchResultEntry Entry(uint64_t id, float distance) { return {MakeVectorId(id), distance}; }

std::vector<uint64_t> Ids(const std::vector<SearchResultEntry>& entries) {
  std::vector<uint64_t> ids;
  ids.reserve(entries.size());
  for (const auto& entry : entries) ids.push_back(ToUInt64(entry.id));
  return ids;
}

TEST_CASE("KeepBest sorts by distance or by score") {
  HybridCandidates candidates;
  // Two segments. Both have vector 1.
  candidates.Append({.dense = {Entry(1, 2.0F), Entry(2, 3.0F)},
                     .text = {Entry(1, 2.0F), Entry(2, 1.0F)},
                     .sparse = {Entry(5, 1.0F)}});
  candidates.Append({.dense = {Entry(3, 1.0F), Entry(1, 4.0F), Entry(4, 5.0F)},
                     .text = {Entry(3, 3.0F), Entry(1, 1.5F)},
                     .sparse = {Entry(4, 1.0F)}});
  SUBCASE("the list is shorter than the count") {
    candidates.KeepBest(10);
    CHECK_EQ(Ids(candidates.dense), std::vector<uint64_t>{3, 1, 2, 4});
    CHECK_EQ(Ids(candidates.text), std::vector<uint64_t>{3, 1, 2});
    // Equal scores are in the order of the ids.
    CHECK_EQ(Ids(candidates.sparse), std::vector<uint64_t>{4, 5});
  }
  SUBCASE("the list is longer than the count") {
    candidates.KeepBest(2);
    CHECK_EQ(Ids(candidates.dense), std::vector<uint64_t>{3, 1});
    CHECK_EQ(Ids(candidates.text), std::vector<uint64_t>{3, 1});
  }
  SUBCASE("the count is 0") {
    candidates.KeepBest(0);
    CHECK(candidates.dense.empty());
    CHECK(candidates.text.empty());
  }
}

TEST_CASE("FuseRanks adds weight / (60 + rank) over the lists") {
  const HybridCandidates candidates{.dense = {Entry(1, 0.0F), Entry(2, 1.0F), Entry(3, 2.0F)},
                                    .text = {Entry(3, 9.0F), Entry(2, 8.0F)},
                                    .sparse = {Entry(7, 5.0F)}};
  const auto fused = FuseRanks(candidates, {.dense = 0.5F, .text = 0.25F}, 10);
  // The sparse list has weight 0, so vector 7 is not a result.
  CHECK_EQ(Ids(fused), std::vector<uint64_t>{2, 3, 1});
  CHECK_EQ(fused[0].distance, doctest::Approx(0.5 / 62 + 0.25 / 62));
  CHECK_EQ(fused[1].distance, doctest::Approx(0.5 / 63 + 0.25 / 61));
  CHECK_EQ(fused[2].distance, doctest::Approx(0.5 / 61));

  CHECK_EQ(Ids(FuseRanks(candidates, {.dense = 0.5F, .text = 0.25F}, 1)), std::vector<uint64_t>{2});
  CHECK(FuseRanks(candidates, {.dense = 1.0F}, 0).empty());
  CHECK(FuseRanks({}, {.dense = 1.0F}, 5).empty());
}

TEST_CASE("HybridCandidateCount does not overflow") {
  CHECK_EQ(HybridCandidateCount(0), 0);
  CHECK_EQ(HybridCandidateCount(10), 30);
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  CHECK_EQ(HybridCandidateCount(kMax), kMax);
}

}  // namespace
