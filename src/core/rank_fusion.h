// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// The fusion of a hybrid search. Each segment returns the candidates of each
// query, with their scores. The node that answers the client collects the
// candidates of all segments and shards and fuses the ranks once. A rank in
// one segment says nothing about the vectors of another segment.

#pragma once

#include <cstddef>
#include <vector>

#include "core/types.h"

namespace gvdb::core {

// The weight of each query of a hybrid search. A query with weight 0 gives no
// candidates.
struct HybridWeights {
  float dense = 0.0F;
  float text = 0.0F;
  float sparse = 0.0F;
};

// The candidates of a hybrid search, one list for each query.
struct HybridCandidates {
  // `distance` is the distance to the query vector: the lowest is the best.
  std::vector<SearchResultEntry> dense{};
  // `distance` is the BM25 score: the highest is the best.
  std::vector<SearchResultEntry> text{};
  // `distance` is the dot product: the highest is the best.
  std::vector<SearchResultEntry> sparse{};

  void Append(const HybridCandidates& other);

  // Sorts each list, the best first, and keeps the first `count` entries. An
  // id that a list has twice counts once, with its best score. Equal scores
  // are in the order of the ids.
  void KeepBest(size_t count);
};

// The number of candidates that each query of a hybrid search gives for
// `top_k` results.
[[nodiscard]] size_t HybridCandidateCount(size_t top_k);

// Reciprocal rank fusion: the score of an id is the sum of
// weight / (60 + rank) over the lists that have it. Returns the `top_k` ids
// with the highest scores, the highest first, with the score as `distance`.
// Equal scores are in the order of the ids.
[[nodiscard]] std::vector<SearchResultEntry> FuseRanks(HybridCandidates candidates,
                                                       const HybridWeights& weights, size_t top_k);

}  // namespace gvdb::core
