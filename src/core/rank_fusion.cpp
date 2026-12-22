// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "core/rank_fusion.h"

#include <algorithm>
#include <cstdint>
#include <limits>
#include <unordered_map>
#include <unordered_set>

namespace gvdb::core {

namespace {

bool LowestFirst(const SearchResultEntry& a, const SearchResultEntry& b) {
  if (a.distance != b.distance) return a.distance < b.distance;
  return ToUInt64(a.id) < ToUInt64(b.id);
}

bool HighestFirst(const SearchResultEntry& a, const SearchResultEntry& b) {
  if (a.distance != b.distance) return a.distance > b.distance;
  return ToUInt64(a.id) < ToUInt64(b.id);
}

void KeepBestOf(std::vector<SearchResultEntry>* list, size_t count,
                bool (*better)(const SearchResultEntry&, const SearchResultEntry&)) {
  std::ranges::sort(*list, better);
  std::unordered_set<uint64_t> seen;
  std::erase_if(*list, [&](const SearchResultEntry& entry) {
    return seen.size() == count || !seen.insert(ToUInt64(entry.id)).second;
  });
}

}  // namespace

void HybridCandidates::Append(const HybridCandidates& other) {
  dense.insert(dense.end(), other.dense.begin(), other.dense.end());
  text.insert(text.end(), other.text.begin(), other.text.end());
  sparse.insert(sparse.end(), other.sparse.begin(), other.sparse.end());
}

void HybridCandidates::KeepBest(size_t count) {
  KeepBestOf(&dense, count, LowestFirst);
  KeepBestOf(&text, count, HighestFirst);
  KeepBestOf(&sparse, count, HighestFirst);
}

size_t HybridCandidateCount(size_t top_k) {
  constexpr size_t kPerResult = 3;
  constexpr size_t kMax = std::numeric_limits<size_t>::max();
  return top_k > kMax / kPerResult ? kMax : top_k * kPerResult;
}

std::vector<SearchResultEntry> FuseRanks(HybridCandidates candidates, const HybridWeights& weights,
                                         size_t top_k) {
  constexpr float kRrf = 60.0F;
  candidates.KeepBest(HybridCandidateCount(top_k));

  std::unordered_map<uint64_t, float> scores;
  const auto add = [&](const std::vector<SearchResultEntry>& list, float weight) {
    if (weight <= 0.0F) return;
    float rank = 0.0F;
    for (const auto& entry : list) scores[ToUInt64(entry.id)] += weight / (kRrf + ++rank);
  };
  add(candidates.dense, weights.dense);
  add(candidates.text, weights.text);
  add(candidates.sparse, weights.sparse);

  std::vector<SearchResultEntry> fused;
  fused.reserve(scores.size());
  for (const auto& [id, score] : scores) fused.emplace_back(MakeVectorId(id), score);
  std::ranges::sort(fused, HighestFirst);
  if (fused.size() > top_k) fused.resize(top_k);
  return fused;
}

}  // namespace gvdb::core
