// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Segment searches: brute force, filtered, range and hybrid.

#include <algorithm>
#include <iterator>
#include <limits>
#include <mutex>
#include <utility>
#include "absl/functional/function_ref.h"
#include "absl/strings/str_cat.h"
#include "core/filter.h"
#include "core/status.h"
#include "storage/segment/segment.h"

namespace gvdb::storage {

namespace {

// Runs `search` with a growing fetch size and keeps the entries whose id
// `keep` accepts, in the order of the search, until k entries pass. The first
// round fetches `first_fetch` entries, and each later round fetches four times
// more. The rounds stop when the search returns fewer entries than it was
// asked for, or when the fetch size reaches `total`, the number of vectors of
// the segment. So a filter that few vectors pass still finds all of them.
absl::StatusOr<core::SearchResult> SearchKeeping(
    int k, int first_fetch, int total,
    absl::FunctionRef<absl::StatusOr<core::SearchResult>(int)> search,
    absl::FunctionRef<bool(uint64_t)> keep) {
  if (k <= 0 || total <= 0) return core::SearchResult{};
  int fetch = std::min(std::max(first_fetch, k), total);
  while (true) {
    auto searched = search(fetch);
    if (!searched.ok()) return searched.status();

    core::SearchResult kept(static_cast<size_t>(k));
    for (const auto& entry : searched->entries) {
      if (keep(core::ToUInt64(entry.id))) {
        kept.entries.push_back(entry);
        if (std::cmp_equal(kept.Size(), k)) break;
      }
    }
    const bool exhausted = std::cmp_less(searched->entries.size(), fetch) || fetch >= total;
    if (std::cmp_equal(kept.Size(), k) || exhausted) return kept;
    fetch = fetch > total / 4 ? total : fetch * 4;
  }
}

bool IsNearer(const core::SearchResultEntry& a, const core::SearchResultEntry& b) {
  return a.distance < b.distance;
}

// Adds the entries of `other` to `result` and keeps the nearest `count`. Both
// have the nearest entry first.
void Merge(core::SearchResult other, size_t count, core::SearchResult& result) {
  const auto middle = static_cast<std::ptrdiff_t>(result.Size());
  std::ranges::move(other.entries, std::back_inserter(result.entries));
  std::ranges::inplace_merge(result.entries, result.entries.begin() + middle, IsNearer);
  if (result.Size() > count) result.entries.resize(count);
  result.ExpireAt(other.expires_at);
}

}  // namespace

float Segment::ComputeDistance(const core::Vector& a, const core::Vector& b) const {
  switch (metric_) {
    case core::MetricType::L2:
      return a.L2Distance(b);
    case core::MetricType::INNER_PRODUCT:
      return -a.InnerProduct(b);
    case core::MetricType::COSINE:
      return a.CosineDistance(b);
    default:
      return a.L2Distance(b);
  }
}

void Segment::SetExpiryUnlocked(core::SearchResult& result) const {
  if (expiry_map_.empty()) return;
  for (const auto& entry : result.entries) {
    const auto it = expiry_map_.find(core::ToUInt64(entry.id));
    if (it != expiry_map_.end()) result.ExpireAt(it->second);
  }
}

absl::StatusOr<core::SearchResult> Segment::BruteForceSearchUnlocked(const core::Vector& query,
                                                                     int k) const {
  if (vectors_.empty()) {
    return core::SearchResult{};
  }

  std::vector<core::SearchResultEntry> results;
  results.reserve(vectors_.size());

  int64_t now = NowEpochSeconds();
  for (size_t i = 0; i < vectors_.size(); ++i) {
    if (IsGone(vector_ids_[i], now)) continue;
    float distance = ComputeDistance(query, vectors_[i]);
    results.emplace_back(vector_ids_[i], distance);
  }

  int actual_k = std::min(k, static_cast<int>(results.size()));
  std::partial_sort(results.begin(), results.begin() + actual_k, results.end(), IsNearer);
  results.resize(actual_k);

  core::SearchResult result;
  result.entries = std::move(results);
  SetExpiryUnlocked(result);
  return result;
}

absl::Status Segment::CheckQueryDimension(const core::Vector& query) const {
  if (static_cast<core::Dimension>(query.dimension()) != dimension_) {
    return absl::InvalidArgumentError(absl::StrCat("Query vector dimension mismatch: expected ",
                                                   dimension_, ", got ", query.dimension()));
  }
  return absl::OkStatus();
}

absl::StatusOr<core::SearchResult> Segment::Search(const core::Vector& query, int k) const {
  RETURN_IF_ERROR(CheckQueryDimension(query));
  std::shared_lock lock(mutex_);
  auto result = SearchBase(query, k);
  if (!result.ok() || patch_ == nullptr) return result;
  ASSIGN_OR_RETURN(auto patched, patch_->Search(query, k));
  Merge(std::move(patched), static_cast<size_t>(std::max(k, 0)), *result);
  return result;
}

absl::StatusOr<core::SearchResult> Segment::SearchBase(const core::Vector& query, int k) const {
  if (!index_) return BruteForceSearchUnlocked(query, k);

  // Over-fetch to make up for the entries that the search drops.
  const int64_t now = NowEpochSeconds();
  auto result = SearchKeeping(
      k, k * 2, static_cast<int>(index_->GetVectorCount()),
      [&](int fetch) { return index_->Search(query, fetch); },
      [this, now](uint64_t id) { return !IsGone(core::MakeVectorId(id), now); });
  if (result.ok()) SetExpiryUnlocked(*result);
  return result;
}

// ========== Range Search ==========

absl::StatusOr<core::SearchResult> Segment::SearchRange(const core::Vector& query, float radius,
                                                        size_t max_results) const {
  RETURN_IF_ERROR(CheckQueryDimension(query));
  std::shared_lock lock(mutex_);
  auto result = SearchBaseRange(query, radius);
  const size_t count = max_results > 0 ? max_results : std::numeric_limits<size_t>::max();
  if (result.Size() > count) result.entries.resize(count);
  if (patch_ != nullptr) {
    ASSIGN_OR_RETURN(auto patched, patch_->SearchRange(query, radius, max_results));
    Merge(std::move(patched), count, result);
  }
  return result;
}

core::SearchResult Segment::SearchBaseRange(const core::Vector& query, float radius) const {
  core::SearchResult result;

  // Some index types have no range search.
  absl::StatusOr<core::SearchResult> indexed = absl::NotFoundError("no index");
  if (index_) indexed = index_->SearchRange(query, radius);
  if (indexed.ok()) {
    result = std::move(*indexed);
  } else {
    for (size_t i = 0; i < vectors_.size(); ++i) {
      const float distance = ComputeDistance(query, vectors_[i]);
      if (distance <= radius) result.entries.emplace_back(vector_ids_[i], distance);
    }
  }

  const int64_t now = NowEpochSeconds();
  std::erase_if(result.entries,
                [this, now](const core::SearchResultEntry& e) { return IsGone(e.id, now); });
  std::ranges::sort(result.entries, IsNearer);
  return result;
}

absl::StatusOr<core::SearchResult> Segment::SearchRangeWithFilter(const core::Vector& query,
                                                                  float radius,
                                                                  const core::FilterNode& filter,
                                                                  size_t max_results) const {
  RETURN_IF_ERROR(CheckQueryDimension(query));
  std::shared_lock lock(mutex_);
  const size_t count = max_results > 0 ? max_results : std::numeric_limits<size_t>::max();
  core::SearchResult filtered;
  for (const auto& entry : SearchBaseRange(query, radius).entries) {
    if (filtered.Size() >= count) break;
    auto it = metadata_map_.find(core::ToUInt64(entry.id));
    if (it != metadata_map_.end() && filter.Evaluate(it->second)) filtered.entries.push_back(entry);
  }
  if (patch_ != nullptr) {
    ASSIGN_OR_RETURN(auto patched,
                     patch_->SearchRangeWithFilter(query, radius, filter, max_results));
    Merge(std::move(patched), count, filtered);
  }
  return filtered;
}

absl::StatusOr<core::SearchResult> Segment::SearchWithFilter(const core::Vector& query, int k,
                                                             const core::FilterNode& filter) const {
  RETURN_IF_ERROR(CheckQueryDimension(query));
  std::shared_lock lock(mutex_);
  auto result = SearchBaseWithFilter(query, k, filter);
  if (!result.ok() || patch_ == nullptr) return result;
  ASSIGN_OR_RETURN(auto patched, patch_->SearchWithFilter(query, k, filter));
  Merge(std::move(patched), static_cast<size_t>(std::max(k, 0)), *result);
  return result;
}

absl::StatusOr<core::SearchResult> Segment::SearchBaseWithFilter(
    const core::Vector& query, int k, const core::FilterNode& filter) const {
  // Try to use scalar indexes to narrow the candidate set
  std::optional<VectorIdSet> indexed_candidates;
  if (scalar_indexes_.HasIndexes()) {
    indexed_candidates = scalar_indexes_.Evaluate(filter);
  }

  int64_t now = NowEpochSeconds();

  // Without an index, the search scans the vectors.
  if (!index_) {
    if (vectors_.empty()) {
      return core::SearchResult{};
    }

    std::vector<core::SearchResultEntry> results;
    results.reserve(vectors_.size());

    for (size_t i = 0; i < vectors_.size(); ++i) {
      uint64_t id_uint = core::ToUInt64(vector_ids_[i]);

      if (IsGone(vector_ids_[i], now)) continue;

      // Fast path: scalar index pre-filter
      if (indexed_candidates) {
        if (!indexed_candidates->contains(id_uint)) {
          continue;  // Not in candidate set from scalar index
        }
        // Still need to evaluate full filter for partial index coverage
        auto it = metadata_map_.find(id_uint);
        if (it != metadata_map_.end() && !filter.Evaluate(it->second)) {
          continue;
        }
      } else {
        // Slow path: full scan with filter evaluation
        auto it = metadata_map_.find(id_uint);
        if (it == metadata_map_.end() || !filter.Evaluate(it->second)) {
          continue;
        }
      }

      float distance = ComputeDistance(query, vectors_[i]);
      results.emplace_back(vector_ids_[i], distance);
    }

    std::partial_sort(results.begin(),
                      results.begin() + std::min(k, static_cast<int>(results.size())),
                      results.end(), IsNearer);

    core::SearchResult result(k);
    for (int i = 0; i < std::min(k, static_cast<int>(results.size())); ++i) {
      result.AddEntry(results[i].id, results[i].distance);
    }
    SetExpiryUnlocked(result);
    return result;
  }

  // A scalar index can show that no vector matches.
  if (indexed_candidates && indexed_candidates->empty()) {
    return core::SearchResult{};
  }

  // The first round fetches 10 times k. When the filter passes fewer than k
  // of them, the search fetches more, so a selective filter still finds its
  // matches.
  auto result = SearchKeeping(
      k, k * 10, static_cast<int>(index_->GetVectorCount()),
      [&](int fetch) { return index_->Search(query, fetch); },
      [&](uint64_t id) {
        if (IsGone(core::MakeVectorId(id), now)) return false;
        // Fast path: check scalar index first
        if (indexed_candidates && !indexed_candidates->contains(id)) return false;
        // Full filter evaluation (for partial index coverage or unindexed predicates)
        auto it = metadata_map_.find(id);
        return it != metadata_map_.end() && filter.Evaluate(it->second);
      });
  if (result.ok()) SetExpiryUnlocked(*result);
  return result;
}

absl::StatusOr<core::HybridCandidates> Segment::SearchHybrid(const core::Vector* dense_query,
                                                             const TextQuery* text_query,
                                                             const core::SparseVector* sparse_query,
                                                             size_t count,
                                                             const core::FilterNode* filter) const {
  if (dense_query != nullptr) RETURN_IF_ERROR(CheckQueryDimension(*dense_query));
  std::shared_lock lock(mutex_);
  auto candidates = SearchBaseHybrid(dense_query, text_query, sparse_query, count, filter);
  if (!candidates.ok() || patch_ == nullptr) return candidates;
  ASSIGN_OR_RETURN(const auto patched,
                   patch_->SearchHybrid(dense_query, text_query, sparse_query, count, filter));
  candidates->Append(patched);
  candidates->KeepBest(count);
  return candidates;
}

absl::StatusOr<core::HybridCandidates> Segment::SearchBaseHybrid(
    const core::Vector* dense_query, const TextQuery* text_query,
    const core::SparseVector* sparse_query, size_t count, const core::FilterNode* filter) const {
  // A query searches further when the filter passes few of its first
  // candidates, so a selective filter still gets `count` of them.
  const int64_t now = NowEpochSeconds();
  const auto keep = [&](uint64_t id) {
    if (IsGone(core::MakeVectorId(id), now)) return false;
    if (!filter) return true;
    auto it = metadata_map_.find(id);
    return it != metadata_map_.end() && filter->Evaluate(it->second);
  };
  const size_t total = index_ ? index_->GetVectorCount() : vectors_.size();
  const int k = static_cast<int>(std::min(count, total));
  const auto search = [&](absl::FunctionRef<absl::StatusOr<core::SearchResult>(int)> query) {
    return SearchKeeping(k, k, static_cast<int>(total), query, keep);
  };

  core::HybridCandidates candidates;
  if (dense_query != nullptr) {
    // The index of a sealed segment, or brute force in a growing one.
    ASSIGN_OR_RETURN(auto found, search([&](int fetch) {
                       return index_ ? index_->Search(*dense_query, fetch)
                                     : BruteForceSearchUnlocked(*dense_query, fetch);
                     }));
    candidates.dense = std::move(found.entries);
  }
  if (text_query != nullptr) {
    ASSIGN_OR_RETURN(const auto* text_index,
                     hybrid_indexes_.Text(text_query->field, metadata_map_));
    if (text_index != nullptr) {
      ASSIGN_OR_RETURN(auto found, search([&](int fetch) {
                         return text_index->Search(text_query->text, fetch);
                       }));
      candidates.text = std::move(found.entries);
    }
  }
  if (sparse_query != nullptr) {
    ASSIGN_OR_RETURN(const auto* sparse_index, hybrid_indexes_.Sparse(sparse_vectors_));
    ASSIGN_OR_RETURN(auto found,
                     search([&](int fetch) { return sparse_index->Search(*sparse_query, fetch); }));
    candidates.sparse = std::move(found.entries);
  }
  return candidates;
}

}  // namespace gvdb::storage
