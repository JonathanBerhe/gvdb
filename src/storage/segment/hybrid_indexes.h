// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

#include "absl/container/flat_hash_map.h"
#include "core/metadata.h"
#include "core/sparse_vector.h"
#include "core/status.h"
#include "index/bm25_index.h"
#include "index/sparse_index.h"

namespace gvdb::storage {

// The text and sparse indexes of one segment, for hybrid search. The first
// search that needs an index builds it, and the next searches use it again.
//
// The caller holds the lock of the segment: shared for Text and Sparse, and
// exclusive for Clear. A returned index is valid until the caller lets the
// lock go.
class HybridIndexes {
 public:
  // The BM25 index over the string values of the metadata field `field`. Null
  // when no vector has such a value.
  [[nodiscard]] absl::StatusOr<const index::BM25Index*> Text(
      const std::string& field, const std::unordered_map<uint64_t, core::Metadata>& metadata);

  // The index over the sparse vectors.
  [[nodiscard]] absl::StatusOr<const index::SparseIndex*> Sparse(
      const std::unordered_map<uint64_t, core::SparseVector>& vectors);

  // Drops every index, because the content of the segment changes.
  void Clear();

 private:
  // Searches with a shared lock run at the same time. One of them builds.
  std::mutex mutex_;
  absl::flat_hash_map<std::string, std::unique_ptr<const index::BM25Index>> text_;
  std::unique_ptr<const index::SparseIndex> sparse_;
};

}  // namespace gvdb::storage
