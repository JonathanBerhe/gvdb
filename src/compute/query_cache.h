// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <cstdint>
#include <functional>
#include <list>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>

#include "core/types.h"

namespace gvdb::compute {

struct CacheKey {
  uint32_t collection_id;
  uint64_t vector_hash;
  uint32_t top_k;
  uint64_t filter_hash;

  bool operator==(const CacheKey& other) const {
    return collection_id == other.collection_id && vector_hash == other.vector_hash &&
           top_k == other.top_k && filter_hash == other.filter_hash;
  }
};

struct CacheKeyHash {
  size_t operator()(const CacheKey& k) const {
    size_t h = std::hash<uint32_t>{}(k.collection_id);
    h ^= std::hash<uint64_t>{}(k.vector_hash) + 0x9e3779b9 + (h << 6) + (h >> 2);
    h ^= std::hash<uint32_t>{}(k.top_k) + 0x9e3779b9 + (h << 6) + (h >> 2);
    h ^= std::hash<uint64_t>{}(k.filter_hash) + 0x9e3779b9 + (h << 6) + (h >> 2);
    return h;
  }
};

// Build a CacheKey from search parameters.
// vector_data/vector_size are used to compute a hash of the query vector.
CacheKey MakeCacheKey(core::CollectionId collection_id, const float* vector_data,
                      size_t vector_size, uint32_t top_k, const std::string& filter = "");

// Thread-safe LRU query result cache.
class QueryCache {
 public:
  explicit QueryCache(size_t max_entries = 10000);

  // Lookup a cached result. Returns nullopt on miss, and when the result
  // expired (core::SearchResult::expires_at).
  std::optional<core::SearchResult> Get(const CacheKey& key, uint32_t collection_id);

  // The version of a collection. InvalidateCollection changes it.
  uint64_t Version(uint32_t collection_id) const;

  // Store a result in the cache. `version` is the version of the collection
  // from before the search. If it is not the current one, the search possibly
  // missed a write, and the cache does not take the result.
  void Put(const CacheKey& key, const core::SearchResult& result, uint32_t collection_id,
           uint64_t version);

  // Invalidate all entries for a collection. Call it after each change of the
  // data, not before.
  void InvalidateCollection(uint32_t collection_id);

 private:
  uint64_t VersionLocked(uint32_t collection_id) const;

  struct Entry {
    CacheKey key;
    core::SearchResult result;
    uint64_t collection_version;
  };

  using ListIter = std::list<Entry>::iterator;

  mutable std::shared_mutex mutex_;
  std::list<Entry> lru_list_;
  std::unordered_map<CacheKey, ListIter, CacheKeyHash> map_;
  std::unordered_map<uint32_t, uint64_t> collection_versions_;
  size_t max_entries_;
};

}  // namespace gvdb::compute
