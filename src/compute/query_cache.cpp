// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "compute/query_cache.h"

#include <cstring>
#include <functional>

#include "storage/segment/segment.h"

namespace gvdb::compute {

// FNV-1a hash for float vectors (fast, good distribution)
static uint64_t HashVector(const float* data, size_t size) {
  uint64_t hash = 14695981039346656037ULL;
  const auto* bytes = reinterpret_cast<const uint8_t*>(data);
  size_t byte_len = size * sizeof(float);
  for (size_t i = 0; i < byte_len; ++i) {
    hash ^= bytes[i];
    hash *= 1099511628211ULL;
  }
  return hash;
}

static uint64_t HashString(const std::string& s) {
  if (s.empty()) return 0;
  return std::hash<std::string>{}(s);
}

CacheKey MakeCacheKey(core::CollectionId collection_id, const float* vector_data,
                      size_t vector_size, uint32_t top_k, const std::string& filter) {
  return CacheKey{
      core::ToUInt32(collection_id),
      HashVector(vector_data, vector_size),
      top_k,
      HashString(filter),
  };
}

QueryCache::QueryCache(size_t max_entries) : max_entries_(max_entries) {}

std::optional<core::SearchResult> QueryCache::Get(const CacheKey& key, uint32_t collection_id) {
  std::unique_lock lock(mutex_);

  auto it = map_.find(key);
  if (it == map_.end()) {
    return std::nullopt;
  }

  // Expiry uses the clock and the rule of the segments.
  const bool expired = storage::Segment::NowEpochSeconds() >= it->second->result.expires_at;
  if (expired || it->second->collection_version != VersionLocked(collection_id)) {
    // Stale entry: evict
    lru_list_.erase(it->second);
    map_.erase(it);
    return std::nullopt;
  }

  // Move to front (MRU)
  lru_list_.splice(lru_list_.begin(), lru_list_, it->second);
  return it->second->result;
}

uint64_t QueryCache::Version(uint32_t collection_id) const {
  std::shared_lock lock(mutex_);
  return VersionLocked(collection_id);
}

uint64_t QueryCache::VersionLocked(uint32_t collection_id) const {
  const auto it = collection_versions_.find(collection_id);
  return it != collection_versions_.end() ? it->second : 0;
}

void QueryCache::Put(const CacheKey& key, const core::SearchResult& result, uint32_t collection_id,
                     uint64_t version) {
  std::unique_lock lock(mutex_);
  if (version != VersionLocked(collection_id)) return;

  auto it = map_.find(key);
  if (it != map_.end()) {
    // Update existing
    it->second->result = result;
    it->second->collection_version = version;
    lru_list_.splice(lru_list_.begin(), lru_list_, it->second);
    return;
  }

  // Evict if at capacity
  while (lru_list_.size() >= max_entries_) {
    auto& back = lru_list_.back();
    map_.erase(back.key);
    lru_list_.pop_back();
  }

  // Insert at front
  lru_list_.push_front(Entry{key, result, version});
  map_[key] = lru_list_.begin();
}

void QueryCache::InvalidateCollection(uint32_t collection_id) {
  std::unique_lock lock(mutex_);
  collection_versions_[collection_id]++;
}

}  // namespace gvdb::compute
