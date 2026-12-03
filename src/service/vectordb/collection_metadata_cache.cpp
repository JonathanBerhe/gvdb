// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "service/vectordb/collection_metadata_cache.h"
#include "absl/strings/str_format.h"

namespace gvdb::service {

absl::StatusOr<meta::CollectionMetadata> CollectionMetadataCache::GetByName(
    const std::string& collection_name) const {
  std::shared_lock<std::shared_mutex> lock(mutex_);

  auto it = by_name_.find(collection_name);
  if (it == by_name_.end()) {
    return absl::NotFoundError(
        absl::StrFormat("Collection not found in cache: %s", collection_name));
  }

  return it->second;
}

void CollectionMetadataCache::Put(const meta::CollectionMetadata& metadata) {
  std::unique_lock<std::shared_mutex> lock(mutex_);

  // Remove old entries if collection name or ID changed
  auto name_it = by_name_.find(metadata.collection_name);
  if (name_it != by_name_.end() && name_it->second.collection_id != metadata.collection_id) {
    by_id_.erase(name_it->second.collection_id);
  }

  auto id_it = by_id_.find(metadata.collection_id);
  if (id_it != by_id_.end() && id_it->second.collection_name != metadata.collection_name) {
    by_name_.erase(id_it->second.collection_name);
  }

  // Insert or update
  by_name_[metadata.collection_name] = metadata;
  by_id_[metadata.collection_id] = metadata;
}

void CollectionMetadataCache::Forget(const std::string& collection_name) {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  auto it = by_name_.find(collection_name);
  if (it == by_name_.end()) return;
  by_id_.erase(it->second.collection_id);
  by_name_.erase(it);
}

bool CollectionMetadataCache::ForgetUnless(const std::string& collection_name,
                                           core::CollectionId collection_id) {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  auto it = by_name_.find(collection_name);
  if (it == by_name_.end() || it->second.collection_id == collection_id) return false;
  by_id_.erase(it->second.collection_id);
  by_name_.erase(it);
  return true;
}

size_t CollectionMetadataCache::Size() const {
  std::shared_lock<std::shared_mutex> lock(mutex_);
  return by_name_.size();
}

}  // namespace gvdb::service
