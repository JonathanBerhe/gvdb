// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "storage/segment/hybrid_indexes.h"

#include <utility>
#include <variant>

#include "core/types.h"

namespace gvdb::storage {

absl::StatusOr<const index::BM25Index*> HybridIndexes::Text(
    const std::string& field, const std::unordered_map<uint64_t, core::Metadata>& metadata) {
  const std::scoped_lock lock(mutex_);
  if (const auto it = text_.find(field); it != text_.end()) return it->second.get();

  std::unique_ptr<index::BM25Index> built;
  for (const auto& [id, fields] : metadata) {
    const auto it = fields.find(field);
    if (it == fields.end()) continue;
    const auto* text = std::get_if<std::string>(&it->second);
    if (text == nullptr) continue;
    if (built == nullptr) built = std::make_unique<index::BM25Index>();
    RETURN_IF_ERROR(built->AddDocument(core::MakeVectorId(id), *text));
  }
  // Not kept, because a client can name any number of unknown fields.
  if (built == nullptr) return nullptr;
  return text_.emplace(field, std::move(built)).first->second.get();
}

absl::StatusOr<const index::SparseIndex*> HybridIndexes::Sparse(
    const std::unordered_map<uint64_t, core::SparseVector>& vectors) {
  const std::scoped_lock lock(mutex_);
  if (sparse_ == nullptr) {
    auto built = std::make_unique<index::SparseIndex>();
    for (const auto& [id, vector] : vectors) {
      RETURN_IF_ERROR(built->AddVector(core::MakeVectorId(id), vector));
    }
    sparse_ = std::move(built);
  }
  return sparse_.get();
}

void HybridIndexes::Clear() {
  const std::scoped_lock lock(mutex_);
  text_.clear();
  sparse_.reset();
}

}  // namespace gvdb::storage
