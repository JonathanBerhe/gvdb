// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "index/faiss/faiss_hnsw.h"

#include <faiss/IndexHNSW.h>

namespace gvdb::index {

FaissHNSWIndex::FaissHNSWIndex(core::Dimension dimension, core::MetricType metric, int M,
                               int ef_construction, int ef_search)
    : FaissIndexBase(CreateHNSWIndex(dimension, metric, M, ef_construction), metric),
      ef_search_(ef_search) {
  SetEfSearch(ef_search);
}

std::unique_ptr<faiss::Index> FaissHNSWIndex::CreateHNSWIndex(core::Dimension dimension,
                                                              core::MetricType metric, int M,
                                                              int ef_construction) {
  faiss::MetricType faiss_metric = ToFaissMetric(metric);

  auto hnsw_index = std::make_unique<faiss::IndexHNSWFlat>(dimension, M, faiss_metric);
  hnsw_index->hnsw.efConstruction = ef_construction;
  return hnsw_index;
}

void FaissHNSWIndex::SetEfSearch(int ef) {
  std::unique_lock lock(mutex_);
  ef_search_ = ef;
  if (auto* hnsw_index = dynamic_cast<faiss::IndexHNSW*>(index_.get())) {
    hnsw_index->hnsw.efSearch = ef;
  }
}

int FaissHNSWIndex::GetEfSearch() const {
  std::shared_lock lock(mutex_);
  if (auto* hnsw_index = dynamic_cast<faiss::IndexHNSW*>(index_.get())) {
    return hnsw_index->hnsw.efSearch;
  }
  return -1;
}

core::IndexType FaissHNSWIndex::GetIndexType() const { return core::IndexType::HNSW; }

float FaissHNSWIndex::ToFaissRadius(float radius) const {
  const float faiss_radius = FaissIndexBase::ToFaissRadius(radius);
  return GetMetricType() == core::MetricType::L2 ? faiss_radius : -faiss_radius;
}

}  // namespace gvdb::index
