// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <memory>

#include "index/faiss/faiss_base.h"
#include "index/index_factory.h"

namespace faiss {
struct IndexIVF;
}  // namespace faiss

namespace gvdb::index {

// A FAISS IVF index of the given quantization, with a flat coarse quantizer
// that the index owns and deletes.
std::unique_ptr<faiss::IndexIVF> MakeIVFIndex(core::Dimension dimension, core::MetricType metric,
                                              int nlist, IVFQuantizationType quantization, int pq_m,
                                              int pq_nbits);

// IVF (Inverted File) index: partitions vectors into clusters
// Best for large datasets where memory is a concern
// Supports Product Quantization (PQ) and Scalar Quantization (SQ)
class FaissIVFIndex : public FaissIndexBase {
 public:
  FaissIVFIndex(core::Dimension dimension, core::MetricType metric, int nlist = 100,
                int nprobe = 10, IVFQuantizationType quantization = IVFQuantizationType::NONE,
                int pq_m = 8, int pq_nbits = 8);
  ~FaissIVFIndex() override = default;

  [[nodiscard]] core::IndexType GetIndexType() const override;

  // Set number of clusters to probe during search
  void SetNProbe(int nprobe);

  [[nodiscard]] int GetNProbe() const { return nprobe_; }

 protected:
  [[nodiscard]] bool SupportsGpu() const override { return true; }

 private:
  int nprobe_;
  IVFQuantizationType quantization_;
};

}  // namespace gvdb::index
