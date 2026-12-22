// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <memory>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "core/config.h"
#include "core/interfaces.h"
#include "index/turboquant/turboquant_index.h"

namespace gvdb::test {

// A node that cannot build an index. With `create` false the factory makes no
// index. With `create` true it makes one that refuses every build.
class FailingIndexFactory : public core::IIndexFactory {
 public:
  explicit FailingIndexFactory(bool create) : create_(create) {}

  absl::StatusOr<std::unique_ptr<core::IVectorIndex>> CreateIndex(
      const core::IndexConfig& config) override {
    if (!create_) return absl::UnimplementedError("no index of this type");
    return std::make_unique<Index>(config.dimension, config.metric_type);
  }

 private:
  class Index : public index::turboquant::TurboQuantIndex {
   public:
    using TurboQuantIndex::TurboQuantIndex;

    absl::Status Build(const std::vector<core::Vector>& /*vectors*/,
                       const std::vector<core::VectorId>& /*ids*/) override {
      return absl::InternalError("no memory");
    }
  };

  bool create_;
};

}  // namespace gvdb::test
