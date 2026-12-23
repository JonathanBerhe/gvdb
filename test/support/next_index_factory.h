// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <memory>
#include <utility>

#include "absl/status/statusor.h"
#include "core/config.h"
#include "core/interfaces.h"
#include "index/index_factory.h"

namespace gvdb::test {

// Gives the next request the index `next`, if it is set.
class NextIndexFactory : public index::IndexFactory {
 public:
  std::unique_ptr<core::IVectorIndex> next;

  absl::StatusOr<std::unique_ptr<core::IVectorIndex>> CreateIndex(
      const core::IndexConfig& config) override {
    if (next != nullptr) return std::move(next);
    return IndexFactory::CreateIndex(config);
  }
};

}  // namespace gvdb::test
