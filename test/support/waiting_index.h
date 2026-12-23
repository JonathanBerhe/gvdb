// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <latch>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include "core/types.h"
#include "core/vector.h"
#include "index/turboquant/turboquant_index.h"

namespace gvdb::test {

// An index whose build, or the write of its file, waits until the test lets it
// go on. The build then fails if `result` is an error.
class WaitingIndex : public index::turboquant::TurboQuantIndex {
 public:
  enum class Step { kBuild, kWrite };

  WaitingIndex(core::Dimension dimension, core::MetricType metric, Step step = Step::kBuild)
      : TurboQuantIndex(dimension, metric), step_(step) {}

  absl::Status Build(const std::vector<core::Vector>& vectors,
                     const std::vector<core::VectorId>& ids) override {
    if (step_ == Step::kBuild) Wait();
    return result.ok() ? TurboQuantIndex::Build(vectors, ids) : result;
  }

  absl::Status Serialize(const std::string& path) const override {
    if (step_ == Step::kWrite) Wait();
    return TurboQuantIndex::Serialize(path);
  }

  mutable std::latch started{1};
  std::latch go_on{1};
  absl::Status result;

 private:
  void Wait() const {
    started.count_down();
    go_on.wait();
  }

  Step step_;
};

}  // namespace gvdb::test
