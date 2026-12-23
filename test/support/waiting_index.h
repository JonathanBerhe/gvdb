// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <latch>
#include <vector>

#include "absl/status/status.h"
#include "core/types.h"
#include "core/vector.h"
#include "index/turboquant/turboquant_index.h"

namespace gvdb::test {

// An index whose build waits until the test lets it go on. The build then
// fails if `result` is an error.
class WaitingIndex : public index::turboquant::TurboQuantIndex {
 public:
  using TurboQuantIndex::TurboQuantIndex;

  absl::Status Build(const std::vector<core::Vector>& vectors,
                     const std::vector<core::VectorId>& ids) override {
    started.count_down();
    go_on.wait();
    return result.ok() ? TurboQuantIndex::Build(vectors, ids) : result;
  }

  std::latch started{1};
  std::latch go_on{1};
  absl::Status result;
};

}  // namespace gvdb::test
