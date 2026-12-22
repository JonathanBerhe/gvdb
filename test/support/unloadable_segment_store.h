// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <algorithm>
#include <memory>
#include <vector>

#include "core/status.h"
#include "core/types.h"
#include "storage/segment/segment_manager.h"

namespace gvdb::test {

// Has the segments `unloadable` but cannot load them, as a tiered store during
// an outage of its object store. Set the list only while nothing uses the
// store.
class UnloadableSegmentStore : public storage::SegmentManager {
 public:
  using SegmentManager::SegmentManager;

  std::vector<core::SegmentId> unloadable;

  absl::StatusOr<std::shared_ptr<storage::Segment>> GetSegment(core::SegmentId id) override {
    if (std::ranges::contains(unloadable, id)) {
      return absl::UnavailableError("injected load failure");
    }
    return SegmentManager::GetSegment(id);
  }
};

}  // namespace gvdb::test
