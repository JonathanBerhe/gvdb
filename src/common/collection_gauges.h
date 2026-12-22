// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "prometheus/collectable.h"
#include "prometheus/metric_family.h"

namespace gvdb::common {

// Exports gvdb_collection_count and gvdb_vector_count. It asks its source at
// each scrape, so the values are current and a dropped collection disappears.
class CollectionGauges : public prometheus::Collectable {
 public:
  struct Collection {
    std::string name;
    uint64_t vectors = 0;
  };
  // Returns every collection, or nullopt when this process has no valid
  // counts. Then the scrape has neither metric.
  using Source = std::function<std::optional<std::vector<Collection>>()>;

  // An empty source removes the last one. The call waits for a scrape that
  // still uses the last source, so the caller can then delete what it reads.
  void SetSource(Source source);

  [[nodiscard]] std::vector<prometheus::MetricFamily> Collect() const override;

 private:
  mutable std::mutex mutex_;
  Source source_;
};

}  // namespace gvdb::common
