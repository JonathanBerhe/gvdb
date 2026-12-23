// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Reads the metrics that a scrape of this process returns now. The registry
// is one for the whole test process, so a test looks at a label of its own,
// for example a collection name, or at the change of a value.

#pragma once

#include <algorithm>
#include <cstdint>
#include <map>
#include <optional>
#include <string>

#include "common/metrics.h"

namespace gvdb::test {

using MetricLabels = std::map<std::string, std::string>;

// The metric `name` with exactly `labels`. Empty when it has no value yet.
inline std::optional<prometheus::ClientMetric> FindMetric(const std::string& name,
                                                          const MetricLabels& labels = {}) {
  const auto families = common::MetricsRegistry::Instance().Collect();
  const auto family = std::ranges::find(families, name, &prometheus::MetricFamily::name);
  if (family == families.end()) return std::nullopt;
  for (const auto& metric : family->metric) {
    MetricLabels found;
    for (const auto& label : metric.label) found[label.name] = label.value;
    if (found == labels) return metric;
  }
  return std::nullopt;
}

// The value of a counter, 0 when it has none yet.
inline double CounterValue(const std::string& name, const MetricLabels& labels = {}) {
  const auto metric = FindMetric(name, labels);
  return metric ? metric->counter.value : 0;
}

// The calls of the client API that ended with `status`.
inline double RequestCount(const std::string& operation, const std::string& collection,
                           const std::string& status) {
  return CounterValue("gvdb_requests_total",
                      {{"operation", operation}, {"collection", collection}, {"status", status}});
}

}  // namespace gvdb::test
