// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "common/collection_gauges.h"

#include <utility>

#include "prometheus/client_metric.h"
#include "prometheus/metric_type.h"

namespace gvdb::common {

void CollectionGauges::SetSource(Source source) {
  std::scoped_lock lock(mutex_);
  source_ = std::move(source);
}

std::vector<prometheus::MetricFamily> CollectionGauges::Collect() const {
  std::scoped_lock lock(mutex_);
  if (!source_) return {};
  const auto collections = source_();
  if (!collections) return {};

  prometheus::MetricFamily count;
  count.name = "gvdb_collection_count";
  count.help = "Current number of collections";
  count.type = prometheus::MetricType::Gauge;
  count.metric.emplace_back().gauge.value = static_cast<double>(collections->size());

  prometheus::MetricFamily vectors;
  vectors.name = "gvdb_vector_count";
  vectors.help = "Current number of vectors per collection";
  vectors.type = prometheus::MetricType::Gauge;
  vectors.metric.reserve(collections->size());
  for (const auto& collection : *collections) {
    auto& metric = vectors.metric.emplace_back();
    metric.label.push_back({"collection", collection.name});
    metric.gauge.value = static_cast<double>(collection.vectors);
  }
  return {std::move(count), std::move(vectors)};
}

}  // namespace gvdb::common
