// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "common/metrics.h"

#include <algorithm>
#include <chrono>
#include <iterator>
#include <utility>

#include "common/logger.h"

namespace gvdb::common {

// ============================================================================
// MetricsRegistry Implementation
// ============================================================================

MetricsRegistry::MetricsRegistry()
    : registry_(std::make_shared<prometheus::Registry>()), exposer_(nullptr) {
  // Create metric families with labels

  requests_total_ = &prometheus::BuildCounter()
                         .Name("gvdb_requests_total")
                         .Help("Calls of the client API, with the gRPC status of their answer")
                         .Register(*registry_);
  request_duration_seconds_ = &prometheus::BuildHistogram()
                                   .Name("gvdb_request_duration_seconds")
                                   .Help("Time of a call of the client API in seconds")
                                   .Register(*registry_);
  request_items_ = &prometheus::BuildHistogram()
                        .Name("gvdb_request_items")
                        .Help("Vectors or IDs in one call of the client API")
                        .Register(*registry_);
  vectors_written_total_ = &prometheus::BuildCounter()
                                .Name("gvdb_vectors_written_total")
                                .Help("Vectors that inserts and upserts wrote")
                                .Register(*registry_);

  // Pending failed tiered-upload gauge. Non-zero means sealed segments are
  // stranded on local disk and have not reached object storage.
  tiered_upload_failed_pending_ =
      &prometheus::BuildGauge()
           .Name("gvdb_tiered_upload_failed_pending")
           .Help("Tiered-storage uploads that failed and are awaiting retry")
           .Register(*registry_);

  index_builds_pending_ =
      &prometheus::BuildGauge()
           .Name("gvdb_index_builds_pending")
           .Help("Full segments that wait for their index, with the one that the server builds now")
           .Register(*registry_);

  // Rebalance counters. No labels: only the leading coordinator rebalances.
  rebalance_moves_ = &prometheus::BuildCounter()
                          .Name("gvdb_rebalance_moves_total")
                          .Help(
                              "Shards that moved to another data node, for the balance or because "
                              "their node stops")
                          .Register(*registry_);
  rebalance_failures_ = &prometheus::BuildCounter()
                             .Name("gvdb_rebalance_failures_total")
                             .Help("Rebalances that ended with an error")
                             .Register(*registry_);

  // Read replica-fallback observability. Counters labelled by the logical
  // operation ("get", "hybrid_search", "search", "range_search") so each
  // path can be tracked independently; reasons distinguish whether the
  // primary or a replica was the failed first option.
  read_replica_fallback_total_ = &prometheus::BuildCounter()
                                      .Name("gvdb_read_replica_fallback_total")
                                      .Help(
                                          "Read RPCs whose first candidate node failed and that "
                                          "succeeded after falling back to a replica")
                                      .Register(*registry_);
  read_exhausted_replicas_total_ = &prometheus::BuildCounter()
                                        .Name("gvdb_read_exhausted_replicas_total")
                                        .Help(
                                            "Read RPCs that exhausted every routable candidate and "
                                            "surfaced UNAVAILABLE to the caller")
                                        .Register(*registry_);
  read_attempts_ = &prometheus::BuildHistogram()
                        .Name("gvdb_read_attempts")
                        .Help(
                            "Number of candidate nodes a single read "
                            "tried before succeeding or exhausting")
                        .Register(*registry_);
}

MetricsRegistry::~MetricsRegistry() { StopMetricsServer(); }

MetricsRegistry& MetricsRegistry::Instance() {
  static MetricsRegistry instance;
  return instance;
}

bool MetricsRegistry::StartMetricsServer(int port) {
  try {
    // Create exposer on specified port
    std::string bind_address = "0.0.0.0:" + std::to_string(port);
    exposer_ = std::make_unique<prometheus::Exposer>(bind_address);

    // Register our registry with the exposer
    exposer_->RegisterCollectable(registry_);
    exposer_->RegisterCollectable(collection_gauges_);

    Logger::Instance().Info("Metrics server started on {}/metrics", bind_address);
    return true;

  } catch (const std::exception& e) {
    Logger::Instance().Error("Failed to start metrics server: {}", e.what());
    return false;
  }
}

void MetricsRegistry::StopMetricsServer() {
  if (exposer_) {
    Logger::Instance().Info("Stopping metrics server");
    exposer_.reset();
  }
}

std::vector<prometheus::MetricFamily> MetricsRegistry::Collect() const {
  auto families = registry_->Collect();
  std::ranges::move(collection_gauges_->Collect(), std::back_inserter(families));
  return families;
}

// ============================================================================
// Request Metrics
// ============================================================================

void MetricsRegistry::RecordRequest(const Request& request) {
  static const auto seconds = prometheus::Histogram::BucketBoundaries{
      0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0};
  static const auto items =
      prometheus::Histogram::BucketBoundaries{1, 10, 100, 1000, 5000, 10000, 25000, 50000};

  requests_total_
      ->Add({{"operation", request.operation},
             {"collection", request.collection},
             {"status", request.status}})
      .Increment();
  request_duration_seconds_
      ->Add({{"operation", request.operation}, {"collection", request.collection}}, seconds)
      .Observe(request.duration_seconds);
  if (request.item_count > 0) {
    request_items_->Add({{"operation", request.operation}}, items)
        .Observe(static_cast<double>(request.item_count));
  }
}

void MetricsRegistry::AddVectorsWritten(const std::string& collection_name, uint64_t count) {
  if (count == 0) return;
  vectors_written_total_->Add({{"collection", collection_name}})
      .Increment(static_cast<double>(count));
}

// ============================================================================
// System Metrics
// ============================================================================

void MetricsRegistry::SetPendingFailedUploads(uint64_t count) {
  tiered_upload_failed_pending_->Add({}).Set(static_cast<double>(count));
}

void MetricsRegistry::SetPendingIndexBuilds(uint64_t count) {
  index_builds_pending_->Add({}).Set(static_cast<double>(count));
}

// ============================================================================
// Rebalance Metrics
// ============================================================================

void MetricsRegistry::AddRebalanceMoves(uint64_t moves) {
  rebalance_moves_->Add({}).Increment(static_cast<double>(moves));
}

void MetricsRegistry::IncRebalanceFailures() { rebalance_failures_->Add({}).Increment(); }

// ============================================================================
// Read Replica Fallback Metrics
// ============================================================================

void MetricsRegistry::IncReadReplicaFallback(const std::string& operation,
                                             const std::string& reason) {
  read_replica_fallback_total_->Add({{"operation", operation}, {"reason", reason}}).Increment();
}

void MetricsRegistry::IncReadExhaustedReplicas(const std::string& operation) {
  read_exhausted_replicas_total_->Add({{"operation", operation}}).Increment();
}

void MetricsRegistry::RecordReadAttempts(const std::string& operation, uint32_t attempts) {
  // Bucket layout sized for typical RF=2-5 clusters: most reads succeed
  // on attempt 1; tail of 2-3 covers fallback to a single replica;
  // ≥4 indicates a fanout cluster or infrastructure trouble.
  static const auto buckets = prometheus::Histogram::BucketBoundaries{1, 2, 3, 4, 5, 10};
  read_attempts_->Add({{"operation", operation}}, buckets).Observe(static_cast<double>(attempts));
}

}  // namespace gvdb::common
