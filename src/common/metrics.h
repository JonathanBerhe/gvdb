// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "common/collection_gauges.h"
#include "prometheus/counter.h"
#include "prometheus/exposer.h"
#include "prometheus/gauge.h"
#include "prometheus/histogram.h"
#include "prometheus/metric_family.h"
#include "prometheus/registry.h"

namespace gvdb::common {

/**
 * @brief Singleton metrics registry for Prometheus integration
 *
 * Provides centralized metrics collection for:
 * - Requests of the client API (count, time, items)
 * - System gauges (vectors, uploads, index builds)
 * - Rebalances and reads from replicas
 *
 * Exposes metrics on HTTP endpoint (default :9090/metrics)
 */
class MetricsRegistry {
 public:
  static MetricsRegistry& Instance();

  // Delete copy/move constructors
  MetricsRegistry(const MetricsRegistry&) = delete;
  MetricsRegistry& operator=(const MetricsRegistry&) = delete;
  MetricsRegistry(MetricsRegistry&&) = delete;
  MetricsRegistry& operator=(MetricsRegistry&&) = delete;

  /**
   * @brief Start HTTP server exposing metrics endpoint
   * @param port Port to listen on (default 9090)
   * @return True if server started successfully
   */
  bool StartMetricsServer(int port = 9090);

  /**
   * @brief Stop metrics server
   */
  void StopMetricsServer();

  /**
   * @brief The metrics that a scrape of the endpoint returns now
   */
  [[nodiscard]] std::vector<prometheus::MetricFamily> Collect() const;

  // ============================================================================
  // Request Metrics
  // ============================================================================

  /**
   * @brief One finished call of the client API
   */
  struct Request {
    std::string operation;   // Name of the call, for example "Insert"
    std::string collection;  // Empty when the call names no collection
    std::string status;      // Name of its gRPC status code
    double duration_seconds = 0.0;
    int64_t item_count = 0;  // Vectors or IDs in the call, 0 when it has none
  };

  /**
   * @brief Count a call, its time and its items
   */
  void RecordRequest(const Request& request);

  /**
   * @brief Add to the counter of vectors that inserts and upserts wrote
   */
  void AddVectorsWritten(const std::string& collection_name, uint64_t count);

  // ============================================================================
  // System Metrics
  // ============================================================================

  /**
   * @brief The gauges of the collections and their vectors. They are empty
   *        until a program sets their source.
   */
  CollectionGauges& Collections() { return *collection_gauges_; }

  /**
   * @brief Update the gauge of tiered-storage uploads that have failed and are
   *        awaiting a background retry. A non-zero value that does not fall back
   *        to zero indicates segments stranded on local disk.
   * @param count Number of segments currently in the failed-upload set
   */
  void SetPendingFailedUploads(uint64_t count);

  /**
   * @brief Update the gauge of full segments that wait for their index, with
   *        the one that the server builds now. When writes come faster than the
   *        index builds, it grows, and searches become slower.
   * @param count Number of segments that wait
   */
  void SetPendingIndexBuilds(uint64_t count);

  // ============================================================================
  // Rebalance Metrics
  // ============================================================================

  /**
   * @brief Add to the counter of shards that moved to another data node, for the
   *        balance or because their node stops.
   */
  void AddRebalanceMoves(uint64_t moves);

  /**
   * @brief Increment the counter of rebalances that ended with an error.
   */
  void IncRebalanceFailures();

  // ============================================================================
  // Read Replica Fallback Metrics
  // ============================================================================
  //
  // Surface the proxy / query-node read-path's behaviour when the original
  // shard target is unreachable: how often a read fell back to a replica,
  // how many attempts each read needed, and how often we exhausted the
  // entire candidate list (meaning the user saw a hard UNAVAILABLE).

  /**
   * @brief Increment the counter for reads that failed on the first
   *        candidate node and succeeded on a later candidate.
   * @param operation Logical operation name (e.g. "get", "hybrid_search",
   *                  "search", "range_search").
   * @param reason Why the first attempt failed: "primary_unreachable" if
   *               the primary was the first option, "replica_unreachable"
   *               if a replica was already serving (e.g. drain era) and
   *               itself failed.
   */
  void IncReadReplicaFallback(const std::string& operation, const std::string& reason);

  /**
   * @brief Increment the counter for reads where every candidate node
   *        failed, leaving the user with an UNAVAILABLE response.
   * @param operation Logical operation name.
   */
  void IncReadExhaustedReplicas(const std::string& operation);

  /**
   * @brief Observe the number of attempts a single read consumed before
   *        succeeding or exhausting its candidate list. 1 = succeeded
   *        on first try; ≥2 = needed at least one fallback.
   * @param operation Logical operation name.
   * @param attempts Total number of attempts made.
   */
  void RecordReadAttempts(const std::string& operation, uint32_t attempts);

 private:
  MetricsRegistry();
  ~MetricsRegistry();

  std::shared_ptr<prometheus::Registry> registry_;
  std::shared_ptr<CollectionGauges> collection_gauges_ = std::make_shared<CollectionGauges>();
  std::unique_ptr<prometheus::Exposer> exposer_;

  // Requests of the client API
  prometheus::Family<prometheus::Counter>* requests_total_;
  prometheus::Family<prometheus::Histogram>* request_duration_seconds_;
  prometheus::Family<prometheus::Histogram>* request_items_;
  prometheus::Family<prometheus::Counter>* vectors_written_total_;

  // System gauges
  prometheus::Family<prometheus::Gauge>* tiered_upload_failed_pending_;
  prometheus::Family<prometheus::Gauge>* index_builds_pending_;

  // Auto-rebalance counters
  prometheus::Family<prometheus::Counter>* rebalance_moves_;
  prometheus::Family<prometheus::Counter>* rebalance_failures_;

  // Read replica-fallback observability: how often the proxy / query-node
  // had to skip past an unreachable target, and how often the entire
  // candidate list was exhausted.
  prometheus::Family<prometheus::Counter>* read_replica_fallback_total_;
  prometheus::Family<prometheus::Counter>* read_exhausted_replicas_total_;
  prometheus::Family<prometheus::Histogram>* read_attempts_;
};

}  // namespace gvdb::common
