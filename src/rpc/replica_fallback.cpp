// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "rpc/replica_fallback.h"

#include <algorithm>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "common/logger.h"
#include "common/metrics.h"
#include "core/status.h"
#include "rpc/collection_id_header.h"
#include "rpc/primary_term_header.h"
#include "rpc/shard_index_header.h"

namespace gvdb::rpc {

bool IsTransientReplicaError(grpc::StatusCode code) {
  // UNAVAILABLE: the target's gRPC channel reported it was unreachable
  // (connection refused, RST, name-resolution failure). Another node on
  // its own channel is independently dialed and may succeed.
  //
  // DEADLINE_EXCEEDED: the per-attempt deadline elapsed before the
  // target responded. Slow node, GC pause, head-of-line blocking: all
  // node-local issues, so a different node is worth trying.
  //
  // ABORTED: a write raced a primary swap. The data-node returns
  // ABORTED with detail "stale_primary_term" or "not_primary_for_shard"
  // when its local PrimaryTermTracker rejects a write that the proxy
  // routed using stale RouteQuery cache. The proxy must re-route via
  // a fresh RouteQuery: handled by WriteToShard, which re-issues
  // RouteQuery on each retry rather than reusing a stale options list.
  //
  // Codes intentionally NOT considered transient (do not broaden this
  // set without re-examining each):
  //
  //   - INTERNAL / UNKNOWN: a server-side bug or invariant break. The
  //     same code path on another replica would hit the same bug; retry
  //     would only multiply load.
  //   - NOT_FOUND: collection / shard / segment is genuinely missing
  //     in cluster metadata. No replica has it.
  //   - INVALID_ARGUMENT / FAILED_PRECONDITION: caller-side error;
  //     re-sending the same arguments to another replica produces the
  //     same error.
  //   - PERMISSION_DENIED / UNAUTHENTICATED: auth state is global, not
  //     per-replica.
  //   - RESOURCE_EXHAUSTED: rate limit or quota; trying another node
  //     might "work" but would defeat the rate-limiter and amplify
  //     load. Let the caller back off.
  //   - CANCELLED: the upstream caller gave up. We must not initiate
  //     more work on their behalf.
  return code == grpc::StatusCode::UNAVAILABLE || code == grpc::StatusCode::DEADLINE_EXCEEDED ||
         code == grpc::StatusCode::ABORTED;
}

ReplicaFallbackResult CallWithReplicaFallback(
    const google::protobuf::RepeatedPtrField<proto::internal::RouteQueryNodeOption>& options,
    std::chrono::milliseconds budget, const std::string& operation_label, ReplicaCallFn call_fn) {
  ReplicaFallbackResult result;

  if (options.empty()) {
    common::Logger::Instance().Warn(
        "replica_fallback[{}]: empty candidate list; surfacing FAILED_PRECONDITION",
        operation_label);
    result.final_status =
        grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, "no routable nodes for shard");
    return result;
  }

  const auto end = std::chrono::steady_clock::now() + budget;
  grpc::Status last_status = grpc::Status(grpc::StatusCode::UNAVAILABLE, "no attempts made");

  auto& metrics = common::MetricsRegistry::Instance();

  for (int i = 0; i < options.size(); ++i) {
    const auto& opt = options[i];

    const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
        end - std::chrono::steady_clock::now());
    const int candidates = options.size() - i;
    const auto limit =
        candidates == 1 ? left : std::min(left / candidates, kReplicaFallbackMaxPerAttempt);

    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() +
                         std::max(limit, kReplicaFallbackMinPerAttempt));

    common::Logger::Instance().Debug(
        "replica_fallback[{}]: attempt {}/{} target=node_{} addr={} primary={}", operation_label,
        result.attempts + 1, options.size(), opt.node_id(), opt.node_address(), opt.is_primary());

    grpc::Status status = call_fn(&context, opt.node_address());
    ++result.attempts;
    last_status = status;

    if (status.ok()) {
      result.final_status = status;
      result.used_replica_fallback = (i > 0);
      metrics.RecordReadAttempts(operation_label, result.attempts);
      if (result.used_replica_fallback) {
        const std::string reason =
            options[0].is_primary() ? "primary_unreachable" : "replica_unreachable";
        metrics.IncReadReplicaFallback(operation_label, reason);
        common::Logger::Instance().Info(
            "replica_fallback[{}]: succeeded on candidate {}/{} "
            "(node_{}, reason={}, attempts={})",
            operation_label, i + 1, options.size(), opt.node_id(), reason, result.attempts);
      }
      return result;
    }

    // Non-transient: another replica won't fix the problem, surface now.
    if (!IsTransientReplicaError(status.error_code())) {
      common::Logger::Instance().Debug(
          "replica_fallback[{}]: non-transient status {} on node_{}; "
          "short-circuiting (every replica would return the same error)",
          operation_label, std::to_underlying(status.error_code()), opt.node_id());
      result.final_status = status;
      metrics.RecordReadAttempts(operation_label, result.attempts);
      return result;
    }

    common::Logger::Instance().Debug(
        "replica_fallback[{}]: transient status {} on node_{}; trying next candidate",
        operation_label, std::to_underlying(status.error_code()), opt.node_id());
  }

  // Every candidate was tried and every attempt was a transient failure.
  common::Logger::Instance().Warn(
      "replica_fallback[{}]: exhausted all {} candidate(s); "
      "last status code={} message=\"{}\"",
      operation_label, options.size(), std::to_underlying(last_status.error_code()),
      last_status.error_message());
  result.final_status = last_status;
  metrics.RecordReadAttempts(operation_label, result.attempts);
  metrics.IncReadExhaustedReplicas(operation_label);
  return result;
}

namespace {

grpc::Status QueryRoutes(proto::internal::InternalService::Stub* internal_client,
                         const std::string& collection_name, bool prefer_routable_replica,
                         proto::internal::RouteQueryResponse* routes) {
  if (!internal_client) {
    return grpc::Status(grpc::StatusCode::UNAVAILABLE, "No coordinator available");
  }
  proto::internal::RouteQueryRequest request;
  request.set_collection_name(collection_name);
  request.set_prefer_routable_replica(prefer_routable_replica);
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + kRouteQueryRpcDeadline);
  if (auto status = internal_client->RouteQuery(&context, request, routes); !status.ok()) {
    common::Logger::Instance().Warn("RouteQuery for collection '{}' failed: {}", collection_name,
                                    status.error_message());
    return status;
  }
  const bool complete = std::ranges::all_of(
      routes->per_shard_options(),
      [](const auto& shard_options) { return shard_options.options_size() > 0; });
  if (routes->per_shard_options().empty() || !complete) {
    return grpc::Status(grpc::StatusCode::UNAVAILABLE,
                        "RouteQuery returned no data node for a shard");
  }
  return grpc::Status::OK;
}

}  // namespace

grpc::Status QueryReadRoutes(proto::internal::InternalService::Stub* internal_client,
                             const std::string& collection_name,
                             proto::internal::RouteQueryResponse* routes) {
  return QueryRoutes(internal_client, collection_name, /*prefer_routable_replica=*/true, routes);
}

grpc::Status ReadFromShard(const proto::internal::RouteQueryResponse& routes, uint32_t shard,
                           const std::string& operation_label, std::chrono::milliseconds budget,
                           DialFn dial_fn, StubCallFn call_fn) {
  auto call = [&](grpc::ClientContext* context, const std::string& address) -> grpc::Status {
    proto::VectorDBService::Stub* stub = dial_fn(address);
    if (!stub) {
      return grpc::Status(grpc::StatusCode::UNAVAILABLE, "could not dial target");
    }
    StampCollectionIdHeader(context, core::MakeCollectionId(routes.collection_id()));
    StampShardIndexHeader(context, shard);
    return call_fn(context, stub);
  };
  return CallWithReplicaFallback(routes.per_shard_options(static_cast<int>(shard)).options(),
                                 budget, operation_label, call)
      .final_status;
}

void StampWriteHeaders(grpc::ClientContext* context, const PrimaryRoute& route) {
  if (route.term > 0) StampPrimaryTermHeader(context, route.term);
  StampCollectionIdHeader(context, route.collection_id);
}

grpc::Status QueryPrimaryRoutes(proto::internal::InternalService::Stub* internal_client,
                                const std::string& collection_name,
                                std::vector<PrimaryRoute>* routes) {
  // A write to a replica is lost with the next primary swap, so a write never
  // takes a replica as its target.
  proto::internal::RouteQueryResponse response;
  RETURN_IF_ERROR(
      QueryRoutes(internal_client, collection_name, /*prefer_routable_replica=*/false, &response));
  routes->clear();
  routes->reserve(response.per_shard_options_size());
  for (const auto& shard_options : response.per_shard_options()) {
    const auto& primary = shard_options.options(0);
    routes->push_back({.address = primary.node_address(),
                       .term = primary.primary_term(),
                       .collection_id = core::MakeCollectionId(response.collection_id())});
  }
  return grpc::Status::OK;
}

bool IsWriteGateError(grpc::StatusCode code) {
  // A different primary won't fix a NOT_FOUND or INVALID_ARGUMENT, and
  // UNAVAILABLE on a write is a real availability issue the caller
  // should surface.
  return code == grpc::StatusCode::ABORTED || code == grpc::StatusCode::FAILED_PRECONDITION;
}

grpc::Status RerouteWrite(proto::internal::InternalService::Stub* internal_client,
                          const std::string& collection_name, uint32_t shard,
                          const grpc::Status& error, int attempt, PrimaryRoute* route) {
  common::Logger::Instance().Info(
      "Re-routing a write to shard {} of '{}' (re-route {}/{}) after code={} at term {}: {}", shard,
      collection_name, attempt, kRouteWriteMaxReroutes, std::to_underlying(error.error_code()),
      route->term, error.error_message());
  const auto query = [&]() -> grpc::Status {
    std::vector<PrimaryRoute> routes;
    RETURN_IF_ERROR(QueryPrimaryRoutes(internal_client, collection_name, &routes));
    if (shard >= routes.size()) {
      return grpc::Status(grpc::StatusCode::UNAVAILABLE,
                          "The number of shards of the collection changed during the write");
    }
    *route = routes[shard];
    return grpc::Status::OK;
  };
  if (error.error_code() == grpc::StatusCode::FAILED_PRECONDITION) {
    std::this_thread::sleep_for(kRouteWriteBackoff * attempt);
  }
  const PrimaryRoute failed = *route;
  auto status = query();
  if (status.ok() && error.error_code() == grpc::StatusCode::ABORTED && *route == failed) {
    std::this_thread::sleep_for(kRouteWriteBackoff * attempt);
    status = query();
  }
  return status;
}

grpc::Status WriteToShard(proto::internal::InternalService::Stub* internal_client,
                          const std::string& collection_name, uint32_t shard,
                          const std::string& operation_label,
                          std::chrono::milliseconds per_attempt_deadline, PrimaryRoute* route,
                          DialFn dial_fn, StubCallFn call_fn) {
  for (int reroutes = 0;; ++reroutes) {
    proto::VectorDBService::Stub* stub = dial_fn(route->address);
    if (!stub) {
      return grpc::Status(grpc::StatusCode::UNAVAILABLE, "could not dial primary");
    }
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + per_attempt_deadline);
    StampWriteHeaders(&context, *route);
    common::Logger::Instance().Debug("{}: write to shard {} at {} (term={}, re-routes={})",
                                     operation_label, shard, route->address, route->term, reroutes);

    auto status = call_fn(&context, stub);
    if (status.ok()) {
      if (reroutes > 0) {
        // Shows in the metrics that a primary swap made a write retry.
        common::MetricsRegistry::Instance().IncReadReplicaFallback(operation_label,
                                                                   "primary_term_swap");
      }
      return status;
    }
    if (!IsWriteGateError(status.error_code()) || reroutes == kRouteWriteMaxReroutes) {
      common::Logger::Instance().Warn("{}: write to shard {} at {} failed after {} re-route(s): {}",
                                      operation_label, shard, route->address, reroutes,
                                      status.error_message());
      return status;
    }
    RETURN_IF_ERROR(
        RerouteWrite(internal_client, collection_name, shard, status, reroutes + 1, route));
  }
}

}  // namespace gvdb::rpc
