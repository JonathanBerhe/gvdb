// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "rpc/replica_fallback.h"

#include <string>
#include <thread>
#include <utility>

#include "common/logger.h"
#include "common/metrics.h"
#include "rpc/collection_id_header.h"
#include "rpc/primary_term_header.h"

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
  // a fresh RouteQuery: handled by RouteWriteAndCallWithFallback,
  // which re-issues RouteQuery on each retry rather than reusing a
  // stale options list.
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
    std::chrono::milliseconds total_attempt_budget, const std::string& operation_label,
    ReplicaCallFn call_fn) {
  ReplicaFallbackResult result;

  if (options.empty()) {
    common::Logger::Instance().Warn(
        "replica_fallback[{}]: empty candidate list; surfacing FAILED_PRECONDITION",
        operation_label);
    result.final_status =
        grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, "no routable nodes for shard");
    return result;
  }

  std::chrono::milliseconds per_attempt = total_attempt_budget / options.size();
  if (per_attempt < kReplicaFallbackMinPerAttempt) {
    per_attempt = kReplicaFallbackMinPerAttempt;
  }
  if (per_attempt > kReplicaFallbackMaxPerAttempt) {
    per_attempt = kReplicaFallbackMaxPerAttempt;
  }

  grpc::Status last_status = grpc::Status(grpc::StatusCode::UNAVAILABLE, "no attempts made");

  auto& metrics = common::MetricsRegistry::Instance();

  for (int i = 0; i < options.size(); ++i) {
    const auto& opt = options[i];

    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + per_attempt);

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

grpc::Status RouteReadAndCallWithFallback(proto::internal::InternalService::Stub* internal_client,
                                          const std::string& collection_name,
                                          const std::string& operation_label,
                                          std::chrono::milliseconds total_attempt_budget,
                                          DialFn dial_fn, StubCallFn call_fn) {
  if (!internal_client) {
    return grpc::Status(grpc::StatusCode::UNAVAILABLE, "no coordinator client to call RouteQuery");
  }

  proto::internal::RouteQueryRequest route_req;
  route_req.set_collection_name(collection_name);
  route_req.set_prefer_routable_replica(true);

  proto::internal::RouteQueryResponse route_resp;
  grpc::ClientContext route_ctx;
  // Bounded deadline so a paused / unreachable coordinator can't stall
  // every proxy read indefinitely.
  route_ctx.set_deadline(std::chrono::system_clock::now() + kRouteQueryRpcDeadline);
  auto route_status = internal_client->RouteQuery(&route_ctx, route_req, &route_resp);
  if (!route_status.ok()) {
    common::Logger::Instance().Warn("replica_fallback[{}]: RouteQuery failed: {}", operation_label,
                                    route_status.error_message());
    return route_status;
  }
  if (route_resp.per_shard_options_size() == 0) {
    return grpc::Status(grpc::StatusCode::UNAVAILABLE, "RouteQuery returned no shards");
  }

  const auto& options = route_resp.per_shard_options(0).options();
  const auto collection_id = core::MakeCollectionId(route_resp.collection_id());

  auto adapter = [&](grpc::ClientContext* ctx, const std::string& addr) -> grpc::Status {
    proto::VectorDBService::Stub* stub = dial_fn(addr);
    if (!stub) {
      return grpc::Status(grpc::StatusCode::UNAVAILABLE, "could not dial target");
    }
    StampCollectionIdHeader(ctx, collection_id);
    return call_fn(ctx, stub);
  };

  auto result = CallWithReplicaFallback(options, total_attempt_budget, operation_label, adapter);
  return result.final_status;
}

grpc::Status QueryPrimaryRoute(proto::internal::InternalService::Stub* internal_client,
                               const std::string& collection_name, int shard, PrimaryRoute* route) {
  proto::internal::RouteQueryRequest request;
  request.set_collection_name(collection_name);
  // Writes always go to the primary. A draining-but-routable replica
  // is fine for reads but fatal for writes (lost on next swap).
  request.set_prefer_routable_replica(false);

  proto::internal::RouteQueryResponse response;
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + kRouteQueryRpcDeadline);
  if (auto status = internal_client->RouteQuery(&context, request, &response); !status.ok()) {
    return status;
  }
  if (shard >= response.per_shard_options_size() ||
      response.per_shard_options(shard).options_size() == 0) {
    return grpc::Status(grpc::StatusCode::UNAVAILABLE, "RouteQuery returned no target");
  }
  const auto& primary = response.per_shard_options(shard).options(0);
  *route = {.address = primary.node_address(),
            .term = primary.primary_term(),
            .collection_id = core::MakeCollectionId(response.collection_id())};
  return grpc::Status::OK;
}

bool IsWriteGateError(grpc::StatusCode code) {
  // A different primary won't fix a NOT_FOUND or INVALID_ARGUMENT, and
  // UNAVAILABLE on a write is a real availability issue the caller
  // should surface.
  return code == grpc::StatusCode::ABORTED || code == grpc::StatusCode::FAILED_PRECONDITION;
}

grpc::Status RerouteWrite(proto::internal::InternalService::Stub* internal_client,
                          const std::string& collection_name, int shard, const grpc::Status& error,
                          int attempt, PrimaryRoute* route) {
  common::Logger::Instance().Info(
      "Re-routing a write to shard {} of '{}' (re-route {}/{}) after code={} at term {}: {}", shard,
      collection_name, attempt, kRouteWriteMaxReroutes, std::to_underlying(error.error_code()),
      route->term, error.error_message());
  if (error.error_code() == grpc::StatusCode::FAILED_PRECONDITION) {
    std::this_thread::sleep_for(kRouteWriteBackoff * attempt);
  }
  const PrimaryRoute failed = *route;
  auto status = QueryPrimaryRoute(internal_client, collection_name, shard, route);
  if (status.ok() && error.error_code() == grpc::StatusCode::ABORTED && *route == failed) {
    std::this_thread::sleep_for(kRouteWriteBackoff * attempt);
    status = QueryPrimaryRoute(internal_client, collection_name, shard, route);
  }
  return status;
}

grpc::Status RouteWriteAndCallWithFallback(proto::internal::InternalService::Stub* internal_client,
                                           const std::string& collection_name,
                                           const std::string& operation_label,
                                           std::chrono::milliseconds per_attempt_deadline,
                                           DialFn dial_fn, StubCallFn call_fn) {
  if (!internal_client) {
    return grpc::Status(grpc::StatusCode::UNAVAILABLE, "no coordinator client to call RouteQuery");
  }

  grpc::Status last_status = grpc::Status(grpc::StatusCode::UNAVAILABLE, "no attempts made");
  PrimaryRoute route;

  // attempt 0 = first try, attempts 1..kRouteWriteMaxReroutes = re-route retries.
  for (int attempt = 0; attempt <= kRouteWriteMaxReroutes; ++attempt) {
    auto route_status =
        attempt == 0 ? QueryPrimaryRoute(internal_client, collection_name, /*shard=*/0, &route)
                     : RerouteWrite(internal_client, collection_name, /*shard=*/0, last_status,
                                    attempt, &route);
    if (!route_status.ok()) {
      // RouteQuery's own error: not retryable here. The coordinator is
      // either down or returning a hard error. Caller can retry the whole
      // request later if they want.
      common::Logger::Instance().Warn("write_fallback[{}]: RouteQuery failed on attempt {}/{}: {}",
                                      operation_label, attempt + 1, kRouteWriteMaxReroutes + 1,
                                      route_status.error_message());
      return route_status;
    }

    proto::VectorDBService::Stub* stub = dial_fn(route.address);
    if (!stub) {
      last_status = grpc::Status(grpc::StatusCode::UNAVAILABLE, "could not dial primary");
      // Dialing failure is a transient routing problem; re-route.
      common::Logger::Instance().Warn(
          "write_fallback[{}]: dial failed for {}; re-routing (attempt {}/{})", operation_label,
          route.address, attempt + 1, kRouteWriteMaxReroutes + 1);
      continue;
    }

    grpc::ClientContext call_ctx;
    call_ctx.set_deadline(std::chrono::system_clock::now() + per_attempt_deadline);
    if (route.term > 0) StampPrimaryTermHeader(&call_ctx, route.term);
    StampCollectionIdHeader(&call_ctx, route.collection_id);

    common::Logger::Instance().Debug("write_fallback[{}]: attempt {}/{} target={} term={}",
                                     operation_label, attempt + 1, kRouteWriteMaxReroutes + 1,
                                     route.address, route.term);

    last_status = call_fn(&call_ctx, stub);
    if (last_status.ok()) {
      if (attempt > 0) {
        // Surfaces in metrics so a primary-swap-induced retry is observable.
        common::MetricsRegistry::Instance().IncReadReplicaFallback(operation_label,
                                                                   "primary_term_swap");
        common::Logger::Instance().Info(
            "write_fallback[{}]: succeeded after {} re-route(s) (term={})", operation_label,
            attempt, route.term);
      }
      return last_status;
    }
    if (!IsWriteGateError(last_status.error_code())) {
      common::Logger::Instance().Debug(
          "write_fallback[{}]: non-retryable status code={} on attempt {}; "
          "short-circuiting",
          operation_label, std::to_underlying(last_status.error_code()), attempt + 1);
      return last_status;
    }
  }

  // Exhausted re-routes. Either a swap that takes longer than our bounded
  // waits or a primary record that hasn't landed; surface the last
  // status and let the upstream client retry.
  common::Logger::Instance().Warn(
      "write_fallback[{}]: exhausted {} re-route(s); last status code={} "
      "message=\"{}\"",
      operation_label, kRouteWriteMaxReroutes, std::to_underlying(last_status.error_code()),
      last_status.error_message());
  return last_status;
}

}  // namespace gvdb::rpc
