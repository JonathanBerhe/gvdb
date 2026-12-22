// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <chrono>
#include <cstdint>
#include <string>
#include <vector>

#include <google/protobuf/repeated_ptr_field.h>
#include <grpcpp/grpcpp.h>

#include "absl/functional/function_ref.h"
#include "core/types.h"
#include "internal.grpc.pb.h"
#include "internal.pb.h"
#include "vectordb.grpc.pb.h"

namespace gvdb::rpc {

// Per-attempt deadline lower bound. A tight overall deadline divided by
// many candidates can produce sub-millisecond budgets; clamp so every
// attempt has enough headroom for a real round-trip on a healthy node.
inline constexpr std::chrono::milliseconds kReplicaFallbackMinPerAttempt{20};

// Per-attempt deadline upper bound. A generous overall deadline divided
// by few candidates can produce many-second budgets; cap so a single
// dead node can't stall failover by more than a couple of seconds.
inline constexpr std::chrono::milliseconds kReplicaFallbackMaxPerAttempt{2000};

// Outcome of a CallWithReplicaFallback invocation. final_status is OK iff
// at least one option succeeded; on a non-OK return, attempts records how
// many options were tried before bailing (1 if a non-transient status
// short-circuited, options.size() if every transient retry was exhausted).
struct ReplicaFallbackResult {
  grpc::Status final_status;
  uint32_t attempts = 0;
  bool used_replica_fallback = false;
};

// Returns true iff the gRPC status is the kind of transient routing
// failure another candidate node might satisfy (target unreachable,
// per-attempt deadline elapsed). Semantic failures (NOT_FOUND, INTERNAL,
// INVALID_ARGUMENT, ...) recur on every node and short-circuit the loop.
bool IsTransientReplicaError(grpc::StatusCode code);

// One attempt against one candidate: the context carries the attempt
// deadline, and `target_address` is the address of the candidate node.
using ReplicaCallFn = absl::FunctionRef<grpc::Status(grpc::ClientContext* context,
                                                     const std::string& target_address)>;

// Returns the client for a node address, or null when the node cannot be
// dialed.
using DialFn = absl::FunctionRef<proto::VectorDBService::Stub*(const std::string& target_address)>;

// Sends the request through the client that DialFn returned.
using StubCallFn = absl::FunctionRef<grpc::Status(grpc::ClientContext* context,
                                                  proto::VectorDBService::Stub* stub)>;

// Iterate a per-shard candidate list and attempt the supplied gRPC call
// against each option in order. Returns on the first OK status, on the
// first non-transient error, or after exhausting every option.
//
// `total_attempt_budget` is the input the helper divides by the number
// of candidates to derive a per-attempt deadline (then clamped to
// [kReplicaFallbackMinPerAttempt, kReplicaFallbackMaxPerAttempt]). It is
// NOT a wall-clock total: a budget of 5s with 5 candidates yields five
// 1-second attempts (=5s wall), but a budget of 5s with 2 candidates
// yields two 2-second attempts (=4s wall), and 30s with 5 candidates
// yields five 2-second attempts (=10s wall, capped). Budgets exist to
// shape per-attempt deadlines, not to enforce a fixed wall-clock cap;
// callers that need a wall-clock cap should bound their own deadline.
//
// Observability: every call observes gvdb_read_attempts; the first
// successful fallback (i > 0) bumps gvdb_read_replica_fallback_total with
// reason="primary_unreachable" (when options[0] was the primary) or
// reason="replica_unreachable" (when options[0] was already a replica
// because the primary was draining at routing time); a fully exhausted
// list bumps gvdb_read_exhausted_replicas_total. operation_label
// identifies the read path (e.g. "get", "hybrid_search").
ReplicaFallbackResult CallWithReplicaFallback(
    const google::protobuf::RepeatedPtrField<proto::internal::RouteQueryNodeOption>& options,
    std::chrono::milliseconds total_attempt_budget, const std::string& operation_label,
    ReplicaCallFn call_fn);

// The deadline of a RouteQuery RPC. RouteQuery is a metadata lookup in the
// memory of the coordinator. The limit makes a request fail fast when the
// coordinator does not answer.
inline constexpr std::chrono::milliseconds kRouteQueryRpcDeadline{1000};

// Asks the coordinator for the data nodes that can answer a read, for every
// shard of the collection. per_shard_options has one entry per shard, in the
// order of the shard index: the primary, then the routable replicas. OK
// means that the collection has at least one shard.
grpc::Status QueryReadRoutes(proto::internal::InternalService::Stub* internal_client,
                             const std::string& collection_name,
                             proto::internal::RouteQueryResponse* routes);

// Sends a read of one shard to a data node of `routes`, with
// CallWithReplicaFallback. Each call carries the collection id
// (rpc/collection_id_header.h) and the shard index
// (rpc/shard_index_header.h), so the data node reads only that shard.
grpc::Status ReadFromShard(const proto::internal::RouteQueryResponse& routes, uint32_t shard,
                           const std::string& operation_label,
                           std::chrono::milliseconds total_attempt_budget, DialFn dial_fn,
                           StubCallFn call_fn);

// Cap on RouteQuery re-issuances during a single write call. A primary
// swap that lands during our first attempt costs one re-route; a second
// swap that races our re-route costs another. Two re-routes covers the
// realistic worst case: a cluster swapping a shard's primary three
// times in two RTTs has bigger problems than a write succeeding.
inline constexpr int kRouteWriteMaxReroutes = 2;

// The unit of the wait before a re-routed attempt (see RerouteWrite). The
// second re-route waits twice as long.
inline constexpr std::chrono::milliseconds kRouteWriteBackoff{200};

// Where the writes to a shard go.
struct PrimaryRoute {
  std::string address;
  uint64_t term = 0;
  core::CollectionId collection_id{};

  bool operator==(const PrimaryRoute&) const = default;
};

// Stamps the headers of a write on a client context: the collection id, and
// the primary term when the coordinator sent one. A data node refuses a write
// at another term than its own (rpc/primary_term_header.h).
void StampWriteHeaders(grpc::ClientContext* context, const PrimaryRoute& route);

// Asks the coordinator for the primary of every shard of the collection, in
// the order of the shard index. OK means that the collection has at least one
// shard.
grpc::Status QueryPrimaryRoutes(proto::internal::InternalService::Stub* internal_client,
                                const std::string& collection_name,
                                std::vector<PrimaryRoute>* routes);

// True for the errors of the write gate of a data node that a new route or
// some time can cure:
//   - ABORTED: the node is not the primary at the term of the write.
//   - FAILED_PRECONDITION: the node has no record of the shard yet.
bool IsWriteGateError(grpc::StatusCode code);

// Gets the route for the next attempt of a write that failed with `error` on
// `*route`. `attempt` is 1 for the first re-route.
//
// Some errors need time, and the function then waits:
//   - After FAILED_PRECONDITION the route is usually right, and the node gets
//     its record with a push of the coordinator or the next heartbeat.
//   - After ABORTED the route can still be the old one. The old primary takes
//     no writes while the new one gets its last data, and the coordinator
//     names the new one only after that.
grpc::Status RerouteWrite(proto::internal::InternalService::Stub* internal_client,
                          const std::string& collection_name, uint32_t shard,
                          const grpc::Status& error, int attempt, PrimaryRoute* route);

// Sends a write of one shard to the primary at `*route`, with the headers of
// StampWriteHeaders. After an error of the write gate (IsWriteGateError), it
// gets a new route with RerouteWrite and sends the write again, at most
// kRouteWriteMaxReroutes times. `*route` is then the last route, so that the
// next write of the caller starts there.
//
// `per_attempt_deadline` is the deadline of each call.
//
// Returns OK when a call succeeded, and otherwise the last status. Another
// primary cannot cure any other error, so such an error returns at once.
grpc::Status WriteToShard(proto::internal::InternalService::Stub* internal_client,
                          const std::string& collection_name, uint32_t shard,
                          const std::string& operation_label,
                          std::chrono::milliseconds per_attempt_deadline, PrimaryRoute* route,
                          DialFn dial_fn, StubCallFn call_fn);

}  // namespace gvdb::rpc
