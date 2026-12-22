// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// The parts of a client request, one for each shard that the request needs.
// The proxy splits a request into parts, sends each part to a data node of
// its shard, and merges the answers.

#pragma once

#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "absl/functional/function_ref.h"
#include "core/types.h"
#include "internal.grpc.pb.h"
#include "rpc/replica_fallback.h"
#include "vectordb.grpc.pb.h"

namespace gvdb::service {

template <typename Request, typename Response>
struct ShardPart {
  uint32_t shard = 0;
  // The items of the request that belong to the shard. Not used when `whole`
  // is set.
  Request own;
  // The request of the client, when the shard gets all of it. It must outlive
  // the part.
  const Request* whole = nullptr;
  Response response;
  grpc::Status status;

  [[nodiscard]] const Request& request() const { return whole != nullptr ? *whole : own; }
};

template <typename Request, typename Response>
using ShardParts = std::vector<ShardPart<Request, Response>>;

// The parts of a request on vectors or on ids. A part has the items of its
// shard in the order of the request, and a shard without items gets no part.
// The parts are in the order of the shard index. A collection of one shard
// gets the request itself.
template <typename Response, typename Request>
ShardParts<Request, Response> SplitByShard(const Request& request, uint32_t num_shards) {
  ShardParts<Request, Response> parts(num_shards);
  if (num_shards == 1) {
    parts[0].whole = &request;
    return parts;
  }
  for (uint32_t shard = 0; shard < num_shards; ++shard) parts[shard].shard = shard;
  if constexpr (requires { request.vectors(); }) {
    for (auto& part : parts) part.own.set_collection_name(request.collection_name());
    for (const auto& vector : request.vectors()) {
      *parts[core::ShardIndexForVector(vector.id(), num_shards)].own.add_vectors() = vector;
    }
    std::erase_if(parts, [](const auto& part) { return part.own.vectors().empty(); });
  } else {
    Request without_ids = request;
    without_ids.clear_ids();
    for (auto& part : parts) part.own = without_ids;
    for (const uint64_t id : request.ids()) {
      parts[core::ShardIndexForVector(id, num_shards)].own.add_ids(id);
    }
    std::erase_if(parts, [](const auto& part) { return part.own.ids().empty(); });
  }
  return parts;
}

// One part for every shard, each with the whole request.
template <typename Response, typename Request>
ShardParts<Request, Response> WholeForEveryShard(const Request& request, uint32_t num_shards) {
  ShardParts<Request, Response> parts(num_shards);
  for (uint32_t shard = 0; shard < num_shards; ++shard) {
    parts[shard].shard = shard;
    parts[shard].whole = &request;
  }
  return parts;
}

// Calls `call` for each index below `count`, at most kMaxParallelCalls at a
// time, and returns when every call ended. One call runs on this thread.
inline constexpr size_t kMaxParallelCalls = 16;
void InParallel(size_t count, absl::FunctionRef<void(size_t index)> call);

template <typename Request, typename Response>
using StubMethod = grpc::Status (proto::VectorDBService::Stub::*)(grpc::ClientContext*,
                                                                  const Request&, Response*);

// Sends each part to a data node of its shard and fills its response. When a
// part fails, its error is the error of the read: a merged answer without the
// vectors of a shard would look complete.
template <typename Request, typename Response>
grpc::Status ReadParts(const proto::internal::RouteQueryResponse& routes,
                       const std::string& operation_label, std::chrono::milliseconds attempt_budget,
                       rpc::DialFn dial_fn, StubMethod<Request, Response> method,
                       ShardParts<Request, Response>* parts) {
  InParallel(parts->size(), [&](size_t index) {
    auto& part = (*parts)[index];
    part.status =
        rpc::ReadFromShard(routes, part.shard, operation_label, attempt_budget, dial_fn,
                           [&](grpc::ClientContext* context, proto::VectorDBService::Stub* stub) {
                             part.response.Clear();
                             return (stub->*method)(context, part.request(), &part.response);
                           });
  });
  const auto failed =
      std::ranges::find_if(*parts, [](const auto& part) { return !part.status.ok(); });
  return failed == parts->end() ? grpc::Status::OK : failed->status;
}

// The status of a write that went out in `parts` parts, of which `failed`
// failed. `first_error` is the error of the first of them, on `first_shard`.
// When no part was written, it is the error itself. Otherwise the message
// says that a part of the request is written, with `partial_code` as the code.
grpc::Status WriteStatus(std::string_view operation_label, size_t parts, size_t failed,
                         uint32_t first_shard, const grpc::Status& first_error,
                         grpc::StatusCode partial_code);

// How the proxy reaches the primaries of a collection for one write.
struct WriteTarget {
  proto::internal::InternalService::Stub* internal_client = nullptr;
  const std::string& collection_name;
  // The primary of every shard. A part that got a new route changes its entry.
  std::vector<rpc::PrimaryRoute>* routes = nullptr;
};

// Sends each part to the primary of its shard and fills its response. A write
// to several shards is not atomic: when a part fails, the other parts stay
// written, and WriteStatus gives the error.
//
// The code of a partial write is the code of the first error when the client
// can send the whole request again. `repeatable` is false for a write that
// must not run twice. Its code is then INTERNAL, which no client retries.
template <typename Request, typename Response>
grpc::Status WriteParts(const WriteTarget& target, const std::string& operation_label,
                        std::chrono::milliseconds deadline, bool repeatable, rpc::DialFn dial_fn,
                        StubMethod<Request, Response> method,
                        ShardParts<Request, Response>* parts) {
  InParallel(parts->size(), [&](size_t index) {
    auto& part = (*parts)[index];
    part.status =
        rpc::WriteToShard(target.internal_client, target.collection_name, part.shard,
                          operation_label, deadline, &(*target.routes)[part.shard], dial_fn,
                          [&](grpc::ClientContext* context, proto::VectorDBService::Stub* stub) {
                            part.response.Clear();
                            return (stub->*method)(context, part.request(), &part.response);
                          });
  });
  const auto is_failed = [](const auto& part) { return !part.status.ok(); };
  const auto first = std::ranges::find_if(*parts, is_failed);
  if (first == parts->end()) return grpc::Status::OK;
  return WriteStatus(operation_label, parts->size(), std::ranges::count_if(*parts, is_failed),
                     first->shard, first->status,
                     repeatable ? first->status.error_code() : grpc::StatusCode::INTERNAL);
}

}  // namespace gvdb::service
