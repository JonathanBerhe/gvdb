// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// The checks of a request that need no collection. The data node runs them on
// each request. The proxy runs them before it splits a request by shard, so a
// request that is too large is refused as a whole and not written in part.

#pragma once

#include <grpcpp/grpcpp.h>

#include <cstddef>
#include <cstdint>
#include <string>

#include "vectordb.pb.h"

namespace gvdb::service {

// The most vectors that one Insert request, or one message of a
// StreamInsert, can hold.
inline constexpr size_t kMaxInsertBatch = 50000;

// The most ids that one Get or Delete request can hold.
inline constexpr size_t kMaxIdsPerRequest = 10000;

// The page size of a ListVectors request that sets no limit.
inline constexpr uint32_t kDefaultListLimit = 20;

// Each check returns INVALID_ARGUMENT for a request without vectors or ids,
// and for a request over the limit of its kind.
[[nodiscard]] grpc::Status CheckRequest(const proto::InsertRequest& request);
[[nodiscard]] grpc::Status CheckRequest(const proto::UpsertRequest& request);
[[nodiscard]] grpc::Status CheckRequest(const proto::GetRequest& request);
[[nodiscard]] grpc::Status CheckRequest(const proto::DeleteRequest& request);

// A StreamInsert writes to one collection, the one of its first message.
// INVALID_ARGUMENT when `message` names another collection.
[[nodiscard]] grpc::Status CheckStreamCollection(const std::string& stream_collection,
                                                 const proto::InsertRequest& message);

}  // namespace gvdb::service
