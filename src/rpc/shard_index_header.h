// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <grpcpp/grpcpp.h>

#include <cstdint>
#include <optional>

#include "absl/status/statusor.h"

namespace gvdb::rpc {

// The gRPC metadata header that limits a read to one shard of the collection,
// by the shard index in decimal ASCII. The proxy sends a read to a data node
// of each shard and merges the answers. A data node can hold several shards,
// also as a replica, so without the header two answers can have the same
// vectors.
inline constexpr char kShardIndexHeader[] = "gvdb-shard-index";

// The shard index of the header. nullopt when the call has no header: the
// read then covers every shard that the data node holds. INVALID_ARGUMENT
// when the value is not a shard index.
absl::StatusOr<std::optional<uint32_t>> ReadShardIndexHeader(grpc::ServerContext* context);

// Stamps kShardIndexHeader on a client context.
void StampShardIndexHeader(grpc::ClientContext* context, uint32_t shard_index);

}  // namespace gvdb::rpc
