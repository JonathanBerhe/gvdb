// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <grpcpp/grpcpp.h>

#include <optional>

#include "absl/status/statusor.h"
#include "core/types.h"

namespace gvdb::rpc {

// The gRPC metadata header that names the collection of a request by its id,
// in decimal ASCII. A router (the proxy, or a query node that fans a search
// out) gets the id from RouteQuery and stamps it on each call to a data node.
// A data node resolves the collection by name through a cache. When the cache
// holds another collection for that name, the name was dropped and created
// again, and the data node forgets the cached entry.
inline constexpr char kCollectionIdHeader[] = "gvdb-collection-id";

// The collection id of the header. nullopt when the call has no header, for
// example a call from a test. INVALID_ARGUMENT when the value is not a
// collection id.
absl::StatusOr<std::optional<core::CollectionId>> ReadCollectionIdHeader(
    grpc::ServerContext* context);

// Stamps kCollectionIdHeader on a client context.
void StampCollectionIdHeader(grpc::ClientContext* context, core::CollectionId collection_id);

}  // namespace gvdb::rpc
