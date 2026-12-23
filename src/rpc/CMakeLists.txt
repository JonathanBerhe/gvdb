# RPC module: conversions between the protobuf messages and the core, storage
# and meta types, gRPC status mapping, channel arguments, the channel to the
# leader of the coordinators, the primary term, collection id and shard index
# headers, replica fallback, the mutual TLS of internal traffic (gRPC and the
# TLS contexts of Raft), and the server interceptors (auth, audit, metrics).
gvdb_add_library(rpc
  SOURCES
    proto_conversions.cpp
    dns_channel_args.cpp
    leader_channel.cpp
    internal_tls.cpp
    tls_files.cpp
    primary_term_header.cpp
    collection_id_header.cpp
    shard_index_header.cpp
    replica_fallback.cpp
    interceptors/auth_processor.cpp
    interceptors/audit_interceptor.cpp
    interceptors/call_names.cpp
    interceptors/metrics_interceptor.cpp
  PUBLIC_DEPS
    gvdb::core
    gvdb::auth
    gvdb::meta
    gvdb::storage
    gvdb::proto
    absl::function_ref
    absl::status
    absl::statusor
  PRIVATE_DEPS
    gvdb::common
    absl::str_format
    absl::strings
    OpenSSL::SSL
)
