// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "service/proxy/proxy_service.h"

#include <algorithm>
#include <thread>
#include <utility>

#include "absl/strings/str_cat.h"
#include "common/logger.h"
#include "core/status.h"
#include "core/types.h"
#include "rpc/collection_id_header.h"
#include "rpc/dns_channel_args.h"
#include "rpc/primary_term_header.h"
#include "rpc/replica_fallback.h"
#include "storage/import/import_id.h"

namespace gvdb::service {

namespace {

constexpr char kNoCoordinator[] = "No coordinator available";
constexpr char kNoQueryNode[] = "No query node or data node available";

template <typename Request, typename Response>
using StubMethod = grpc::Status (proto::VectorDBService::Stub::*)(grpc::ClientContext*,
                                                                  const Request&, Response*);

// Sends the request unchanged through `client` with a new client context.
// Returns UNAVAILABLE with `unavailable` as the message when `client` is
// null.
template <typename Request, typename Response>
grpc::Status Forward(proto::VectorDBService::Stub* client, const char* unavailable,
                     StubMethod<Request, Response> method, const Request& request,
                     Response* response) {
  if (!client) {
    return grpc::Status(grpc::StatusCode::UNAVAILABLE, unavailable);
  }
  grpc::ClientContext client_ctx;
  return (client->*method)(&client_ctx, request, response);
}

}  // namespace

ProxyService::ProxyService(const std::vector<std::string>& coordinator_addrs,
                           std::string query_node_uri, std::shared_ptr<const rpc::InternalTls> tls,
                           std::shared_ptr<auth::RbacStore> rbac_store)
    : guard_(std::move(rbac_store)),
      coordinator_addrs_(coordinator_addrs),
      tls_(std::move(tls)),
      query_node_uri_(std::move(query_node_uri)) {}

proto::VectorDBService::Stub* ProxyService::GetCoordinatorClient() {
  // Hot-path: lock-free load. clients_mutex_ is only taken for first-time
  // init; afterwards the stub is immutable and gRPC guarantees concurrent-
  // invocation safety on it.
  if (coordinator_client_ready_.load(std::memory_order_acquire)) {
    return coordinator_client_.get();
  }
  std::scoped_lock lock(clients_mutex_);
  if (coordinator_client_ready_.load(std::memory_order_relaxed)) {
    return coordinator_client_.get();
  }
  if (coordinator_addrs_.empty()) {
    return nullptr;
  }
  auto channel = tls_->MakeChannel(coordinator_addrs_[0]);
  coordinator_client_ = proto::VectorDBService::NewStub(channel);
  coordinator_client_ready_.store(true, std::memory_order_release);
  return coordinator_client_.get();
}

proto::VectorDBService::Stub* ProxyService::GetQueryNodeClient() {
  if (query_node_client_ready_.load(std::memory_order_acquire)) {
    return query_node_client_.get();
  }
  std::scoped_lock lock(clients_mutex_);
  if (query_node_client_ready_.load(std::memory_order_relaxed)) {
    return query_node_client_.get();
  }
  if (query_node_uri_.empty()) {
    common::Logger::Instance().Error("No query-node URI configured");
    return nullptr;
  }
  // Single channel, DNS-resolved headless service, round_robin LB across all
  // live pods. gRPC re-resolves DNS every ~5s (see BuildDnsChannelArgs) so
  // `kubectl scale query-node` is picked up without proxy restart.
  // Non-dns targets (single-node / legacy) still work via a channel without
  // the extra args.
  std::shared_ptr<grpc::Channel> channel;
  if (rpc::IsDnsUri(query_node_uri_)) {
    channel = tls_->MakeChannel(query_node_uri_, rpc::BuildDnsChannelArgs());
  } else {
    channel = tls_->MakeChannel(query_node_uri_);
  }
  query_node_client_ = proto::VectorDBService::NewStub(channel);
  query_node_client_ready_.store(true, std::memory_order_release);
  return query_node_client_.get();
}

proto::internal::InternalService::Stub* ProxyService::GetCoordinatorInternalClient() {
  if (coordinator_internal_client_ready_.load(std::memory_order_acquire)) {
    return coordinator_internal_client_.get();
  }
  std::scoped_lock lock(clients_mutex_);
  if (coordinator_internal_client_ready_.load(std::memory_order_relaxed)) {
    return coordinator_internal_client_.get();
  }
  if (coordinator_addrs_.empty()) {
    return nullptr;
  }
  auto channel = tls_->MakeChannel(coordinator_addrs_[0]);
  coordinator_internal_client_ = proto::internal::InternalService::NewStub(channel);
  coordinator_internal_client_ready_.store(true, std::memory_order_release);
  return coordinator_internal_client_.get();
}

void ProxyService::WriteRoute::Stamp(grpc::ClientContext* context) const {
  if (primary_term > 0) rpc::StampPrimaryTermHeader(context, primary_term);
  rpc::StampCollectionIdHeader(context, collection_id);
}

ProxyService::WriteRoute ProxyService::RouteWriteToDataNode(const std::string& collection_name) {
  // Ask the coordinator which data node owns this collection's shard
  auto* internal_client = GetCoordinatorInternalClient();
  if (!internal_client) {
    return {};
  }

  // RouteQuery returns shard→node mappings. Writes always go to the primary.
  proto::internal::RouteQueryRequest route_req;
  route_req.set_collection_name(collection_name);
  route_req.set_prefer_routable_replica(false);

  proto::internal::RouteQueryResponse route_resp;
  grpc::ClientContext ctx;
  auto status = internal_client->RouteQuery(&ctx, route_req, &route_resp);

  if (!status.ok() || route_resp.target_node_addresses_size() == 0) {
    return {};
  }

  WriteRoute route;
  route.client = GetOrCreateDataClient(route_resp.target_node_addresses(0));
  route.collection_id = core::MakeCollectionId(route_resp.collection_id());
  route.num_shards = route_resp.target_node_addresses_size();
  if (route_resp.per_shard_options_size() > 0 &&
      route_resp.per_shard_options(0).options_size() > 0) {
    route.primary_term = route_resp.per_shard_options(0).options(0).primary_term();
  }
  return route;
}

proto::VectorDBService::Stub* ProxyService::GetOrCreateDataClient(const std::string& address) {
  std::scoped_lock lock(clients_mutex_);
  auto it = data_client_by_addr_.find(address);
  if (it == data_client_by_addr_.end()) {
    auto channel = tls_->MakeChannel(address);
    data_client_by_addr_[address] = proto::VectorDBService::NewStub(channel);
    return data_client_by_addr_[address].get();
  }
  return it->second.get();
}

grpc::Status ProxyService::HealthCheck(grpc::ServerContext* /*context*/,
                                       const proto::HealthCheckRequest* /*request*/,
                                       proto::HealthCheckResponse* response) {
  response->set_status(proto::HealthCheckResponse::SERVING);
  response->set_message("Proxy is healthy");
  return grpc::Status::OK;
}

grpc::Status ProxyService::CreateCollection(grpc::ServerContext* /*context*/,
                                            const proto::CreateCollectionRequest* request,
                                            proto::CreateCollectionResponse* response) {
  RETURN_IF_ERROR(
      guard_.Authorize(auth::Permission::CREATE_COLLECTION, request->collection_name()));
  auto status = Forward(GetCoordinatorClient(), kNoCoordinator,
                        &proto::VectorDBService::Stub::CreateCollection, *request, response);
  if (!status.ok()) {
    common::Logger::Instance().Error("CreateCollection failed: {}", status.error_message());
  }
  return status;
}

grpc::Status ProxyService::DropCollection(grpc::ServerContext* /*context*/,
                                          const proto::DropCollectionRequest* request,
                                          proto::DropCollectionResponse* response) {
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::DROP_COLLECTION, request->collection_name()));
  return Forward(GetCoordinatorClient(), kNoCoordinator,
                 &proto::VectorDBService::Stub::DropCollection, *request, response);
}

grpc::Status ProxyService::ListCollections(grpc::ServerContext* /*context*/,
                                           const proto::ListCollectionsRequest* request,
                                           proto::ListCollectionsResponse* response) {
  RETURN_IF_ERROR(guard_.Check(auth::Permission::LIST_COLLECTIONS, ""));
  RETURN_IF_ERROR(Forward(GetCoordinatorClient(), kNoCoordinator,
                          &proto::VectorDBService::Stub::ListCollections, *request, response));
  // The list holds only the collections that the key reaches.
  auto* collections = response->mutable_collections();
  auto hidden = std::ranges::remove_if(*collections, [this](const proto::CollectionInfo& info) {
    return !guard_.CanSee(info.collection_name());
  });
  collections->erase(hidden.begin(), hidden.end());
  return grpc::Status::OK;
}

grpc::Status ProxyService::Insert(grpc::ServerContext* /*context*/,
                                  const proto::InsertRequest* request,
                                  proto::InsertResponse* response) {
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::INSERT, request->collection_name(),
                                   request->vectors().size()));

  // Get shard->node mapping from coordinator
  auto* internal_client = GetCoordinatorInternalClient();
  if (!internal_client) {
    return grpc::Status(grpc::StatusCode::UNAVAILABLE, "No coordinator available");
  }

  proto::internal::RouteQueryRequest route_req;
  route_req.set_collection_name(request->collection_name());
  proto::internal::RouteQueryResponse route_resp;
  grpc::ClientContext route_ctx;
  auto route_status = internal_client->RouteQuery(&route_ctx, route_req, &route_resp);

  if (!route_status.ok() || route_resp.target_node_addresses_size() == 0) {
    // Fallback: ask RouteQuery per-collection (different code path, the
    // coordinator may answer for single-shard collections even when the
    // general RouteQuery call above failed). If still no route, the proxy
    // returns UNAVAILABLE; there is no "random data-node" fan-out because
    // the --data-nodes static list was removed when the proxy switched to
    // DNS-based discovery.
    const auto route = RouteWriteToDataNode(request->collection_name());
    if (!route.client) {
      return grpc::Status(grpc::StatusCode::UNAVAILABLE, "No data node available");
    }
    grpc::ClientContext client_ctx;
    route.Stamp(&client_ctx);
    return route.client->Insert(&client_ctx, *request, response);
  }

  // Helper: pull the term for shard `shard_idx` from per_shard_options.
  // Falls back to 0 ("don't stamp the header") when the coordinator
  // didn't emit per_shard_options (older binary, mixed-version cluster).
  auto shard_term_at = [&route_resp](int shard_idx) -> uint64_t {
    if (shard_idx < route_resp.per_shard_options_size()) {
      const auto& opts = route_resp.per_shard_options(shard_idx);
      if (opts.options_size() > 0) {
        return opts.options(0).primary_term();
      }
    }
    return 0;
  };

  int num_shards = route_resp.target_node_addresses_size();

  if (num_shards == 1) {
    // Single shard: use the write-side fallback helper which handles
    // re-routing on ABORTED (term-mismatch during a primary swap).
    proto::InsertRequest internal_req = *request;
    return rpc::RouteWriteAndCallWithFallback(
        GetCoordinatorInternalClient(), request->collection_name(), "insert",
        std::chrono::milliseconds(5000),
        [this](const std::string& addr) { return GetOrCreateDataClient(addr); },
        [&](grpc::ClientContext* ctx, proto::VectorDBService::Stub* stub) {
          return stub->Insert(ctx, internal_req, response);
        });
  }

  // Multi-shard: split vectors by shard and route each batch to correct node.
  // Per-shard ABORTED retries are inline (one re-route hop per shard) because
  // the helper assumes a single primary; multi-shard fan-out is bespoke to
  // the proxy-side hash-by-vector-id split.
  std::vector<proto::InsertRequest> shard_reqs(num_shards);
  for (int i = 0; i < num_shards; ++i) {
    shard_reqs[i].set_collection_name(request->collection_name());
  }

  for (const auto& vec : request->vectors()) {
    uint32_t shard_idx = core::ShardIndexForVector(vec.id(), static_cast<uint32_t>(num_shards));
    *shard_reqs[shard_idx].add_vectors() = vec;
  }

  uint64_t total_inserted = 0;
  std::string first_error;
  int failed_shards = 0;

  for (int i = 0; i < num_shards; ++i) {
    if (shard_reqs[i].vectors_size() == 0) continue;

    // Send to the routed primary; on ABORTED (primary swap raced our
    // route lookup), re-issue RouteQuery, pick the fresh primary for
    // shard `i`, and try once more before declaring this shard failed.
    std::string addr = route_resp.target_node_addresses(i);
    uint64_t shard_term = shard_term_at(i);
    auto collection_id = core::MakeCollectionId(route_resp.collection_id());

    grpc::Status status;
    proto::InsertResponse shard_resp;
    auto attempt_call = [&](const std::string& a, uint64_t t) -> grpc::Status {
      auto* client = GetOrCreateDataClient(a);
      if (!client) {
        return grpc::Status(grpc::StatusCode::UNAVAILABLE, "Data node unavailable");
      }
      grpc::ClientContext ctx;
      if (t > 0) rpc::StampPrimaryTermHeader(&ctx, t);
      rpc::StampCollectionIdHeader(&ctx, collection_id);
      shard_resp.Clear();
      return client->Insert(&ctx, shard_reqs[i], &shard_resp);
    };

    status = attempt_call(addr, shard_term);

    if (!status.ok() && (status.error_code() == grpc::StatusCode::ABORTED ||
                         status.error_code() == grpc::StatusCode::FAILED_PRECONDITION)) {
      // Re-route once. ABORTED: a concurrent primary swap moved this
      // shard's primary and the data-node bounced our stale-term write.
      // FAILED_PRECONDITION: the node has no primary record for the
      // shard yet (fresh creation racing the coordinator's record
      // push); the routing is usually already right, so give the record
      // a short beat to land before the retry.
      if (status.error_code() == grpc::StatusCode::FAILED_PRECONDITION) {
        std::this_thread::sleep_for(rpc::kWriteUnknownShardBackoff);
      }
      common::Logger::Instance().Info(
          "Insert: shard {} got {} (term={}, msg=\"{}\"); re-routing", i,
          status.error_code() == grpc::StatusCode::ABORTED ? "ABORTED" : "FAILED_PRECONDITION",
          shard_term, status.error_message());
      proto::internal::RouteQueryRequest reroute_req;
      reroute_req.set_collection_name(request->collection_name());
      proto::internal::RouteQueryResponse reroute_resp;
      grpc::ClientContext reroute_ctx;
      auto reroute_status = internal_client->RouteQuery(&reroute_ctx, reroute_req, &reroute_resp);
      if (reroute_status.ok() && i < reroute_resp.target_node_addresses_size()) {
        addr = reroute_resp.target_node_addresses(i);
        collection_id = core::MakeCollectionId(reroute_resp.collection_id());
        if (i < reroute_resp.per_shard_options_size() &&
            reroute_resp.per_shard_options(i).options_size() > 0) {
          shard_term = reroute_resp.per_shard_options(i).options(0).primary_term();
        }
        status = attempt_call(addr, shard_term);
      }
    }

    if (status.ok()) {
      total_inserted += shard_resp.inserted_count();
    } else {
      common::Logger::Instance().Warn("Insert: shard {} failed on {}: {}", i, addr,
                                      status.error_message());
      if (first_error.empty()) {
        first_error = status.error_message();
      }
      ++failed_shards;
    }
  }

  if (failed_shards > 0) {
    std::string msg = "Insert partially failed: " + std::to_string(failed_shards) +
                      " shard(s) failed, " + std::to_string(total_inserted) +
                      " vectors inserted: " + first_error;
    return grpc::Status(grpc::StatusCode::INTERNAL, msg);
  }

  response->set_inserted_count(total_inserted);
  response->set_message("Inserted across " + std::to_string(num_shards) + " shards");
  return grpc::Status::OK;
}

grpc::Status ProxyService::StreamInsert(grpc::ServerContext* /*context*/,
                                        grpc::ServerReader<proto::InsertRequest>* reader,
                                        proto::InsertResponse* response) {
  // The collection is known only from the first chunk, so the permission is
  // checked before the stream is read, and the collection after.
  RETURN_IF_ERROR(guard_.Check(auth::Permission::STREAM_INSERT, ""));
  proto::InsertRequest first_chunk;
  if (!reader->Read(&first_chunk)) {
    response->set_inserted_count(0);
    response->set_message("Empty stream");
    return grpc::Status::OK;
  }
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::STREAM_INSERT, first_chunk.collection_name()));

  const auto route = RouteWriteToDataNode(first_chunk.collection_name());
  if (!route.client) {
    return grpc::Status(grpc::StatusCode::UNAVAILABLE, "No data node available");
  }

  // Open client-side stream to data node
  grpc::ClientContext client_ctx;
  route.Stamp(&client_ctx);
  auto writer = route.client->StreamInsert(&client_ctx, response);

  // Forward first chunk
  if (!writer->Write(first_chunk)) {
    writer->WritesDone();
    return writer->Finish();
  }

  // Forward remaining chunks
  proto::InsertRequest chunk;
  while (reader->Read(&chunk)) {
    if (!writer->Write(chunk)) {
      writer->WritesDone();
      return writer->Finish();
    }
  }

  writer->WritesDone();
  return writer->Finish();
}

grpc::Status ProxyService::Get(grpc::ServerContext* /*context*/, const proto::GetRequest* request,
                               proto::GetResponse* response) {
  RETURN_IF_ERROR(
      guard_.Authorize(auth::Permission::GET, request->collection_name(), request->ids().size()));

  // Read with replica fallback: if the first candidate is unreachable
  // (transient drain-window failure), try the next routable replica before
  // surfacing UNAVAILABLE to the caller.
  proto::GetRequest internal_req = *request;
  return rpc::RouteReadAndCallWithFallback(
      GetCoordinatorInternalClient(), request->collection_name(), "get",
      std::chrono::milliseconds(5000),
      [this](const std::string& addr) { return GetOrCreateDataClient(addr); },
      [&](grpc::ClientContext* ctx, proto::VectorDBService::Stub* stub) {
        return stub->Get(ctx, internal_req, response);
      });
}

grpc::Status ProxyService::Delete(grpc::ServerContext* /*context*/,
                                  const proto::DeleteRequest* request,
                                  proto::DeleteResponse* response) {
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::DELETE, request->collection_name(),
                                   request->ids().size()));

  // Route via the write-side fallback helper: re-issues RouteQuery on
  // ABORTED so a primary-swap race resolves with one extra RTT instead
  // of bouncing the error to the user.
  proto::DeleteRequest internal_req = *request;
  return rpc::RouteWriteAndCallWithFallback(
      GetCoordinatorInternalClient(), request->collection_name(), "delete",
      std::chrono::milliseconds(5000),
      [this](const std::string& addr) { return GetOrCreateDataClient(addr); },
      [&](grpc::ClientContext* ctx, proto::VectorDBService::Stub* stub) {
        return stub->Delete(ctx, internal_req, response);
      });
}

grpc::Status ProxyService::UpdateMetadata(grpc::ServerContext* /*context*/,
                                          const proto::UpdateMetadataRequest* request,
                                          proto::UpdateMetadataResponse* response) {
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::UPDATE_METADATA, request->collection_name()));

  proto::UpdateMetadataRequest internal_req = *request;
  return rpc::RouteWriteAndCallWithFallback(
      GetCoordinatorInternalClient(), request->collection_name(), "update_metadata",
      std::chrono::milliseconds(5000),
      [this](const std::string& addr) { return GetOrCreateDataClient(addr); },
      [&](grpc::ClientContext* ctx, proto::VectorDBService::Stub* stub) {
        return stub->UpdateMetadata(ctx, internal_req, response);
      });
}

grpc::Status ProxyService::Upsert(grpc::ServerContext* /*context*/,
                                  const proto::UpsertRequest* request,
                                  proto::UpsertResponse* response) {
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::UPSERT, request->collection_name(),
                                   request->vectors().size()));

  proto::UpsertRequest internal_req = *request;
  return rpc::RouteWriteAndCallWithFallback(
      GetCoordinatorInternalClient(), request->collection_name(), "upsert",
      std::chrono::milliseconds(5000),
      [this](const std::string& addr) { return GetOrCreateDataClient(addr); },
      [&](grpc::ClientContext* ctx, proto::VectorDBService::Stub* stub) {
        return stub->Upsert(ctx, internal_req, response);
      });
}

grpc::Status ProxyService::ListVectors(grpc::ServerContext* /*context*/,
                                       const proto::ListVectorsRequest* request,
                                       proto::ListVectorsResponse* response) {
  RETURN_IF_ERROR(guard_.Check(auth::Permission::LIST_VECTORS, request->collection_name()));
  // Read with replica fallback (see ProxyService::Get for rationale).
  proto::ListVectorsRequest internal_req = *request;
  return rpc::RouteReadAndCallWithFallback(
      GetCoordinatorInternalClient(), request->collection_name(), "list_vectors",
      std::chrono::milliseconds(5000),
      [this](const std::string& addr) { return GetOrCreateDataClient(addr); },
      [&](grpc::ClientContext* ctx, proto::VectorDBService::Stub* stub) {
        return stub->ListVectors(ctx, internal_req, response);
      });
}

grpc::Status ProxyService::HybridSearch(grpc::ServerContext* /*context*/,
                                        const proto::HybridSearchRequest* request,
                                        proto::HybridSearchResponse* response) {
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::HYBRID_SEARCH, request->collection_name()));

  // Read with replica fallback (see ProxyService::Get for rationale).
  proto::HybridSearchRequest internal_req = *request;
  return rpc::RouteReadAndCallWithFallback(
      GetCoordinatorInternalClient(), request->collection_name(), "hybrid_search",
      std::chrono::milliseconds(5000),
      [this](const std::string& addr) { return GetOrCreateDataClient(addr); },
      [&](grpc::ClientContext* ctx, proto::VectorDBService::Stub* stub) {
        return stub->HybridSearch(ctx, internal_req, response);
      });
}

grpc::Status ProxyService::Search(grpc::ServerContext* /*context*/,
                                  const proto::SearchRequest* request,
                                  proto::SearchResponse* response) {
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::SEARCH, request->collection_name()));
  return Forward(GetQueryNodeClient(), kNoQueryNode, &proto::VectorDBService::Stub::Search,
                 *request, response);
}

grpc::Status ProxyService::RangeSearch(grpc::ServerContext* /*context*/,
                                       const proto::RangeSearchRequest* request,
                                       proto::RangeSearchResponse* response) {
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::RANGE_SEARCH, request->collection_name()));
  return Forward(GetQueryNodeClient(), kNoQueryNode, &proto::VectorDBService::Stub::RangeSearch,
                 *request, response);
}

grpc::Status ProxyService::GetStats(grpc::ServerContext* /*context*/,
                                    const proto::GetStatsRequest* request,
                                    proto::GetStatsResponse* response) {
  return Forward(GetCoordinatorClient(), kNoCoordinator, &proto::VectorDBService::Stub::GetStats,
                 *request, response);
}

// =============================================================================
// Backup / Restore: forward to coordinator (admin-level, multi-shard)
// =============================================================================

grpc::Status ProxyService::BackupCollection(grpc::ServerContext* /*context*/,
                                            const proto::BackupCollectionRequest* request,
                                            proto::BackupCollectionResponse* response) {
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::BACKUP, request->collection_name()));
  return Forward(GetCoordinatorClient(), kNoCoordinator,
                 &proto::VectorDBService::Stub::BackupCollection, *request, response);
}

grpc::Status ProxyService::RestoreCollection(grpc::ServerContext* /*context*/,
                                             const proto::RestoreCollectionRequest* request,
                                             proto::RestoreCollectionResponse* response) {
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::RESTORE, request->target_collection_name()));
  return Forward(GetCoordinatorClient(), kNoCoordinator,
                 &proto::VectorDBService::Stub::RestoreCollection, *request, response);
}

grpc::Status ProxyService::GetBackupStatus(grpc::ServerContext* /*context*/,
                                           const proto::GetBackupStatusRequest* request,
                                           proto::GetBackupStatusResponse* response) {
  RETURN_IF_ERROR(guard_.Check(auth::Permission::BACKUP, ""));
  RETURN_IF_ERROR(Forward(GetCoordinatorClient(), kNoCoordinator,
                          &proto::VectorDBService::Stub::GetBackupStatus, *request, response));
  // The status names the collection of the backup. The caller needs the
  // permission that starts a backup of it.
  return guard_.Authorize(auth::Permission::BACKUP, response->collection_name());
}

grpc::Status ProxyService::GetRestoreStatus(grpc::ServerContext* /*context*/,
                                            const proto::GetRestoreStatusRequest* request,
                                            proto::GetRestoreStatusResponse* response) {
  RETURN_IF_ERROR(guard_.Check(auth::Permission::RESTORE, ""));
  RETURN_IF_ERROR(Forward(GetCoordinatorClient(), kNoCoordinator,
                          &proto::VectorDBService::Stub::GetRestoreStatus, *request, response));
  // The caller needs the permission that starts a restore into the target.
  return guard_.Authorize(auth::Permission::RESTORE, response->target_collection_name());
}

grpc::Status ProxyService::ListBackups(grpc::ServerContext* /*context*/,
                                       const proto::ListBackupsRequest* request,
                                       proto::ListBackupsResponse* response) {
  RETURN_IF_ERROR(guard_.Check(auth::Permission::BACKUP, ""));
  return Forward(GetCoordinatorClient(), kNoCoordinator, &proto::VectorDBService::Stub::ListBackups,
                 *request, response);
}

grpc::Status ProxyService::CancelBackup(grpc::ServerContext* /*context*/,
                                        const proto::CancelBackupRequest* request,
                                        proto::CancelBackupResponse* response) {
  // The status of the job names its collection. The caller needs the
  // permission that starts a backup of it.
  RETURN_IF_ERROR(guard_.Check(auth::Permission::BACKUP, ""));
  proto::GetBackupStatusRequest status_request;
  status_request.set_backup_id(request->backup_id());
  proto::GetBackupStatusResponse status;
  RETURN_IF_ERROR(Forward(GetCoordinatorClient(), kNoCoordinator,
                          &proto::VectorDBService::Stub::GetBackupStatus, status_request, &status));
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::BACKUP, status.collection_name()));
  return Forward(GetCoordinatorClient(), kNoCoordinator,
                 &proto::VectorDBService::Stub::CancelBackup, *request, response);
}

// =============================================================================
// Bulk import: forward to the data node of the collection
// =============================================================================

grpc::Status ProxyService::BulkImport(grpc::ServerContext* /*context*/,
                                      const proto::BulkImportRequest* request,
                                      proto::BulkImportResponse* response) {
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::INSERT, request->collection_name()));
  const auto route = RouteWriteToDataNode(request->collection_name());
  if (!route.client) {
    return grpc::Status(grpc::StatusCode::UNAVAILABLE, "No data node available");
  }
  if (route.num_shards > 1) {
    return grpc::Status(
        grpc::StatusCode::FAILED_PRECONDITION,
        absl::StrCat("Server-side bulk import needs a collection with one shard. Collection '",
                     request->collection_name(), "' has ", route.num_shards,
                     " shards: use a client-side import"));
  }
  grpc::ClientContext client_ctx;
  route.Stamp(&client_ctx);
  return route.client->BulkImport(&client_ctx, *request, response);
}

grpc::Status ProxyService::GetImportStatus(grpc::ServerContext* /*context*/,
                                           const proto::GetImportStatusRequest* request,
                                           proto::GetImportStatusResponse* response) {
  WriteRoute route;
  RETURN_IF_ERROR(RouteImportJob(request->import_id(), auth::Permission::SEARCH, &route));
  grpc::ClientContext client_ctx;
  route.Stamp(&client_ctx);
  return route.client->GetImportStatus(&client_ctx, *request, response);
}

grpc::Status ProxyService::CancelImport(grpc::ServerContext* /*context*/,
                                        const proto::CancelImportRequest* request,
                                        proto::CancelImportResponse* response) {
  WriteRoute route;
  RETURN_IF_ERROR(RouteImportJob(request->import_id(), auth::Permission::INSERT, &route));
  grpc::ClientContext client_ctx;
  route.Stamp(&client_ctx);
  return route.client->CancelImport(&client_ctx, *request, response);
}

grpc::Status ProxyService::RouteImportJob(const std::string& import_id, auth::Permission permission,
                                          WriteRoute* route) {
  // The permissions are the ones of VectorDBService: SEARCH reads the status
  // of a job, and INSERT cancels it.
  RETURN_IF_ERROR(guard_.Check(permission, ""));
  if (import_id.empty()) {
    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "import_id is required");
  }
  const auto collection = storage::ImportIdCollection(import_id);
  if (!collection) {
    return grpc::Status(grpc::StatusCode::NOT_FOUND,
                        absl::StrCat("Import job not found: ", import_id));
  }
  RETURN_IF_ERROR(guard_.Authorize(permission, *collection));
  *route = RouteWriteToDataNode(*collection);
  if (!route->client) {
    return grpc::Status(grpc::StatusCode::UNAVAILABLE, "No data node available");
  }
  return grpc::Status::OK;
}

}  // namespace gvdb::service
