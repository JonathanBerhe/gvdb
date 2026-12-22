// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "service/proxy/proxy_service.h"

#include <algorithm>
#include <chrono>
#include <functional>
#include <unordered_set>
#include <utility>

#include "absl/strings/str_cat.h"
#include "common/logger.h"
#include "common/timer.h"
#include "core/status.h"
#include "core/types.h"
#include "rpc/dns_channel_args.h"
#include "rpc/replica_fallback.h"
#include "service/proxy/shard_parts.h"
#include "service/vectordb/request_checks.h"
#include "storage/import/import_id.h"

namespace gvdb::service {

namespace {

constexpr char kNoCoordinator[] = "No coordinator available";
constexpr char kNoQueryNode[] = "No query node or data node available";

// The deadline of a write of a batch of vectors to one shard, and of a small
// write.
constexpr std::chrono::milliseconds kBatchWriteDeadline{30'000};
constexpr std::chrono::milliseconds kSmallWriteDeadline{5000};

// The time that ReadFromShard shares out between the data nodes of a shard.
constexpr std::chrono::milliseconds kReadBudget{5000};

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

grpc::Status ProxyService::InsertIntoShards(const proto::InsertRequest& request,
                                            std::vector<rpc::PrimaryRoute>* routes,
                                            uint64_t* inserted) {
  auto parts = SplitByShard<proto::InsertResponse>(request, static_cast<uint32_t>(routes->size()));
  const WriteTarget target{.internal_client = GetCoordinatorInternalClient(),
                           .collection_name = request.collection_name(),
                           .routes = routes};
  RETURN_IF_ERROR(WriteParts(target, "insert", kBatchWriteDeadline, /*repeatable=*/false, Dialer(),
                             &proto::VectorDBService::Stub::Insert, &parts));
  *inserted = 0;
  for (const auto& part : parts) *inserted += part.response.inserted_count();
  return grpc::Status::OK;
}

grpc::Status ProxyService::Insert(grpc::ServerContext* /*context*/,
                                  const proto::InsertRequest* request,
                                  proto::InsertResponse* response) {
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::INSERT, request->collection_name(),
                                   request->vectors().size()));
  RETURN_IF_ERROR(CheckRequest(*request));

  std::vector<rpc::PrimaryRoute> routes;
  RETURN_IF_ERROR(
      rpc::QueryPrimaryRoutes(GetCoordinatorInternalClient(), request->collection_name(), &routes));
  uint64_t inserted = 0;
  RETURN_IF_ERROR(InsertIntoShards(*request, &routes, &inserted));
  response->set_inserted_count(inserted);
  response->set_message("Vectors inserted successfully");
  return grpc::Status::OK;
}

grpc::Status ProxyService::StreamInsert(grpc::ServerContext* /*context*/,
                                        grpc::ServerReader<proto::InsertRequest>* reader,
                                        proto::InsertResponse* response) {
  // The collection is known only from the first message, so the permission is
  // checked before the stream is read, and the collection after. The routes
  // stay for the whole stream: a write that a primary swap refuses gets a new
  // one.
  RETURN_IF_ERROR(guard_.Check(auth::Permission::STREAM_INSERT, ""));
  uint64_t total_inserted = 0;
  std::string collection_name;
  std::vector<rpc::PrimaryRoute> routes;
  proto::InsertRequest message;
  while (reader->Read(&message)) {
    if (message.vectors().empty()) continue;
    if (routes.empty()) {
      collection_name = message.collection_name();
      RETURN_IF_ERROR(guard_.Authorize(auth::Permission::STREAM_INSERT, collection_name));
      RETURN_IF_ERROR(
          rpc::QueryPrimaryRoutes(GetCoordinatorInternalClient(), collection_name, &routes));
    }
    RETURN_IF_ERROR(CheckStreamCollection(collection_name, message));
    RETURN_IF_ERROR(CheckRequest(message));
    uint64_t inserted = 0;
    RETURN_IF_ERROR(InsertIntoShards(message, &routes, &inserted));
    total_inserted += inserted;
  }
  response->set_inserted_count(total_inserted);
  response->set_message("Vectors inserted successfully");
  return grpc::Status::OK;
}

grpc::Status ProxyService::Get(grpc::ServerContext* /*context*/, const proto::GetRequest* request,
                               proto::GetResponse* response) {
  RETURN_IF_ERROR(
      guard_.Authorize(auth::Permission::GET, request->collection_name(), request->ids().size()));
  RETURN_IF_ERROR(CheckRequest(*request));

  proto::internal::RouteQueryResponse routes;
  RETURN_IF_ERROR(
      rpc::QueryReadRoutes(GetCoordinatorInternalClient(), request->collection_name(), &routes));
  const auto num_shards = static_cast<uint32_t>(routes.per_shard_options_size());
  auto parts = SplitByShard<proto::GetResponse>(*request, num_shards);
  RETURN_IF_ERROR(
      ReadParts(routes, "get", kReadBudget, Dialer(), &proto::VectorDBService::Stub::Get, &parts));

  // Each shard returns its vectors in the order of the request, so the next
  // vector of the shard of an id is the vector of that id, or the id was not
  // found.
  struct ShardVectors {
    google::protobuf::RepeatedPtrField<proto::VectorWithId>* vectors = nullptr;
    int next = 0;
  };
  std::vector<ShardVectors> found(num_shards);
  for (auto& part : parts) found[part.shard].vectors = part.response.mutable_vectors();
  for (const uint64_t id : request->ids()) {
    auto& [vectors, next] = found[core::ShardIndexForVector(id, num_shards)];
    if (next < vectors->size() && vectors->at(next).id() == id) {
      *response->add_vectors() = std::move(vectors->at(next));
      ++next;
    } else {
      response->add_not_found_ids(id);
    }
  }
  return grpc::Status::OK;
}

grpc::Status ProxyService::Delete(grpc::ServerContext* /*context*/,
                                  const proto::DeleteRequest* request,
                                  proto::DeleteResponse* response) {
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::DELETE, request->collection_name(),
                                   request->ids().size()));
  RETURN_IF_ERROR(CheckRequest(*request));

  std::vector<rpc::PrimaryRoute> routes;
  RETURN_IF_ERROR(
      rpc::QueryPrimaryRoutes(GetCoordinatorInternalClient(), request->collection_name(), &routes));
  const auto num_shards = static_cast<uint32_t>(routes.size());
  auto parts = SplitByShard<proto::DeleteResponse>(*request, num_shards);
  const WriteTarget target{.internal_client = GetCoordinatorInternalClient(),
                           .collection_name = request->collection_name(),
                           .routes = &routes};
  RETURN_IF_ERROR(WriteParts(target, "delete", kSmallWriteDeadline, /*repeatable=*/true, Dialer(),
                             &proto::VectorDBService::Stub::Delete, &parts));

  uint64_t deleted = 0;
  std::unordered_set<uint64_t> not_found;
  for (const auto& part : parts) {
    deleted += part.response.deleted_count();
    not_found.insert(part.response.not_found_ids().begin(), part.response.not_found_ids().end());
  }
  response->set_deleted_count(deleted);
  for (const uint64_t id : request->ids()) {
    if (not_found.contains(id)) response->add_not_found_ids(id);
  }
  response->set_message(absl::StrCat("Deleted ", deleted, " vector(s) from collection '",
                                     request->collection_name(), "'"));
  return grpc::Status::OK;
}

grpc::Status ProxyService::UpdateMetadata(grpc::ServerContext* /*context*/,
                                          const proto::UpdateMetadataRequest* request,
                                          proto::UpdateMetadataResponse* response) {
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::UPDATE_METADATA, request->collection_name()));

  std::vector<rpc::PrimaryRoute> routes;
  RETURN_IF_ERROR(
      rpc::QueryPrimaryRoutes(GetCoordinatorInternalClient(), request->collection_name(), &routes));
  const uint32_t shard =
      core::ShardIndexForVector(request->id(), static_cast<uint32_t>(routes.size()));
  return rpc::WriteToShard(GetCoordinatorInternalClient(), request->collection_name(), shard,
                           "update_metadata", kSmallWriteDeadline, &routes[shard], Dialer(),
                           [&](grpc::ClientContext* context, proto::VectorDBService::Stub* stub) {
                             return stub->UpdateMetadata(context, *request, response);
                           });
}

grpc::Status ProxyService::Upsert(grpc::ServerContext* /*context*/,
                                  const proto::UpsertRequest* request,
                                  proto::UpsertResponse* response) {
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::UPSERT, request->collection_name(),
                                   request->vectors().size()));
  RETURN_IF_ERROR(CheckRequest(*request));

  std::vector<rpc::PrimaryRoute> routes;
  RETURN_IF_ERROR(
      rpc::QueryPrimaryRoutes(GetCoordinatorInternalClient(), request->collection_name(), &routes));
  auto parts = SplitByShard<proto::UpsertResponse>(*request, static_cast<uint32_t>(routes.size()));
  const WriteTarget target{.internal_client = GetCoordinatorInternalClient(),
                           .collection_name = request->collection_name(),
                           .routes = &routes};
  RETURN_IF_ERROR(WriteParts(target, "upsert", kBatchWriteDeadline, /*repeatable=*/true, Dialer(),
                             &proto::VectorDBService::Stub::Upsert, &parts));

  uint64_t inserted = 0;
  uint64_t updated = 0;
  for (const auto& part : parts) {
    inserted += part.response.inserted_count();
    updated += part.response.updated_count();
  }
  response->set_upserted_count(inserted + updated);
  response->set_inserted_count(inserted);
  response->set_updated_count(updated);
  response->set_message("Upsert completed");
  return grpc::Status::OK;
}

grpc::Status ProxyService::ListVectors(grpc::ServerContext* /*context*/,
                                       const proto::ListVectorsRequest* request,
                                       proto::ListVectorsResponse* response) {
  RETURN_IF_ERROR(guard_.Check(auth::Permission::LIST_VECTORS, request->collection_name()));

  proto::internal::RouteQueryResponse routes;
  RETURN_IF_ERROR(
      rpc::QueryReadRoutes(GetCoordinatorInternalClient(), request->collection_name(), &routes));
  const auto num_shards = static_cast<uint32_t>(routes.per_shard_options_size());
  const auto read = [&](auto& parts) {
    return ReadParts(routes, "list_vectors", kReadBudget, Dialer(),
                     &proto::VectorDBService::Stub::ListVectors, &parts);
  };
  if (num_shards == 1) {
    auto parts = WholeForEveryShard<proto::ListVectorsResponse>(*request, num_shards);
    RETURN_IF_ERROR(read(parts));
    *response = std::move(parts[0].response);
    return grpc::Status::OK;
  }

  // The list has the vectors of the first shard, then the ones of the next
  // shard, and so on. The counts of the shards tell which shards have a piece
  // of the page. A request for one vector is the smallest that gets a count.
  proto::ListVectorsRequest count_request;
  count_request.set_collection_name(request->collection_name());
  count_request.set_limit(1);
  auto counts = WholeForEveryShard<proto::ListVectorsResponse>(count_request, num_shards);
  RETURN_IF_ERROR(read(counts));

  const uint64_t limit = request->limit() > 0 ? request->limit() : kDefaultListLimit;
  uint64_t total = 0;
  uint64_t to_skip = request->offset();
  uint64_t to_take = limit;
  ShardParts<proto::ListVectorsRequest, proto::ListVectorsResponse> pieces;
  for (const auto& count : counts) {
    const uint64_t in_shard = count.response.total_count();
    total += in_shard;
    const uint64_t skipped = std::min(to_skip, in_shard);
    const uint64_t taken = std::min(to_take, in_shard - skipped);
    if (taken > 0) {
      auto& piece = pieces.emplace_back();
      piece.shard = count.shard;
      piece.own = *request;
      piece.own.set_offset(skipped);
      piece.own.set_limit(static_cast<uint32_t>(taken));
    }
    to_skip -= skipped;
    to_take -= taken;
  }
  RETURN_IF_ERROR(read(pieces));
  for (auto& piece : pieces) {
    for (auto& vector : *piece.response.mutable_vectors()) {
      *response->add_vectors() = std::move(vector);
    }
  }
  response->set_total_count(total);
  response->set_has_more(request->offset() < total && total - request->offset() > limit);
  return grpc::Status::OK;
}

grpc::Status ProxyService::HybridSearch(grpc::ServerContext* /*context*/,
                                        const proto::HybridSearchRequest* request,
                                        proto::HybridSearchResponse* response) {
  common::Timer timer;
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::HYBRID_SEARCH, request->collection_name()));

  proto::internal::RouteQueryResponse routes;
  RETURN_IF_ERROR(
      rpc::QueryReadRoutes(GetCoordinatorInternalClient(), request->collection_name(), &routes));
  auto parts = WholeForEveryShard<proto::HybridSearchResponse>(
      *request, static_cast<uint32_t>(routes.per_shard_options_size()));
  RETURN_IF_ERROR(ReadParts(routes, "hybrid_search", kReadBudget, Dialer(),
                            &proto::VectorDBService::Stub::HybridSearch, &parts));

  // A data node merges its segments in the same way: by the fused score, the
  // highest first.
  std::vector<proto::SearchResultEntry> results;
  for (auto& part : parts) {
    for (auto& result : *part.response.mutable_results()) results.push_back(std::move(result));
  }
  std::ranges::stable_sort(results, std::ranges::greater{}, &proto::SearchResultEntry::distance);
  if (results.size() > request->top_k()) {
    results.erase(results.begin() + request->top_k(), results.end());
  }
  for (auto& result : results) *response->add_results() = std::move(result);
  response->set_query_time_ms(static_cast<float>(timer.ElapsedMillis()));
  return grpc::Status::OK;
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

grpc::Status ProxyService::RouteImport(const std::string& collection_name, ImportTarget* target) {
  std::vector<rpc::PrimaryRoute> routes;
  RETURN_IF_ERROR(
      rpc::QueryPrimaryRoutes(GetCoordinatorInternalClient(), collection_name, &routes));
  target->client = GetOrCreateDataClient(routes[0].address);
  target->route = routes[0];
  target->num_shards = routes.size();
  return grpc::Status::OK;
}

grpc::Status ProxyService::BulkImport(grpc::ServerContext* /*context*/,
                                      const proto::BulkImportRequest* request,
                                      proto::BulkImportResponse* response) {
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::INSERT, request->collection_name()));
  ImportTarget target;
  RETURN_IF_ERROR(RouteImport(request->collection_name(), &target));
  if (target.num_shards > 1) {
    return grpc::Status(
        grpc::StatusCode::FAILED_PRECONDITION,
        absl::StrCat("Server-side bulk import needs a collection with one shard. Collection '",
                     request->collection_name(), "' has ", target.num_shards,
                     " shards: use a client-side import"));
  }
  grpc::ClientContext client_ctx;
  rpc::StampWriteHeaders(&client_ctx, target.route);
  return target.client->BulkImport(&client_ctx, *request, response);
}

grpc::Status ProxyService::GetImportStatus(grpc::ServerContext* /*context*/,
                                           const proto::GetImportStatusRequest* request,
                                           proto::GetImportStatusResponse* response) {
  ImportTarget target;
  RETURN_IF_ERROR(RouteImportJob(request->import_id(), auth::Permission::SEARCH, &target));
  grpc::ClientContext client_ctx;
  rpc::StampWriteHeaders(&client_ctx, target.route);
  return target.client->GetImportStatus(&client_ctx, *request, response);
}

grpc::Status ProxyService::CancelImport(grpc::ServerContext* /*context*/,
                                        const proto::CancelImportRequest* request,
                                        proto::CancelImportResponse* response) {
  ImportTarget target;
  RETURN_IF_ERROR(RouteImportJob(request->import_id(), auth::Permission::INSERT, &target));
  grpc::ClientContext client_ctx;
  rpc::StampWriteHeaders(&client_ctx, target.route);
  return target.client->CancelImport(&client_ctx, *request, response);
}

grpc::Status ProxyService::RouteImportJob(const std::string& import_id, auth::Permission permission,
                                          ImportTarget* target) {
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
  return RouteImport(*collection, target);
}

}  // namespace gvdb::service
