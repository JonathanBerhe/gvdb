// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include <grpcpp/grpcpp.h>
#include "auth/rbac.h"
#include "core/types.h"
#include "internal.grpc.pb.h"
#include "rpc/internal_tls.h"
#include "rpc/replica_fallback.h"
#include "service/vectordb/request_guard.h"
#include "vectordb.grpc.pb.h"

namespace gvdb::service {

// Proxy service that routes client requests to backend nodes.
//
// Query-node discovery is DNS-based: callers pass a single dns:/// URI
// pointing at the query-node headless service. gRPC resolves all A records
// and round-robins across them via the round_robin LB policy, re-resolving
// on failures. This replaces the pre-1.7 static comma-separated FQDN list
// so `kubectl scale query-node` works without operator intervention.
//
// Data-node discovery is dynamic per-request via the coordinator's
// RouteQuery RPC; the proxy dials specific pod FQDNs on demand. No
// --data-nodes flag is needed today (there is no read-only fallback, if
// the coordinator is unreachable, the proxy returns UNAVAILABLE rather
// than fanning out to a random data node).
class ProxyService final : public proto::VectorDBService::Service {
 public:
  // `rbac_store` checks the role of the API key of each request before the
  // proxy forwards it; the nodes behind the proxy run without RBAC. Null
  // turns off the role check. The proxy connects to the coordinators, the
  // query nodes and the data nodes with the mutual TLS of `tls`.
  ProxyService(const std::vector<std::string>& coordinator_addrs, std::string query_node_uri,
               std::shared_ptr<const rpc::InternalTls> tls,
               std::shared_ptr<auth::RbacStore> rbac_store = nullptr);

  ~ProxyService() override = default;

  // Metadata operations → Coordinator
  grpc::Status HealthCheck(grpc::ServerContext* context, const proto::HealthCheckRequest* request,
                           proto::HealthCheckResponse* response) override;

  grpc::Status CreateCollection(grpc::ServerContext* context,
                                const proto::CreateCollectionRequest* request,
                                proto::CreateCollectionResponse* response) override;

  grpc::Status DropCollection(grpc::ServerContext* context,
                              const proto::DropCollectionRequest* request,
                              proto::DropCollectionResponse* response) override;

  grpc::Status ListCollections(grpc::ServerContext* context,
                               const proto::ListCollectionsRequest* request,
                               proto::ListCollectionsResponse* response) override;

  // Data operations → Data Nodes. Each handler splits the request into parts
  // (shard_parts.h), one for each shard that it needs, and merges the answers.
  // A read fails when one shard cannot answer. A write to several shards is
  // not atomic: when some shards fail, the error says so.
  grpc::Status Insert(grpc::ServerContext* context, const proto::InsertRequest* request,
                      proto::InsertResponse* response) override;

  grpc::Status StreamInsert(grpc::ServerContext* context,
                            grpc::ServerReader<proto::InsertRequest>* reader,
                            proto::InsertResponse* response) override;

  grpc::Status Get(grpc::ServerContext* context, const proto::GetRequest* request,
                   proto::GetResponse* response) override;

  grpc::Status Delete(grpc::ServerContext* context, const proto::DeleteRequest* request,
                      proto::DeleteResponse* response) override;

  grpc::Status UpdateMetadata(grpc::ServerContext* context,
                              const proto::UpdateMetadataRequest* request,
                              proto::UpdateMetadataResponse* response) override;

  grpc::Status Upsert(grpc::ServerContext* context, const proto::UpsertRequest* request,
                      proto::UpsertResponse* response) override;

  grpc::Status ListVectors(grpc::ServerContext* context, const proto::ListVectorsRequest* request,
                           proto::ListVectorsResponse* response) override;

  // Hybrid search → Data Nodes, one search per shard
  grpc::Status HybridSearch(grpc::ServerContext* context, const proto::HybridSearchRequest* request,
                            proto::HybridSearchResponse* response) override;

  // Query operations → Query Nodes (load balanced)
  grpc::Status Search(grpc::ServerContext* context, const proto::SearchRequest* request,
                      proto::SearchResponse* response) override;

  grpc::Status RangeSearch(grpc::ServerContext* context, const proto::RangeSearchRequest* request,
                           proto::RangeSearchResponse* response) override;

  // Stats aggregation
  grpc::Status GetStats(grpc::ServerContext* context, const proto::GetStatsRequest* request,
                        proto::GetStatsResponse* response) override;

  // Backup and restore → Coordinator (admin-level, multi-shard fan-out)
  grpc::Status BackupCollection(grpc::ServerContext* context,
                                const proto::BackupCollectionRequest* request,
                                proto::BackupCollectionResponse* response) override;

  grpc::Status RestoreCollection(grpc::ServerContext* context,
                                 const proto::RestoreCollectionRequest* request,
                                 proto::RestoreCollectionResponse* response) override;

  grpc::Status GetBackupStatus(grpc::ServerContext* context,
                               const proto::GetBackupStatusRequest* request,
                               proto::GetBackupStatusResponse* response) override;

  grpc::Status GetRestoreStatus(grpc::ServerContext* context,
                                const proto::GetRestoreStatusRequest* request,
                                proto::GetRestoreStatusResponse* response) override;

  grpc::Status ListBackups(grpc::ServerContext* context, const proto::ListBackupsRequest* request,
                           proto::ListBackupsResponse* response) override;

  grpc::Status CancelBackup(grpc::ServerContext* context, const proto::CancelBackupRequest* request,
                            proto::CancelBackupResponse* response) override;

  // Server-side bulk import → the data node of the collection. The data node
  // writes every vector of the file into its own segments, so the proxy
  // refuses a collection with more than one shard. The status and cancel
  // calls find the collection in the import id (storage/import/import_id.h).
  grpc::Status BulkImport(grpc::ServerContext* context, const proto::BulkImportRequest* request,
                          proto::BulkImportResponse* response) override;

  grpc::Status GetImportStatus(grpc::ServerContext* context,
                               const proto::GetImportStatusRequest* request,
                               proto::GetImportStatusResponse* response) override;

  grpc::Status CancelImport(grpc::ServerContext* context, const proto::CancelImportRequest* request,
                            proto::CancelImportResponse* response) override;

 private:
  // The same permission check as VectorDBService, per handler.
  RequestGuard guard_;

  // Backend targets
  std::vector<std::string> coordinator_addrs_;
  std::shared_ptr<const rpc::InternalTls> tls_;
  // Single dns:///<headless-svc>:<port> URI (or a bare host:port for
  // single-node / non-K8s deployments). Empty means query-node ops should
  // fail with UNAVAILABLE.
  std::string query_node_uri_;

  // gRPC clients (lazy initialized). The three stubs below are written
  // exactly once under clients_mutex_, then hot-path reads are lock-free via
  // acquire loads on the atomic "ready" flags: stubs are thread-safe for
  // concurrent invocations once constructed (gRPC guarantee).
  std::mutex clients_mutex_;
  std::atomic<bool> coordinator_client_ready_{false};
  std::atomic<bool> coordinator_internal_client_ready_{false};
  std::atomic<bool> query_node_client_ready_{false};
  std::unique_ptr<proto::VectorDBService::Stub> coordinator_client_;
  std::unique_ptr<proto::internal::InternalService::Stub> coordinator_internal_client_;
  // Single round_robin channel for the query-node headless service: gRPC
  // handles fan-out across all resolved A records.
  std::unique_ptr<proto::VectorDBService::Stub> query_node_client_;

  // Dynamic data node clients (by address, for shard-aware routing).
  // Populated on-demand from coordinator RouteQuery responses.
  std::map<std::string, std::unique_ptr<proto::VectorDBService::Stub>> data_client_by_addr_;

  // Helper methods
  proto::VectorDBService::Stub* GetCoordinatorClient();
  proto::internal::InternalService::Stub* GetCoordinatorInternalClient();
  proto::VectorDBService::Stub* GetQueryNodeClient();
  // Writes the vectors of `request` to the primaries in `routes`, and sets
  // `inserted` to their number.
  grpc::Status InsertIntoShards(const proto::InsertRequest& request,
                                std::vector<rpc::PrimaryRoute>* routes, uint64_t* inserted);
  // The primary data node of an import into the collection.
  struct ImportTarget {
    proto::VectorDBService::Stub* client = nullptr;
    rpc::PrimaryRoute route;
    size_t num_shards = 0;
  };
  grpc::Status RouteImport(const std::string& collection_name, ImportTarget* target);
  // The data node of the import job `import_id`, after the check of
  // `permission` on the collection that the id names. An id without a
  // collection gets NOT_FOUND.
  grpc::Status RouteImportJob(const std::string& import_id, auth::Permission permission,
                              ImportTarget* target);
  proto::VectorDBService::Stub* GetOrCreateDataClient(const std::string& address);
  // GetOrCreateDataClient as an argument of the shard calls.
  auto Dialer() {
    return [this](const std::string& address) { return GetOrCreateDataClient(address); };
  }
};

}  // namespace gvdb::service
