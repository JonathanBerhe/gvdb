// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// VectorDBService construction. The handlers are in the *_handlers.cpp files
// of this folder.

#include "service/vectordb/vectordb_service.h"

#include <utility>

#include "common/logger.h"
#include "rpc/collection_id_header.h"
#include "rpc/proto_conversions.h"
#include "storage/backup/backup_manager.h"
#include "storage/backup/restore_manager.h"

namespace gvdb::service {

VectorDBService::VectorDBService(std::shared_ptr<storage::ISegmentStore> segment_store,
                                 std::shared_ptr<compute::QueryExecutor> query_executor,
                                 std::unique_ptr<ICollectionResolver> resolver,
                                 VectorDBServiceOptions options)
    : segment_store_(std::move(segment_store)),
      query_executor_(std::move(query_executor)),
      resolver_(std::move(resolver)),
      guard_(std::move(options.rbac_store)),
      locator_(segment_store_, *resolver_),
      write_path_(segment_store_, query_executor_, *resolver_, locator_,
                  options.primary_term_tracker,
                  options.backup_manager ? &options.backup_manager->WriteGate() : nullptr,
                  std::move(options.index_builder)),
      read_path_(segment_store_, query_executor_, *resolver_, locator_,
                 std::move(options.fan_out_tls)),
      admin_(*resolver_, query_executor_),
      backup_(*resolver_, segment_store_, query_executor_, guard_,
              std::move(options.backup_manager), std::move(options.restore_manager),
              /*coordinator=*/nullptr),
      import_(*resolver_, guard_, write_path_, query_executor_, std::move(options.bulk_importer)) {
  common::Logger::Instance().Info(
      "VectorDBService initialized (RBAC {}, BulkImport {}, Backup {}, Restore {})",
      guard_.enabled() ? "enabled" : "disabled", import_.enabled() ? "enabled" : "disabled",
      backup_.backup_enabled() ? "enabled" : "disabled",
      backup_.restore_enabled() ? "enabled" : "disabled");
}

VectorDBService::~VectorDBService() = default;

grpc::Status VectorDBService::ObserveRoutedCollection(grpc::ServerContext* context,
                                                      const std::string& collection_name) {
  auto routed = rpc::ReadCollectionIdHeader(context);
  if (!routed.ok()) return rpc::ToGrpcStatus(routed.status());
  if (*routed) resolver_->ObserveCollectionId(collection_name, **routed);
  return grpc::Status::OK;
}

}  // namespace gvdb::service
