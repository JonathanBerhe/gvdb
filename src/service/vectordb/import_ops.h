// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <grpcpp/grpcpp.h>

#include <atomic>
#include <cstdint>
#include <memory>

#include "absl/functional/function_ref.h"
#include "absl/status/status.h"
#include "compute/query_executor.h"
#include "core/types.h"
#include "rpc/primary_term_header.h"
#include "service/vectordb/collection_resolver.h"
#include "service/vectordb/request_guard.h"
#include "service/vectordb/write_path.h"
#include "storage/import/bulk_importer.h"
#include "vectordb.pb.h"

namespace gvdb::service {

// Server-side bulk import: start, status and cancel. A null importer makes
// these RPCs return UNIMPLEMENTED. The handler checks the permission of
// BulkImport first. GetImportStatus and CancelImport check it here, after
// the job lookup gives the collection.
//
// An import is a write: it starts only on the primary of its shards, and at
// its end it adds the vectors only when the node is still the primary.
//
// The resolver, the guard and the write path must outlive the import ops. A
// running import uses them, so the import ops must hold the last reference to
// the importer.
class ImportOps {
 public:
  ImportOps(ICollectionResolver& resolver, const RequestGuard& guard, const WritePath& write_path,
            std::shared_ptr<compute::QueryExecutor> query_executor,
            std::shared_ptr<storage::BulkImporter> bulk_importer);

  [[nodiscard]] grpc::Status BulkImport(const rpc::PrimaryTermFromHeader& header,
                                        const proto::BulkImportRequest& request,
                                        proto::BulkImportResponse* response);
  [[nodiscard]] grpc::Status GetImportStatus(const proto::GetImportStatusRequest& request,
                                             proto::GetImportStatusResponse* response);
  [[nodiscard]] grpc::Status CancelImport(const proto::CancelImportRequest& request,
                                          proto::CancelImportResponse* response);

  [[nodiscard]] bool enabled() const { return bulk_importer_ != nullptr; }

 private:
  // The commit of an import (storage::ImportCommit).
  [[nodiscard]] absl::Status Commit(core::CollectionId collection_id, uint32_t num_shards,
                                    absl::FunctionRef<absl::Status()> add,
                                    const std::atomic<bool>& cancelled) const;

  ICollectionResolver& resolver_;
  const RequestGuard& guard_;
  const WritePath& write_path_;
  std::shared_ptr<compute::QueryExecutor> query_executor_;
  std::shared_ptr<storage::BulkImporter> bulk_importer_;
};

}  // namespace gvdb::service
