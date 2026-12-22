// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Server-side bulk import: start, status and cancel.

#include <chrono>
#include <thread>
#include <utility>

#include "absl/strings/str_cat.h"
#include "core/status.h"
#include "rpc/proto_conversions.h"
#include "service/vectordb/collection_resolver.h"
#include "service/vectordb/import_ops.h"

namespace gvdb::service {

namespace {

// The time between two looks at a shard that a backup freezes.
constexpr std::chrono::milliseconds kFrozenShardPoll{100};

}  // namespace

ImportOps::ImportOps(ICollectionResolver& resolver, const RequestGuard& guard,
                     const WritePath& write_path,
                     std::shared_ptr<compute::QueryExecutor> query_executor,
                     std::shared_ptr<storage::BulkImporter> bulk_importer)
    : resolver_(resolver),
      guard_(guard),
      write_path_(write_path),
      query_executor_(std::move(query_executor)),
      bulk_importer_(std::move(bulk_importer)) {}

grpc::Status ImportOps::BulkImport(const rpc::PrimaryTermFromHeader& header,
                                   const proto::BulkImportRequest& request,
                                   proto::BulkImportResponse* response) {
  if (request.collection_name().empty()) {
    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "collection_name is required");
  }
  if (request.source_uri().empty()) {
    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "source_uri is required");
  }

  if (!bulk_importer_) {
    return grpc::Status(grpc::StatusCode::UNIMPLEMENTED,
                        "Bulk import is not configured on this server. "
                        "Build with -DGVDB_WITH_S3=ON and configure storage.object_store");
  }

  // Look the collection up by name. A data node knows the collections only
  // by name, from the coordinator, and has no list of them.
  auto collection_id = resolver_.GetCollectionId(request.collection_name());
  if (!collection_id.ok()) {
    return rpc::ToGrpcStatus(collection_id.status());
  }
  auto space = resolver_.GetVectorSpace(request.collection_name());
  if (!space.ok()) {
    return rpc::ToGrpcStatus(space.status());
  }

  auto shard_segments = resolver_.GetSegmentIds(request.collection_name());
  if (!shard_segments.ok()) {
    return rpc::ToGrpcStatus(shard_segments.status());
  }

  const auto num_shards = static_cast<uint32_t>(shard_segments->size());
  {
    // The import itself is no running write: it can take hours, and a primary
    // swap must not wait for it.
    WritePath::RunningWrites running;
    RETURN_IF_ERROR(write_path_.BeginWriteToAll(header, num_shards, &running));
  }

  auto result = bulk_importer_->StartImport(
      request.collection_name(), *collection_id, space->dimension, num_shards, request.source_uri(),
      [this, id = *collection_id, num_shards](absl::FunctionRef<absl::Status()> add,
                                              const std::atomic<bool>& cancelled) {
        return Commit(id, num_shards, add, cancelled);
      });

  if (!result.ok()) {
    return rpc::ToGrpcStatus(result.status());
  }

  response->set_import_id(*result);
  response->set_message("Import job started");
  return grpc::Status::OK;
}

absl::Status ImportOps::Commit(core::CollectionId collection_id, uint32_t num_shards,
                               absl::FunctionRef<absl::Status()> add,
                               const std::atomic<bool>& cancelled) const {
  WritePath::RunningWrites running;
  auto gate = write_path_.BeginWriteToAll({}, num_shards, &running);
  while (gate.error_code() == grpc::StatusCode::RESOURCE_EXHAUSTED) {
    // A backup ends soon, and the import has all its vectors ready.
    running.clear();
    if (cancelled.load()) return absl::CancelledError("Import cancelled by user");
    std::this_thread::sleep_for(kFrozenShardPoll);
    gate = write_path_.BeginWriteToAll({}, num_shards, &running);
  }
  if (!gate.ok()) {
    return absl::AbortedError(
        absl::StrCat("The collection moved to another data node during the import, so it did not "
                     "get the vectors. Start the import again (",
                     gate.error_message(), ")"));
  }
  RETURN_IF_ERROR(add());
  // A search before the end of the import must not hide its vectors.
  if (auto* cache = query_executor_->GetCache()) {
    cache->InvalidateCollection(core::ToUInt32(collection_id));
  }
  return absl::OkStatus();
}

grpc::Status ImportOps::GetImportStatus(const proto::GetImportStatusRequest& request,
                                        proto::GetImportStatusResponse* response) {
  if (request.import_id().empty()) {
    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "import_id is required");
  }

  if (!bulk_importer_) {
    return grpc::Status(grpc::StatusCode::UNIMPLEMENTED,
                        "Bulk import is not configured on this server");
  }

  auto result = bulk_importer_->GetStatus(request.import_id());
  if (!result.ok()) {
    return rpc::ToGrpcStatus(result.status());
  }

  // RBAC: check read access on the import's collection
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::SEARCH, result->collection_name));

  auto& status = *result;
  response->set_import_id(status.import_id);
  response->set_state(static_cast<proto::ImportState>(status.state));
  response->set_total_vectors(status.total_vectors);
  response->set_imported_vectors(status.imported_vectors);
  response->set_progress_percent(status.progress_percent);
  response->set_error_message(status.error_message);
  response->set_elapsed_seconds(status.elapsed_seconds);
  response->set_segments_created(status.segments_created);
  return grpc::Status::OK;
}

grpc::Status ImportOps::CancelImport(const proto::CancelImportRequest& request,
                                     proto::CancelImportResponse* response) {
  if (request.import_id().empty()) {
    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "import_id is required");
  }

  if (!bulk_importer_) {
    return grpc::Status(grpc::StatusCode::UNIMPLEMENTED,
                        "Bulk import is not configured on this server");
  }

  // RBAC: look up import's collection, require INSERT (write) permission
  auto job_status = bulk_importer_->GetStatus(request.import_id());
  if (!job_status.ok()) {
    return rpc::ToGrpcStatus(job_status.status());
  }
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::INSERT, job_status->collection_name));

  auto status = bulk_importer_->CancelImport(request.import_id());
  if (!status.ok()) {
    return rpc::ToGrpcStatus(status);
  }

  response->set_success(true);
  response->set_message("Cancellation requested");
  return grpc::Status::OK;
}

}  // namespace gvdb::service
