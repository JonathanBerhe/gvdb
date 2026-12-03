// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Insert, stream insert, upsert, delete and metadata update. Each handler
// checks the permission and the request, then calls WritePath.

#include <grpcpp/grpcpp.h>

#include "absl/strings/str_cat.h"
#include "common/logger.h"
#include "common/metrics.h"
#include "core/status.h"
#include "rpc/primary_term_header.h"
#include "service/vectordb/vectordb_service.h"

namespace gvdb::service {

grpc::Status VectorDBService::Insert(grpc::ServerContext* context,
                                     const proto::InsertRequest* request,
                                     proto::InsertResponse* response) {
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::INSERT, request->collection_name(),
                                   request->vectors().size()));
  RETURN_IF_ERROR(ObserveRoutedCollection(context, request->collection_name()));

  common::Logger::Instance().Info("Insert: {} vectors into {}", request->vectors().size(),
                                  request->collection_name());

  common::MetricsRegistry::Instance().RecordBatchSize(request->vectors().size());

  common::MetricsTimer timer(common::MetricsRegistry::Instance(),
                             common::MetricsTimer::OperationType::INSERT,
                             request->collection_name());

  size_t inserted = 0;
  RETURN_IF_ERROR(write_path_.Insert(rpc::ReadPrimaryTermHeader(context), *request, &inserted));

  response->set_inserted_count(inserted);
  response->set_message("Vectors inserted successfully");
  write_path_.InvalidateCache(request->collection_name());
  return grpc::Status::OK;
}

grpc::Status VectorDBService::StreamInsert(grpc::ServerContext* context,
                                           grpc::ServerReader<proto::InsertRequest>* reader,
                                           proto::InsertResponse* response) {
  // The collection is known only from the first message, so the permission
  // is checked before the stream is read, and the collection after.
  RETURN_IF_ERROR(guard_.Check(auth::Permission::STREAM_INSERT, ""));
  common::MetricsTimer timer(common::MetricsRegistry::Instance(),
                             common::MetricsTimer::OperationType::INSERT, "stream");

  // Each message goes through the checks and the write of Insert. A stream
  // writes to one collection: the collection of its first message.
  const auto header = rpc::ReadPrimaryTermHeader(context);
  uint64_t total_inserted = 0;
  proto::InsertRequest chunk;
  std::string collection_name;
  grpc::Status status = grpc::Status::OK;

  while (status.ok() && reader->Read(&chunk)) {
    if (chunk.vectors().empty()) continue;
    if (collection_name.empty()) {
      collection_name = chunk.collection_name();
      status = guard_.Authorize(auth::Permission::STREAM_INSERT, collection_name);
      if (status.ok()) status = ObserveRoutedCollection(context, collection_name);
      if (!status.ok()) break;
    } else if (chunk.collection_name() != collection_name) {
      status = grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                            absl::StrCat("A StreamInsert writes to one collection: a message for '",
                                         chunk.collection_name(), "' came after messages for '",
                                         collection_name, "'"));
      break;
    }
    size_t inserted = 0;
    status = write_path_.Insert(header, chunk, &inserted);
    total_inserted += inserted;
  }

  // The messages before a failed one, and part of the failed one, can be
  // written, so the collection can change either way.
  if (!collection_name.empty()) write_path_.InvalidateCache(collection_name);
  if (!status.ok()) return status;

  common::MetricsRegistry::Instance().RecordBatchSize(total_inserted);
  response->set_inserted_count(total_inserted);
  response->set_message("Vectors inserted successfully");
  return grpc::Status::OK;
}

grpc::Status VectorDBService::Upsert(grpc::ServerContext* context,
                                     const proto::UpsertRequest* request,
                                     proto::UpsertResponse* response) {
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::UPSERT, request->collection_name(),
                                   request->vectors().size()));
  RETURN_IF_ERROR(ObserveRoutedCollection(context, request->collection_name()));
  if (request->collection_name().empty()) {
    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Collection name is required");
  }
  if (request->vectors().empty()) {
    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "No vectors provided");
  }

  RETURN_IF_ERROR(write_path_.CheckGate(rpc::ReadPrimaryTermHeader(context),
                                        request->collection_name(), request->vectors(0).id()));

  storage::Segment::UpsertResult result{0, 0};
  RETURN_IF_ERROR(write_path_.Upsert(*request, &result));

  response->set_upserted_count(result.inserted_count + result.updated_count);
  response->set_inserted_count(result.inserted_count);
  response->set_updated_count(result.updated_count);
  response->set_message("Upsert completed");

  common::Logger::Instance().Debug("Upsert: {} inserted, {} updated in collection '{}'",
                                   result.inserted_count, result.updated_count,
                                   request->collection_name());
  return grpc::Status::OK;
}

grpc::Status VectorDBService::Delete(grpc::ServerContext* context,
                                     const proto::DeleteRequest* request,
                                     proto::DeleteResponse* response) {
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::DELETE, request->collection_name(),
                                   request->ids().size()));
  RETURN_IF_ERROR(ObserveRoutedCollection(context, request->collection_name()));

  common::Logger::Instance().Info("Delete: {} IDs from {}", request->ids().size(),
                                  request->collection_name());

  common::MetricsTimer timer(common::MetricsRegistry::Instance(),
                             common::MetricsTimer::OperationType::DELETE,
                             request->collection_name());

  // Records a failed delete in the metrics and returns `status`.
  auto fail = [&](grpc::Status status) {
    common::MetricsRegistry::Instance().RecordDelete(request->collection_name(), false);
    return status;
  };

  if (request->ids().empty()) {
    return fail(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "IDs list cannot be empty"));
  }

  constexpr size_t kMaxDeleteBatchSize = 10000;
  if (static_cast<size_t>(request->ids().size()) > kMaxDeleteBatchSize) {
    return fail(
        grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                     absl::StrCat("Cannot delete more than ", kMaxDeleteBatchSize,
                                  " vectors in one request. Requested: ", request->ids().size())));
  }

  if (auto gate = write_path_.CheckGate(rpc::ReadPrimaryTermHeader(context),
                                        request->collection_name(), request->ids(0));
      !gate.ok()) {
    return fail(gate);
  }

  WritePath::DeleteOutcome outcome;
  if (auto status = write_path_.Delete(*request, &outcome); !status.ok()) {
    return fail(status);
  }

  response->set_deleted_count(outcome.deleted_count);
  for (const auto& id : outcome.not_found_ids) {
    response->add_not_found_ids(core::ToUInt64(id));
  }
  response->set_message(absl::StrCat("Deleted ", outcome.deleted_count,
                                     " vector(s) from collection '", request->collection_name(),
                                     "'"));

  common::MetricsRegistry::Instance().RecordDelete(request->collection_name(), true);
  write_path_.InvalidateCache(request->collection_name());
  return grpc::Status::OK;
}

grpc::Status VectorDBService::UpdateMetadata(grpc::ServerContext* context,
                                             const proto::UpdateMetadataRequest* request,
                                             proto::UpdateMetadataResponse* response) {
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::UPDATE_METADATA, request->collection_name()));
  RETURN_IF_ERROR(ObserveRoutedCollection(context, request->collection_name()));

  common::Logger::Instance().Info("UpdateMetadata: ID {} in {}", request->id(),
                                  request->collection_name());

  common::MetricsTimer timer(common::MetricsRegistry::Instance(),
                             common::MetricsTimer::OperationType::UPDATE_METADATA,
                             request->collection_name());

  // Records a failed update in the metrics and returns `status`.
  auto fail = [&](grpc::Status status) {
    common::MetricsRegistry::Instance().RecordUpdateMetadata(request->collection_name(), false);
    return status;
  };

  if (request->id() == 0) {
    return fail(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Vector ID cannot be 0"));
  }

  if (request->metadata().fields().empty()) {
    return fail(grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Metadata cannot be empty"));
  }

  if (auto gate = write_path_.CheckGate(rpc::ReadPrimaryTermHeader(context),
                                        request->collection_name(), request->id());
      !gate.ok()) {
    return fail(gate);
  }

  if (auto status = write_path_.UpdateMetadata(*request, response); !status.ok()) {
    return fail(status);
  }

  common::MetricsRegistry::Instance().RecordUpdateMetadata(request->collection_name(), true);

  response->set_updated(true);
  response->set_message(absl::StrCat("Updated metadata for vector ID ", request->id(),
                                     " in collection '", request->collection_name(), "'"));
  return grpc::Status::OK;
}

}  // namespace gvdb::service
