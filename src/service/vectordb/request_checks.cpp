// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "service/vectordb/request_checks.h"

#include <string_view>

#include "absl/strings/str_cat.h"

namespace gvdb::service {

namespace {

grpc::Status CheckIdCount(int count, std::string_view operation) {
  if (count == 0) {
    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "IDs list cannot be empty");
  }
  if (static_cast<size_t>(count) > kMaxIdsPerRequest) {
    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                        absl::StrCat("Cannot ", operation, " more than ", kMaxIdsPerRequest,
                                     " vectors in one request. Requested: ", count));
  }
  return grpc::Status::OK;
}

}  // namespace

grpc::Status CheckRequest(const proto::InsertRequest& request) {
  if (request.vectors().empty()) {
    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Cannot insert empty vector batch");
  }
  if (static_cast<size_t>(request.vectors().size()) > kMaxInsertBatch) {
    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                        absl::StrCat("Batch size exceeds maximum (", kMaxInsertBatch,
                                     " vectors). Current batch: ", request.vectors().size()));
  }
  return grpc::Status::OK;
}

grpc::Status CheckRequest(const proto::UpsertRequest& request) {
  if (request.collection_name().empty()) {
    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Collection name is required");
  }
  if (request.vectors().empty()) {
    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "No vectors provided");
  }
  return grpc::Status::OK;
}

grpc::Status CheckRequest(const proto::GetRequest& request) {
  return CheckIdCount(request.ids().size(), "get");
}

grpc::Status CheckRequest(const proto::DeleteRequest& request) {
  return CheckIdCount(request.ids().size(), "delete");
}

grpc::Status CheckStreamCollection(const std::string& stream_collection,
                                   const proto::InsertRequest& message) {
  if (message.collection_name() == stream_collection) return grpc::Status::OK;
  return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                      absl::StrCat("A StreamInsert writes to one collection: a message for '",
                                   message.collection_name(), "' came after messages for '",
                                   stream_collection, "'"));
}

}  // namespace gvdb::service
