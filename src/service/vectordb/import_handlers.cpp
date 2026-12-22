// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Server-side bulk import: start, status and cancel. Each handler checks
// the permission first and then calls ImportOps. The status and cancel
// handlers know the collection only after ImportOps looks the job up, so
// ImportOps checks the access to that collection.

#include <grpcpp/grpcpp.h>

#include "core/status.h"
#include "rpc/primary_term_header.h"
#include "service/vectordb/vectordb_service.h"

namespace gvdb::service {

grpc::Status VectorDBService::BulkImport(grpc::ServerContext* context,
                                         const proto::BulkImportRequest* request,
                                         proto::BulkImportResponse* response) {
  RETURN_IF_ERROR(guard_.Authorize(auth::Permission::INSERT, request->collection_name()));
  RETURN_IF_ERROR(ObserveRoutedCollection(context, request->collection_name()));
  return import_.BulkImport(rpc::ReadPrimaryTermHeader(context), *request, response);
}

grpc::Status VectorDBService::GetImportStatus(grpc::ServerContext* /*context*/,
                                              const proto::GetImportStatusRequest* request,
                                              proto::GetImportStatusResponse* response) {
  RETURN_IF_ERROR(guard_.Check(auth::Permission::SEARCH, ""));
  return import_.GetImportStatus(*request, response);
}

grpc::Status VectorDBService::CancelImport(grpc::ServerContext* /*context*/,
                                           const proto::CancelImportRequest* request,
                                           proto::CancelImportResponse* response) {
  RETURN_IF_ERROR(guard_.Check(auth::Permission::INSERT, ""));
  return import_.CancelImport(*request, response);
}

}  // namespace gvdb::service
