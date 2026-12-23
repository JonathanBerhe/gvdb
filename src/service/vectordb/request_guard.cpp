// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "service/vectordb/request_guard.h"

#include <utility>

#include "auth/auth_context.h"
#include "auth/request_details.h"
#include "core/status.h"

namespace gvdb::service {

RequestGuard::RequestGuard(std::shared_ptr<auth::RbacStore> rbac_store)
    : rbac_store_(std::move(rbac_store)) {}

grpc::Status RequestGuard::Check(auth::Permission permission,
                                 const std::string& collection_name) const {
  if (!rbac_store_) return grpc::Status::OK;

  const auto& key = auth::AuthContext::GetCurrentKey();
  if (key.empty()) {
    const auto& failure = auth::AuthContext::GetFailure();
    return grpc::Status(grpc::StatusCode::UNAUTHENTICATED,
                        failure.empty() ? "No API key in auth context" : failure);
  }

  auto* role = rbac_store_->Lookup(key);
  if (!role) {
    return grpc::Status(grpc::StatusCode::UNAUTHENTICATED, "Unknown API key");
  }

  if (!auth::HasPermission(role->role, permission)) {
    return grpc::Status(grpc::StatusCode::PERMISSION_DENIED,
                        "Role does not have permission for this operation");
  }

  if (!collection_name.empty() && !auth::HasCollectionAccess(*role, collection_name)) {
    return grpc::Status(grpc::StatusCode::PERMISSION_DENIED,
                        "Access denied for collection: " + collection_name);
  }

  return grpc::Status::OK;
}

bool RequestGuard::CanSee(const std::string& collection_name) const {
  if (!rbac_store_) return true;
  const auto* role = rbac_store_->Lookup(auth::AuthContext::GetCurrentKey());
  return role != nullptr && auth::HasCollectionAccess(*role, collection_name);
}

grpc::Status RequestGuard::Authorize(auth::Permission permission,
                                     const std::string& collection_name,
                                     std::optional<size_t> item_count) const {
  RETURN_IF_ERROR(Check(permission, collection_name));
  auth::RequestDetails::SetCollection(collection_name);
  if (item_count) auth::RequestDetails::SetItemCount(static_cast<int64_t>(*item_count));
  return grpc::Status::OK;
}

}  // namespace gvdb::service
