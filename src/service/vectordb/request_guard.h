// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <grpcpp/grpcpp.h>

#include <memory>
#include <optional>
#include <string>

#include "auth/rbac.h"

namespace gvdb::service {

// The permission check that runs first in every handler that serves clients,
// except HealthCheck and GetStats. It reads the API key of the current
// request from auth::AuthContext and looks its role up in the RBAC store.
// Without an RBAC store every request passes.
//
// The auth interceptor does not end a call that it refuses, so the first
// check of a handler is the only thing that stops it. A handler that must
// look something up to know the collection, for example the status of a
// backup, calls Check with an empty collection name first.
class RequestGuard {
 public:
  explicit RequestGuard(std::shared_ptr<auth::RbacStore> rbac_store);

  // OK when the role of the current key has `permission` and, for a
  // non-empty `collection_name`, access to that collection. UNAUTHENTICATED,
  // with the reason of the auth interceptor, when the call has no valid key.
  [[nodiscard]] grpc::Status Check(auth::Permission permission,
                                   const std::string& collection_name) const;

  // True when the current key may see `collection_name`, or without an RBAC
  // store. A list of collections shows only these.
  [[nodiscard]] bool CanSee(const std::string& collection_name) const;

  // Check for a request on one collection. When the check passes, it also
  // records the collection, and the item count when given, for the audit log
  // and the metrics.
  [[nodiscard]] grpc::Status Authorize(auth::Permission permission,
                                       const std::string& collection_name,
                                       std::optional<size_t> item_count = std::nullopt) const;

  [[nodiscard]] bool enabled() const { return rbac_store_ != nullptr; }

 private:
  std::shared_ptr<auth::RbacStore> rbac_store_;
};

}  // namespace gvdb::service
