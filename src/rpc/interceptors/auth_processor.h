// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <grpcpp/grpcpp.h>
#include <grpcpp/support/server_interceptor.h>
#include <memory>
#include "auth/rbac.h"

namespace gvdb::rpc {

// gRPC server interceptor that checks the API key in the
// "authorization: Bearer <key>" metadata of each call, except HealthCheck and
// GetStats. It writes the result to auth::AuthContext and lets the call go
// on. The handler checks the result first, through service::RequestGuard, and
// returns UNAUTHENTICATED with the reason when the key is missing or unknown.
//
// A server interceptor cannot end a call with its own status before the
// handler runs. So every handler on a server with this interceptor, except
// HealthCheck and GetStats, must call the guard before it does anything else.
class ApiKeyAuthInterceptor : public grpc::experimental::Interceptor {
 public:
  ApiKeyAuthInterceptor(grpc::experimental::ServerRpcInfo* info, const auth::RbacStore* rbac_store);

  void Intercept(grpc::experimental::InterceptorBatchMethods* methods) override;

 private:
  // Writes the key of the call, or the reason of the failure, to
  // auth::AuthContext.
  void CheckKey() const;

  grpc::experimental::ServerRpcInfo* info_;
  const auth::RbacStore* rbac_store_;
};

// Factory that creates ApiKeyAuthInterceptor for each RPC
class ApiKeyAuthInterceptorFactory : public grpc::experimental::ServerInterceptorFactoryInterface {
 public:
  explicit ApiKeyAuthInterceptorFactory(std::shared_ptr<auth::RbacStore> rbac_store);

  grpc::experimental::Interceptor* CreateServerInterceptor(
      grpc::experimental::ServerRpcInfo* info) override;

 private:
  std::shared_ptr<auth::RbacStore> rbac_store_;
};

}  // namespace gvdb::rpc
