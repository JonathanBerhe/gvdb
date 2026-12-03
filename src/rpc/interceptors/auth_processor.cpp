// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "rpc/interceptors/auth_processor.h"
#include "auth/auth_context.h"
#include "common/logger.h"

#include <string>
#include <string_view>

namespace gvdb::rpc {

namespace {
bool IsPublicMethod(std::string_view method) {
  // Suffix-match to prevent bypass via crafted service names
  // (e.g. "/EvilService/HealthCheck" would match substring but not suffix).
  return method.ends_with("/HealthCheck") || method.ends_with("/GetStats");
}
}  // namespace

ApiKeyAuthInterceptor::ApiKeyAuthInterceptor(grpc::experimental::ServerRpcInfo* info,
                                             const auth::RbacStore* rbac_store)
    : info_(info), rbac_store_(rbac_store) {}

void ApiKeyAuthInterceptor::Intercept(grpc::experimental::InterceptorBatchMethods* methods) {
  // Every call starts with this hook, on the thread that then runs its
  // handler, so the result of an earlier call on this thread never applies.
  // Later hooks leave the result alone: a streaming handler reads each
  // message through a hook on the same thread.
  if (methods->QueryInterceptionHookPoint(
          grpc::experimental::InterceptionHookPoints::POST_RECV_INITIAL_METADATA)) {
    auth::AuthContext::Clear();
    if (!IsPublicMethod(info_->method())) CheckKey();
  }
  methods->Proceed();
}

void ApiKeyAuthInterceptor::CheckKey() const {
  const auto& metadata = info_->server_context()->client_metadata();
  auto it = metadata.find("authorization");
  if (it == metadata.end()) {
    auth::AuthContext::SetFailure(
        "Missing authorization header. Use: authorization: Bearer <api-key>");
    return;
  }

  const std::string_view value(it->second.data(), it->second.length());
  constexpr std::string_view kPrefix = "Bearer ";
  if (value.length() <= kPrefix.length() || !value.starts_with(kPrefix)) {
    auth::AuthContext::SetFailure("Invalid authorization format. Expected: Bearer <api-key>");
    return;
  }

  const std::string key(value.substr(kPrefix.length()));
  if (rbac_store_->Lookup(key) == nullptr) {
    auth::AuthContext::SetFailure("Invalid API key");
    return;
  }
  auth::AuthContext::SetCurrentKey(key);
}

ApiKeyAuthInterceptorFactory::ApiKeyAuthInterceptorFactory(
    std::shared_ptr<auth::RbacStore> rbac_store)
    : rbac_store_(std::move(rbac_store)) {
  common::Logger::Instance().Info("Auth interceptor factory initialized with {} API key(s)",
                                  rbac_store_->Size());
}

grpc::experimental::Interceptor* ApiKeyAuthInterceptorFactory::CreateServerInterceptor(
    grpc::experimental::ServerRpcInfo* info) {
  return new ApiKeyAuthInterceptor(info, rbac_store_.get());
}

}  // namespace gvdb::rpc
