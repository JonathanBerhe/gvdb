// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "rpc/interceptors/audit_interceptor.h"
#include "auth/audit_logger.h"
#include "auth/request_details.h"
#include "rpc/interceptors/call_names.h"

#include <spdlog/fmt/fmt.h>

#include <chrono>
#include <string>
#include <utility>

namespace gvdb::rpc {

namespace {

bool EndsWith(const std::string& str, const std::string& suffix) {
  if (suffix.size() > str.size()) return false;
  return str.ends_with(suffix);
}

bool IsPublicMethod(const std::string& method) {
  return EndsWith(method, "/HealthCheck") || EndsWith(method, "/GetStats") ||
         method.starts_with("/grpc.health.v1.Health/");
}

// Escape a string for safe JSON embedding (handles " and \)
std::string JsonEscape(const std::string& s) {
  std::string out;
  out.reserve(s.size());
  for (char c : s) {
    if (c == '"') {
      out += "\\\"";
    } else if (c == '\\') {
      out += "\\\\";
    } else {
      out += c;
    }
  }
  return out;
}

// Format current UTC time as ISO 8601
std::string NowISO8601() {
  auto now = std::chrono::system_clock::now();
  auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()) % 1000;
  auto time_t_now = std::chrono::system_clock::to_time_t(now);
  struct tm utc;
  gmtime_r(&time_t_now, &utc);

  return fmt::format("{:04d}-{:02d}-{:02d}T{:02d}:{:02d}:{:02d}.{:03d}Z", utc.tm_year + 1900,
                     utc.tm_mon + 1, utc.tm_mday, utc.tm_hour, utc.tm_min, utc.tm_sec,
                     static_cast<int>(ms.count()));
}

}  // namespace

AuditInterceptor::AuditInterceptor(grpc::experimental::ServerRpcInfo* info) : info_(info) {
  std::string method(info_->method());
  is_public_ = IsPublicMethod(method);
}

void AuditInterceptor::Intercept(grpc::experimental::InterceptorBatchMethods* methods) {
  if (!is_public_ && methods->QueryInterceptionHookPoint(
                         grpc::experimental::InterceptionHookPoints::POST_RECV_INITIAL_METADATA)) {
    start_time_ = std::chrono::steady_clock::now();
    // The key comes from the metadata, so the entry names it also when the
    // auth interceptor is not installed or refused the key.
    auto* ctx = info_->server_context();
    const auto& metadata = ctx->client_metadata();
    auto it = metadata.find("authorization");
    if (it != metadata.end()) {
      std::string val(it->second.data(), it->second.length());
      if (val.size() > 7 && val.starts_with("Bearer ")) {
        api_key_ = val.substr(7);
      }
    }
    auth::RequestDetails::Clear();
  }

  if (!is_public_ && auth::AuditLogger::IsEnabled() &&
      methods->QueryInterceptionHookPoint(
          grpc::experimental::InterceptionHookPoints::PRE_SEND_STATUS)) {
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - start_time_);

    auto send_status = methods->GetSendStatus();
    grpc::StatusCode code = send_status.error_code();

    std::string operation = OperationName(info_->method());
    const auto& collection = auth::RequestDetails::GetCollection();
    int64_t item_count = auth::RequestDetails::GetItemCount();

    std::string json = fmt::format(
        R"({{"timestamp":"{}","api_key_id":"{}","operation":"{}","collection":"{}","status":"{}","grpc_code":{},"latency_ms":{},"item_count":{}}})",
        NowISO8601(), JsonEscape(api_key_), JsonEscape(operation), JsonEscape(collection),
        StatusCodeName(code), std::to_underlying(code), elapsed.count(), item_count);

    auth::AuditLogger::Log(json);
  }

  methods->Proceed();
}

grpc::experimental::Interceptor* AuditInterceptorFactory::CreateServerInterceptor(
    grpc::experimental::ServerRpcInfo* info) {
  return new AuditInterceptor(info);
}

}  // namespace gvdb::rpc
