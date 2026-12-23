// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "rpc/interceptors/metrics_interceptor.h"

#include <string>
#include <string_view>

#include "absl/strings/str_cat.h"
#include "auth/request_details.h"
#include "common/metrics.h"
#include "rpc/interceptors/call_names.h"
#include "vectordb.grpc.pb.h"

namespace gvdb::rpc {

void MetricsInterceptor::Intercept(grpc::experimental::InterceptorBatchMethods* methods) {
  using grpc::experimental::InterceptionHookPoints;
  if (methods->QueryInterceptionHookPoint(InterceptionHookPoints::POST_RECV_INITIAL_METADATA)) {
    start_time_ = std::chrono::steady_clock::now();
    auth::RequestDetails::Clear();
  }
  if (methods->QueryInterceptionHookPoint(InterceptionHookPoints::PRE_SEND_STATUS)) {
    Record(methods->GetSendStatus().error_code());
  }
  methods->Proceed();
}

void MetricsInterceptor::Record(grpc::StatusCode code) const {
  const std::chrono::duration<double> elapsed = std::chrono::steady_clock::now() - start_time_;
  // Each name becomes a time series of its own, so a name that no collection
  // has must not become a label.
  const bool collection_exists = code != grpc::StatusCode::NOT_FOUND;
  common::MetricsRegistry::Instance().RecordRequest(
      {.operation = OperationName(info_->method()),
       .collection = collection_exists ? auth::RequestDetails::GetCollection() : std::string(),
       .status = StatusCodeName(code),
       .duration_seconds = elapsed.count(),
       .item_count = auth::RequestDetails::GetItemCount()});
}

grpc::experimental::Interceptor* MetricsInterceptorFactory::CreateServerInterceptor(
    grpc::experimental::ServerRpcInfo* info) {
  static const std::string client_api =
      absl::StrCat("/", proto::VectorDBService::service_full_name(), "/");
  if (!std::string_view(info->method()).starts_with(client_api)) return nullptr;
  return new MetricsInterceptor(info);
}

}  // namespace gvdb::rpc
