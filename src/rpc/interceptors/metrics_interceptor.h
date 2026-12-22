// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <grpcpp/grpcpp.h>
#include <grpcpp/support/server_interceptor.h>

#include <chrono>

namespace gvdb::rpc {

// Counts one call of the client API and measures its time, whatever the
// handler returns. The collection and the number of items come from
// auth::RequestDetails.
class MetricsInterceptor : public grpc::experimental::Interceptor {
 public:
  explicit MetricsInterceptor(grpc::experimental::ServerRpcInfo* info) : info_(info) {}

  void Intercept(grpc::experimental::InterceptorBatchMethods* methods) override;

 private:
  void Record(grpc::StatusCode code) const;

  grpc::experimental::ServerRpcInfo* info_;
  std::chrono::steady_clock::time_point start_time_;
};

// Creates a MetricsInterceptor for each call of VectorDBService. The calls
// between the nodes of a cluster (InternalService) get none.
class MetricsInterceptorFactory : public grpc::experimental::ServerInterceptorFactoryInterface {
 public:
  grpc::experimental::Interceptor* CreateServerInterceptor(
      grpc::experimental::ServerRpcInfo* info) override;
};

}  // namespace gvdb::rpc
