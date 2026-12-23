// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "rpc/leader_channel.h"

#include <string>
#include <string_view>

#include "absl/strings/str_cat.h"
#include "internal.grpc.pb.h"
#include "rpc/dns_channel_args.h"
#include "vectordb.grpc.pb.h"

namespace gvdb::rpc {

namespace {

// Every call waits for a leader (the empty name stands for all methods). Only
// the calls that change nothing get another try.
std::string ServiceConfig() {
  constexpr std::string_view kClientApi = proto::VectorDBService::service_full_name();
  std::string reads =
      absl::StrCat(R"({"service":")", proto::internal::InternalService::service_full_name(), "\"}");
  for (const std::string_view method : {"ListCollections", "GetStats", "HealthCheck", "ListBackups",
                                        "GetBackupStatus", "GetRestoreStatus"}) {
    absl::StrAppend(&reads, R"(,{"service":")", kClientApi, R"(","method":")", method, "\"}");
  }
  return absl::StrCat(R"({"healthCheckConfig":{"serviceName":")", kLeaderHealthService,
                      R"("},"methodConfig":[{"name":[{}],"waitForReady":true},{"name":[)", reads,
                      R"(],"waitForReady":true,"retryPolicy":{"maxAttempts":5,)",
                      R"("initialBackoff":"0.3s","maxBackoff":"2s","backoffMultiplier":2,)",
                      R"("retryableStatusCodes":["UNAVAILABLE"]}}]})");
}

}  // namespace

std::shared_ptr<grpc::Channel> MakeLeaderChannel(const InternalTls& tls,
                                                 const std::string& target) {
  auto args = BuildDnsChannelArgs();
  args.SetServiceConfigJSON(ServiceConfig());
  // The configuration above counts, also when the DNS server has another one.
  args.SetInt(GRPC_ARG_SERVICE_CONFIG_DISABLE_RESOLUTION, 1);
  for (const std::string_view scheme : {"ipv4:", "ipv6:"}) {
    if (!target.starts_with(scheme)) continue;
    // TLS compares the certificate with one host, and the default is the whole
    // list.
    const auto addresses = std::string_view(target).substr(scheme.size());
    args.SetString(GRPC_ARG_DEFAULT_AUTHORITY,
                   std::string(addresses.substr(0, addresses.find(','))));
  }
  return tls.MakeChannel(target, args);
}

}  // namespace gvdb::rpc
