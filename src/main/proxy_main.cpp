// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// gvdb-proxy: the client entry point of a cluster. It checks API keys and
// forwards each call to the coordinators, the data nodes or the query nodes.

#include <iostream>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "common/logger.h"
#include "config/config.h"
#include "core/status.h"
#include "server/bootstrap.h"
#include "server/builders.h"
#include "server/flags.h"
#include "service/proxy/proxy_service.h"

namespace gvdb {
namespace {

struct Args {
  int node_id = 1;
  std::string bind_address = "0.0.0.0:50050";
  std::string data_dir = "/tmp/gvdb/proxy";
  std::string config_file;
  // One target for all coordinators. See rpc::MakeLeaderChannel.
  std::string coordinators;
  // One URI for all query nodes. In Kubernetes, a dns:/// URI of the
  // headless service makes gRPC balance across every pod and pick up new
  // pods without a proxy restart. A bare host:port also works.
  std::string query_node_uri;
};

absl::Status Run(const Args& args) {
  server::InstallSignalHandlers();
  ASSIGN_OR_RETURN(const config::GVDBConfig config, server::LoadConfig(args.config_file));
  server::StartLogging(config.logging, args.data_dir, "proxy.log");
  common::Logger::Instance().Info("Starting GVDB Proxy (ID: {})", args.node_id);
  const int metrics_port = 9050;
  server::StartMetricsServer(metrics_port);

  auto credentials = server::MakeServerCredentials(config.server.tls);
  if (!credentials.ok())
    return server::WithPrefix("Invalid TLS configuration: ", credentials.status());
  ASSIGN_OR_RETURN(auto internal_tls, server::LoadInternalTls(config.cluster.internal_tls));
  server::InterceptorFactories interceptors;
  ASSIGN_OR_RETURN(auto rbac_store, server::AddAuthInterceptor(config.server.auth, interceptors));
  server::AddAuditInterceptor(config.logging.audit, interceptors);

  // The nodes behind the proxy run without RBAC, so the proxy checks the role
  // of each request. Clients connect with server.tls, and the proxy connects
  // to the cluster with the mutual TLS of cluster.internal_tls.
  auto proxy_service = std::make_unique<service::ProxyService>(
      args.coordinators, args.query_node_uri, internal_tls, std::move(rbac_store));
  ASSIGN_OR_RETURN(auto grpc_server,
                   server::StartGrpcServer(args.bind_address, config.server, {proxy_service.get()},
                                           *credentials, std::move(interceptors)));

  std::vector<std::string> banner_lines = {
      "Node ID: " + std::to_string(args.node_id),
      "gRPC Service: " + args.bind_address,
      "Metrics: http://0.0.0.0:" + std::to_string(metrics_port) + "/metrics",
      "Coordinators: " + args.coordinators,
  };
  if (!args.query_node_uri.empty()) {
    banner_lines.push_back("Query Nodes URI: " + args.query_node_uri);
  }
  server::PrintBanner("GVDB Proxy", banner_lines);

  server::WaitForShutdown();
  server::StopServing(*grpc_server);
  return absl::OkStatus();
}

}  // namespace
}  // namespace gvdb

int main(int argc, char** argv) {
  gvdb::Args args;
  gvdb::server::FlagSet flags;
  flags.AddInt("--node-id", "ID", "Proxy node ID (default: 1)", &args.node_id);
  flags.AddString("--bind-address", "ADDR", "gRPC bind address (default: 0.0.0.0:50050)",
                  &args.bind_address, "GVDB_BIND_ADDRESS");
  flags.AddString("--data-dir", "PATH", "Data directory (default: /tmp/gvdb/proxy)", &args.data_dir,
                  "GVDB_DATA_DIR");
  flags.AddString("--config", "FILE", "YAML configuration file", &args.config_file);
  flags.AddString("--coordinators", "TARGET",
                  "One gRPC target for all coordinators: host:port,\n"
                  "dns:///svc:port (one address for each coordinator) or\n"
                  "ipv4:IP1:port,IP2:port. Calls go to the leader.",
                  &args.coordinators);
  // One URI, not a list: a dns:/// URI has no commas, and gRPC round robin
  // on the DNS resolver balances the calls.
  flags.AddString("--query-nodes", "URI", "Query node target URI (dns:///svc:port or host:port)",
                  &args.query_node_uri);
  if (auto exit_code = flags.Parse(argc, argv)) return *exit_code;
  if (args.coordinators.empty()) {
    std::cerr << "Error: --coordinators is not set" << std::endl;
    return 1;
  }
  return gvdb::server::RunMain([&] { return gvdb::Run(args); });
}
