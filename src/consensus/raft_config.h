// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <functional>
#include <string>
#include <vector>

// The TLS context type of the OpenSSL API, as OpenSSL, BoringSSL and NuRaft
// declare it.
using SSL_CTX = struct ssl_ctx_st;

namespace gvdb::consensus {

// Configuration for a Raft node
struct RaftConfig {
  // Node identification
  int node_id = 0;  // Unique node identifier, 1 or more
  // Declared Raft peers in "id:host:port" format, with this node. Empty makes a
  // group with only this node.
  std::vector<std::string> peers;
  // listen_address is the BIND address. Today NuRaft's launcher extracts
  // only the port and binds on 0.0.0.0:port; the host portion is historical
  // and ignored for binding. Keep default 0.0.0.0:0 (let the caller pick).
  std::string listen_address = "0.0.0.0:0";
  // advertise_address is the peer-facing endpoint stored in the NuRaft
  // srv_config. On K8s this should be the StatefulSet pod's FQDN so other
  // replicas can reach it regardless of pod IP churn. When empty, falls
  // back to listen_address for backward compatibility.
  std::string advertise_address;

  // The gRPC addresses of the coordinators, in the order of `peers`. A node
  // that starts asks them for the group that already runs. If the group does
  // not have this node, the node joins it. Without the list, a node cannot
  // join: a new node then forms the group of `peers`.
  std::vector<std::string> coordinator_grpc_peers;

  // Data directory
  std::string data_dir = "/tmp/gvdb/raft";  // Directory for Raft logs and snapshots

  // A follower starts an election when it hears nothing from the leader for
  // a random time between election_timeout_ms and twice that value. The
  // leader sends a heartbeat every heartbeat_interval_ms.
  int election_timeout_ms = 200;
  int heartbeat_interval_ms = 100;
};

// The mutual TLS of the Raft traffic between the coordinators. NuRaft calls
// each function once, when Raft starts, and frees the context that it
// returns. The server context must require a client certificate, and both
// contexts must accept only a peer certificate of the cluster CA.
struct RaftTls {
  std::function<SSL_CTX*()> new_server_context;
  std::function<SSL_CTX*()> new_client_context;
};

}  // namespace gvdb::consensus
