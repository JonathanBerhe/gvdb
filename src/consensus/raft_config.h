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
  int node_id = 0;                 // Unique node identifier (0-based)
  std::vector<std::string> peers;  // Declared Raft peers in "id:host:port" format
  // listen_address is the BIND address. Today NuRaft's launcher extracts
  // only the port and binds on 0.0.0.0:port; the host portion is historical
  // and ignored for binding. Keep default 0.0.0.0:0 (let the caller pick).
  std::string listen_address = "0.0.0.0:0";
  // advertise_address is the peer-facing endpoint stored in the NuRaft
  // srv_config. On K8s this should be the StatefulSet pod's FQDN so other
  // replicas can reach it regardless of pod IP churn. When empty, falls
  // back to listen_address for backward compatibility.
  std::string advertise_address;

  // Comma-separated list of coordinator gRPC InternalService endpoints
  // (host:50051 by default) used by the bootstrap-vs-join peer probe on
  // startup. When a new pod starts with empty persisted
  // state, it probes these endpoints for a live Raft leader; if one is
  // found, it skips self-seeding and calls JoinCluster instead. Empty or
  // single-entry lists fall back to the legacy seed-from-peers path
  // (preserves initial-bootstrap semantics for fresh 3-node deploys).
  std::vector<std::string> coordinator_grpc_peers;

  // Data directory
  std::string data_dir = "/tmp/gvdb/raft";  // Directory for Raft logs and snapshots

  // A follower starts an election when it hears nothing from the leader for
  // a random time between election_timeout_ms and twice that value. The
  // leader sends a heartbeat every heartbeat_interval_ms.
  int election_timeout_ms = 200;
  int heartbeat_interval_ms = 100;

  // Single-node mode (for testing/development)
  bool single_node_mode = false;  // Disable leader election, always be leader

  // Validate configuration
  bool IsValid() const {
    if (node_id < 0) return false;
    if (!single_node_mode && peers.empty()) return false;
    if (heartbeat_interval_ms <= 0 || election_timeout_ms <= heartbeat_interval_ms) return false;
    return true;
  }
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
