// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <cstddef>
#include <string>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "auth/audit_logger.h"
#include "auth/rbac.h"
#include "rpc/internal_tls.h"
#include "storage/objstore/object_store_factory.h"

namespace gvdb::config {

// The structs below mirror the blocks of the YAML configuration file: a
// field name is the YAML key. Every program reads the whole file. A comment
// names the programs when only some of them use a key. config.example.yaml
// shows every key with its default.
//
// Every member has a default member initializer, so a designated
// initializer can leave members out.

// server.tls: the listener that clients connect to (single node and proxy).
struct TlsConfig {
  bool enabled = false;
  std::string cert_path{};     // Server certificate (PEM)
  std::string key_path{};      // Server private key (PEM)
  std::string ca_cert_path{};  // CA for client certificates (PEM), needed for mutual_tls
  bool mutual_tls = false;     // Require client certificates
};

struct ServerConfig {
  // Single node only. A cluster program takes its address from
  // --bind-address, and its metrics port follows from its role and node ID.
  std::string bind_address = "0.0.0.0";
  int grpc_port = 50051;
  int metrics_port = 9090;

  // The limits of the gRPC server of every program.
  int max_message_size_mb = 256;
  int max_concurrent_streams = 1000;  // Calls at the same time on one connection

  TlsConfig tls{};
  auth::AuthConfig auth{};  // Single node and proxy
};

struct StorageConfig {
  // Single node only. A cluster program has --data-dir.
  std::string data_dir = "/tmp/gvdb";

  // A segment of this size is sealed. Single node and data node.
  size_t segment_max_size_mb = 512;

  // The storage.object_store block fills these three. The keys of the last
  // two are local_cache_size_mb and upload_threads.
  storage::ObjectStoreConfig object_store{};
  int object_store_cache_size_mb = 256;
  int object_store_upload_threads = 2;

  // Filesystem path under which LocalBackupTarget paths must live.
  // Empty (default) disables LocalBackupTarget, so only S3 targets work.
  // Typical production setting: a dedicated PVC the operator mounts at
  // /var/lib/gvdb/backups, separate from the segment data directory.
  std::string local_backup_dir{};
};

struct LoggingConfig {
  std::string level = "info";  // trace, debug, info, warn or error
  bool console_enabled = true;
  bool file_enabled = true;
  // Empty means <data folder>/logs/<program>.log.
  std::string file_path{};
  size_t max_file_size_mb = 100;
  size_t max_files = 10;
  auth::AuditLogConfig audit{};
};

struct ConsensusConfig {
  // Single node only. A cluster program has --node-id.
  int node_id = 1;

  // Coordinator only. A follower starts an election when it hears nothing
  // from the leader for a random time between election_timeout_ms and twice
  // that value.
  int election_timeout_ms = 200;
  int heartbeat_interval_ms = 100;
};

// The settings of a process in a cluster: a coordinator, a data node, a
// query node or the proxy. A single node reads none of them.
struct ClusterConfig {
  // The cluster certificate for mutual TLS between the cluster processes.
  // A cluster process does not start without all three files.
  rpc::InternalTlsFiles internal_tls{};
};

struct GVDBConfig {
  ServerConfig server{};
  StorageConfig storage{};
  LoggingConfig logging{};
  ConsensusConfig consensus{};
  ClusterConfig cluster{};
};

class Config {
 public:
  // Loads a YAML file. A key that is not in the file keeps its default. A
  // key that GVDB does not know, a value of the wrong type and a value that
  // Validate refuses are errors, and the message names the key.
  static absl::StatusOr<GVDBConfig> LoadFromFile(const std::string& config_path);

  static GVDBConfig GetDefault();

  static absl::Status Validate(const GVDBConfig& config);
};

}  // namespace gvdb::config
