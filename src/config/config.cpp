// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "config/config.h"

#include <set>
#include <string>
#include <utility>

#include "absl/strings/str_cat.h"
#include "core/status.h"
#include "yaml-cpp/yaml.h"

namespace gvdb::config {

namespace {

// One block of the YAML file. It remembers which keys the parser asked for,
// so a key that no code reads is an error and not a setting without effect.
// `status` keeps the first error of the file.
class Section {
 public:
  Section(const YAML::Node& node, std::string path, absl::Status& status)
      : node_(node), path_(std::move(path)), status_(status) {
    if (IsSet(node_) && !node_.IsMap()) {
      Fail(absl::StrCat(path_.empty() ? "The file" : path_, " must hold keys with values"));
      node_.reset();
    }
  }

  // Sets `value` when the file has the key.
  template <typename T>
  void Read(const std::string& key, T& value) {
    const YAML::Node child = Child(key);
    if (!IsSet(child)) return;
    try {
      value = child.as<T>();
    } catch (const YAML::Exception&) {
      Fail(absl::StrCat("Invalid value for ", PathOf(key)));
    }
  }

  // Runs `parse` on the block below the key, also when the file does not
  // have it.
  template <typename F>
  void Block(const std::string& key, F&& parse) {
    Section block(Child(key), PathOf(key), status_);
    parse(block);
    block.RefuseUnknownKeys();
  }

  // Runs `parse` on each block of the list below the key.
  template <typename F>
  void List(const std::string& key, F&& parse) {
    const YAML::Node child = Child(key);
    if (!IsSet(child)) return;
    if (!child.IsSequence()) {
      Fail(absl::StrCat(PathOf(key), " must be a list"));
      return;
    }
    for (size_t i = 0; i < child.size(); ++i) {
      Section block(child[i], absl::StrCat(PathOf(key), "[", i, "]"), status_);
      parse(block);
      block.RefuseUnknownKeys();
    }
  }

  void RefuseUnknownKeys() {
    if (!IsSet(node_)) return;
    std::set<std::string> seen;
    for (const auto& entry : node_) {
      const auto key = entry.first.as<std::string>();
      if (!known_keys_.contains(key)) {
        Fail(absl::StrCat("Unknown key ", PathOf(key)));
      } else if (!seen.insert(key).second) {
        Fail(absl::StrCat("More than one key ", PathOf(key)));
      }
    }
  }

 private:
  // A key without a value counts as not set.
  static bool IsSet(const YAML::Node& node) { return node.IsDefined() && !node.IsNull(); }

  YAML::Node Child(const std::string& key) {
    known_keys_.insert(key);
    const YAML::Node& node = node_;  // The operator[] of a non-const node adds the key.
    return IsSet(node) ? node[key] : YAML::Node();
  }

  [[nodiscard]] std::string PathOf(const std::string& key) const {
    return path_.empty() ? key : absl::StrCat(path_, ".", key);
  }

  void Fail(const std::string& message) {
    if (status_.ok()) status_ = absl::InvalidArgumentError(message);
  }

  YAML::Node node_;
  std::string path_;
  absl::Status& status_;
  std::set<std::string> known_keys_;
};

void ParseServer(Section& section, ServerConfig& config) {
  section.Read("bind_address", config.bind_address);
  section.Read("grpc_port", config.grpc_port);
  section.Read("metrics_port", config.metrics_port);
  section.Read("max_message_size_mb", config.max_message_size_mb);
  section.Read("max_concurrent_streams", config.max_concurrent_streams);

  section.Block("tls", [&](Section& tls) {
    tls.Read("enabled", config.tls.enabled);
    tls.Read("cert_path", config.tls.cert_path);
    tls.Read("key_path", config.tls.key_path);
    tls.Read("ca_cert_path", config.tls.ca_cert_path);
    tls.Read("mutual_tls", config.tls.mutual_tls);
  });

  section.Block("auth", [&](Section& auth) {
    auth.Read("enabled", config.auth.enabled);
    auth.Read("api_keys", config.auth.api_keys);
    // Each entry keeps its key and role as written, with no default.
    // RbacStore::Create refuses an entry with no key or an unknown role, so
    // a mistake in an entry stops the server at startup.
    auth.List("roles", [&](Section& entry) {
      auth::ApiKeyConfig api_key;
      entry.Read("key", api_key.key);
      entry.Read("role", api_key.role);
      entry.Read("collections", api_key.collections);
      config.auth.roles.push_back(std::move(api_key));
    });
  });
}

void ParseStorage(Section& section, StorageConfig& config) {
  section.Read("data_dir", config.data_dir);
  section.Read("segment_max_size_mb", config.segment_max_size_mb);
  section.Read("local_backup_dir", config.local_backup_dir);

  section.Block("object_store", [&](Section& store) {
    store.Read("type", config.object_store.type);
    store.Read("endpoint", config.object_store.endpoint);
    store.Read("access_key", config.object_store.access_key);
    store.Read("secret_key", config.object_store.secret_key);
    store.Read("bucket", config.object_store.bucket);
    store.Read("region", config.object_store.region);
    store.Read("prefix", config.object_store.prefix);
    // GCS only. The S3 and MinIO backends ignore these two.
    store.Read("project", config.object_store.project);
    store.Read("credentials_path", config.object_store.credentials_path);
    store.Read("use_ssl", config.object_store.use_ssl);
    store.Read("local_cache_size_mb", config.object_store_cache_size_mb);
    store.Read("upload_threads", config.object_store_upload_threads);
  });
}

void ParseLogging(Section& section, LoggingConfig& config) {
  section.Read("level", config.level);
  section.Read("console_enabled", config.console_enabled);
  section.Read("file_enabled", config.file_enabled);
  section.Read("file_path", config.file_path);
  section.Read("max_file_size_mb", config.max_file_size_mb);
  section.Read("max_files", config.max_files);

  section.Block("audit", [&](Section& audit) {
    audit.Read("enabled", config.audit.enabled);
    audit.Read("file_path", config.audit.file_path);
    audit.Read("max_file_size_mb", config.audit.max_file_size_mb);
    audit.Read("max_files", config.audit.max_files);
  });
}

void ParseConsensus(Section& section, ConsensusConfig& config) {
  section.Read("node_id", config.node_id);
  section.Read("election_timeout_ms", config.election_timeout_ms);
  section.Read("heartbeat_interval_ms", config.heartbeat_interval_ms);
}

void ParseCluster(Section& section, ClusterConfig& config) {
  section.Block("internal_tls", [&](Section& tls) {
    tls.Read("ca_cert_path", config.internal_tls.ca_cert_path);
    tls.Read("cert_path", config.internal_tls.cert_path);
    tls.Read("key_path", config.internal_tls.key_path);
  });
}

absl::Status CheckPort(int port, const char* key) {
  if (port > 0 && port <= 65535) return absl::OkStatus();
  return absl::InvalidArgumentError(absl::StrCat(key, " must be between 1 and 65535, not ", port));
}

template <typename T>
absl::Status CheckPositive(T value, const char* key) {
  if (value > 0) return absl::OkStatus();
  return absl::InvalidArgumentError(absl::StrCat(key, " must be greater than 0"));
}

}  // namespace

absl::StatusOr<GVDBConfig> Config::LoadFromFile(const std::string& config_path) {
  GVDBConfig config;
  absl::Status status;
  try {
    Section root(YAML::LoadFile(config_path), "", status);
    root.Block("server", [&](Section& block) { ParseServer(block, config.server); });
    root.Block("storage", [&](Section& block) { ParseStorage(block, config.storage); });
    root.Block("logging", [&](Section& block) { ParseLogging(block, config.logging); });
    root.Block("consensus", [&](Section& block) { ParseConsensus(block, config.consensus); });
    root.Block("cluster", [&](Section& block) { ParseCluster(block, config.cluster); });
    root.RefuseUnknownKeys();
  } catch (const YAML::Exception& e) {
    return absl::InvalidArgumentError(absl::StrCat("Failed to parse YAML config: ", e.what()));
  }
  RETURN_IF_ERROR(status);
  RETURN_IF_ERROR(Validate(config));
  return config;
}

GVDBConfig Config::GetDefault() { return {}; }

absl::Status Config::Validate(const GVDBConfig& config) {
  // gRPC takes the message limit as a number of bytes in an int.
  constexpr int kMaxMessageSizeMb = 2047;

  RETURN_IF_ERROR(CheckPort(config.server.grpc_port, "server.grpc_port"));
  RETURN_IF_ERROR(CheckPort(config.server.metrics_port, "server.metrics_port"));
  if (config.server.max_message_size_mb <= 0 ||
      config.server.max_message_size_mb > kMaxMessageSizeMb) {
    return absl::InvalidArgumentError(
        absl::StrCat("server.max_message_size_mb must be between 1 and ", kMaxMessageSizeMb));
  }
  RETURN_IF_ERROR(
      CheckPositive(config.server.max_concurrent_streams, "server.max_concurrent_streams"));

  if (config.storage.data_dir.empty()) {
    return absl::InvalidArgumentError("storage.data_dir cannot be empty");
  }
  RETURN_IF_ERROR(CheckPositive(config.storage.segment_max_size_mb, "storage.segment_max_size_mb"));

  const auto& level = config.logging.level;
  if (level != "trace" && level != "debug" && level != "info" && level != "warn" &&
      level != "error") {
    return absl::InvalidArgumentError("logging.level must be trace, debug, info, warn or error");
  }
  RETURN_IF_ERROR(CheckPositive(config.logging.max_file_size_mb, "logging.max_file_size_mb"));
  RETURN_IF_ERROR(CheckPositive(config.logging.max_files, "logging.max_files"));

  RETURN_IF_ERROR(CheckPositive(config.consensus.node_id, "consensus.node_id"));
  RETURN_IF_ERROR(
      CheckPositive(config.consensus.heartbeat_interval_ms, "consensus.heartbeat_interval_ms"));
  if (config.consensus.election_timeout_ms <= config.consensus.heartbeat_interval_ms) {
    return absl::InvalidArgumentError(
        "consensus.election_timeout_ms must be greater than consensus.heartbeat_interval_ms");
  }
  return absl::OkStatus();
}

}  // namespace gvdb::config
