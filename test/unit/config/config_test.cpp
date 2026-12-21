// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include <doctest/doctest.h>

#include <fstream>
#include <string>

#include "absl/status/statusor.h"
#include "auth/rbac.h"
#include "config/config.h"
#include "support/temp_dir.h"

namespace gvdb::config::test {
namespace {

// Loads YAML through Config::LoadFromFile from a file in a unique
// temporary folder, which is removed afterwards.
class ConfigFileTest {
 public:
  absl::StatusOr<config::GVDBConfig> Load(const std::string& yaml) {
    const auto path = dir_ / "config.yaml";
    {
      std::ofstream out(path);
      REQUIRE(out.is_open());
      out << yaml;
    }
    return config::Config::LoadFromFile(path.string());
  }

  gvdb::test::ScopedTempDir dir_{"gvdb_config_test"};
};

TEST_CASE_FIXTURE(ConfigFileTest, "ConfigTest - LoadsAuthRolesObjectStoreAndLocalBackupDir") {
  auto config = Load(R"(
server:
  auth:
    enabled: true
    api_keys:
      - legacy-key-1
      - legacy-key-2
    roles:
      - key: admin-key
        role: admin
      - key: rw-key
        role: readwrite
        collections: [products, embeddings]
      - key: ro-key
        role: readonly
        collections: ["*"]
      - key: ca-key
        role: collection_admin
        collections: [products]
storage:
  local_backup_dir: /var/lib/gvdb/backups
  object_store:
    type: minio
    endpoint: localhost:9000
    access_key: test-access-key
    secret_key: test-secret-key
    bucket: gvdb-test
    region: eu-west-1
    prefix: cluster-a
    project: test-project
    credentials_path: /etc/gvdb/gcs.json
    use_ssl: false
    local_cache_size_mb: 512
    upload_threads: 4
)");
  INFO(config.status().message());
  REQUIRE(config.ok());

  const auto& auth = config->server.auth;
  CHECK(auth.enabled);
  const std::vector<std::string> legacy_keys = {"legacy-key-1", "legacy-key-2"};
  CHECK_EQ(auth.api_keys, legacy_keys);

  REQUIRE_EQ(auth.roles.size(), 4u);
  CHECK_EQ(auth.roles[0].key, "admin-key");
  CHECK_EQ(auth.roles[0].role, "admin");
  CHECK(auth.roles[0].collections.empty());

  const std::vector<std::string> rw_collections = {"products", "embeddings"};
  CHECK_EQ(auth.roles[1].key, "rw-key");
  CHECK_EQ(auth.roles[1].role, "readwrite");
  CHECK_EQ(auth.roles[1].collections, rw_collections);

  const std::vector<std::string> all_collections = {"*"};
  CHECK_EQ(auth.roles[2].key, "ro-key");
  CHECK_EQ(auth.roles[2].role, "readonly");
  CHECK_EQ(auth.roles[2].collections, all_collections);

  const std::vector<std::string> ca_collections = {"products"};
  CHECK_EQ(auth.roles[3].key, "ca-key");
  CHECK_EQ(auth.roles[3].role, "collection_admin");
  CHECK_EQ(auth.roles[3].collections, ca_collections);

  const auto& storage = config->storage;
  CHECK_EQ(storage.local_backup_dir, "/var/lib/gvdb/backups");
  CHECK_EQ(storage.object_store.type, "minio");
  CHECK_EQ(storage.object_store.endpoint, "localhost:9000");
  CHECK_EQ(storage.object_store.access_key, "test-access-key");
  CHECK_EQ(storage.object_store.secret_key, "test-secret-key");
  CHECK_EQ(storage.object_store.bucket, "gvdb-test");
  CHECK_EQ(storage.object_store.region, "eu-west-1");
  CHECK_EQ(storage.object_store.prefix, "cluster-a");
  CHECK_EQ(storage.object_store.project, "test-project");
  CHECK_EQ(storage.object_store.credentials_path, "/etc/gvdb/gcs.json");
  CHECK_FALSE(storage.object_store.use_ssl);
  CHECK_EQ(storage.object_store_cache_size_mb, 512);
  CHECK_EQ(storage.object_store_upload_threads, 4);
}

// The loader keeps each auth role entry as written, with no default for a
// missing key or role. RbacStore::Create then refuses the entry, so the
// server does not start with it.
TEST_CASE_FIXTURE(ConfigFileTest, "ConfigTest - An auth role entry needs a key and a role") {
  struct Row {
    const char* name;
    const char* entry;
  };
  const Row rows[] = {
      {"no role", "      - key: some-key\n        collections: [\"*\"]\n"},
      {"no key", "      - role: readonly\n        collections: [\"*\"]\n"},
  };
  for (const Row& row : rows) {
    const std::string name = row.name;
    CAPTURE(name);
    auto config =
        Load(std::string("server:\n  auth:\n    enabled: true\n    roles:\n") + row.entry);
    INFO(config.status().message());
    REQUIRE(config.ok());
    REQUIRE_EQ(config->server.auth.roles.size(), 1U);
    auto store = auth::RbacStore::Create(config->server.auth);
    CHECK_EQ(store.status().code(), absl::StatusCode::kInvalidArgument);
  }
}

TEST_CASE_FIXTURE(ConfigFileTest, "ConfigTest - ObjectStoreKeysLeftOutGetDefaults") {
  auto config = Load(R"(
storage:
  object_store:
    type: s3
    endpoint: s3.example.com
    bucket: gvdb-data
)");
  INFO(config.status().message());
  REQUIRE(config.ok());

  const auto& storage = config->storage;
  CHECK_EQ(storage.object_store.type, "s3");
  CHECK_EQ(storage.object_store.endpoint, "s3.example.com");
  CHECK_EQ(storage.object_store.bucket, "gvdb-data");
  CHECK(storage.object_store.access_key.empty());
  CHECK(storage.object_store.secret_key.empty());
  CHECK(storage.object_store.project.empty());
  CHECK(storage.object_store.credentials_path.empty());
  CHECK_EQ(storage.object_store.region, "us-east-1");
  CHECK_EQ(storage.object_store.prefix, "gvdb");
  CHECK(storage.object_store.use_ssl);
  CHECK_EQ(storage.object_store_cache_size_mb, 256);
  CHECK_EQ(storage.object_store_upload_threads, 2);

  // Without local_backup_dir, local backup targets stay disabled.
  CHECK(storage.local_backup_dir.empty());

  const auto& auth = config->server.auth;
  CHECK_FALSE(auth.enabled);
  CHECK(auth.api_keys.empty());
  CHECK(auth.roles.empty());
}

// config.example.yaml shows every key with its default, and the docs include
// that file.
TEST_CASE("ConfigTest - The example file holds the defaults") {
  const auto config = Config::LoadFromFile(GVDB_EXAMPLE_CONFIG);
  INFO(config.status().message());
  REQUIRE(config.ok());
  const GVDBConfig defaults = Config::GetDefault();

  CHECK_EQ(config->server.bind_address, defaults.server.bind_address);
  CHECK_EQ(config->server.grpc_port, defaults.server.grpc_port);
  CHECK_EQ(config->server.metrics_port, defaults.server.metrics_port);
  CHECK_EQ(config->server.max_message_size_mb, defaults.server.max_message_size_mb);
  CHECK_EQ(config->server.max_concurrent_streams, defaults.server.max_concurrent_streams);
  CHECK_EQ(config->server.tls.enabled, defaults.server.tls.enabled);
  CHECK_EQ(config->server.auth.enabled, defaults.server.auth.enabled);
  CHECK_EQ(config->storage.data_dir, defaults.storage.data_dir);
  CHECK_EQ(config->storage.segment_max_size_mb, defaults.storage.segment_max_size_mb);
  CHECK_EQ(config->storage.object_store.type, defaults.storage.object_store.type);
  CHECK_EQ(config->storage.object_store.region, defaults.storage.object_store.region);
  CHECK_EQ(config->storage.object_store.prefix, defaults.storage.object_store.prefix);
  CHECK_EQ(config->storage.object_store.use_ssl, defaults.storage.object_store.use_ssl);
  CHECK_EQ(config->storage.object_store_cache_size_mb, defaults.storage.object_store_cache_size_mb);
  CHECK_EQ(config->storage.object_store_upload_threads,
           defaults.storage.object_store_upload_threads);
  CHECK_EQ(config->storage.local_backup_dir, defaults.storage.local_backup_dir);
  CHECK_EQ(config->logging.level, defaults.logging.level);
  CHECK_EQ(config->logging.console_enabled, defaults.logging.console_enabled);
  CHECK_EQ(config->logging.file_enabled, defaults.logging.file_enabled);
  CHECK_EQ(config->logging.file_path, defaults.logging.file_path);
  CHECK_EQ(config->logging.max_file_size_mb, defaults.logging.max_file_size_mb);
  CHECK_EQ(config->logging.max_files, defaults.logging.max_files);
  CHECK_EQ(config->logging.audit.enabled, defaults.logging.audit.enabled);
  CHECK_EQ(config->logging.audit.file_path, defaults.logging.audit.file_path);
  CHECK_EQ(config->logging.audit.max_file_size_mb, defaults.logging.audit.max_file_size_mb);
  CHECK_EQ(config->logging.audit.max_files, defaults.logging.audit.max_files);
  CHECK_EQ(config->consensus.node_id, defaults.consensus.node_id);
  CHECK_EQ(config->consensus.election_timeout_ms, defaults.consensus.election_timeout_ms);
  CHECK_EQ(config->consensus.heartbeat_interval_ms, defaults.consensus.heartbeat_interval_ms);
}

TEST_CASE_FIXTURE(ConfigFileTest, "ConfigTest - Each server, logging and consensus key is read") {
  const auto config = Load(R"(
server:
  bind_address: 127.0.0.1
  grpc_port: 1001
  metrics_port: 1002
  max_message_size_mb: 3
  max_concurrent_streams: 4
logging:
  level: trace
  console_enabled: false
  file_enabled: false
  file_path: /var/log/gvdb.log
  max_file_size_mb: 5
  max_files: 6
consensus:
  node_id: 7
  election_timeout_ms: 900
  heartbeat_interval_ms: 800
cluster:
  internal_tls:
    ca_cert_path: ca
    cert_path: cert
    key_path: key
)");
  INFO(config.status().message());
  REQUIRE(config.ok());
  CHECK_EQ(config->server.bind_address, "127.0.0.1");
  CHECK_EQ(config->server.grpc_port, 1001);
  CHECK_EQ(config->server.metrics_port, 1002);
  CHECK_EQ(config->server.max_message_size_mb, 3);
  CHECK_EQ(config->server.max_concurrent_streams, 4);
  CHECK_EQ(config->logging.level, "trace");
  CHECK_FALSE(config->logging.console_enabled);
  CHECK_FALSE(config->logging.file_enabled);
  CHECK_EQ(config->logging.file_path, "/var/log/gvdb.log");
  CHECK_EQ(config->logging.max_file_size_mb, 5U);
  CHECK_EQ(config->logging.max_files, 6U);
  CHECK_EQ(config->consensus.node_id, 7);
  CHECK_EQ(config->consensus.election_timeout_ms, 900);
  CHECK_EQ(config->consensus.heartbeat_interval_ms, 800);
  CHECK_EQ(config->cluster.internal_tls.ca_cert_path, "ca");
  CHECK_EQ(config->cluster.internal_tls.cert_path, "cert");
  CHECK_EQ(config->cluster.internal_tls.key_path, "key");
}

TEST_CASE_FIXTURE(ConfigFileTest, "ConfigTest - An empty file or block keeps the defaults") {
  for (const char* yaml : {"", "server:\n", "server:\n  tls:\n  grpc_port:\n"}) {
    CAPTURE(yaml);
    const auto config = Load(yaml);
    INFO(config.status().message());
    REQUIRE(config.ok());
    CHECK_EQ(config->server.grpc_port, 50051);
    CHECK_FALSE(config->server.tls.enabled);
  }
}

TEST_CASE_FIXTURE(ConfigFileTest, "ConfigTest - A bad key or value is an error that names it") {
  struct Row {
    const char* yaml;
    const char* message;
  };
  const Row rows[] = {
      // Unknown keys.
      {"sever:\n  grpc_port: 1\n", "Unknown key sever"},
      {"index:\n  hnsw_m: 16\n", "Unknown key index"},
      {"server:\n  port: 1\n", "Unknown key server.port"},
      {"server:\n  tls:\n    cert: a\n", "Unknown key server.tls.cert"},
      {"server:\n  auth:\n    roles:\n      - key: a\n        role: admin\n"
       "      - key: b\n        role: readonly\n        collection: [c]\n",
       "Unknown key server.auth.roles[1].collection"},
      {"storage:\n  enable_compression: true\n", "Unknown key storage.enable_compression"},
      {"storage:\n  object_store_type: s3\n", "Unknown key storage.object_store_type"},
      {"logging:\n  audit:\n    path: a\n", "Unknown key logging.audit.path"},
      {"consensus:\n  peers: []\n", "Unknown key consensus.peers"},
      {"server:\n  grpc_port: 1\nserver:\n  metrics_port: 2\n", "More than one key server"},
      // Values of the wrong type.
      {"server:\n  grpc_port: abc\n", "Invalid value for server.grpc_port"},
      {"server: 5\n", "server must hold keys with values"},
      {"- server\n", "The file must hold keys with values"},
      {"server:\n  auth:\n    api_keys: one-key\n", "Invalid value for server.auth.api_keys"},
      {"server:\n  auth:\n    roles: admin\n", "server.auth.roles must be a list"},
      {"storage:\n  segment_max_size_mb: -1\n", "Invalid value for storage.segment_max_size_mb"},
      // Values out of range.
      {"server:\n  metrics_port: 70000\n",
       "server.metrics_port must be between 1 and 65535, not 70000"},
      {"server:\n  max_message_size_mb: 2048\n",
       "server.max_message_size_mb must be between 1 and 2047"},
      {"server:\n  max_concurrent_streams: 0\n",
       "server.max_concurrent_streams must be greater than 0"},
      {"logging:\n  level: verbose\n", "logging.level must be trace, debug, info, warn or error"},
      {"logging:\n  max_files: 0\n", "logging.max_files must be greater than 0"},
      {"consensus:\n  election_timeout_ms: 100\n",
       "consensus.election_timeout_ms must be greater than consensus.heartbeat_interval_ms"},
  };
  for (const Row& row : rows) {
    const std::string yaml = row.yaml;
    CAPTURE(yaml);
    const auto config = Load(yaml);
    CHECK_EQ(config.status().code(), absl::StatusCode::kInvalidArgument);
    CHECK_EQ(config.status().message(), row.message);
  }
}

}  // namespace
}  // namespace gvdb::config::test
