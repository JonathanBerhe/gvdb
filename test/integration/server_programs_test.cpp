// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Starts the five server programs as real processes. The tests cover the
// command line, the startup wiring of each program, a collection round trip,
// a restart and a clean exit on SIGTERM. The other tests build the services in
// process, so only this test runs the code in src/main. The cluster programs
// run with the mutual TLS of the test cluster (support/cluster_tls.h).

#include <doctest/doctest.h>
#include <grpcpp/grpcpp.h>
#include <netinet/in.h>
#include <spawn.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>
#include <csignal>

#include <fcntl.h>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <memory>
#include <sstream>
#include <string>
#include <vector>

#include "support/cluster_tls.h"
#include "support/temp_dir.h"
#include "support/wait.h"
#include "vectordb.grpc.pb.h"

extern char** environ;

namespace gvdb::test {
namespace {

using std::chrono::seconds;

// A TCP port that was free a moment ago. Another process can take it before
// the program binds it, but the window is short.
int FreePort() {
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  REQUIRE(fd >= 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_ANY);
  addr.sin_port = 0;
  REQUIRE(::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0);
  socklen_t length = sizeof(addr);
  REQUIRE(::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &length) == 0);
  ::close(fd);
  return ntohs(addr.sin_port);
}

std::string LocalAddress(int port) { return "127.0.0.1:" + std::to_string(port); }

// A program in a child process. Its stdout and stderr go to one log file.
// The environment holds no GVDB_ variable, so the flags decide everything.
// The destructor kills a program that still runs.
class Program {
 public:
  Program(const std::string& path, const std::vector<std::string>& args,
          std::filesystem::path log_file)
      : log_file_(std::move(log_file)) {
    std::vector<std::string> argv_storage = {path};
    argv_storage.insert(argv_storage.end(), args.begin(), args.end());
    std::vector<char*> argv;
    argv.reserve(argv_storage.size());
    for (auto& arg : argv_storage) argv.push_back(arg.data());
    argv.push_back(nullptr);

    std::vector<char*> envp;
    for (char** env = environ; *env != nullptr; ++env) {
      if (std::strncmp(*env, "GVDB_", 5) != 0) envp.push_back(*env);
    }
    envp.push_back(nullptr);

    posix_spawn_file_actions_t actions;
    posix_spawn_file_actions_init(&actions);
    posix_spawn_file_actions_addopen(&actions, STDOUT_FILENO, log_file_.c_str(),
                                     O_WRONLY | O_CREAT | O_TRUNC, 0644);
    posix_spawn_file_actions_adddup2(&actions, STDOUT_FILENO, STDERR_FILENO);
    const int error = posix_spawn(&pid_, path.c_str(), &actions, nullptr, argv.data(), envp.data());
    posix_spawn_file_actions_destroy(&actions);
    REQUIRE_MESSAGE(error == 0, "posix_spawn " << path << ": " << std::strerror(error));
  }

  ~Program() {
    if (pid_ > 0) {
      ::kill(pid_, SIGKILL);
      ::waitpid(pid_, nullptr, 0);
    }
  }

  Program(const Program&) = delete;
  Program& operator=(const Program&) = delete;

  // Waits for the exit and returns the exit code. Returns -1 when the
  // program does not exit within `timeout` or when a signal ends it.
  int Wait(seconds timeout = seconds(30)) {
    int status = 0;
    const bool exited = WaitFor([&] { return ::waitpid(pid_, &status, WNOHANG) == pid_; }, timeout,
                                std::chrono::milliseconds(20));
    if (!exited) return -1;
    pid_ = -1;
    return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
  }

  // Sends SIGTERM, then waits like Wait(). The background loops read the
  // shutdown flag at least every 100 ms (common/stop_wait.h), so a program
  // that needs longer than `timeout` to stop fails the test.
  int Stop(seconds timeout = seconds(20)) {
    ::kill(pid_, SIGTERM);
    return Wait(timeout);
  }

  // Ends the program with SIGKILL, so that it can do nothing before its end.
  void Kill() {
    ::kill(pid_, SIGKILL);
    ::waitpid(pid_, nullptr, 0);
    pid_ = -1;
  }

  std::string Log() const {
    std::ifstream file(log_file_);
    std::stringstream text;
    text << file.rdbuf();
    return text.str();
  }

 private:
  pid_t pid_ = -1;
  std::filesystem::path log_file_;
};

// A client of a listener that clients connect to: the single node and the
// proxy, with server.tls off.
std::unique_ptr<proto::VectorDBService::Stub> Client(const std::string& address) {
  return proto::VectorDBService::NewStub(
      grpc::CreateChannel(address, grpc::InsecureChannelCredentials()));
}

// A client of a cluster process, with the certificate of the test cluster.
std::unique_ptr<proto::VectorDBService::Stub> ClusterClient(const std::string& address) {
  return proto::VectorDBService::NewStub(ClusterTls()->MakeChannel(address));
}

// The paths of the five programs.
const std::vector<std::string> kPrograms = {GVDB_SINGLE_NODE_BIN, GVDB_COORDINATOR_BIN,
                                            GVDB_DATA_NODE_BIN, GVDB_QUERY_NODE_BIN,
                                            GVDB_PROXY_BIN};

// True when a TCP connection to `port` on this machine succeeds within 30 s.
bool Accepts(int port) {
  return WaitFor(
      [&] {
        const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
        REQUIRE(fd >= 0);
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = htons(static_cast<uint16_t>(port));
        const bool connected = ::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0;
        ::close(fd);
        return connected;
      },
      seconds(30), std::chrono::milliseconds(100));
}

// The API key of the admin role in WriteClusterConfig.
constexpr char kAdminKey[] = "programs-test-admin-key";

// The configuration of the cluster programs: the files of the test cluster
// certificate, and auth with one admin key. All programs read the same file,
// as in the Helm chart. The proxy checks the key, and the coordinator
// ignores server.auth.
std::filesystem::path WriteClusterConfig(const ScopedTempDir& dir) {
  const auto& files = ClusterTlsFiles();
  const auto path = dir / "cluster.yaml";
  std::ofstream(path) << "server:\n"
                      << "  auth:\n"
                      << "    enabled: true\n"
                      << "    roles:\n"
                      << "      - key: " << kAdminKey << "\n"
                      << "        role: admin\n"
                      << "        collections: [\"*\"]\n"
                      << "cluster:\n"
                      << "  internal_tls:\n"
                      << "    ca_cert_path: " << files.ca_cert_path << "\n"
                      << "    cert_path: " << files.cert_path << "\n"
                      << "    key_path: " << files.key_path << "\n";
  return path;
}

// True when `client` gets an answer to HealthCheck within 30 s.
bool Serves(proto::VectorDBService::Stub& client) {
  return WaitFor(
      [&] {
        grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() + seconds(1));
        proto::HealthCheckRequest req;
        proto::HealthCheckResponse resp;
        return client.HealthCheck(&ctx, req, &resp).ok();
      },
      seconds(30), std::chrono::milliseconds(100));
}

// True when the single node or the proxy at `address` serves.
bool Serves(const std::string& address) { return Serves(*Client(address)); }

// True when the cluster process at `address` serves a client with the
// certificate of the test cluster.
bool ServesCluster(const std::string& address) { return Serves(*ClusterClient(address)); }

// The status of one HealthCheck through `channel`.
grpc::StatusCode HealthCheck(const std::shared_ptr<grpc::Channel>& channel) {
  auto client = proto::VectorDBService::NewStub(channel);
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + seconds(5));
  proto::HealthCheckRequest req;
  proto::HealthCheckResponse resp;
  return client->HealthCheck(&ctx, req, &resp).error_code();
}

// A client context that sends `api_key` when it is not empty.
std::unique_ptr<grpc::ClientContext> NewContext(const std::string& api_key) {
  auto ctx = std::make_unique<grpc::ClientContext>();
  if (!api_key.empty()) ctx->AddMetadata("authorization", "Bearer " + api_key);
  return ctx;
}

grpc::Status CreateCollection(proto::VectorDBService::Stub& client, const std::string& name,
                              const std::string& api_key = "") {
  proto::CreateCollectionRequest req;
  req.set_collection_name(name);
  req.set_dimension(4);
  req.set_metric(proto::CreateCollectionRequest::L2);
  req.set_index_type(proto::CreateCollectionRequest::FLAT);
  proto::CreateCollectionResponse resp;
  return client.CreateCollection(NewContext(api_key).get(), req, &resp);
}

// The ids of a search for the ten nearest vectors to (1, 0, 0, 0). Empty when
// the search fails.
std::vector<uint64_t> Search(proto::VectorDBService::Stub& client, const std::string& name,
                             const std::string& api_key = "") {
  proto::SearchRequest req;
  req.set_collection_name(name);
  req.set_top_k(10);
  auto* query = req.mutable_query_vector();
  query->set_dimension(4);
  for (float value : {1.0f, 0.0f, 0.0f, 0.0f}) query->add_values(value);
  proto::SearchResponse resp;
  auto status = client.Search(NewContext(api_key).get(), req, &resp);
  INFO("Search: " << status.error_message());
  CHECK(status.ok());
  std::vector<uint64_t> ids;
  ids.reserve(resp.results_size());
  for (const auto& result : resp.results()) ids.push_back(result.id());
  return ids;
}

// Inserts the vectors (i, 0, 0, 0) with id i for i in 1..5, then checks
// that a search for (1, 0, 0, 0) finds id 1 first.
void InsertAndSearch(proto::VectorDBService::Stub& client, const std::string& name,
                     const std::string& api_key = "") {
  {
    proto::InsertRequest req;
    req.set_collection_name(name);
    for (int i = 1; i <= 5; ++i) {
      auto* vec = req.add_vectors();
      vec->set_id(i);
      auto* values = vec->mutable_vector();
      values->set_dimension(4);
      for (float value : {static_cast<float>(i), 0.0f, 0.0f, 0.0f}) values->add_values(value);
    }
    proto::InsertResponse resp;
    auto status = client.Insert(NewContext(api_key).get(), req, &resp);
    INFO("Insert: " << status.error_message());
    REQUIRE(status.ok());
    CHECK_EQ(resp.inserted_count(), 5);
  }
  CHECK_EQ(Search(client, name, api_key), std::vector<uint64_t>{1, 2, 3, 4, 5});
}

// The vector count of the collection `name` in ListCollections, or -1
// without an answer for it.
int64_t VectorCount(proto::VectorDBService::Stub& client, const std::string& name,
                    const std::string& api_key = "") {
  proto::ListCollectionsResponse resp;
  if (!client.ListCollections(NewContext(api_key).get(), {}, &resp).ok()) return -1;
  for (const auto& collection : resp.collections()) {
    if (collection.collection_name() == name) {
      return static_cast<int64_t>(collection.vector_count());
    }
  }
  return -1;
}

// Stops the program and checks that it exits with 0 after its last
// shutdown step.
void StopCleanly(Program& program, const std::string& name) {
  const int exit_code = program.Stop();
  INFO(name << " log:\n" << program.Log());
  CHECK_EQ(exit_code, 0);
  CHECK_NE(program.Log().find("Received a shutdown signal"), std::string::npos);
  CHECK_NE(program.Log().find("Shutdown complete. Goodbye!"), std::string::npos);
  // The final flush of the logger at exit finds its thread pool.
  CHECK_EQ(program.Log().find("thread pool doesn't exist anymore"), std::string::npos);
}

}  // namespace

TEST_CASE(
    "Every server program exits with 0 after --help and with 1 after an unknown flag or a bad "
    "value") {
  ScopedTempDir dir("gvdb_programs");
  for (const auto& path : kPrograms) {
    CAPTURE(path);
    Program help(path, {"--help"}, dir / "help.log");
    CHECK_EQ(help.Wait(), 0);
    CHECK_NE(help.Log().find("Usage: "), std::string::npos);

    Program unknown(path, {"--no-such-flag"}, dir / "unknown.log");
    CHECK_EQ(unknown.Wait(), 1);
    CHECK_NE(unknown.Log().find("Unknown argument: --no-such-flag"), std::string::npos);

    Program not_a_number(path, {"--node-id", "abc"}, dir / "not_a_number.log");
    CHECK_EQ(not_a_number.Wait(), 1);
    CHECK_NE(not_a_number.Log().find("Invalid value for --node-id: abc is not an integer"),
             std::string::npos);
  }
}

// A --config file that does not load stops the program. Running with the
// defaults instead would turn off what the file asks for, such as auth.
TEST_CASE("Every server program with --config exits with 1 when the file does not load") {
  ScopedTempDir dir("gvdb_programs_config");
  const auto config = dir.path() / "broken.yaml";
  {
    std::ofstream out(config);
    out << "server: [not closed\n";
  }
  for (const auto& path : kPrograms) {
    CAPTURE(path);
    std::vector<std::string> args = {"--config", config.string(), "--data-dir",
                                     (dir.path() / "data").string()};
    // The proxy needs a coordinator address before it reads the file. It
    // never connects to this one.
    if (path == GVDB_PROXY_BIN) args.insert(args.end(), {"--coordinators", "127.0.0.1:1"});
    Program program(path, args, dir / "broken.log");
    const int exit_code = program.Wait();
    INFO(program.Log());
    CHECK_EQ(exit_code, 1);
    CHECK_NE(program.Log().find("Failed to load config"), std::string::npos);
  }
}

// TLS that cannot load its files stops the program. It never falls back to
// plaintext. The coordinator serves only the cluster, so server.tls does not
// apply to it.
TEST_CASE("Every server program with TLS exits with 1 when a TLS file is missing") {
  ScopedTempDir dir("gvdb_programs_tls");
  const auto config = dir.path() / "tls.yaml";
  {
    std::ofstream out(config);
    out << "server:\n  tls:\n    enabled: true\n    cert_path: "
        << (dir.path() / "missing.crt").string()
        << "\n    key_path: " << (dir.path() / "missing.key").string() << "\n";
  }
  for (const std::string path : {GVDB_SINGLE_NODE_BIN, GVDB_PROXY_BIN}) {
    CAPTURE(path);
    std::vector<std::string> args = {"--config", config.string(), "--data-dir",
                                     (dir.path() / "data").string()};
    // The proxy needs a coordinator address before it reads the file. It
    // never connects to this one.
    if (path == GVDB_PROXY_BIN) args.insert(args.end(), {"--coordinators", "127.0.0.1:1"});
    Program program(path, args, dir / "tls.log");
    const int exit_code = program.Wait();
    INFO(program.Log());
    CHECK_EQ(exit_code, 1);
    CHECK_NE(program.Log().find("Invalid TLS configuration"), std::string::npos);
  }
}

// A cluster program does not start without the cluster certificate: it
// never serves or connects in plaintext.
TEST_CASE("Every cluster program exits with 1 without a complete cluster certificate") {
  ScopedTempDir dir("gvdb_programs_internal_tls");
  const auto& files = ClusterTlsFiles();
  const auto missing_key = dir.path() / "missing-key.yaml";
  std::ofstream(missing_key) << "cluster:\n"
                             << "  internal_tls:\n"
                             << "    ca_cert_path: " << files.ca_cert_path << "\n"
                             << "    cert_path: " << files.cert_path << "\n"
                             << "    key_path: " << (dir.path() / "missing.key").string() << "\n";

  struct Row {
    const char* name;
    std::vector<std::string> config_args;
    std::string error;
  };
  const Row rows[] = {
      {"no configuration file", {}, "cluster.internal_tls.ca_cert_path is not set"},
      {"a key file that does not exist",
       {"--config", missing_key.string()},
       "cluster.internal_tls.key_path (" + (dir.path() / "missing.key").string() + "): "},
  };
  for (const auto& row : rows) {
    for (const std::string path :
         {GVDB_COORDINATOR_BIN, GVDB_DATA_NODE_BIN, GVDB_QUERY_NODE_BIN, GVDB_PROXY_BIN}) {
      CAPTURE(std::string(row.name));
      CAPTURE(path);
      std::vector<std::string> args = row.config_args;
      args.insert(args.end(), {"--data-dir", (dir.path() / "data").string()});
      if (path == GVDB_PROXY_BIN) args.insert(args.end(), {"--coordinators", "127.0.0.1:1"});
      Program program(path, args, dir / "internal_tls.log");
      const int exit_code = program.Wait();
      INFO(program.Log());
      CHECK_EQ(exit_code, 1);
      CHECK_NE(program.Log().find("Invalid internal TLS configuration: " + row.error),
               std::string::npos);
    }
  }
}

// No segment of these tests is full, so the vectors are only in the log of a
// growing segment when a program ends.
TEST_CASE("The single node with tiered storage keeps its vectors over a SIGTERM and a SIGKILL") {
  ScopedTempDir dir("gvdb_single_node");
  const auto config_file = dir / "gvdb.yaml";
  std::ofstream(config_file) << "storage:\n"
                             << "  object_store:\n"
                             << "    type: filesystem\n"
                             << "    bucket: " << (dir / "objects").string() << "\n";
  std::filesystem::create_directories(dir / "objects");
  const int port = FreePort();

  const std::vector<std::string> args = {
      "--config",   config_file.string(),    "--port",    std::to_string(port),
      "--data-dir", (dir / "data").string(), "--node-id", "1"};

  {
    Program single_node(GVDB_SINGLE_NODE_BIN, args, dir / "first_start.log");
    INFO("single node log:\n" << single_node.Log());
    REQUIRE(Serves(LocalAddress(port)));
    {
      auto client = Client(LocalAddress(port));
      auto status = CreateCollection(*client, "smoke");
      INFO("CreateCollection: " << status.error_message());
      REQUIRE(status.ok());
      InsertAndSearch(*client, "smoke");
      CHECK_EQ(VectorCount(*client, "smoke"), 5);
    }
    // The client channel is closed here. A server shutdown waits for every
    // open channel to answer its GOAWAY, which an idle channel can delay.
    StopCleanly(single_node, "single node");
  }
  {
    Program single_node(GVDB_SINGLE_NODE_BIN, args, dir / "after_sigterm.log");
    REQUIRE(Serves(LocalAddress(port)));
    auto client = Client(LocalAddress(port));
    INFO("single node log:\n" << single_node.Log());
    CHECK_EQ(Search(*client, "smoke"), std::vector<uint64_t>{1, 2, 3, 4, 5});

    proto::DeleteRequest req;
    req.set_collection_name("smoke");
    req.add_ids(2);
    proto::DeleteResponse resp;
    REQUIRE(client->Delete(NewContext("").get(), req, &resp).ok());
    single_node.Kill();
  }
  Program single_node(GVDB_SINGLE_NODE_BIN, args, dir / "after_sigkill.log");
  REQUIRE(Serves(LocalAddress(port)));
  auto client = Client(LocalAddress(port));
  INFO("single node log:\n" << single_node.Log());
  CHECK_EQ(Search(*client, "smoke"), std::vector<uint64_t>{1, 3, 4, 5});
}

TEST_CASE("The single node takes its address and its metrics port from the configuration") {
  ScopedTempDir dir("gvdb_single_node_config");
  const int port = FreePort();
  const int metrics_port = FreePort();
  const auto config_file = dir / "gvdb.yaml";
  std::ofstream(config_file) << "server:\n"
                             << "  bind_address: 127.0.0.1\n"
                             << "  grpc_port: " << port << "\n"
                             << "  metrics_port: " << metrics_port << "\n"
                             << "storage:\n"
                             << "  data_dir: " << (dir / "data").string() << "\n";
  Program single_node(GVDB_SINGLE_NODE_BIN, {"--config", config_file.string()},
                      dir / "single_node.log");
  INFO("single node log:\n" << single_node.Log());
  CHECK(Serves(LocalAddress(port)));
  CHECK(Accepts(metrics_port));
  CHECK(single_node.Log().contains("gRPC Service: " + LocalAddress(port)));
}

TEST_CASE("The coordinator uses the Raft timeouts of its configuration") {
  ScopedTempDir dir("gvdb_coordinator_raft");
  const auto config_file = WriteClusterConfig(dir);
  std::ofstream(config_file, std::ios::app) << "consensus:\n"
                                            << "  election_timeout_ms: 700\n"
                                            << "  heartbeat_interval_ms: 300\n";
  const std::string raft_address = LocalAddress(FreePort());
  Program coordinator(GVDB_COORDINATOR_BIN,
                      {"--config", config_file.string(), "--data-dir", (dir / "data").string(),
                       "--bind-address", LocalAddress(FreePort()), "--raft-address", raft_address,
                       "--raft-peers", "1:" + raft_address},
                      dir / "coordinator.log");
  CHECK(WaitFor(
      [&] {
        return coordinator.Log().contains("election_timeout_ms=700, heartbeat_interval_ms=300");
      },
      seconds(30), std::chrono::milliseconds(50)));
  INFO("coordinator log:\n" << coordinator.Log());
}

// The console and the log file of each program follow the logging block.
TEST_CASE("Every server program uses the logging block of its configuration") {
  ScopedTempDir dir("gvdb_programs_logging");
  const auto& files = ClusterTlsFiles();
  for (const auto& path : kPrograms) {
    CAPTURE(path);
    const std::string name = std::filesystem::path(path).filename().string();
    const auto log_file = dir / (name + "-configured.log");
    const auto config_file = dir / (name + ".yaml");
    std::ofstream(config_file) << "logging:\n"
                               << "  console_enabled: false\n"
                               << "  file_path: " << log_file.string() << "\n"
                               << "cluster:\n"
                               << "  internal_tls:\n"
                               << "    ca_cert_path: " << files.ca_cert_path << "\n"
                               << "    cert_path: " << files.cert_path << "\n"
                               << "    key_path: " << files.key_path << "\n";
    std::vector<std::string> args = {"--config", config_file.string(), "--data-dir",
                                     (dir / name).string()};
    if (path == GVDB_SINGLE_NODE_BIN) {
      args.insert(args.end(), {"--port", std::to_string(FreePort())});
    } else {
      args.insert(args.end(), {"--bind-address", LocalAddress(FreePort())});
    }
    if (path == GVDB_PROXY_BIN) args.insert(args.end(), {"--coordinators", "127.0.0.1:1"});
    Program program(path, args, dir / (name + "-console.log"));
    // The banner is not a log line, so it is on the console.
    CHECK(WaitFor([&] { return program.Log().contains("Press Ctrl+C"); }, seconds(30),
                  std::chrono::milliseconds(50)));
    INFO("console:\n" << program.Log());
    CHECK(std::filesystem::exists(log_file));
    CHECK_FALSE(program.Log().contains("[info]"));
  }
}

// The proxy sends writes to the data nodes and reads to the query nodes,
// which search the data nodes, as in the Helm chart. Auth is on in the
// configuration of every program: the proxy checks the API key of the
// client, and the coordinator still serves the heartbeats and the calls of
// the other cluster processes.
TEST_CASE("A coordinator, a data node, a query node and a proxy serve a collection") {
  ScopedTempDir dir("gvdb_cluster");
  const std::string config = WriteClusterConfig(dir).string();
  const std::string coordinator_address = LocalAddress(FreePort());
  const std::string data_node_address = LocalAddress(FreePort());
  const std::string query_node_address = LocalAddress(FreePort());
  const std::string proxy_address = LocalAddress(FreePort());

  Program coordinator(GVDB_COORDINATOR_BIN,
                      {"--single-node", "--bind-address", coordinator_address, "--data-dir",
                       (dir / "coordinator").string(), "--config", config},
                      dir / "coordinator.log");
  REQUIRE(ServesCluster(coordinator_address));
  const std::vector<std::string> data_node_args = {"--node-id",
                                                   "101",
                                                   "--bind-address",
                                                   data_node_address,
                                                   "--coordinator",
                                                   coordinator_address,
                                                   "--data-dir",
                                                   (dir / "data_node").string(),
                                                   "--drain-wait-seconds",
                                                   "1",
                                                   "--config",
                                                   config};
  auto data_node =
      std::make_unique<Program>(GVDB_DATA_NODE_BIN, data_node_args, dir / "data_node.log");
  Program query_node(
      GVDB_QUERY_NODE_BIN,
      {"--node-id", "201", "--bind-address", query_node_address, "--coordinator",
       coordinator_address, "--data-dir", (dir / "query_node").string(), "--config", config},
      dir / "query_node.log");
  Program proxy(
      GVDB_PROXY_BIN,
      {"--bind-address", proxy_address, "--coordinators", coordinator_address, "--query-nodes",
       query_node_address, "--data-dir", (dir / "proxy").string(), "--config", config},
      dir / "proxy.log");
  REQUIRE(ServesCluster(data_node_address));
  REQUIRE(ServesCluster(query_node_address));
  REQUIRE(Serves(proxy_address));

  // The coordinator, the data node and the query node serve only cluster
  // processes: a plaintext client and a client of another CA get no answer.
  {
    auto foreign = rpc::InternalTls::Create(ForeignClusterTlsFiles());
    REQUIRE(foreign.ok());
    for (const auto& address : {coordinator_address, data_node_address, query_node_address}) {
      CAPTURE(address);
      CHECK(HealthCheck(grpc::CreateChannel(address, grpc::InsecureChannelCredentials())) ==
            grpc::StatusCode::UNAVAILABLE);
      CHECK(HealthCheck((*foreign)->MakeChannel(address)) == grpc::StatusCode::UNAVAILABLE);
    }
  }

  {
    INFO("coordinator log:\n" << coordinator.Log() << "\ndata node log:\n" << data_node->Log());
    auto client = Client(proxy_address);
    // The coordinator places shards only on data nodes that sent a
    // heartbeat, so the first calls can fail.
    grpc::Status status;
    CHECK(WaitFor([&] { return (status = CreateCollection(*client, "smoke", kAdminKey)).ok(); },
                  seconds(30), std::chrono::milliseconds(200)));
    INFO("CreateCollection: " << status.error_message());
    REQUIRE(status.ok());
    InsertAndSearch(*client, "smoke", kAdminKey);
    // The coordinator gets the count with the next heartbeat of the data
    // node, which sends one every 10 s.
    CHECK(WaitFor([&] { return VectorCount(*client, "smoke", kAdminKey) == 5; }, seconds(30),
                  std::chrono::milliseconds(200)));

    // The proxy refuses a client without a key.
    CHECK_EQ(CreateCollection(*client, "no_key").error_code(), grpc::StatusCode::UNAUTHENTICATED);
    CHECK_NE(coordinator.Log().find("server.auth is ignored"), std::string::npos);

    // The data node ends without a warning and starts again.
    data_node->Kill();
    data_node =
        std::make_unique<Program>(GVDB_DATA_NODE_BIN, data_node_args, dir / "data_node_2.log");
    REQUIRE(ServesCluster(data_node_address));
    INFO("data node log after the kill:\n" << data_node->Log());
    std::vector<uint64_t> ids;
    CHECK(WaitFor(
        [&] {
          // The other programs can need a moment to connect again.
          proto::GetRequest req;
          req.set_collection_name("smoke");
          req.add_ids(1);
          proto::GetResponse resp;
          return client->Get(NewContext(kAdminKey).get(), req, &resp).ok();
        },
        seconds(30), std::chrono::milliseconds(200)));
    CHECK_EQ(Search(*client, "smoke", kAdminKey), std::vector<uint64_t>{1, 2, 3, 4, 5});
  }

  // Clients first: a program waits for the open channels of its clients
  // when it shuts down.
  StopCleanly(proxy, "proxy");
  StopCleanly(query_node, "query node");
  StopCleanly(*data_node, "data node");
  StopCleanly(coordinator, "coordinator");
}

}  // namespace gvdb::test
