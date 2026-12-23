// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include <doctest/doctest.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

#include "cluster/coordinator/raft_peer_client.h"
#include "consensus/raft_node.h"
#include "consensus/timestamp_oracle.h"
#include "core/types.h"
#include "support/cluster_tls.h"
#include "support/temp_dir.h"
#include "support/wait.h"

namespace {

using namespace gvdb;
using namespace gvdb::consensus;

// ============================================================================
// TimestampOracle Tests
// ============================================================================

class TimestampOracleTest {
 public:
  TimestampOracleTest() { tso_ = std::make_unique<TimestampOracle>(); }

  std::unique_ptr<TimestampOracle> tso_;
};

TEST_CASE_FIXTURE(TimestampOracleTest, "MonotonicIncrease") {
  core::Timestamp ts1 = tso_->GetTimestamp();
  core::Timestamp ts2 = tso_->GetTimestamp();
  core::Timestamp ts3 = tso_->GetTimestamp();

  CHECK_LT(ts1, ts2);
  CHECK_LT(ts2, ts3);
}

// ============================================================================
// Raft Peer Parsing Tests
// ============================================================================

TEST_CASE("ParseRaftPeerSpec") {
  struct Row {
    const char* spec;
    bool ok;
    int id;
    const char* endpoint;
  };
  const std::vector<Row> rows = {
      {"2:gvdb-coordinator-1.svc.cluster.local:8300", true, 2,
       "gvdb-coordinator-1.svc.cluster.local:8300"},
      {"3:localhost:9002", true, 3, "localhost:9002"},
      {"  2:host:8300  ", true, 2, "host:8300"},  // surrounding whitespace is trimmed
      {":localhost:9000", false, 0, ""},          // missing id
      {"abc:localhost:9000", false, 0, ""},       // non-integer id
      {"0:localhost:9000", false, 0, ""},         // zero id
      {"-1:localhost:9000", false, 0, ""},        // negative id
      {"1:localhost", false, 0, ""},              // endpoint without port
      {"1:", false, 0, ""},                       // empty endpoint
      {"1:host:", false, 0, ""},                  // trailing colon with empty port
      {"just-a-name", false, 0, ""},              // no colon at all
      {"1:my host:8300", false, 0, ""},           // whitespace inside the endpoint
  };
  for (const Row& row : rows) {
    CAPTURE(row.spec);
    auto p = ParseRaftPeerSpec(row.spec);
    REQUIRE_EQ(p.ok(), row.ok);
    if (row.ok) {
      CHECK_EQ(p->id, row.id);
      CHECK_EQ(p->endpoint, row.endpoint);
    }
  }
}

TEST_CASE("ParseRaftPeers") {
  const std::vector<std::string> three = {"1:host1:8300", "2:host2:8300", "3:host3:8300"};
  struct Row {
    const char* name;
    int self_id;
    std::vector<std::string> peers;
    bool ok;
    size_t peer_count;  // checked only when ok
  };
  const std::vector<Row> rows = {
      {"self present", 2, three, true, 3},
      {"self missing from the declared peers", 99, three, false, 0},
      {"duplicate peer ids", 1, {"1:host1:8300", "1:host2:8300", "3:host3:8300"}, false, 0},
      {"parser error", 1, {"bogus"}, false, 0},
      // A group of one node needs no declared peers.
      {"empty peers", 1, {}, true, 0},
  };
  for (const Row& row : rows) {
    CAPTURE(row.name);
    auto peers = ParseRaftPeers(row.self_id, row.peers);
    REQUIRE_EQ(peers.ok(), row.ok);
    if (row.ok) CHECK_EQ(peers->size(), row.peer_count);
  }
}

// ============================================================================
// RaftNode Tests
// ============================================================================

// A Raft group with one node.
class RaftNodeTest {
 public:
  RaftNodeTest() { Create(); }

  void Create() {
    RaftConfig config;
    config.node_id = 1;
    config.data_dir = (data_dir_ / "raft").string();
    auto created = RaftNode::Create(config, cluster::MakeRaftTls(test::ClusterTls()));
    REQUIRE(created.ok());
    node_ = std::move(*created);
  }

  // Starts the node and waits until it leads. Returns its term.
  uint64_t Lead() {
    REQUIRE(node_->Start().ok());
    REQUIRE(test::WaitFor([&] { return node_->IsLeader(); }, std::chrono::seconds(10)));
    const auto term = node_->LeaderTerm();
    REQUIRE(term.has_value());
    return *term;
  }

  // Declared first, so the folder is removed after the node.
  test::ScopedTempDir data_dir_{"gvdb_raft_node_test"};
  std::unique_ptr<RaftNode> node_;
};

TEST_CASE_FIXTURE(RaftNodeTest, "StartShutdown") {
  CHECK_FALSE(node_->IsRunning());

  auto start_status = node_->Start();
  CHECK(start_status.ok());
  CHECK(node_->IsRunning());

  auto shutdown_status = node_->Shutdown();
  CHECK(shutdown_status.ok());
  CHECK_FALSE(node_->IsRunning());
}

TEST_CASE_FIXTURE(RaftNodeTest, "The only node of a group leads it") {
  CHECK_FALSE(node_->LeaderTerm().has_value());
  const uint64_t term = Lead();
  CHECK_GT(term, 0);
  CHECK_EQ(node_->GetCurrentTerm(), term);
  CHECK_EQ(node_->GetLeaderId(), 1);
  const auto members = node_->GetClusterMembership();
  REQUIRE_EQ(members.size(), 1);
  CHECK_EQ(members[0].node_id, 1);
}

TEST_CASE_FIXTURE(RaftNodeTest, "The document of a group stays after a restart") {
  const uint64_t term = Lead();
  CHECK_EQ(node_->Read(term).value(), "");
  CHECK(node_->Write(term, "first").ok());
  CHECK(node_->Write(term, "second").ok());
  CHECK_EQ(node_->Read(term).value(), "second");

  // The document of an older leader is in the log and not in a snapshot.
  REQUIRE(node_->Shutdown().ok());
  Create();
  const uint64_t next_term = Lead();
  CHECK_GT(next_term, term);
  CHECK_EQ(node_->Read(next_term).value(), "second");
}

TEST_CASE_FIXTURE(RaftNodeTest, "The document stays after Raft deletes the old log entries") {
  const uint64_t term = Lead();
  // Raft makes a snapshot every 100 entries and keeps the last 100 entries.
  for (int i = 0; i < 350; ++i) REQUIRE(node_->Write(term, "document " + std::to_string(i)).ok());
  REQUIRE(node_->Shutdown().ok());
  CHECK(std::filesystem::exists(data_dir_ / "raft" / "snapshot"));

  Create();
  CHECK_EQ(node_->Read(Lead()).value(), "document 349");
}

TEST_CASE_FIXTURE(RaftNodeTest, "Only the leader of the term changes the document") {
  CHECK_EQ(node_->Write(1, "too early").code(), absl::StatusCode::kUnavailable);
  const uint64_t term = Lead();
  REQUIRE(node_->Write(term, "document").ok());
  CHECK_EQ(node_->Write(term + 1, "other").code(), absl::StatusCode::kUnavailable);
  CHECK_EQ(node_->Read(term + 1).status().code(), absl::StatusCode::kUnavailable);
  CHECK_EQ(node_->Write(term, "").code(), absl::StatusCode::kInvalidArgument);
  CHECK_EQ(node_->Read(term).value(), "document");
}

TEST_CASE_FIXTURE(RaftNodeTest, "TimestampOracleAccess") {
  REQUIRE(node_->Start().ok());

  auto* tso = node_->GetTimestampOracle();
  REQUIRE_NE(tso, nullptr);

  core::Timestamp ts1 = tso->GetTimestamp();
  core::Timestamp ts2 = tso->GetTimestamp();

  CHECK_LT(ts1, ts2);
}

TEST_CASE("RaftNode Start fails when coordinator gRPC peers are set without a peer client") {
  gvdb::test::ScopedTempDir dir("raft_no_peer_client");
  RaftConfig config;
  config.node_id = 1;
  config.peers = {"1:127.0.0.1:1"};
  config.coordinator_grpc_peers = {"127.0.0.1:1"};
  config.data_dir = dir.str();

  auto node = RaftNode::Create(config, cluster::MakeRaftTls(gvdb::test::ClusterTls()));
  REQUIRE(node.ok());
  auto status = (*node)->Start();
  CHECK_EQ(status.code(), absl::StatusCode::kInvalidArgument);
  CHECK_FALSE((*node)->IsRunning());
}

TEST_CASE("RaftNode::Create refuses an election timeout that is not above the heartbeat interval") {
  const RaftTls tls = cluster::MakeRaftTls(gvdb::test::ClusterTls());
  RaftConfig config;
  config.node_id = 1;
  CHECK(RaftNode::Create(config, tls).ok());
  config.heartbeat_interval_ms = config.election_timeout_ms;
  CHECK_EQ(RaftNode::Create(config, tls).status().code(), absl::StatusCode::kInvalidArgument);
  config.heartbeat_interval_ms = 0;
  CHECK_EQ(RaftNode::Create(config, tls).status().code(), absl::StatusCode::kInvalidArgument);
}

TEST_CASE("RaftNode::Create refuses a node without TLS or without an id") {
  const RaftTls tls = cluster::MakeRaftTls(gvdb::test::ClusterTls());
  RaftConfig config;
  config.node_id = 1;

  CHECK_EQ(RaftNode::Create(config, {}).status().code(), absl::StatusCode::kInvalidArgument);
  auto server_only = RaftNode::Create(
      config, {.new_server_context = tls.new_server_context, .new_client_context = nullptr});
  CHECK_EQ(server_only.status().code(), absl::StatusCode::kInvalidArgument);
  CHECK(RaftNode::Create(config, tls).ok());
  config.node_id = 0;
  CHECK_EQ(RaftNode::Create(config, tls).status().code(), absl::StatusCode::kInvalidArgument);
}

}  // namespace
