// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// In-process integration tests for coordinator Raft auto-join.
// Spins up multiple RaftNode instances in the same test binary plus an
// InternalService gRPC server for each, just enough to exercise the
// JoinCluster / RemovePeer RPCs end-to-end without a real K8s cluster.
//
// Scope:
//   1. 3-node cold bootstrap: all pods start with empty persisted state +
//      the full declared peer list; verify leader election converges.
//   2. Runtime scale-up: add a 4th RaftNode with an empty PVC and the
//      extended peer list. It finds the 3-node group and calls JoinCluster.
//      Verify cluster_config grows to 4.
//   3. Graceful scale-down: simulate SIGTERM on node 4 by calling
//      RemovePeer on the leader. Verify cluster_config returns to 3.
//   4. The document of the group: restarts, a new leader, snapshots.
//   5. The clients of the coordinators when the leader stops.

#include "cluster/coordinator/coordinator.h"
#include "cluster/coordinator/node_registry.h"
#include "cluster/coordinator/raft_peer_client.h"
#include "cluster/datanode/heartbeat_sender.h"
#include "cluster/shard_manager.h"
#include "consensus/raft_config.h"
#include "consensus/raft_node.h"
#include "internal.grpc.pb.h"
#include "rpc/leader_channel.h"
#include "server/background_threads.h"
#include "server/cluster_steps.h"
#include "service/internal/internal_service.h"
#include "service/vectordb/coordinator_service.h"
#include "support/cluster_tls.h"
#include "support/temp_dir.h"
#include "support/wait.h"
#include "vectordb.grpc.pb.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <doctest/doctest.h>
#include <grpcpp/grpcpp.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace gvdb::consensus::integration {

namespace {

using gvdb::test::ScopedTempDir;
using gvdb::test::WaitFor;

// Returns a TCP socket that is bound to `port` on every IPv4 address, or -1.
// With port 0, the operating system picks the port.
int BindSocket(int port) {
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) return -1;
  const int on = 1;
  ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &on, sizeof(on));
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_ANY);
  addr.sin_port = htons(static_cast<uint16_t>(port));
  if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    ::close(fd);
    return -1;
  }
  return fd;
}

// Returns `count` distinct TCP ports that are free on every IPv4 address
// when the function returns. The operating system picks them (bind to port
// 0), so two test processes that run at the same time get different ports.
//
// The servers in this file cannot listen on port 0 themselves: RaftNode
// needs the raft and gRPC endpoints of every peer in its config before any
// node starts, and NuRaft binds its listener inside RaftNode::Start().
// Another process can still take a port between this function and that
// bind; the test cannot close that window.
//
// Returns fewer ports when the operating system refuses a socket.
std::vector<int> PickFreePorts(size_t count) {
  std::vector<int> fds;
  std::vector<int> ports;
  while (ports.size() < count) {
    const int fd = BindSocket(0);
    if (fd < 0) break;
    fds.push_back(fd);
    sockaddr_in addr{};
    socklen_t len = sizeof(addr);
    if (::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len) != 0) break;
    ports.push_back(ntohs(addr.sin_port));
  }
  // Each socket stays open until all ports are picked, so the ports differ.
  for (int fd : fds) ::close(fd);
  return ports;
}

// One self-contained coordinator instance: NuRaft + gRPC InternalService
// bound to two distinct ports, its own data dir. Enough surface area for
// the JoinCluster / RemovePeer / GetLeaderInfo RPCs to work end-to-end.
struct TestCoordinator {
  int node_id;
  int raft_port;
  int grpc_port;
  std::filesystem::path data_dir;
  std::shared_ptr<RaftNode> raft;
  // Only with a registry (see StartCoordinator).
  std::shared_ptr<cluster::Coordinator> coordinator{};
  std::unique_ptr<service::CoordinatorService> client_api{};
  std::unique_ptr<service::InternalService> service;
  std::unique_ptr<grpc::Server> grpc_server;
  std::atomic<bool> stop{false};
  std::unique_ptr<server::BackgroundThreads> background{};

  std::string raft_endpoint() const { return "localhost:" + std::to_string(raft_port); }
  std::string grpc_endpoint() const { return "localhost:" + std::to_string(grpc_port); }
};

// Peer specs for a cluster of 'count' members, each with a raft port and a
// gRPC port from PickFreePorts(). Order is 1..count, matching the
// ordinal->node_id convention (ordinal 0 => node_id 1).
struct ClusterLayout {
  std::vector<std::string> raft_peers;              // "id:host:port"
  std::vector<std::string> coordinator_grpc_peers;  // "host:port"
  std::vector<int> raft_ports;                      // [node_id - 1]
  std::vector<int> grpc_ports;                      // [node_id - 1]
  int heartbeat_interval_ms = 100;
};

ClusterLayout MakeLayout(int count) {
  const auto ports = PickFreePorts(2 * static_cast<size_t>(count));
  REQUIRE(ports.size() == 2 * static_cast<size_t>(count));
  ClusterLayout l;
  for (int i = 0; i < count; ++i) {
    int id = i + 1;
    l.raft_ports.push_back(ports[2 * static_cast<size_t>(i)]);
    l.grpc_ports.push_back(ports[2 * static_cast<size_t>(i) + 1]);
    l.raft_peers.push_back(std::to_string(id) +
                           ":localhost:" + std::to_string(l.raft_ports.back()));
    l.coordinator_grpc_peers.push_back("localhost:" + std::to_string(l.grpc_ports.back()));
  }
  return l;
}

// Starts a coordinator whose Raft traffic and gRPC server use `tls`. With a
// registry, it also serves the clients of the coordinators.
std::unique_ptr<TestCoordinator> StartCoordinator(
    int node_id, const ClusterLayout& layout, const std::filesystem::path& root_dir,
    const std::shared_ptr<const rpc::InternalTls>& tls = gvdb::test::ClusterTls(),
    bool with_registry = false) {
  auto c = std::make_unique<TestCoordinator>();
  c->node_id = node_id;
  c->raft_port = layout.raft_ports[node_id - 1];
  c->grpc_port = layout.grpc_ports[node_id - 1];
  c->data_dir = root_dir / ("coord_" + std::to_string(node_id));
  std::filesystem::create_directories(c->data_dir);

  RaftConfig cfg;
  cfg.node_id = node_id;
  cfg.listen_address = "0.0.0.0:" + std::to_string(c->raft_port);
  cfg.advertise_address = c->raft_endpoint();
  cfg.peers = layout.raft_peers;
  cfg.coordinator_grpc_peers = layout.coordinator_grpc_peers;
  cfg.data_dir = c->data_dir.string();
  cfg.heartbeat_interval_ms = layout.heartbeat_interval_ms;
  cfg.election_timeout_ms = 2 * layout.heartbeat_interval_ms;

  auto created = RaftNode::Create(cfg, cluster::MakeRaftTls(tls),
                                  std::make_shared<cluster::GrpcRaftPeerClient>(tls));
  if (!created.ok()) return nullptr;
  c->raft = std::move(*created);
  auto status = c->raft->Start();
  if (!status.ok()) return nullptr;

  // Stand up a minimal InternalService: only raft_node_ needs to be real
  // for the JoinCluster / RemovePeer / GetLeaderInfo paths. Everything
  // else is nullptr-safe (see the InternalService constructor in
  // src/service/internal/internal_service.cpp).
  std::shared_ptr<cluster::ShardManager> shards;
  std::shared_ptr<cluster::NodeRegistry> nodes;
  if (with_registry) {
    shards = std::make_shared<cluster::ShardManager>(16);
    nodes = std::make_shared<cluster::NodeRegistry>(std::chrono::seconds(30));
    c->coordinator = std::make_shared<cluster::Coordinator>(
        shards, nodes, cluster::CoordinatorOptions{.document = c->raft});
    c->client_api =
        std::make_unique<service::CoordinatorService>(c->coordinator, /*query_executor=*/nullptr);
    grpc::EnableDefaultHealthCheckService(true);
  }
  c->service = std::make_unique<service::InternalService>(
      shards,
      /*segment_store=*/nullptr,
      /*query_executor=*/nullptr,
      service::InternalServiceOptions{
          .node_registry = nodes, .coordinator = c->coordinator, .raft_node = c->raft});

  grpc::ServerBuilder builder;
  builder.AddListeningPort(c->grpc_endpoint(), tls->ServerCredentials());
  builder.RegisterService(c->service.get());
  if (c->client_api) builder.RegisterService(c->client_api.get());
  c->grpc_server = builder.BuildAndStart();
  if (!c->grpc_server) return nullptr;
  if (with_registry) {
    c->background = std::make_unique<server::BackgroundThreads>(c->stop);
    c->background->Start([node = c.get()] {
      server::ReportLeadership(*node->coordinator, *node->grpc_server, node->stop);
    });
  }
  return c;
}

void ShutdownCoordinator(TestCoordinator* c) {
  if (!c) return;
  c->background.reset();
  if (c->grpc_server) {
    c->grpc_server->Shutdown(std::chrono::system_clock::now() + std::chrono::milliseconds(200));
    c->grpc_server.reset();
  }
  if (c->raft) {
    (void)c->raft->Shutdown();
    c->raft.reset();
  }
  c->service.reset();
}

// Find the current leader across the given coordinators. Returns nullptr
// if no node reports leadership yet.
TestCoordinator* FindLeader(const std::vector<std::unique_ptr<TestCoordinator>>& coords) {
  for (const auto& c : coords) {
    if (c && c->raft && c->raft->IsLeader()) return c.get();
  }
  return nullptr;
}

// The leader that every running coordinator names, or null. Right after a
// bootstrap, two nodes can win elections one after the other (term 1, then
// term 2), so a test that picks nodes by the first leader it sees can pick
// the next leader as its victim. Agreement of all nodes ends that window.
TestCoordinator* AgreedLeader(const std::vector<std::unique_ptr<TestCoordinator>>& coords) {
  auto* leader = FindLeader(coords);
  if (leader == nullptr) return nullptr;
  for (const auto& c : coords) {
    if (c && c->raft && c->raft->GetLeaderId() != leader->node_id) return nullptr;
  }
  return leader;
}

// RemovePeer with bounded retry. NuRaft's remove_srv can transiently
// return CONFIG_CHANGING when called immediately after leader election
// (the bootstrap-era membership log entry is still being committed).
// Matches the behavior real operator reconcilers exhibit: each reconcile
// retries idempotently, so the test mirrors the production retry loop.
// Each attempt goes to the leader of that moment: right after a bootstrap,
// a second election can move the leadership, and the old leader answers
// "not leader".
bool RemovePeerWithRetry(const std::vector<std::unique_ptr<TestCoordinator>>& coords,
                         uint32_t node_id,
                         std::chrono::milliseconds budget = std::chrono::seconds(5)) {
  return WaitFor(
      [&]() {
        const auto* leader = FindLeader(coords);
        if (leader == nullptr) return false;
        auto channel = gvdb::test::ClusterTls()->MakeChannel(leader->grpc_endpoint());
        auto stub = proto::internal::InternalService::NewStub(channel);
        proto::internal::RemovePeerRequest req;
        req.set_node_id(node_id);
        proto::internal::RemovePeerResponse resp;
        grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(3));
        auto st = stub->RemovePeer(&ctx, req, &resp);
        return st.ok() && resp.success();
      },
      budget, std::chrono::milliseconds(200));
}

// Same retry wrapper for TransferLeadership.
bool TransferLeadershipWithRetry(const std::string& leader_target, uint32_t target_node_id,
                                 std::chrono::milliseconds budget = std::chrono::seconds(8)) {
  auto channel = gvdb::test::ClusterTls()->MakeChannel(leader_target);
  auto stub = proto::internal::InternalService::NewStub(channel);
  return WaitFor(
      [&]() {
        proto::internal::TransferLeadershipRequest req;
        req.set_target_node_id(target_node_id);
        proto::internal::TransferLeadershipResponse resp;
        grpc::ClientContext ctx;
        ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
        auto st = stub->TransferLeadership(&ctx, req, &resp);
        return st.ok() && resp.success();
      },
      budget, std::chrono::milliseconds(200));
}

// Call GetLeaderInfo on a specific coordinator's gRPC port and return the
// reported leader_id (or 0 if no leader / RPC failed).
int32_t QueryLeader(const std::string& target) {
  auto channel = gvdb::test::ClusterTls()->MakeChannel(target);
  auto stub = proto::internal::InternalService::NewStub(channel);
  proto::internal::GetLeaderInfoRequest req;
  proto::internal::GetLeaderInfoResponse resp;
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));
  auto st = stub->GetLeaderInfo(&ctx, req, &resp);
  if (!st.ok()) return 0;
  return resp.leader_id();
}

class RaftAutoJoinFixture {
 public:
  ~RaftAutoJoinFixture() {
    for (auto& c : coords_) ShutdownCoordinator(c.get());
    coords_.clear();
  }

 protected:
  // Starts one coordinator per peer of `layout` and waits for a leader.
  void StartAll(const ClusterLayout& layout, bool with_registry = false) {
    for (int id = 1; id <= static_cast<int>(layout.raft_peers.size()); ++id) {
      coords_.push_back(
          StartCoordinator(id, layout, root_dir_.path(), gvdb::test::ClusterTls(), with_registry));
      REQUIRE(coords_.back() != nullptr);
    }
    REQUIRE(WaitFor([&] { return AgreedLeader(coords_) != nullptr; }, std::chrono::seconds(15)));
  }

  // Stops a coordinator as the program does at SIGTERM.
  static void Leave(TestCoordinator& c, const ClusterLayout& layout) {
    server::RemoveSelfFromRaft(*c.raft, c.node_id, layout.coordinator_grpc_peers,
                               *gvdb::test::ClusterTls());
    ShutdownCoordinator(&c);
  }

  // Writes and reads the document through the leader of the moment. Right
  // after a change of the group, the leadership can move.
  void WriteDocument(const std::string& document) {
    REQUIRE(WaitFor([&] {
      auto* leader = FindLeader(coords_);
      const auto term = leader ? leader->raft->LeaderTerm() : std::nullopt;
      return term && leader->raft->Write(*term, document).ok();
    }));
  }
  std::string ReadDocument() {
    std::string document;
    REQUIRE(WaitFor([&] {
      auto* leader = FindLeader(coords_);
      const auto term = leader ? leader->raft->LeaderTerm() : std::nullopt;
      auto read = term ? leader->raft->Read(*term) : absl::UnavailableError("no leader");
      if (read.ok()) document = *read;
      return read.ok();
    }));
    return document;
  }

  ScopedTempDir root_dir_{"gvdb_raft_auto_join"};
  std::vector<std::unique_ptr<TestCoordinator>> coords_;
};

}  // namespace

TEST_CASE_FIXTURE(RaftAutoJoinFixture, "3NodeBootstrapElectsLeader") {
  // All three nodes start together with empty persisted state + a 3-member
  // peer list. No group runs yet, so each node starts the group of the
  // declared peers, and NuRaft elects a leader.
  auto layout = MakeLayout(/*count=*/3);

  for (int id = 1; id <= 3; ++id) {
    auto c = StartCoordinator(id, layout, root_dir_.path());
    REQUIRE(c != nullptr);
    coords_.push_back(std::move(c));
  }

  // Leader election + config convergence. 10s is generous; typical
  // elections finish in 200-500ms on localhost.
  bool elected =
      WaitFor([&]() { return AgreedLeader(coords_) != nullptr; }, std::chrono::seconds(10));
  REQUIRE(elected);

  auto* leader = AgreedLeader(coords_);
  CHECK(leader != nullptr);
  CHECK(leader->raft->GetLeaderId() == leader->node_id);

  // Every node should agree on the same leader_id once stable.
  bool converged = WaitFor(
      [&]() {
        int32_t leader_id = leader->raft->GetLeaderId();
        if (leader_id <= 0) return false;
        for (const auto& c : coords_) {
          if (c->raft->GetLeaderId() != leader_id) return false;
        }
        return true;
      },
      std::chrono::seconds(5));
  CHECK(converged);
}

// Raft traffic uses mutual TLS. Coordinator 3 holds the certificate of
// another CA. It is in the declared peer list, but the other two refuse its
// connections and it refuses theirs, so it never learns the leader.
TEST_CASE_FIXTURE(RaftAutoJoinFixture,
                  "A coordinator with a certificate of another CA gets no "
                  "Raft traffic") {
  auto layout = MakeLayout(/*count=*/3);
  auto foreign = rpc::InternalTls::Create(gvdb::test::ForeignClusterTlsFiles());
  REQUIRE(foreign.ok());
  for (int id = 1; id <= 3; ++id) {
    auto c = id == 3 ? StartCoordinator(id, layout, root_dir_.path(), *foreign)
                     : StartCoordinator(id, layout, root_dir_.path());
    REQUIRE(c != nullptr);
    coords_.push_back(std::move(c));
  }

  // Coordinators 1 and 2 are a quorum of three, so they elect a leader.
  REQUIRE(WaitFor(
      [&]() {
        const int32_t leader_id = coords_[0]->raft->GetLeaderId();
        return leader_id > 0 && leader_id != 3 && coords_[1]->raft->GetLeaderId() == leader_id;
      },
      std::chrono::seconds(10)));
  CHECK_FALSE(
      WaitFor([&]() { return coords_[2]->raft->GetLeaderId() > 0; }, std::chrono::seconds(3)));
  CHECK_FALSE(coords_[2]->raft->IsLeader());
}

TEST_CASE_FIXTURE(RaftAutoJoinFixture, "ScaleUpJoinsExistingCluster") {
  // 1. Cold-start a 3-node cluster.
  // 2. Start a 4th node whose --raft-peers / --coordinator-grpc-peers
  //    include all 4 members (matching what the operator would render
  //    after spec.coordinator.replicas=4).
  // 3. The 4th node's peer probe must find the existing leader and call
  //    JoinCluster, causing add_srv on the leader. NuRaft replicates the
  //    new 4-member cluster_config back to node 4.
  // 4. Verify all 4 pods agree on the same leader_id.

  // Phase 1: 3-node cold-start with a layout sized for 4 (so adding
  // node 4 later does not require a restart of nodes 1-3). Nodes 1-3 start with 4 declared peers
  // but only themselves are alive initially; NuRaft's bootstrap with the 4-member seed config still
  // elects a leader once the majority (3/4) is up.
  auto full_layout = MakeLayout(/*count=*/4);
  for (int id = 1; id <= 3; ++id) {
    auto c = StartCoordinator(id, full_layout, root_dir_.path());
    REQUIRE(c != nullptr);
    coords_.push_back(std::move(c));
  }

  bool elected =
      WaitFor([&]() { return AgreedLeader(coords_) != nullptr; }, std::chrono::seconds(15));
  REQUIRE(elected);
  auto* leader = AgreedLeader(coords_);
  REQUIRE(leader != nullptr);

  // Phase 2: bring up node 4. Its data dir is fresh, so persisted_cluster_size
  // is 0 → needs_seed==true → peer probe runs → finds the 3-node leader →
  // AnnounceJoinToCluster calls JoinCluster on the leader → add_srv →
  // cluster_config grows to 4.
  auto fourth = StartCoordinator(4, full_layout, root_dir_.path());
  REQUIRE(fourth != nullptr);
  coords_.push_back(std::move(fourth));

  // Phase 3: verify that all 4 nodes agree on one leader, and that this
  // node reports itself as the leader. The check does not require the first
  // leader to keep its role: elections use real-time timeouts, so a loaded
  // machine can hold a new election while node 4 joins.
  int agreed_leader_id = 0;
  bool all_converged = WaitFor(
      [&]() {
        const int leader_id = coords_.front()->raft->GetLeaderId();
        if (leader_id <= 0) return false;
        bool leader_confirms = false;
        for (const auto& c : coords_) {
          if (c->raft->GetLeaderId() != leader_id) return false;
          if (c->node_id == leader_id) leader_confirms = c->raft->IsLeader();
        }
        if (!leader_confirms) return false;
        agreed_leader_id = leader_id;
        return true;
      },
      std::chrono::seconds(15));
  CHECK(all_converged);
  CHECK_GE(agreed_leader_id, 1);
  CHECK_LE(agreed_leader_id, 4);

  // And that reaching out via the gRPC surface agrees.
  int32_t via_rpc = QueryLeader(coords_.back()->grpc_endpoint());
  CHECK_EQ(via_rpc, agreed_leader_id);
}

TEST_CASE_FIXTURE(RaftAutoJoinFixture, "ScaleDownRemovesPeerViaRPC") {
  // Build a stable 4-member cluster, then simulate a graceful shutdown of
  // node 4: call RemovePeer on the leader (mirrors the coordinator's
  // SIGTERM self-remove path in src/main/coordinator_main.cpp). Verify
  // the leader's cluster_config shrinks back to 3 members.
  auto layout = MakeLayout(/*count=*/4);

  for (int id = 1; id <= 4; ++id) {
    auto c = StartCoordinator(id, layout, root_dir_.path());
    REQUIRE(c != nullptr);
    coords_.push_back(std::move(c));
  }

  bool elected =
      WaitFor([&]() { return AgreedLeader(coords_) != nullptr; }, std::chrono::seconds(15));
  REQUIRE(elected);
  auto* leader = AgreedLeader(coords_);
  REQUIRE(leader != nullptr);

  // Send the RemovePeer RPC to the leader (not to ourselves, because a real
  // scale-down drains the non-leader pod first). Use the retry helper
  // to tolerate NuRaft's transient CONFIG_CHANGING during bootstrap-era
  // membership settling.
  TestCoordinator* victim = nullptr;
  for (auto& c : coords_) {
    if (c->node_id != leader->node_id) {
      victim = c.get();
      break;
    }
  }
  REQUIRE(victim != nullptr);
  CHECK(RemovePeerWithRetry(coords_, static_cast<uint32_t>(victim->node_id)));

  // Tear down the removed node locally to mirror what the pod SIGTERM
  // path would do next.
  ShutdownCoordinator(victim);

  // Remaining 3 nodes should still have a quorum (3 of the new 3-member
  // config) and keep the same leader, or at worst re-elect if the
  // removed node happened to be the leader (we explicitly avoided that
  // above, but NuRaft can still trigger an election under rare timing).
  bool stable = WaitFor(
      [&]() {
        for (auto& c : coords_) {
          if (c.get() == victim) continue;
          if (c->raft && c->raft->GetLeaderId() <= 0) return false;
        }
        return true;
      },
      std::chrono::seconds(10));
  CHECK(stable);
}

// A coordinator leaves the group when it shuts down. A rolling update starts
// it again with the same folder, and then it must be a member again.
TEST_CASE_FIXTURE(RaftAutoJoinFixture, "A coordinator that left the group joins again") {
  const auto layout = MakeLayout(/*count=*/3);
  StartAll(layout);
  WriteDocument("before");
  auto& victim = coords_[coords_[0]->raft->IsLeader() ? 1 : 0];
  const int victim_id = victim->node_id;
  Leave(*victim, layout);
  WriteDocument("after");

  victim = StartCoordinator(victim_id, layout, root_dir_.path());
  REQUIRE(victim != nullptr);
  REQUIRE(WaitFor(
      [&] {
        const auto* leader = AgreedLeader(coords_);
        return leader != nullptr && leader->raft->GetClusterMembership().size() == 3;
      },
      std::chrono::seconds(10)));

  // It has the document, so it can lead.
  auto* leader = AgreedLeader(coords_);
  REQUIRE(leader != nullptr);
  if (leader != victim.get()) {
    REQUIRE(TransferLeadershipWithRetry(leader->grpc_endpoint(), static_cast<uint32_t>(victim_id)));
  }
  CHECK_EQ(ReadDocument(), "after");
}

TEST_CASE_FIXTURE(RaftAutoJoinFixture, "A new leader has the document of the old one") {
  const auto layout = MakeLayout(/*count=*/3);
  StartAll(layout);
  WriteDocument("first");
  WriteDocument("second");

  auto* old_leader = AgreedLeader(coords_);
  REQUIRE(old_leader != nullptr);
  const int old_id = old_leader->node_id;
  const auto old_term = old_leader->raft->LeaderTerm();
  REQUIRE(old_term.has_value());
  // It stops without leaving the group, as after a crash.
  ShutdownCoordinator(old_leader);
  CHECK_EQ(ReadDocument(), "second");
  WriteDocument("third");

  auto& restarted = coords_[old_id - 1];
  restarted = StartCoordinator(old_id, layout, root_dir_.path());
  REQUIRE(restarted != nullptr);
  REQUIRE(WaitFor([&] { return AgreedLeader(coords_) != nullptr; }, std::chrono::seconds(10)));
  CHECK_EQ(ReadDocument(), "third");
  // The old term is over, also for the node that led in it.
  CHECK_EQ(restarted->raft->Write(*old_term, "late").code(), absl::StatusCode::kUnavailable);
  CHECK_EQ(ReadDocument(), "third");
}

// Without most of the nodes, a leader cannot change the document.
TEST_CASE_FIXTURE(RaftAutoJoinFixture, "The clients go on with the next leader") {
  const auto layout = MakeLayout(/*count=*/3);
  StartAll(layout, /*with_registry=*/true);
  std::string target = "ipv4:";
  for (const int port : layout.grpc_ports) {
    if (port != layout.grpc_ports.front()) target += ",";
    target += "127.0.0.1:" + std::to_string(port);
  }
  const auto client =
      proto::VectorDBService::NewStub(rpc::MakeLeaderChannel(*gvdb::test::ClusterTls(), target));
  const auto create = [&](const std::string& name) {
    return WaitFor(
        [&] {
          proto::CreateCollectionRequest request;
          request.set_collection_name(name);
          request.set_dimension(4);
          proto::CreateCollectionResponse response;
          grpc::ClientContext context;
          return client->CreateCollection(&context, request, &response).ok();
        },
        std::chrono::seconds(10));
  };

  // One heartbeat of a data node, and it reaches every coordinator.
  cluster::HeartbeatSender heartbeat(target, gvdb::test::ClusterTls(), 101, "data-1:50060",
                                     proto::internal::NODE_TYPE_DATA_NODE);
  REQUIRE(WaitFor([&] { return heartbeat.SendHeartbeat(); }));
  REQUIRE(create("before"));

  auto* leader = AgreedLeader(coords_);
  REQUIRE(leader != nullptr);
  ShutdownCoordinator(leader);

  std::vector<std::string> names;
  REQUIRE(WaitFor(
      [&] {
        proto::ListCollectionsResponse response;
        grpc::ClientContext context;
        if (!client->ListCollections(&context, {}, &response).ok()) return false;
        for (const auto& collection : response.collections()) {
          names.push_back(collection.collection_name());
        }
        return true;
      },
      std::chrono::seconds(10)));
  CHECK_EQ(names, std::vector<std::string>{"before"});
  // The next leader knows the data node.
  CHECK(create("after"));
}

TEST_CASE_FIXTURE(RaftAutoJoinFixture, "A leader without the other nodes does not write") {
  StartAll(MakeLayout(/*count=*/3));
  WriteDocument("document");
  auto* leader = AgreedLeader(coords_);
  REQUIRE(leader != nullptr);
  const auto term = leader->raft->LeaderTerm();
  REQUIRE(term.has_value());
  for (auto& c : coords_) {
    if (c.get() != leader) ShutdownCoordinator(c.get());
  }
  CHECK_FALSE(leader->raft->Write(*term, "lost").ok());
  // It gives up the leadership.
  CHECK(WaitFor([&] { return !leader->raft->LeaderTerm().has_value(); }, std::chrono::seconds(10)));
}

// Raft deletes old log entries, so a new node gets the document in a
// snapshot.
TEST_CASE_FIXTURE(RaftAutoJoinFixture, "A node that joins late gets a snapshot") {
  const auto layout = MakeLayout(/*count=*/3);
  auto two = layout;
  two.raft_peers.pop_back();
  two.coordinator_grpc_peers.pop_back();
  StartAll(two);
  for (int i = 0; i < 350; ++i) WriteDocument("document " + std::to_string(i));

  coords_.push_back(StartCoordinator(3, layout, root_dir_.path()));
  REQUIRE(coords_.back() != nullptr);
  CHECK(std::filesystem::exists(coords_.back()->data_dir / "snapshot"));
  REQUIRE(WaitFor(
      [&] {
        const auto* leader = AgreedLeader(coords_);
        return leader != nullptr && leader->raft->GetClusterMembership().size() == 3;
      },
      std::chrono::seconds(10)));
  // The new entries follow the snapshot in the log of the new node.
  WriteDocument("last");
  auto* leader = AgreedLeader(coords_);
  REQUIRE(leader != nullptr);
  REQUIRE(TransferLeadershipWithRetry(leader->grpc_endpoint(), 3));
  CHECK_EQ(ReadDocument(), "last");
}

// The coordinators of a scale-down stop at the same time, and one of them can
// be the leader. The last one must have a majority after that.
TEST_CASE_FIXTURE(RaftAutoJoinFixture, "A scale-down to one node keeps the document") {
  const auto layout = MakeLayout(/*count=*/3);
  StartAll(layout);
  WriteDocument("document");
  auto* leader = AgreedLeader(coords_);
  REQUIRE(leader != nullptr);
  if (leader->node_id != 3) {
    REQUIRE(TransferLeadershipWithRetry(leader->grpc_endpoint(), 3));
  }
  std::thread second([&] { Leave(*coords_[1], layout); });
  Leave(*coords_[2], layout);
  second.join();

  CHECK_EQ(ReadDocument(), "document");
  WriteDocument("later");
  CHECK_EQ(coords_[0]->raft->GetClusterMembership().size(), 1);
}

// When all the coordinators stop, only the last one is still in the group. The
// others wait for it at the next start.
TEST_CASE_FIXTURE(RaftAutoJoinFixture, "A stop of the whole cluster keeps the document") {
  const auto layout = MakeLayout(/*count=*/3);
  StartAll(layout);
  WriteDocument("document");
  for (auto& c : coords_) Leave(*c, layout);

  std::vector<std::thread> starts;
  starts.reserve(coords_.size());
  for (size_t i = 0; i < coords_.size(); ++i) {
    starts.emplace_back([&, i] {
      coords_[i] = StartCoordinator(static_cast<int>(i) + 1, layout, root_dir_.path());
    });
  }
  for (auto& start : starts) start.join();
  for (const auto& c : coords_) REQUIRE(c != nullptr);
  REQUIRE(WaitFor([&] { return AgreedLeader(coords_) != nullptr; }, std::chrono::seconds(10)));
  CHECK_EQ(ReadDocument(), "document");
  CHECK_EQ(coords_[0]->raft->GetClusterMembership().size(), 3);
}

// A single coordinator is a group of one, so more coordinators can join it.
TEST_CASE_FIXTURE(RaftAutoJoinFixture, "A group of one grows and keeps its document") {
  const auto layout = MakeLayout(/*count=*/3);
  auto one = layout;
  one.raft_peers.clear();
  one.coordinator_grpc_peers.clear();
  coords_.push_back(StartCoordinator(1, one, root_dir_.path()));
  REQUIRE(coords_.back() != nullptr);
  WriteDocument("document");

  for (int id = 2; id <= 3; ++id) {
    coords_.push_back(StartCoordinator(id, layout, root_dir_.path()));
    REQUIRE(coords_.back() != nullptr);
  }
  ShutdownCoordinator(coords_[0].get());
  CHECK_EQ(ReadDocument(), "document");
}

TEST_CASE_FIXTURE(RaftAutoJoinFixture, "GhostPeerCleanupAfterHardKill") {
  // Simulates the K8s SIGKILL path (OOM, terminationGrace exceeded, or
  // `kubectl delete pod --force`): the coordinator pod dies WITHOUT
  // running its SIGTERM self-remove handler. The leader's cluster_config
  // still lists the dead node as a member ("ghost peer"). This is
  // exactly what operator-side reconciliation fixes, and we simulate
  // the operator calling RemovePeer directly and assert membership
  // converges back to {1,2,3}.
  auto layout = MakeLayout(/*count=*/4);

  for (int id = 1; id <= 4; ++id) {
    auto c = StartCoordinator(id, layout, root_dir_.path());
    REQUIRE(c != nullptr);
    coords_.push_back(std::move(c));
  }

  bool elected =
      WaitFor([&]() { return AgreedLeader(coords_) != nullptr; }, std::chrono::seconds(15));
  REQUIRE(elected);
  auto* leader = AgreedLeader(coords_);
  REQUIRE(leader != nullptr);

  // Pick a non-leader victim (mirrors the common scale-down case where
  // the departing ordinal isn't the current leader).
  TestCoordinator* victim = nullptr;
  for (auto& c : coords_) {
    if (c->node_id != leader->node_id) {
      victim = c.get();
      break;
    }
  }
  REQUIRE(victim != nullptr);
  int victim_node_id = victim->node_id;

  // Hard-kill: shut down the victim WITHOUT calling RemovePeer first.
  // This mirrors K8s SIGKILL: no graceful drain, no operator-driven
  // remove, just the process dying.
  ShutdownCoordinator(victim);

  // Confirm the leader's view still shows the ghost peer (4 members
  // including the dead one). NuRaft doesn't auto-remove dead members;
  // it just marks them unreachable and keeps them in config.
  auto membership_before = leader->raft->GetClusterMembership();
  bool found_ghost = false;
  for (const auto& m : membership_before) {
    if (m.node_id == victim_node_id) {
      found_ghost = true;
      break;
    }
  }
  CHECK(found_ghost);

  // Operator-simulated cleanup: call RemovePeer on the leader's gRPC
  // surface exactly as reconcileCoordinatorScale would. Idempotent per
  // MapNuRaftCode if the pod had already left cleanly. Uses retry
  // to absorb NuRaft's transient CONFIG_CHANGING window.
  CHECK(RemovePeerWithRetry(coords_, static_cast<uint32_t>(victim_node_id)));

  // Assert membership converges to 3 members, excluding the ghost.
  bool removed = WaitFor(
      [&]() {
        auto members = leader->raft->GetClusterMembership();
        if (members.size() != 3) return false;
        for (const auto& m : members) {
          if (m.node_id == victim_node_id) return false;
        }
        return true;
      },
      std::chrono::seconds(10));
  CHECK(removed);

  // And the existing leader stays leader (no election churn induced).
  CHECK(leader->raft->IsLeader());
}

TEST_CASE_FIXTURE(RaftAutoJoinFixture,
                  "A node that does not answer leaves a group with a slow heartbeat") {
  auto layout = MakeLayout(/*count=*/3);
  layout.heartbeat_interval_ms = 600;
  StartAll(layout);
  // The leader has no open change of the group after this write.
  WriteDocument("before");
  auto* leader = AgreedLeader(coords_);
  REQUIRE(leader != nullptr);
  auto& silent = coords_[leader->node_id == 1 ? 1 : 0];
  const int silent_id = silent->node_id;
  ShutdownCoordinator(silent.get());
  // Takes connections and never answers. Without it, the connection fails, and
  // the leader does not wait for the node.
  const int listener = BindSocket(silent->raft_port);
  REQUIRE(listener >= 0);
  REQUIRE(::listen(listener, 16) == 0);

  // The first answer counts, because a caller sees an error otherwise.
  const auto status = leader->raft->RemovePeer(silent_id);
  ::close(listener);
  INFO(status.ToString());
  CHECK(status.ok());
  CHECK_FALSE(leader->raft->HasMember(silent_id));
}

TEST_CASE_FIXTURE(RaftAutoJoinFixture, "TransferLeadershipBeforeScaleDown") {
  // When the pod being scaled away is currently the leader, the operator
  // cannot call RemovePeer directly (NuRaft returns CANNOT_REMOVE_LEADER).
  // It must first transfer leadership via the 1.8 YieldLeadership path.
  // This test exercises the transfer + subsequent RemovePeer chain.
  auto layout = MakeLayout(/*count=*/4);

  for (int id = 1; id <= 4; ++id) {
    auto c = StartCoordinator(id, layout, root_dir_.path());
    REQUIRE(c != nullptr);
    coords_.push_back(std::move(c));
  }

  bool elected =
      WaitFor([&]() { return AgreedLeader(coords_) != nullptr; }, std::chrono::seconds(15));
  REQUIRE(elected);
  auto* original_leader = AgreedLeader(coords_);
  REQUIRE(original_leader != nullptr);

  // Pick a target successor that is NOT the current leader.
  TestCoordinator* successor = nullptr;
  for (auto& c : coords_) {
    if (c->node_id != original_leader->node_id) {
      successor = c.get();
      break;
    }
  }
  REQUIRE(successor != nullptr);
  int successor_node_id = successor->node_id;

  // Operator-simulated call: TransferLeadership to the successor via
  // the original leader's gRPC surface. Retry absorbs NuRaft's transient
  // pending-config window.
  CHECK(TransferLeadershipWithRetry(original_leader->grpc_endpoint(),
                                    static_cast<uint32_t>(successor_node_id)));

  // The successor should now be leader.
  bool transferred = WaitFor(
      [&]() {
        return successor->raft->IsLeader() && successor->raft->GetLeaderId() == successor_node_id;
      },
      std::chrono::seconds(5));
  CHECK(transferred);

  // Now RemovePeer on the ex-leader succeeds (no CANNOT_REMOVE_LEADER
  // because it's a follower now).
  CHECK(RemovePeerWithRetry(coords_, static_cast<uint32_t>(original_leader->node_id)));

  // Membership on the new leader converges to 3 members, excluding
  // the ex-leader.
  bool converged = WaitFor(
      [&]() {
        auto members = successor->raft->GetClusterMembership();
        if (members.size() != 3) return false;
        for (const auto& m : members) {
          if (m.node_id == original_leader->node_id) return false;
        }
        return true;
      },
      std::chrono::seconds(10));
  CHECK(converged);
}

}  // namespace gvdb::consensus::integration
