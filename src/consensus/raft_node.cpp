// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "consensus/raft_node.h"
#include "core/status.h"

#include <libnuraft/nuraft.hxx>

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <optional>
#include <string>
#include <system_error>
#include <thread>
#include <utility>

#include "absl/strings/str_cat.h"
#include "common/logger.h"
#include "consensus/gvdb_state_manager.h"
#include "consensus/metadata_state_machine.h"
#include "consensus/nuraft_logger.h"

namespace gvdb::consensus {

absl::StatusOr<std::unique_ptr<RaftNode>> RaftNode::Create(
    const RaftConfig& config, RaftTls tls, std::shared_ptr<IRaftPeerClient> peer_client) {
  if (config.node_id <= 0) {
    return absl::InvalidArgumentError(
        absl::StrCat("The Raft node id must be 1 or more, got ", config.node_id));
  }
  if (!tls.new_server_context || !tls.new_client_context) {
    return absl::InvalidArgumentError(
        "A Raft node needs TLS contexts: Raft traffic uses only mutual TLS");
  }
  if (config.heartbeat_interval_ms <= 0 ||
      config.election_timeout_ms <= config.heartbeat_interval_ms) {
    return absl::InvalidArgumentError(
        absl::StrCat("The election timeout (", config.election_timeout_ms,
                     " ms) must be greater than the heartbeat interval (",
                     config.heartbeat_interval_ms, " ms), and both greater than 0"));
  }
  return std::unique_ptr<RaftNode>(new RaftNode(config, std::move(tls), std::move(peer_client)));
}

RaftNode::RaftNode(RaftConfig config, RaftTls tls, std::shared_ptr<IRaftPeerClient> peer_client)
    : config_(std::move(config)), tls_(std::move(tls)), peer_client_(std::move(peer_client)) {}

RaftNode::~RaftNode() {
  if (running_.load(std::memory_order_acquire)) {
    Shutdown().IgnoreError();
  }
}

absl::Status RaftNode::Start() {
  std::scoped_lock lock(mutex_);

  if (running_.load(std::memory_order_acquire)) {
    return absl::FailedPreconditionError("RaftNode already running");
  }

  common::Logger::Instance().Info("Starting RaftNode (node_id={})", config_.node_id);

  // coordinator_grpc_peers must match --raft-peers in size and order, because
  // the node id gives the place in the list. When it is empty, the node
  // cannot join a group that runs.
  if (!config_.coordinator_grpc_peers.empty() &&
      config_.coordinator_grpc_peers.size() != config_.peers.size()) {
    return absl::InvalidArgumentError(
        absl::StrCat("coordinator_grpc_peers size (", config_.coordinator_grpc_peers.size(),
                     ") must match --raft-peers size (", config_.peers.size(),
                     ") for correct leader-redirect indexing"));
  }
  if (!config_.coordinator_grpc_peers.empty() && !peer_client_) {
    return absl::InvalidArgumentError(
        "coordinator_grpc_peers is set, but the RaftNode has no peer client "
        "for the startup probe and the join request");
  }

  RETURN_IF_ERROR(OpenState());
  RETURN_IF_ERROR(PrepareGroup());
  RETURN_IF_ERROR(InitializeNuRaft());

  // Without the join, this node is in no group. Kubernetes starts the
  // program again, and the next start tries again.
  if (!joining_peer_.empty()) {
    if (auto status = AnnounceJoinToCluster(); !status.ok()) {
      common::Logger::Instance().Error("AnnounceJoinToCluster failed: {}", status.message());
      return status;
    }
  }

  // The election runs in the background. IsLeader() and GetLeaderId() give
  // the result.
  running_.store(true, std::memory_order_release);
  common::Logger::Instance().Info("RaftNode started successfully");
  return absl::OkStatus();
}

absl::Status RaftNode::Shutdown() {
  std::scoped_lock lock(mutex_);

  if (!running_.load(std::memory_order_acquire)) {
    return absl::OkStatus();  // Already stopped
  }

  common::Logger::Instance().Info("Shutting down RaftNode");
  if (launcher_) {
    launcher_->shutdown();
    launcher_.reset();
  }
  {
    const std::scoped_lock server_lock(server_mutex_);
    raft_server_.reset();
    state_machine_.reset();
  }
  // The log and the group stay locked on disk while they are open.
  state_mgr_.reset();
  nuraft_logger_.reset();
  running_.store(false, std::memory_order_release);

  common::Logger::Instance().Info("RaftNode shut down successfully");
  return absl::OkStatus();
}

bool RaftNode::IsRunning() const { return running_.load(std::memory_order_acquire); }

std::shared_ptr<nuraft::raft_server> RaftNode::Server() const {
  const std::scoped_lock lock(server_mutex_);
  return raft_server_;
}

bool RaftNode::IsLeader() const {
  const auto server = Server();
  return server && server->is_leader();
}

int RaftNode::GetLeaderId() const {
  const auto server = Server();
  return server ? server->get_leader() : -1;  // -1 also when there is no leader
}

uint64_t RaftNode::GetCurrentTerm() const {
  const auto server = Server();
  return server ? static_cast<uint64_t>(server->get_term()) : 0;
}

std::optional<uint64_t> RaftNode::LeaderTerm() const {
  const auto server = Server();
  if (!server || !server->is_leader()) return std::nullopt;
  return static_cast<uint64_t>(server->get_term());
}

absl::StatusOr<std::string> RaftNode::Read(uint64_t term) {
  // This node can have entries of older leaders in its log that are not in
  // the state machine yet. They all commit before an entry of this term.
  RETURN_IF_ERROR(Append(term, /*document=*/""));
  const std::scoped_lock lock(server_mutex_);
  if (!state_machine_) return absl::UnavailableError("The Raft node stops");
  return state_machine_->Document();
}

absl::Status RaftNode::Write(uint64_t term, const std::string& document) {
  if (document.empty()) return absl::InvalidArgumentError("The document is empty");
  return Append(term, document);
}

absl::Status RaftNode::Append(uint64_t term, const std::string& document) {
  const auto server = Server();
  if (!server) return absl::UnavailableError("The Raft node does not run");
  // NuRaft does not compare the term 0.
  if (term == 0) return absl::UnavailableError("This coordinator is not the leader");

  nuraft::raft_server::req_ext_params params;
  params.expected_term_ = term;
  const auto result =
      server->append_entries_ext({MetadataStateMachine::MakeEntry(document)}, params);
  if (!result) return absl::InternalError("append_entries returned null cmd_result");
  (void)result->get();  // blocks until the entry commits or fails
  switch (result->get_result_code()) {
    case nuraft::cmd_result_code::OK:
      return absl::OkStatus();
    case nuraft::cmd_result_code::NOT_LEADER:
    case nuraft::cmd_result_code::TERM_MISMATCH:
      // NuRaft checks both before it adds the entry to the log.
      return absl::UnavailableError("This coordinator is not the leader");
    default:
      return absl::DeadlineExceededError(absl::StrCat(
          "Most coordinators did not confirm the change in time, but it can still take effect "
          "(NuRaft code ",
          std::to_underlying(result->get_result_code()), ")"));
  }
}

namespace {

// Map a NuRaft cmd_result_code to a GVDB absl::Status. Only the codes that
// can arise from add_srv / remove_srv are enumerated; anything else falls
// through to InternalError so the caller sees an opaque failure rather than
// silently swallowing a new error path added in a future NuRaft version.
absl::Status MapNuRaftCode(nuraft::cmd_result_code code, const char* op) {
  using namespace nuraft;
  switch (code) {
    case cmd_result_code::OK:
      return absl::OkStatus();
    case cmd_result_code::NOT_LEADER:
      return absl::FailedPreconditionError(absl::StrCat(op, " rejected: not leader"));
    case cmd_result_code::SERVER_ALREADY_EXISTS:
      // Idempotent outcome: the peer was already a member. Surface as OK
      // so re-entrancy on a retry doesn't break the caller, but log so
      // the swallow is observable (useful diagnostic when operators chase
      // "why did JoinCluster return success but the peer never joined?").
      common::Logger::Instance().Info("{} idempotent: peer already present in cluster_config", op);
      return absl::OkStatus();
    case cmd_result_code::SERVER_NOT_FOUND:
      // Same logic: removing a peer that's not there is a no-op, treat OK.
      common::Logger::Instance().Info("{} idempotent: peer not present in cluster_config", op);
      return absl::OkStatus();
    case cmd_result_code::CONFIG_CHANGING:
      return absl::UnavailableError(
          absl::StrCat(op, " busy: another membership change in progress"));
    case cmd_result_code::SERVER_IS_JOINING:
      return absl::UnavailableError(absl::StrCat(op, " busy: peer still catching up"));
    case cmd_result_code::SERVER_IS_LEAVING:
      return absl::UnavailableError(absl::StrCat(op, " busy: peer is mid-leave"));
    case cmd_result_code::CANNOT_REMOVE_LEADER:
      return absl::FailedPreconditionError(absl::StrCat(op,
                                                        " rejected: cannot remove current leader; "
                                                        "transfer leadership first"));
    case cmd_result_code::TIMEOUT:
      return absl::DeadlineExceededError(absl::StrCat(op, " timed out"));
    case cmd_result_code::CANCELLED:
      return absl::CancelledError(absl::StrCat(op, " cancelled"));
    case cmd_result_code::BAD_REQUEST:
      return absl::InvalidArgumentError(absl::StrCat(op, " bad request"));
    case cmd_result_code::TERM_MISMATCH:
      return absl::FailedPreconditionError(absl::StrCat(op, " term mismatch; retry"));
    default:
      return absl::InternalError(
          absl::StrCat(op, " failed with NuRaft code ", std::to_underlying(code)));
  }
}

}  // namespace

absl::Status RaftNode::AddPeer(int32_t node_id, const std::string& raft_endpoint) {
  const auto server = Server();
  if (!server) {
    return absl::FailedPreconditionError("RaftNode not initialized");
  }
  // Leader-only guard; NuRaft would reject with NOT_LEADER anyway, but
  // checking here lets us surface a clearer error to the RPC caller
  // (JoinCluster handler populates current_leader_id from this path).
  if (!server->is_leader()) {
    return absl::FailedPreconditionError(
        absl::StrCat("AddPeer rejected: not leader (current leader=", server->get_leader(), ")"));
  }

  common::Logger::Instance().Info("RaftNode::AddPeer node_id={} endpoint={}", node_id,
                                  raft_endpoint);

  nuraft::srv_config new_srv(node_id, raft_endpoint);
  auto result = server->add_srv(new_srv);
  if (!result) {
    return absl::InternalError("add_srv returned null cmd_result");
  }
  // NuRaft answers when it sent the invitation to the new node. The group
  // changes after the node accepts it, and the new node waits for that.
  (void)result->get();
  return MapNuRaftCode(result->get_result_code(), "AddPeer");
}

absl::Status RaftNode::RemovePeer(int32_t node_id) {
  const auto server = Server();
  if (!server) {
    return absl::FailedPreconditionError("RaftNode not initialized");
  }
  if (!server->is_leader()) {
    return absl::FailedPreconditionError(absl::StrCat(
        "RemovePeer rejected: not leader (current leader=", server->get_leader(), ")"));
  }

  common::Logger::Instance().Info("RaftNode::RemovePeer node_id={}", node_id);

  auto result = server->remove_srv(node_id);
  if (!result) {
    return absl::InternalError("remove_srv returned null cmd_result");
  }
  (void)result->get();
  RETURN_IF_ERROR(MapNuRaftCode(result->get_result_code(), "RemovePeer"));
  // NuRaft answers when it told the node to leave. The group changes later,
  // and it needs the node for a majority until then.
  // It waits 5 heartbeats for a node that does not answer.
  const auto timeout = std::max(std::chrono::milliseconds(2000),
                                std::chrono::milliseconds(config_.heartbeat_interval_ms) * 10);
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (HasMember(node_id)) {
    if (std::chrono::steady_clock::now() >= deadline) {
      return absl::DeadlineExceededError(absl::StrCat(
          "RemovePeer: node ", node_id, " is still in the group after ", timeout.count(), "ms"));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  return absl::OkStatus();
}

std::vector<RaftNode::RaftMemberInfo> RaftNode::GetClusterMembership() const {
  std::vector<RaftMemberInfo> out;
  const auto server = Server();
  if (!server) return out;

  auto cfg = server->get_config();
  if (!cfg) return out;

  for (const auto& srv : cfg->get_servers()) {
    if (!srv) continue;
    out.push_back({static_cast<int32_t>(srv->get_id()), srv->get_endpoint(), srv->is_learner()});
  }
  return out;
}

bool RaftNode::HasMember(int32_t node_id) const {
  return std::ranges::contains(GetClusterMembership(), node_id, &RaftMemberInfo::node_id);
}

std::vector<std::string> RaftNode::OtherMemberAddresses() const {
  std::vector<std::string> addresses;
  for (const auto& member : GetClusterMembership()) {
    if (member.node_id == config_.node_id) continue;
    if (auto address = GrpcAddress(member.node_id); !address.empty()) {
      addresses.push_back(std::move(address));
    }
  }
  return addresses;
}

absl::Status RaftNode::YieldLeadership(int32_t target_node_id) {
  const auto server = Server();
  if (!server) {
    return absl::FailedPreconditionError("RaftNode not initialized");
  }
  if (!server->is_leader()) {
    return absl::FailedPreconditionError(absl::StrCat(
        "YieldLeadership rejected: not leader (current leader=", server->get_leader(), ")"));
  }
  if (target_node_id == config_.node_id) {
    // No-op: we're already the leader. NuRaft would silently ignore a
    // self-target; return OK so the caller's success-predicate
    // (GetLeaderId() == target) holds immediately.
    return absl::OkStatus();
  }

  common::Logger::Instance().Info("RaftNode::YieldLeadership target_node_id={} (current leader={})",
                                  target_node_id, server->get_leader());

  // Kick off the transfer. NuRaft's yield_leadership returns void; we
  // synthesize success by polling get_leader() with a bounded deadline.
  server->yield_leadership(/*immediate_yield=*/false, target_node_id);

  // Poll every 100ms for at least 3s. A typical transfer commits in
  // 200-500ms on localhost. Longer election timeouts get more time, because
  // the target needs an election to become leader.
  const auto transfer_timeout = std::max(
      std::chrono::milliseconds(3000), std::chrono::milliseconds(config_.election_timeout_ms) * 5);
  constexpr auto kPollInterval = std::chrono::milliseconds(100);
  const auto deadline = std::chrono::steady_clock::now() + transfer_timeout;
  while (std::chrono::steady_clock::now() < deadline) {
    if (server->get_leader() == target_node_id) {
      common::Logger::Instance().Info("YieldLeadership: target {} is now leader", target_node_id);
      return absl::OkStatus();
    }
    std::this_thread::sleep_for(kPollInterval);
  }
  return absl::DeadlineExceededError(
      absl::StrCat("YieldLeadership: target ", target_node_id, " did not become leader within ",
                   transfer_timeout.count(), "ms (current leader=", server->get_leader(), ")"));
}

absl::Status RaftNode::OpenState() {
  // The endpoint in the srv_config is what peers use to connect to us:
  // prefer the explicit advertise_address (K8s FQDN) over the bind address.
  const std::string& advertise =
      config_.advertise_address.empty() ? config_.listen_address : config_.advertise_address;

  // Persistent log+state so Raft survives coordinator restart (required for HA).
  const std::filesystem::path raft_dir(config_.data_dir);
  ASSIGN_OR_RETURN(state_mgr_,
                   GvdbStateManager::Create(config_.node_id, advertise, (raft_dir / "log").string(),
                                            (raft_dir / "state").string()));
  ASSIGN_OR_RETURN(auto machine, MetadataStateMachine::Create((raft_dir / "snapshot").string()));
  const std::scoped_lock lock(server_mutex_);
  state_machine_ = std::move(machine);
  return absl::OkStatus();
}

absl::Status RaftNode::DeleteState() {
  {
    const std::scoped_lock lock(server_mutex_);
    state_machine_.reset();
  }
  state_mgr_.reset();
  std::error_code ec;
  std::filesystem::remove_all(config_.data_dir, ec);
  if (ec) {
    return absl::InternalError(
        absl::StrCat("Failed to delete the Raft folder ", config_.data_dir, ": ", ec.message()));
  }
  return absl::OkStatus();
}

absl::Status RaftNode::InitializeNuRaft() {
  nuraft_logger_ = nuraft::cs_new<NuRaftLoggerAdapter>();
  nuraft_logger_->set_level(4);  // INFO level

  // Parse port from listen_address for raft_launcher
  // Format: "host:port" -> extract port number
  size_t colon_pos = config_.listen_address.find(':');
  if (colon_pos == std::string::npos) {
    return absl::InvalidArgumentError(absl::StrCat(
        "Invalid listen_address format (expected 'host:port'): ", config_.listen_address));
  }

  std::string port_str = config_.listen_address.substr(colon_pos + 1);
  int port = 0;
  try {
    port = std::stoi(port_str);
  } catch (const std::exception& e) {
    return absl::InvalidArgumentError(
        absl::StrCat("Invalid port number in listen_address: ", port_str));
  }

  // Create Raft parameters
  nuraft::raft_params params;
  params.heart_beat_interval_ = config_.heartbeat_interval_ms;
  params.election_timeout_lower_bound_ = config_.election_timeout_ms;
  params.election_timeout_upper_bound_ = config_.election_timeout_ms * 2;
  // Each log entry is a whole document, so the log stays short.
  params.snapshot_distance_ = 100;                        // Create a snapshot every 100 entries
  params.reserved_log_items_ = 100;                       // Entries that stay after a snapshot
  params.client_req_timeout_ = 3000;                      // 3s timeout for client requests
  params.return_method_ = nuraft::raft_params::blocking;  // Blocking mode for simplicity

  // Initialize Raft launcher. The listener and the connections to the
  // other coordinators use mutual TLS.
  nuraft::asio_service::options asio_opts;
  asio_opts.thread_pool_size_ = 4;  // 4 threads for async I/O
  asio_opts.enable_ssl_ = true;
  asio_opts.ssl_context_provider_server_ = tls_.new_server_context;
  asio_opts.ssl_context_provider_client_ = tls_.new_client_context;

  launcher_ = nuraft::cs_new<nuraft::raft_launcher>();

  nuraft::raft_server::init_options init_opts;
  // Before the join, this node is alone in its group. Without this option, it
  // becomes the leader of that group.
  init_opts.skip_initial_election_timeout_ = !joining_peer_.empty();
  init_opts.start_server_in_constructor_ = true;

  auto server = launcher_->init(state_machine_, state_mgr_, nuraft_logger_, port, asio_opts, params,
                                init_opts);
  if (!server) {
    return absl::InternalError("Failed to initialize NuRaft launcher (returned null server)");
  }
  {
    const std::scoped_lock lock(server_mutex_);
    raft_server_ = std::move(server);
  }

  common::Logger::Instance().Info(
      "NuRaft initialized successfully (node_id={}, endpoint={}, election_timeout_ms={}, "
      "heartbeat_interval_ms={})",
      config_.node_id, config_.listen_address, params.election_timeout_lower_bound_,
      params.heart_beat_interval_);
  return absl::OkStatus();
}

}  // namespace gvdb::consensus
