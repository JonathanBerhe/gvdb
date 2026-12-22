// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "consensus/raft_config.h"
#include "consensus/raft_peer_client.h"
#include "consensus/replicated_document.h"
#include "consensus/timestamp_oracle.h"
#include "core/status.h"

// Forward declarations for NuRaft
namespace nuraft {
// NOLINTBEGIN(readability-identifier-naming): NuRaft names.
class raft_launcher;
class raft_server;
class logger;
// NOLINTEND(readability-identifier-naming)
}  // namespace nuraft

namespace gvdb::consensus {

// Forward declarations
class MetadataStateMachine;
class GvdbStateManager;

// A Raft peer derived from the "id:host:port" --raft-peers format.
// Public so the parser can be unit-tested without spinning up a
// real Raft server.
struct RaftPeerSpec {
  int id = 0;
  std::string endpoint;  // "host:port"
};

// Parse one peer spec. Returns an error if the format is wrong, the id
// isn't an integer, the id is non-positive, or the endpoint is missing
// its port separator. Tolerant of leading/trailing whitespace.
absl::StatusOr<RaftPeerSpec> ParseRaftPeerSpec(const std::string& spec);

// Parses the declared peers of the node `self_id`. InvalidArgument when an
// entry does not parse, when two entries have the same id, or when a list that
// is not empty does not have `self_id`.
absl::StatusOr<std::vector<RaftPeerSpec>> ParseRaftPeers(int self_id,
                                                         const std::vector<std::string>& peers);

// One node of the Raft group of the coordinators, over NuRaft. The group keeps
// one document (see IReplicatedDocument). A group can have only one node.
//
// Thread-safe: All public methods are thread-safe
class RaftNode : public IReplicatedDocument {
 public:
  // Creates a node. InvalidArgument when the node id is not positive, or when
  // `tls` is empty: Raft traffic uses only mutual TLS. `peer_client` asks the
  // other coordinators for the group that runs and sends the join request. A
  // config with coordinator_grpc_peers needs it: Start() fails without it.
  static absl::StatusOr<std::unique_ptr<RaftNode>> Create(
      const RaftConfig& config, RaftTls tls,
      std::shared_ptr<IRaftPeerClient> peer_client = nullptr);
  ~RaftNode() override;

  // Disable copy and move
  RaftNode(const RaftNode&) = delete;
  RaftNode& operator=(const RaftNode&) = delete;

  // Lifecycle
  absl::Status Start();
  absl::Status Shutdown();
  bool IsRunning() const;

  // Leadership
  bool IsLeader() const;
  int GetLeaderId() const;
  // Current Raft term as observed by this server. Returns 0 before NuRaft
  // has started. Exposed so operators can detect term stability across
  // reconciles.
  uint64_t GetCurrentTerm() const;

  // IReplicatedDocument
  [[nodiscard]] std::optional<uint64_t> LeaderTerm() const override;
  absl::StatusOr<std::string> Read(uint64_t term) override;
  absl::Status Write(uint64_t term, const std::string& document) override;

  // Raft membership changes. Both methods are leader-only;
  // they return FailedPreconditionError when called on a follower, carrying
  // the current leader id in the status message so callers can retry.
  //
  // AddPeer wraps NuRaft raft_server::add_srv. Used by the leader handler
  // of the JoinCluster RPC when a new coordinator pod announces itself.
  // Returns when NuRaft sent the invitation to the pod. Then the pod gets the
  // log or a snapshot, and NuRaft replicates the cluster_config change.
  absl::Status AddPeer(int32_t node_id, const std::string& raft_endpoint);

  // RemovePeer wraps NuRaft raft_server::remove_srv. Used by the leader
  // handler of the RemovePeer RPC, typically invoked by a coordinator pod
  // self-removing during graceful shutdown. Cannot remove the current
  // leader (NuRaft rejects with CANNOT_REMOVE_LEADER); caller must transfer
  // the leadership first. Returns when the group does not have the pod any
  // more, or DeadlineExceeded after 2 seconds.
  absl::Status RemovePeer(int32_t node_id);

  // Raft scale reconciliation. Unlike Add/Remove above,
  // these two methods support the operator's scale-down safety net
  // when a coordinator pod was SIGKILLed without running its self-remove
  // handler, leaving a ghost peer in cluster_config.
  //
  // One entry per current cluster_config member (including self).
  struct RaftMemberInfo {
    int32_t node_id;
    std::string endpoint;
    bool is_learner;
  };
  // Read-only; safe on any member (leader or follower). Returns this
  // server's current view of cluster_config. Thread-safe: NuRaft's
  // get_config() returns an immutable snapshot.
  std::vector<RaftMemberInfo> GetClusterMembership() const;
  // Whether the group has the node `node_id` in that view.
  bool HasMember(int32_t node_id) const;
  // The gRPC addresses of the other members, from coordinator_grpc_peers.
  std::vector<std::string> OtherMemberAddresses() const;

  // Leader-only. Wraps NuRaft raft_server::yield_leadership with a
  // specific successor. Unlike add_srv/remove_srv, yield_leadership
  // returns void: we synthesize a result by polling GetLeaderId()
  // every 100ms up to 3s. Returns Ok when the target_node_id is
  // observed as leader; DeadlineExceeded on timeout. NuRaft aborts the
  // transfer if quorum is lost mid-flight; the caller treats that as
  // transient and retries next reconcile.
  absl::Status YieldLeadership(int32_t target_node_id);

  // Timestamp oracle access
  TimestampOracle* GetTimestampOracle() { return &tso_; }

 private:
  RaftNode(RaftConfig config, RaftTls tls, std::shared_ptr<IRaftPeerClient> peer_client);

  RaftConfig config_;
  RaftTls tls_;
  std::shared_ptr<IRaftPeerClient> peer_client_;
  std::atomic<bool> running_{false};

  // Core components
  TimestampOracle tso_;

  // Start() and Shutdown() run one at a time.
  std::mutex mutex_;

  // NuRaft components
  std::shared_ptr<GvdbStateManager> state_mgr_;
  std::shared_ptr<nuraft::raft_launcher> launcher_;
  std::shared_ptr<nuraft::logger> nuraft_logger_;

  // The other methods run while Start() and Shutdown() change these two.
  mutable std::mutex server_mutex_;
  std::shared_ptr<MetadataStateMachine> state_machine_;
  std::shared_ptr<nuraft::raft_server> raft_server_;

  // The gRPC address of the leader of a group that runs without this node.
  // Start() then joins that group. PrepareGroup sets it.
  std::string joining_peer_;

  // A Raft group with a leader.
  struct RunningGroup {
    // The gRPC address of the leader.
    std::string leader;
    bool has_this_node = false;
  };

  // The Raft server, or null before Start() and after Shutdown().
  std::shared_ptr<nuraft::raft_server> Server() const;
  // Appends `document` to the log of the leader of `term` and waits until it
  // commits.
  absl::Status Append(uint64_t term, const std::string& document);

  // Opens the log, the group and the snapshot in the data folder.
  absl::Status OpenState();
  // Closes and deletes them.
  absl::Status DeleteState();
  // Decides which group this node belongs to: the saved one, a group that
  // runs without this node (sets joining_peer_), or a new one of the declared
  // peers.
  absl::Status PrepareGroup();
  absl::Status InitializeNuRaft();
  // The gRPC address of the coordinator `node_id`, or empty.
  std::string GrpcAddress(int32_t node_id) const;
  // Asks the other coordinators for a group with a leader. The answer comes
  // from the leader, because a follower can know an old list of members.
  std::optional<RunningGroup> FindRunningGroup() const;
  // Announce our join to the Raft leader via JoinCluster RPC, and wait until
  // this node is a member. Called from Start() after InitializeNuRaft returns
  // when joining_peer_ is set. Retries on NOT_LEADER by following the
  // current_leader_id. Bounded retry budget; returns error if no leader
  // accepts our join.
  absl::Status AnnounceJoinToCluster();
  // Waits until the group of this node has other members too.
  bool WaitForMembership(std::chrono::steady_clock::time_point deadline) const;
};

}  // namespace gvdb::consensus
