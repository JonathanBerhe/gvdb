// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <grpcpp/grpcpp.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <string>
#include <vector>

#include "absl/status/statusor.h"
#include "cluster/coordinator/coordinator.h"
#include "cluster/datanode/heartbeat_sender.h"
#include "cluster/datanode/primary_term_tracker.h"
#include "consensus/raft_config.h"
#include "consensus/raft_node.h"
#include "internal.pb.h"
#include "rpc/internal_tls.h"

// Startup and shutdown steps of the programs in a cluster: Raft on the
// coordinator, the heartbeat and the drain on the data and query nodes.

namespace gvdb::server {

// Starts a Raft node. Its Raft traffic and its probe of the other
// coordinators use the mutual TLS of `tls`. The error message starts with
// "Failed to start Raft: ".
absl::StatusOr<std::unique_ptr<consensus::RaftNode>> StartRaft(
    const consensus::RaftConfig& config, std::shared_ptr<const rpc::InternalTls> tls);

// Waits until the Raft group has a leader, for at most `timeout`, and stops
// early on shutdown. At a cold start of a cluster, the other coordinators
// can take tens of seconds to become reachable. So a timeout only logs a
// warning, the program starts its gRPC server, and Raft elects a leader
// when enough peers are up.
void WaitForLeaderElection(const consensus::RaftNode& raft, std::chrono::seconds timeout);

// Takes this coordinator out of its Raft group, so that a scale-down leaves no
// dead peer. When the program starts again, the node joins the group again.
// The leader first gives the leadership to the member with the lowest id,
// because NuRaft cannot remove the leader. The last node stays in the group,
// because it has the data. `grpc_peers` lists the coordinator gRPC addresses in
// node id order (node id 1 is the first). Without the list, the node cannot
// join again, so it does not leave. After 10 seconds without success, the node
// stops as a member, and the operator removes it.
void RemoveSelfFromRaft(consensus::RaftNode& raft, int node_id,
                        const std::vector<std::string>& grpc_peers, const rpc::InternalTls& tls);

// Reports through the gRPC health service of `server` whether this coordinator
// is the leader, until `stop` is true. The clients of the coordinators use it
// to find the leader (see rpc::MakeLeaderChannel). A new leader loads the
// registry here.
void ReportLeadership(cluster::Coordinator& coordinator, grpc::Server& server,
                      const std::atomic<bool>& stop);

// Starts the heartbeat to `coordinators`, the target of
// rpc::MakeLeaderChannel, or returns null when it is empty. The heartbeat
// advertises `advertise_address`,
// or `bind_address` when `advertise_address` is empty. A non-null `tracker`
// gets the shard primaries from each heartbeat response. With a non-null
// `segment_store`, the heartbeats also carry the vector counts of the node.
std::unique_ptr<cluster::HeartbeatSender> StartHeartbeat(
    const std::string& coordinators, std::shared_ptr<const rpc::InternalTls> tls, int node_id,
    const std::string& bind_address, const std::string& advertise_address,
    proto::internal::NodeType node_type, cluster::PrimaryTermTracker* tracker = nullptr,
    std::shared_ptr<const storage::ISegmentStore> segment_store = nullptr);

struct DrainWait {
  // The longest time to wait.
  std::chrono::milliseconds timeout{0};
  std::chrono::milliseconds poll{1000};
  // The node also stops when for this time no other data node is ready, or the
  // leader of the coordinators does not answer: its shards then cannot move.
  std::chrono::milliseconds give_up{10000};
};

// Tells the coordinator that the node drains, and waits until every shard is
// off it. Returns whether this is so. A data node calls it at shutdown, while
// its gRPC server and its heartbeats still run, because the other data nodes
// copy the shards from it. Both steps together take `wait.timeout` at most. If
// this is zero, the node only tells the coordinator, for a second at most.
bool DrainNode(cluster::HeartbeatSender& heartbeat, const std::string& coordinators, int node_id,
               const DrainWait& wait, const rpc::InternalTls& tls);

}  // namespace gvdb::server
