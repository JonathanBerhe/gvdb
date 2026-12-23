// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <atomic>
#include <chrono>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include "internal.grpc.pb.h"
#include "rpc/internal_tls.h"
#include "storage/segment/segment_store.h"

namespace gvdb::cluster {

class PrimaryTermTracker;

// Sends periodic heartbeats to the coordinators. Used by data nodes and query
// nodes to register their presence.
//
// The leader of the coordinators answers with the shard primaries and with the
// addresses of the other coordinators. These get each heartbeat too, so any of
// them knows the nodes when it becomes the leader.
class HeartbeatSender {
 public:
  // `coordinators` is the target of rpc::MakeLeaderChannel. When
  // primary_term_tracker is set, every successful heartbeat response
  // feeds its shard_primaries field into the tracker, keeping the data
  // node's local "am I primary for shard X at term Y?" view in sync with
  // the coordinator. The caller owns the tracker, and it must outlive this
  // HeartbeatSender. Null skips the update (query nodes, tests). When
  // segment_store is set too, each heartbeat carries the vector counts of the
  // node. The heartbeats use the mutual TLS of `tls`.
  HeartbeatSender(std::string coordinators, std::shared_ptr<const rpc::InternalTls> tls,
                  int node_id, std::string grpc_address, proto::internal::NodeType node_type,
                  PrimaryTermTracker* primary_term_tracker = nullptr,
                  std::shared_ptr<const storage::ISegmentStore> segment_store = nullptr);
  ~HeartbeatSender();

  // Sends the heartbeats from a background thread until Stop().
  void Start();

  // Ends the heartbeats. The destructor calls it too.
  void Stop();

  // Says in this and every later heartbeat that the node drains, so the
  // coordinator gives it no new work and moves its shards to other nodes. The
  // heartbeats of the background thread go on, because a node without them
  // counts as failed. Sends the first one at once, and tries it a second time
  // when it fails. Returns whether the leader acknowledged it.
  bool Drain();

  // Sends one heartbeat to the leader, and then to the other coordinators.
  // Returns whether the leader acknowledged it.
  bool SendHeartbeat();

 private:
  void SendLoop();
  bool SendToLeader(const proto::internal::HeartbeatRequest& request);
  void SendToOthers(const proto::internal::HeartbeatRequest& request);

  const std::string coordinators_;
  std::shared_ptr<const rpc::InternalTls> tls_;
  int node_id_;
  std::string grpc_address_;
  proto::internal::NodeType node_type_;
  std::atomic<bool> stop_{false};
  std::unique_ptr<std::thread> thread_;
  PrimaryTermTracker* const primary_term_tracker_;
  const std::shared_ptr<const storage::ISegmentStore> segment_store_;

  // One heartbeat at a time, so none says "ready" after one that says
  // "draining". Guards the members below.
  std::mutex send_mutex_;
  bool draining_ = false;
  using Stub = proto::internal::InternalService::Stub;
  const std::unique_ptr<Stub> leader_;
  // By address, from the last answer of the leader.
  std::map<std::string, std::unique_ptr<Stub>> others_;
};

}  // namespace gvdb::cluster
