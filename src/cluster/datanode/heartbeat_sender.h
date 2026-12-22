// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <chrono>
#include <condition_variable>
#include <map>
#include <memory>
#include <mutex>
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

  // Ends the heartbeats, also one that waits for an answer. The destructor
  // calls it too.
  void Stop();

  // Says in this and every later heartbeat that the node drains, so the
  // coordinator gives it no new work and moves its shards to other nodes. The
  // heartbeats of the background thread go on, because a node without them
  // counts as failed. The thread sends the first one at once. Returns whether
  // the leader acknowledged one before `limit` is over. Call Start() first.
  bool Drain(std::chrono::milliseconds limit);

  // Sends one heartbeat to the leader, and then to the other coordinators.
  // Returns whether the leader acknowledged it. After Start(), only the
  // background thread calls it.
  bool SendHeartbeat();

 private:
  void SendLoop();
  bool SendToLeader(const proto::internal::HeartbeatRequest& request);
  void SendToOthers(const proto::internal::HeartbeatRequest& request);
  // Stop() cancels the call.
  using Stub = proto::internal::InternalService::Stub;
  grpc::Status Send(Stub& stub, const proto::internal::HeartbeatRequest& request,
                    std::chrono::seconds timeout, proto::internal::HeartbeatResponse* response);

  const std::string coordinators_;
  std::shared_ptr<const rpc::InternalTls> tls_;
  int node_id_;
  std::string grpc_address_;
  proto::internal::NodeType node_type_;
  std::unique_ptr<std::thread> thread_;
  PrimaryTermTracker* const primary_term_tracker_;
  const std::shared_ptr<const storage::ISegmentStore> segment_store_;

  std::mutex mutex_;
  // Stop(), Drain(), or a leader that acknowledged the drain.
  std::condition_variable changed_;
  bool stop_ = false;
  bool draining_ = false;
  // Drain() waits for the next heartbeat.
  bool send_now_ = false;
  bool drain_acknowledged_ = false;
  // The call that waits for an answer, or null.
  grpc::ClientContext* running_ = nullptr;

  // Only for the thread that sends.
  const std::unique_ptr<Stub> leader_;
  // By address, from the last answer of the leader.
  std::map<std::string, std::unique_ptr<Stub>> others_;
};

}  // namespace gvdb::cluster
