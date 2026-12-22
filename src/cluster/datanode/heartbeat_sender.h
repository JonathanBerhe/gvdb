// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <atomic>
#include <memory>
#include <string>
#include <thread>
#include "internal.grpc.pb.h"
#include "rpc/internal_tls.h"
#include "storage/segment/segment_store.h"

namespace gvdb::cluster {

class PrimaryTermTracker;

// Sends periodic heartbeats to a coordinator node.
// Used by data nodes and query nodes to register their presence.
class HeartbeatSender {
 public:
  // When primary_term_tracker is set, every successful heartbeat response
  // feeds its shard_primaries field into the tracker, keeping the data
  // node's local "am I primary for shard X at term Y?" view in sync with
  // the coordinator. The caller owns the tracker, and it must outlive this
  // HeartbeatSender. Null skips the update (query nodes, tests). When
  // segment_store is set too, each heartbeat carries the vector counts of the
  // node. The heartbeats use the mutual TLS of `tls`.
  HeartbeatSender(std::string coordinator_address, std::shared_ptr<const rpc::InternalTls> tls,
                  int node_id, std::string grpc_address, proto::internal::NodeType node_type,
                  std::atomic<bool>& shutdown_flag,
                  PrimaryTermTracker* primary_term_tracker = nullptr,
                  std::shared_ptr<const storage::ISegmentStore> segment_store = nullptr);
  ~HeartbeatSender();

  // Start sending heartbeats in a background thread
  void Start();

  // Stop heartbeat thread (called by destructor)
  void Stop();

  // Stop the background loop (if running), then synchronously send a final
  // heartbeat with NODE_STATUS_DRAINING so the coordinator stops routing new
  // work to this node immediately instead of waiting for heartbeat timeout.
  //
  // Order matters: we join the loop first so no concurrent NODE_STATUS_READY
  // heartbeat can race the drain signal and overwrite it at the registry.
  // Retries the drain RPC once on failure with a short backoff.
  //
  // Requires the shutdown_flag passed in the constructor to have been set
  // (normal path: the SIGTERM handler of server::InstallSignalHandlers); otherwise the loop join
  // would hang indefinitely.
  //
  // Returns true if the drain heartbeat was acknowledged by the coordinator.
  bool DrainAndStop();

 private:
  void SendLoop();
  bool SendDrainHeartbeatOnce();

  std::string coordinator_address_;
  std::shared_ptr<const rpc::InternalTls> tls_;
  int node_id_;
  std::string grpc_address_;
  proto::internal::NodeType node_type_;
  std::atomic<bool>& shutdown_flag_;
  std::unique_ptr<std::thread> thread_;
  PrimaryTermTracker* const primary_term_tracker_;
  const std::shared_ptr<const storage::ISegmentStore> segment_store_;
};

}  // namespace gvdb::cluster
