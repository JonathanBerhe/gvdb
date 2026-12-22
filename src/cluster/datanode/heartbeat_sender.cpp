// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "cluster/datanode/heartbeat_sender.h"
#include <grpcpp/grpcpp.h>
#include <chrono>
#include <utility>
#include "cluster/datanode/primary_term_tracker.h"
#include "cluster/datanode/vector_counts.h"
#include "common/logger.h"

namespace gvdb::cluster {

HeartbeatSender::HeartbeatSender(std::string coordinator_address,
                                 std::shared_ptr<const rpc::InternalTls> tls, int node_id,
                                 std::string grpc_address, proto::internal::NodeType node_type,
                                 std::atomic<bool>& shutdown_flag,
                                 PrimaryTermTracker* primary_term_tracker,
                                 std::shared_ptr<const storage::ISegmentStore> segment_store)
    : coordinator_address_(std::move(coordinator_address)),
      tls_(std::move(tls)),
      node_id_(node_id),
      grpc_address_(std::move(grpc_address)),
      node_type_(node_type),
      shutdown_flag_(shutdown_flag),
      primary_term_tracker_(primary_term_tracker),
      segment_store_(std::move(segment_store)) {}

HeartbeatSender::~HeartbeatSender() { Stop(); }

void HeartbeatSender::Start() {
  thread_ = std::make_unique<std::thread>([this] { SendLoop(); });
}

void HeartbeatSender::Stop() {
  if (thread_ && thread_->joinable()) {
    thread_->join();
    common::Logger::Instance().Info("Heartbeat thread stopped");
  }
}

bool HeartbeatSender::SendDrainHeartbeatOnce() {
  auto channel = tls_->MakeChannel(coordinator_address_);
  auto stub = proto::internal::InternalService::NewStub(channel);

  proto::internal::HeartbeatRequest request;
  auto* node_info = request.mutable_node_info();
  node_info->set_node_id(node_id_);
  node_info->set_node_type(node_type_);
  node_info->set_status(proto::internal::NodeStatus::NODE_STATUS_DRAINING);
  node_info->set_grpc_address(grpc_address_);

  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(2));

  proto::internal::HeartbeatResponse response;
  auto status = stub->Heartbeat(&context, request, &response);

  if (status.ok() && response.acknowledged()) {
    common::Logger::Instance().Info("Drain heartbeat acknowledged (node_id={})", node_id_);
    return true;
  }
  common::Logger::Instance().Warn("Drain heartbeat failed (node_id={}): {}", node_id_,
                                  status.error_message());
  return false;
}

bool HeartbeatSender::DrainAndStop() {
  // Join the send loop first so no racing NODE_STATUS_READY heartbeat can
  // overwrite our DRAINING signal at the coordinator. Assumes shutdown_flag_
  // has already been set by the caller (SIGTERM handler).
  Stop();

  if (SendDrainHeartbeatOnce()) return true;

  // One fast retry: drain is best-effort but worth a second try if the
  // first RPC raced a transient coordinator hiccup.
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  return SendDrainHeartbeatOnce();
}

void HeartbeatSender::SendLoop() {
  auto channel = tls_->MakeChannel(coordinator_address_);
  auto stub = proto::internal::InternalService::NewStub(channel);

  common::Logger::Instance().Info("Heartbeat sender started (coordinator={})",
                                  coordinator_address_);

  while (!shutdown_flag_.load()) {
    try {
      proto::internal::HeartbeatRequest request;
      auto* node_info = request.mutable_node_info();
      node_info->set_node_id(node_id_);
      node_info->set_node_type(node_type_);
      node_info->set_status(proto::internal::NodeStatus::NODE_STATUS_READY);
      node_info->set_grpc_address(grpc_address_);
      if (segment_store_ && primary_term_tracker_ != nullptr) {
        *node_info->mutable_vector_counts() =
            CountPrimaryVectors(*segment_store_, *primary_term_tracker_);
      }

      grpc::ClientContext context;
      context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));

      proto::internal::HeartbeatResponse response;
      auto status = stub->Heartbeat(&context, request, &response);

      if (status.ok() && response.acknowledged()) {
        common::Logger::Instance().Debug("Heartbeat acknowledged by coordinator");
        // Sync the local primary-term view from the coordinator's
        // authoritative shard_primaries list. Coordinator pushes one
        // entry per shard this node is involved with (primary or
        // replica). The tracker gates writes against this view; out-of-
        // sync state defaults to "no entry" → write rejected with
        // FAILED_PRECONDITION rather than silently committing to a node
        // that's no longer primary.
        if (primary_term_tracker_ != nullptr) {
          for (const auto& sp : response.shard_primaries()) {
            const bool is_primary_here = static_cast<int>(sp.primary_node_id()) == node_id_;
            const bool ok = is_primary_here
                                ? primary_term_tracker_->RecordPrimary(sp.shard_id(), sp.term())
                                : primary_term_tracker_->RecordNotPrimary(sp.shard_id(), sp.term());
            // A false return means a term regression: the heartbeat
            // tried to walk the term backwards, which is contractually
            // impossible (terms are monotonic per shard). Likely cause:
            // a stale gRPC response landing after a fresher one. Logged
            // at warn so a persistent stream surfaces in operator dashboards
            // without dropping the steady-state debug log spam threshold.
            if (!ok) {
              common::Logger::Instance().Warn(
                  "Heartbeat: rejected term regression for shard {} "
                  "(received {}, role primary={})",
                  sp.shard_id(), sp.term(), is_primary_here);
            }
          }
        }
      } else {
        common::Logger::Instance().Warn("Heartbeat failed: {}", status.error_message());
      }
    } catch (const std::exception& e) {
      common::Logger::Instance().Error("Heartbeat error: {}", e.what());
    }

    // Wait 10 seconds (100ms intervals for fast shutdown)
    for (int i = 0; i < 100 && !shutdown_flag_.load(); ++i) {
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
  }

  common::Logger::Instance().Info("Heartbeat sender stopped");
}

}  // namespace gvdb::cluster
