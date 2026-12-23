// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "cluster/datanode/heartbeat_sender.h"
#include <grpcpp/grpcpp.h>
#include <chrono>
#include <utility>
#include "cluster/datanode/primary_term_tracker.h"
#include "cluster/datanode/vector_counts.h"
#include "common/logger.h"
#include "rpc/leader_channel.h"

namespace gvdb::cluster {

namespace {

// A heartbeat waits for the next leader during an election.
constexpr std::chrono::seconds kLeaderTimeout{5};
// For a coordinator that can be down. It gets the next heartbeat too.
constexpr std::chrono::seconds kOtherTimeout{1};

// The time between two heartbeats. A coordinator that just started knows no
// node for this time, and it can already be the leader.
constexpr std::chrono::seconds kInterval{2};

}  // namespace

HeartbeatSender::HeartbeatSender(std::string coordinators,
                                 std::shared_ptr<const rpc::InternalTls> tls, int node_id,
                                 std::string grpc_address, proto::internal::NodeType node_type,
                                 PrimaryTermTracker* primary_term_tracker,
                                 std::shared_ptr<const storage::ISegmentStore> segment_store)
    : coordinators_(std::move(coordinators)),
      tls_(std::move(tls)),
      node_id_(node_id),
      grpc_address_(std::move(grpc_address)),
      node_type_(node_type),
      primary_term_tracker_(primary_term_tracker),
      segment_store_(std::move(segment_store)),
      leader_(
          proto::internal::InternalService::NewStub(rpc::MakeLeaderChannel(*tls_, coordinators_))) {
}

HeartbeatSender::~HeartbeatSender() { Stop(); }

void HeartbeatSender::Start() {
  thread_ = std::make_unique<std::thread>([this] { SendLoop(); });
}

void HeartbeatSender::Stop() {
  {
    const std::scoped_lock lock(mutex_);
    stop_ = true;
    if (running_ != nullptr) running_->TryCancel();
  }
  changed_.notify_all();
  if (thread_ && thread_->joinable()) {
    thread_->join();
    common::Logger::Instance().Info("Heartbeat thread stopped");
  }
}

bool HeartbeatSender::SendHeartbeat() {
  bool draining = false;
  {
    const std::scoped_lock lock(mutex_);
    draining = draining_;
    send_now_ = false;
  }
  proto::internal::HeartbeatRequest request;
  auto* node_info = request.mutable_node_info();
  node_info->set_node_id(node_id_);
  node_info->set_node_type(node_type_);
  node_info->set_status(draining ? proto::internal::NodeStatus::NODE_STATUS_DRAINING
                                 : proto::internal::NodeStatus::NODE_STATUS_READY);
  node_info->set_grpc_address(grpc_address_);
  if (segment_store_ && primary_term_tracker_ != nullptr) {
    *node_info->mutable_vector_counts() =
        CountPrimaryVectors(*segment_store_, *primary_term_tracker_);
  }
  const bool acknowledged = SendToLeader(request);
  SendToOthers(request);
  if (acknowledged && draining) {
    const std::scoped_lock lock(mutex_);
    drain_acknowledged_ = true;
    changed_.notify_all();
  }
  return acknowledged;
}

grpc::Status HeartbeatSender::Send(Stub& stub, const proto::internal::HeartbeatRequest& request,
                                   std::chrono::seconds timeout,
                                   proto::internal::HeartbeatResponse* response) {
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + timeout);
  {
    const std::scoped_lock lock(mutex_);
    if (stop_) return grpc::Status(grpc::StatusCode::CANCELLED, "the heartbeats end");
    running_ = &context;
  }
  auto status = stub.Heartbeat(&context, request, response);
  const std::scoped_lock lock(mutex_);
  running_ = nullptr;
  return status;
}

bool HeartbeatSender::SendToLeader(const proto::internal::HeartbeatRequest& request) {
  proto::internal::HeartbeatResponse response;
  const auto status = Send(*leader_, request, kLeaderTimeout, &response);
  if (!status.ok() || !response.acknowledged()) {
    common::Logger::Instance().Warn("Heartbeat failed: {}", status.error_message());
    return false;
  }
  common::Logger::Instance().Debug("Heartbeat acknowledged by the leader of the coordinators");

  std::map<std::string, std::unique_ptr<Stub>> others;
  for (const auto& address : response.other_coordinators()) {
    auto known = others_.extract(address);
    others[address] = known ? std::move(known.mapped())
                            : proto::internal::InternalService::NewStub(tls_->MakeChannel(address));
  }
  others_ = std::move(others);

  // Sync the local primary-term view from the coordinator's
  // authoritative shard_primaries list. Coordinator pushes one
  // entry per shard this node is involved with (primary or
  // replica). The tracker gates writes against this view; out-of-
  // sync state defaults to "no entry" → write rejected with
  // FAILED_PRECONDITION rather than silently committing to a node
  // that's no longer primary.
  if (primary_term_tracker_ == nullptr) return true;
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
  return true;
}

void HeartbeatSender::SendToOthers(const proto::internal::HeartbeatRequest& request) {
  for (const auto& [address, stub] : others_) {
    // Only the answer of the leader counts.
    proto::internal::HeartbeatResponse response;
    if (const auto status = Send(*stub, request, kOtherTimeout, &response); !status.ok()) {
      common::Logger::Instance().Debug("Heartbeat to the coordinator {} failed: {}", address,
                                       status.error_message());
    }
  }
}

bool HeartbeatSender::Drain(std::chrono::milliseconds limit) {
  std::unique_lock lock(mutex_);
  draining_ = true;
  send_now_ = true;
  changed_.notify_all();
  // A heartbeat that runs says "ready". It ends before the next one starts, so
  // that the coordinator does not get it after one that says "draining".
  const bool acknowledged = changed_.wait_for(lock, limit, [this] { return drain_acknowledged_; });
  lock.unlock();
  if (acknowledged) {
    common::Logger::Instance().Info("Drain heartbeat acknowledged (node_id={})", node_id_);
  } else {
    common::Logger::Instance().Warn("Drain heartbeat failed (node_id={})", node_id_);
  }
  return acknowledged;
}

void HeartbeatSender::SendLoop() {
  common::Logger::Instance().Info("Heartbeat sender started (coordinators={})", coordinators_);

  while (true) {
    try {
      SendHeartbeat();
    } catch (const std::exception& e) {
      common::Logger::Instance().Error("Heartbeat error: {}", e.what());
    }

    std::unique_lock lock(mutex_);
    changed_.wait_for(lock, kInterval, [this] { return stop_ || send_now_; });
    if (stop_) break;
  }

  common::Logger::Instance().Info("Heartbeat sender stopped");
}

}  // namespace gvdb::cluster
