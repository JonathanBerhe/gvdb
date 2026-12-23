// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "cluster/coordinator/node_registry.h"
#include "common/logger.h"

#include <algorithm>
#include <ranges>
#include <utility>

namespace gvdb::cluster {

NodeRegistry::NodeRegistry(std::chrono::milliseconds heartbeat_timeout, Clock clock)
    : heartbeat_timeout_(heartbeat_timeout), clock_(std::move(clock)) {
  common::Logger::Instance().Info("NodeRegistry initialized (timeout={}ms)",
                                  heartbeat_timeout.count());
}

NodeRegistry::~NodeRegistry() {
  common::Logger::Instance().Info("NodeRegistry shutting down ({} registered nodes)",
                                  nodes_.size());
}

void NodeRegistry::UpdateNode(const proto::internal::NodeInfo& node_info) {
  std::unique_lock lock(mutex_);

  uint32_t node_id = node_info.node_id();
  auto now = clock_();
  const bool is_draining = node_info.status() == proto::internal::NodeStatus::NODE_STATUS_DRAINING;

  expected_.erase(node_id);
  auto it = nodes_.find(node_id);
  if (it != nodes_.end()) {
    // Merge incoming heartbeat into the existing record rather than wholesale
    // replacing it. Heartbeats carry a sparse NodeInfo (identity + status
    // only; drain heartbeats especially). We preserve observability fields
    // (memory/disk/perf counters) from the previous heartbeat when the
    // incoming value is zero, so the DRAINING transition does not clobber
    // the last known resource snapshot used by GetClusterHealth.
    const bool was_draining = it->second.IsDraining();
    auto& stored = it->second.info;

    // Identity + status: always overwrite.
    stored.set_node_id(node_info.node_id());
    stored.set_node_type(node_info.node_type());
    stored.set_status(node_info.status());
    if (!node_info.grpc_address().empty()) {
      stored.set_grpc_address(node_info.grpc_address());
    }

    // Resource fields: only overwrite when the incoming message provides a
    // non-zero value (proto3 cannot distinguish "unset" from "zero").
    if (node_info.memory_total_bytes() > 0) {
      stored.set_memory_total_bytes(node_info.memory_total_bytes());
      stored.set_memory_used_bytes(node_info.memory_used_bytes());
    }
    if (node_info.disk_total_bytes() > 0) {
      stored.set_disk_total_bytes(node_info.disk_total_bytes());
      stored.set_disk_used_bytes(node_info.disk_used_bytes());
    }

    if (node_info.has_vector_counts()) {
      *stored.mutable_vector_counts() = node_info.vector_counts();
    }

    it->second.last_heartbeat = now;
    it->second.total_heartbeats++;
    // A heartbeat ends a failure, so a later failure counts from 1 again.
    it->second.missed_heartbeats = 0;

    if (is_draining && !was_draining) {
      common::Logger::Instance().Info("Node {} entered DRAINING state (type={}, address={})",
                                      node_id, std::to_underlying(node_info.node_type()),
                                      node_info.grpc_address());
    } else {
      common::Logger::Instance().Debug("Updated node {} (type={}, total_heartbeats={})", node_id,
                                       std::to_underlying(node_info.node_type()),
                                       it->second.total_heartbeats);
    }
  } else {
    // Register new node
    RegisteredNode node;
    node.info = node_info;
    node.last_heartbeat = now;
    node.registered_at = now;
    node.total_heartbeats = 1;
    node.missed_heartbeats = 0;
    node.drain_requested = drain_requests_.contains(core::MakeNodeId(node_id));

    nodes_[node_id] = std::move(node);

    common::Logger::Instance().Info("Registered new node {} (type={}, address={}{})", node_id,
                                    std::to_underlying(node_info.node_type()),
                                    node_info.grpc_address(), is_draining ? ", DRAINING" : "");
  }
}

void NodeRegistry::ExpectNode(uint32_t node_id, const std::string& address,
                              std::chrono::milliseconds time) {
  std::unique_lock lock(mutex_);
  const auto now = clock_();
  const auto node = nodes_.find(node_id);
  if (node != nodes_.end()) {
    if (node->second.IsHealthy(heartbeat_timeout_, now)) return;
    nodes_.erase(node);
  }
  expected_[node_id] = {.address = address, .due = now + time};
}

std::string NodeRegistry::AddressOf(uint32_t node_id) const {
  const std::shared_lock lock(mutex_);
  if (const auto node = nodes_.find(node_id); node != nodes_.end()) {
    return node->second.info.grpc_address();
  }
  const auto expected = expected_.find(node_id);
  return expected == expected_.end() ? std::string{} : expected->second.address;
}

void NodeRegistry::RequestDrain(std::set<core::NodeId> node_ids) {
  const std::unique_lock lock(mutex_);
  drain_requests_ = std::move(node_ids);
  for (auto& [id, node] : nodes_) {
    node.drain_requested = drain_requests_.contains(core::MakeNodeId(id));
  }
}

std::set<core::NodeId> NodeRegistry::DrainRequests() const {
  const std::shared_lock lock(mutex_);
  return drain_requests_;
}

bool NodeRegistry::GetNode(uint32_t node_id, RegisteredNode* node) const {
  std::shared_lock lock(mutex_);

  auto it = nodes_.find(node_id);
  if (it == nodes_.end()) {
    return false;
  }

  if (node) {
    *node = it->second;
  }
  return true;
}

std::vector<RegisteredNode> NodeRegistry::GetAllNodes() const {
  std::shared_lock lock(mutex_);

  auto result = nodes_ | std::views::values | std::ranges::to<std::vector>();

  return result;
}

uint32_t NodeRegistry::HighestCollectionId() const {
  uint32_t highest = 0;
  for (const auto& node : GetAllNodes()) {
    highest = std::max(highest, node.info.vector_counts().highest_collection_id());
  }
  return highest;
}

std::vector<RegisteredNode> NodeRegistry::GetHealthyNodes() const {
  std::shared_lock lock(mutex_);

  const auto now = clock_();
  std::vector<RegisteredNode> result;

  for (const auto& [id, node] : nodes_) {
    if (node.IsHealthy(heartbeat_timeout_, now)) {
      result.push_back(node);
    }
  }

  return result;
}

std::vector<RegisteredNode> NodeRegistry::GetHealthyNodesByType(
    proto::internal::NodeType type) const {
  std::shared_lock lock(mutex_);

  const auto now = clock_();
  std::vector<RegisteredNode> result;

  for (const auto& [id, node] : nodes_) {
    if (node.info.node_type() == type && node.IsHealthy(heartbeat_timeout_, now)) {
      result.push_back(node);
    }
  }

  return result;
}

std::vector<RegisteredNode> NodeRegistry::GetRoutableNodesByType(
    proto::internal::NodeType type) const {
  std::shared_lock lock(mutex_);

  const auto now = clock_();
  std::vector<RegisteredNode> result;
  for (const auto& [id, node] : nodes_) {
    if (node.info.node_type() == type && node.IsRoutable(heartbeat_timeout_, now)) {
      result.push_back(node);
    }
  }
  return result;
}

bool NodeRegistry::IsNodeHealthy(uint32_t node_id) const {
  std::shared_lock lock(mutex_);
  const auto it = nodes_.find(node_id);
  return it != nodes_.end() && it->second.IsHealthy(heartbeat_timeout_, clock_());
}

bool NodeRegistry::IsNodeRoutable(uint32_t node_id) const {
  std::shared_lock lock(mutex_);
  auto it = nodes_.find(node_id);
  if (it == nodes_.end()) return false;
  return it->second.IsRoutable(heartbeat_timeout_, clock_());
}

std::vector<RegisteredNode> NodeRegistry::GetDrainingNodes() const {
  std::shared_lock lock(mutex_);

  const auto now = clock_();
  std::vector<RegisteredNode> result;
  for (const auto& [id, node] : nodes_) {
    // Only include nodes that are *actively* draining: the last heartbeat is
    // still within the timeout. A draining node whose
    // heartbeat has expired is stale: the failure-detection path handles it.
    if (node.IsDraining() && node.IsHealthy(heartbeat_timeout_, now)) {
      result.push_back(node);
    }
  }
  return result;
}

void NodeRegistry::RemoveNode(uint32_t node_id) {
  std::unique_lock lock(mutex_);

  expected_.erase(node_id);
  auto it = nodes_.find(node_id);
  if (it != nodes_.end()) {
    common::Logger::Instance().Info("Removed node {} from registry", node_id);
    nodes_.erase(it);
  }
}

NodeRegistry::ClusterStats NodeRegistry::GetClusterStats() const {
  std::shared_lock lock(mutex_);

  const auto now = clock_();
  ClusterStats stats;
  stats.total_nodes = nodes_.size();

  for (const auto& [id, node] : nodes_) {
    if (node.IsHealthy(heartbeat_timeout_, now)) {
      stats.healthy_nodes++;
    } else {
      stats.failed_nodes++;
    }

    switch (node.info.node_type()) {
      case proto::internal::NodeType::NODE_TYPE_COORDINATOR:
        stats.coordinators++;
        break;
      case proto::internal::NodeType::NODE_TYPE_DATA_NODE:
        stats.data_nodes++;
        break;
      case proto::internal::NodeType::NODE_TYPE_QUERY_NODE:
        stats.query_nodes++;
        break;
      case proto::internal::NodeType::NODE_TYPE_PROXY:
        stats.proxies++;
        break;
      default:
        break;
    }
  }

  return stats;
}

std::vector<NodeRegistry::FailedNode> NodeRegistry::DetectFailedNodes() {
  std::unique_lock lock(mutex_);

  const auto now = clock_();
  std::vector<FailedNode> failed;

  for (auto& [id, node] : nodes_) {
    if (!node.IsHealthy(heartbeat_timeout_, now)) {
      node.missed_heartbeats++;
      failed.push_back(
          {.node_id = id, .passes = node.missed_heartbeats, .drained = node.IsDraining()});

      // Warn once per failure. A node that stays down is reported on every
      // pass, so later passes log at debug level.
      const auto since_ms = node.TimeSinceLastHeartbeat(now).count();
      if (node.missed_heartbeats == 1 && !node.IsDraining()) {
        common::Logger::Instance().Warn(
            "Node {} appears to have failed (last heartbeat {}ms ago, missed={})", id, since_ms,
            node.missed_heartbeats);
      } else {
        common::Logger::Instance().Debug(
            "Node {} is still down (last heartbeat {}ms ago, missed={})", id, since_ms,
            node.missed_heartbeats);
      }
    }
  }

  for (auto& [id, node] : expected_) {
    if (now < node.due) continue;
    ++node.missed_passes;
    failed.push_back({.node_id = id, .passes = node.missed_passes});
  }

  return failed;
}

}  // namespace gvdb::cluster
