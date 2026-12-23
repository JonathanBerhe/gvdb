// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Coordinator: construction, start, shutdown and id allocation. The other
// files in this folder hold the rest of the Coordinator methods, one file
// per responsibility.

#include "cluster/coordinator/coordinator.h"
#include <chrono>
#include <mutex>
#include <set>
#include <thread>
#include "cluster/coordinator/internal_client.h"
#include "common/logger.h"

namespace gvdb::cluster {

Coordinator::Coordinator(std::shared_ptr<ShardManager> shard_manager,
                         std::shared_ptr<NodeRegistry> node_registry, CoordinatorOptions options)
    : shard_manager_(std::move(shard_manager)),
      node_registry_(std::move(node_registry)),
      registry_path_(options.registry_dir.empty() ? std::string()
                                                  : options.registry_dir + "/registry.json"),
      is_leader_(std::move(options.is_leader)),
      health_check_interval_(options.health_check_interval),
      repair_time_(options.repair_time),
      leftover_time_(options.leftover_time),
      rebalance_interval_(options.rebalance_interval),
      client_factory_(std::move(options.client_factory)),
      backup_manager_(std::move(options.backup_manager)),
      restore_manager_(std::move(options.restore_manager)) {
  common::Logger::Instance().Info(
      "Coordinator initialized (using NodeRegistry, distributed_mode={})",
      client_factory_ != nullptr);
}

Coordinator::~Coordinator() { Shutdown().IgnoreError(); }

absl::Status Coordinator::Start(const std::string& bind_address) {
  common::Logger::Instance().Info("Starting coordinator on {}", bind_address);

  running_.store(true, std::memory_order_release);
  stopping_.store(false, std::memory_order_release);
  StartHealthCheckLoop();
  rebalance_thread_ = std::make_unique<std::thread>([this] { RebalanceLoop(); });

  return absl::OkStatus();
}

absl::Status Coordinator::Shutdown() {
  if (!running_.exchange(false, std::memory_order_acq_rel)) return absl::OkStatus();
  common::Logger::Instance().Info("Shutting down coordinator");
  stopping_.store(true, std::memory_order_release);
  StopHealthCheckLoop();
  if (rebalance_thread_ && rebalance_thread_->joinable()) rebalance_thread_->join();
  return absl::OkStatus();
}

core::CollectionId Coordinator::AllocateCollectionId() {
  return core::MakeCollectionId(next_collection_id_.fetch_add(1, std::memory_order_relaxed));
}

core::Timestamp Coordinator::GetCurrentTimestamp() const {
  auto now = std::chrono::system_clock::now();
  return std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()).count();
}

}  // namespace gvdb::cluster
