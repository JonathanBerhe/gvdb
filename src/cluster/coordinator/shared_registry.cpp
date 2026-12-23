// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// The registry that the coordinators share through their Raft group: who can
// use it, how a new leader loads it, and how the leader changes it.

#include <chrono>
#include <map>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <utility>

#include "cluster/coordinator/coordinator.h"
#include "cluster/coordinator/registry.h"
#include "common/logger.h"
#include "core/status.h"

namespace gvdb::cluster {

namespace {

// How long a new leader waits for the first heartbeat of a node that has
// shards. It is longer than the heartbeat timeout, because the data nodes can
// start at the same time as the coordinator and load their segments first. A
// failover in that time loses the writes that no replica has.
constexpr std::chrono::minutes kReturnTime{5};

absl::Status NotTheLeader() { return absl::UnavailableError("This coordinator is not the leader"); }

}  // namespace

absl::Status Coordinator::CheckLeader() {
  if (!document_) return absl::OkStatus();
  const auto term = document_->LeaderTerm();
  if (!term) return NotTheLeader();
  if (loaded_term_.load(std::memory_order_acquire) == *term) return absl::OkStatus();
  const std::unique_lock lock(collection_mutex_);
  return LoadRegistryLocked(*term);
}

absl::Status Coordinator::LoadRegistryLocked(uint64_t term) {
  // Another thread loaded it while this one waited for the lock.
  if (loaded_term_.load(std::memory_order_acquire) == term) return absl::OkStatus();
  ASSIGN_OR_RETURN(const std::string document, document_->Read(term));

  if (document.empty()) {
    // The first leader of a new cluster.
    Registry registry{.shards = *shard_manager_};
    registry.shards.SetShards({});
    InstallRegistryLocked(std::move(registry));
  } else {
    ASSIGN_OR_RETURN(Registry registry, ParseRegistry(document, *shard_manager_));
    registry.shards.EndUnfinishedSwaps();
    InstallRegistryLocked(std::move(registry));
  }
  // In a term that goes on, this coordinator got all heartbeats.
  if (std::exchange(last_loaded_term_, term) != term) {
    for (const auto& [id, address] : shared_addresses_) {
      node_registry_->ExpectNode(core::ToUInt32(id), address, kReturnTime);
    }
  }
  loaded_term_.store(term, std::memory_order_release);
  common::Logger::Instance().Info(
      "This coordinator is the leader in term {} and has the registry: {} collections, next ID {}",
      term, collections_.size(), next_collection_id_);
  return absl::OkStatus();
}

void Coordinator::InstallRegistryLocked(Registry registry) {
  next_collection_id_ = registry.next_collection_id;
  collections_ = std::move(registry.collections);
  dropped_collections_ = std::move(registry.dropped_collections);
  collection_name_to_id_.clear();
  for (const auto& [id, metadata] : collections_) {
    collection_name_to_id_[metadata.collection_name] = id;
  }
  shard_manager_->SetShards(registry.shards.GetAllShards());
  shared_addresses_ = std::move(registry.node_addresses);
  node_registry_->RequestDrain(std::move(registry.draining_nodes));
}

Registry Coordinator::CopyRegistryLocked() const {
  return {.next_collection_id = next_collection_id_,
          .collections = collections_,
          .dropped_collections = dropped_collections_,
          .shards = *shard_manager_,
          .node_addresses = shared_addresses_,
          .draining_nodes = node_registry_->DrainRequests()};
}

std::map<core::NodeId, std::string> Coordinator::AddressesOf(const ShardManager& shards) const {
  std::map<core::NodeId, std::string> addresses;
  const auto add = [&](core::NodeId id) {
    addresses.try_emplace(id, node_registry_->AddressOf(core::ToUInt32(id)));
  };
  for (const auto& shard : shards.GetAllShards()) {
    if (shard.primary_node == core::kInvalidNodeId) continue;
    add(shard.primary_node);
    for (const auto replica : shard.replica_nodes) add(replica);
  }
  return addresses;
}

void Coordinator::ShareNodeAddresses() {
  {
    const std::shared_lock lock(collection_mutex_);
    if (AddressesOf(*shard_manager_) == shared_addresses_) return;
  }
  // Each commit takes the current addresses.
  (void)ChangeShards([](ShardManager& /*shards*/) { return absl::OkStatus(); });
}

absl::Status Coordinator::CommitRegistryLocked(Registry registry) {
  registry.node_addresses = AddressesOf(registry.shards);
  if (document_) {
    const uint64_t term = loaded_term_.load(std::memory_order_acquire);
    if (term == 0) return NotTheLeader();
    if (auto status = document_->Write(term, ToJson(registry)); !status.ok()) {
      // The group can have the change or not. The next CheckLeader() loads the
      // registry that counts.
      loaded_term_.store(0, std::memory_order_release);
      common::Logger::Instance().Error("The coordinators did not take a change of the registry: {}",
                                       status.message());
      return status;
    }
  }
  InstallRegistryLocked(std::move(registry));
  return absl::OkStatus();
}

absl::Status Coordinator::ChangeShards(absl::FunctionRef<absl::Status(ShardManager&)> change) {
  const std::unique_lock lock(collection_mutex_);
  Registry registry = CopyRegistryLocked();
  RETURN_IF_ERROR(change(registry.shards));
  return CommitRegistryLocked(std::move(registry));
}

}  // namespace gvdb::cluster
