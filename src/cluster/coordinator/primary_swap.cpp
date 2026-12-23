// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// The primary swap of a shard.

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <map>
#include <mutex>
#include <optional>
#include <shared_mutex>

#include "absl/strings/str_cat.h"
#include "cluster/coordinator/coordinator.h"
#include "cluster/coordinator/internal_client.h"
#include "common/logger.h"
#include "core/status.h"
#include "storage/segment/segment.h"

namespace gvdb::cluster {

namespace {

constexpr std::chrono::seconds kPromoteTimeout{5};

// Longer than the time that a data node waits for its running writes
// (InternalServiceOptions::running_write_limit).
constexpr std::chrono::seconds kPauseTimeout{30};

}  // namespace

absl::Status Coordinator::TransferPrimary(core::ShardId shard_id, core::NodeId old_node,
                                          core::NodeId new_node) {
  if (new_node == core::kInvalidNodeId) {
    return absl::InvalidArgumentError(
        absl::StrCat("TransferPrimary: new_node must be a valid node id (shard ",
                     core::ToUInt16(shard_id), ")"));
  }
  if (new_node == old_node) {
    return absl::InvalidArgumentError(absl::StrCat("TransferPrimary: old_node == new_node (shard ",
                                                   core::ToUInt16(shard_id), ", node ",
                                                   core::ToUInt32(new_node), "): refusing no-op"));
  }
  if (old_node != core::kInvalidNodeId && client_factory_) {
    return SwapPrimary(shard_id, old_node, new_node);
  }

  // Nobody can give the data of the shard to the new node: the shard has no
  // primary, or the cluster has no data nodes to call.
  return ReplacePrimary(shard_id, new_node, std::nullopt);
}

absl::Status Coordinator::ReplacePrimary(core::ShardId shard_id, core::NodeId new_node,
                                         std::optional<uint64_t> last_version) {
  ASSIGN_OR_RETURN(const uint64_t new_term, ReserveTerm(shard_id));
  ASSIGN_OR_RETURN(const uint64_t first_version, PromoteOnNode(shard_id, new_node, new_term));
  // A clock that is wrong must not make a lost write of a good one. So the
  // earlier one of the two clocks counts.
  const auto now = std::chrono::system_clock::now();
  const VersionRange lost{.first = std::max(last_version.value_or(0) + 1,
                                            storage::Segment::VersionAt(now - kLostWriteTime)),
                          .end = std::min(first_version, storage::Segment::VersionAt(now))};
  RETURN_IF_ERROR(ChangeShards([&](ShardManager& shards) -> absl::Status {
    RETURN_IF_ERROR(shards.SetPrimaryNode(shard_id, new_node, new_term));
    RETURN_IF_ERROR(shards.EndLostWrites(shard_id, first_version));
    return last_version ? shards.AddLostWrites(shard_id, lost) : absl::OkStatus();
  }));
  common::Logger::Instance().Info("ReplacePrimary: shard={} new_node={} new_term={}",
                                  core::ToUInt16(shard_id), core::ToUInt32(new_node), new_term);
  return absl::OkStatus();
}

absl::StatusOr<uint64_t> Coordinator::ReserveTerm(core::ShardId shard_id) {
  uint64_t term = 0;
  RETURN_IF_ERROR(ChangeShards([&](ShardManager& shards) -> absl::Status {
    ASSIGN_OR_RETURN(term, shards.ReserveTerm(shard_id));
    return absl::OkStatus();
  }));
  return term;
}

absl::Status Coordinator::SwapPrimary(core::ShardId shard_id, core::NodeId old_node,
                                      core::NodeId new_node) {
  const std::scoped_lock copy_lock(CopyMutex(shard_id));
  ASSIGN_OR_RETURN(const auto view, shard_manager_->GetPrimaryNodeAndTerm(shard_id));
  if (view.node_id != old_node) {
    return absl::FailedPreconditionError(absl::StrCat("Node ", core::ToUInt32(old_node),
                                                      " is not the primary of shard ",
                                                      core::ToUInt16(shard_id), " any more"));
  }

  // Most of the data goes to the new node while the old one still takes
  // writes.
  std::map<core::CollectionId, uint32_t> collections;
  {
    std::shared_lock lock(collection_mutex_);
    collections = CollectionsOnShardLocked(shard_id);
  }
  RETURN_IF_ERROR(CopyShards(shard_id, collections, old_node, new_node, std::nullopt));

  ASSIGN_OR_RETURN(const uint64_t new_term, ReserveTerm(shard_id));
  auto status = PauseOnNode(shard_id, old_node, new_node, new_term);
  if (status.ok()) status = CopyAndPromote(shard_id, old_node, new_node, new_term);
  if (!status.ok()) {
    ResumePrimary(shard_id, old_node, new_node, new_term);
    return status;
  }
  common::Logger::Instance().Info("TransferPrimary: shard={} old_node={} new_node={} new_term={}",
                                  core::ToUInt16(shard_id), core::ToUInt32(old_node),
                                  core::ToUInt32(new_node), new_term);
  return absl::OkStatus();
}

absl::Status Coordinator::CopyAndPromote(core::ShardId shard_id, core::NodeId old_node,
                                         core::NodeId new_node, uint64_t new_term) {
  // After the end, the old primary goes on, and the next try has less to copy.
  const auto end = std::chrono::system_clock::now() + kPausedCopyTime;
  return CopyThenChange(
      shard_id, old_node, new_node, end, [&](ShardManager& shards) -> absl::Status {
        ASSIGN_OR_RETURN(const uint64_t first_version, PromoteOnNode(shard_id, new_node, new_term));
        RETURN_IF_ERROR(shards.SetPrimaryNode(shard_id, new_node, new_term));
        return shards.EndLostWrites(shard_id, first_version);
      });
}

absl::Status Coordinator::CopyThenChange(core::ShardId shard_id, core::NodeId source,
                                         core::NodeId target,
                                         std::optional<std::chrono::system_clock::time_point> end,
                                         absl::FunctionRef<absl::Status(ShardManager&)> change) {
  std::map<core::CollectionId, uint32_t> copied;
  while (true) {
    std::unique_lock lock(collection_mutex_);
    auto collections = CollectionsOnShardLocked(shard_id);
    std::erase_if(collections,
                  [&](const auto& collection) { return copied.contains(collection.first); });
    if (collections.empty()) {
      // The copy can take long, and the target can start to drain meanwhile.
      if (!node_registry_->IsNodeRoutable(core::ToUInt32(target))) {
        return absl::UnavailableError(
            absl::StrCat("node ", core::ToUInt32(target), " is not available any more"));
      }
      // A create holds the mutex until its collection is in the registry, so
      // no collection comes between the last look and the new shard map.
      Registry registry = CopyRegistryLocked();
      RETURN_IF_ERROR(change(registry.shards));
      return CommitRegistryLocked(std::move(registry));
    }
    lock.unlock();
    RETURN_IF_ERROR(CopyShards(shard_id, collections, source, target, end));
    copied.merge(collections);
  }
}

absl::Status Coordinator::CopyShards(core::ShardId shard_id,
                                     const std::map<core::CollectionId, uint32_t>& collections,
                                     core::NodeId source, core::NodeId target,
                                     std::optional<std::chrono::system_clock::time_point> end) {
  for (const auto& [collection_id, shard_index] : collections) {
    const auto copied = CopyShard(
        {.collection_id = collection_id, .shard_index = shard_index, .shard_id = shard_id}, source,
        target, end);
    if (absl::IsNotFound(copied.status())) {
      // The source has no data that the shard can lose.
      common::Logger::Instance().Warn("Nothing to copy: {}", copied.status().message());
      continue;
    }
    RETURN_IF_ERROR(copied.status());
  }
  return absl::OkStatus();
}

void Coordinator::ResumePrimary(core::ShardId shard_id, core::NodeId old_node,
                                core::NodeId new_node, uint64_t new_term) {
  // The old node refuses the term that it had before the pause, so it goes on
  // at the new one. After a commit without an answer, the registry of the group
  // counts: it can name the new node already. A new leader goes on without this
  // one.
  auto status = CheckLeader();
  if (status.ok()) {
    status = ChangeShards([&](ShardManager& shards) -> absl::Status {
      ASSIGN_OR_RETURN(const auto view, shards.GetPrimaryNodeAndTerm(shard_id));
      if (view.node_id != old_node) {
        return absl::FailedPreconditionError(
            absl::StrCat("node ", core::ToUInt32(view.node_id), " is its primary now"));
      }
      // The load of the registry gives the old node a new term too.
      if (view.term < new_term) return shards.SetPrimaryNode(shard_id, old_node, new_term);
      new_term = view.term;
      return absl::OkStatus();
    });
  }
  if (!status.ok()) {
    common::Logger::Instance().Warn("Shard {} does not go back to node {}: {}",
                                    core::ToUInt16(shard_id), core::ToUInt32(old_node),
                                    status.message());
    return;
  }
  if (const auto promoted = PromoteOnNode(shard_id, old_node, new_term).status(); !promoted.ok()) {
    // The next heartbeat of the node also gives it the term.
    common::Logger::Instance().Warn("Shard {} takes no writes on node {} yet: {}",
                                    core::ToUInt16(shard_id), core::ToUInt32(old_node),
                                    promoted.message());
  }
  // The new node has the promotion when only its answer was lost.
  if (const auto paused = PauseOnNode(shard_id, new_node, old_node, new_term + 1); !paused.ok()) {
    common::Logger::Instance().Debug("Node {} is not told about the primary of shard {}: {}",
                                     core::ToUInt32(new_node), core::ToUInt16(shard_id),
                                     paused.message());
  }
}

absl::Status Coordinator::PauseOnNode(core::ShardId shard_id, core::NodeId node_id,
                                      core::NodeId new_primary, uint64_t new_term) {
  auto* client = GetOrCreateDataNodeClient(node_id);
  if (!client) {
    return absl::UnavailableError(
        absl::StrCat("No connection to data node ", core::ToUInt32(node_id)));
  }
  proto::internal::PausePrimaryRequest request;
  request.set_shard_id(core::ToUInt16(shard_id));
  request.set_new_term(new_term);
  request.set_new_primary_node_id(core::ToUInt32(new_primary));
  proto::internal::PausePrimaryResponse response;
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + kPauseTimeout);
  auto status = RpcResult(client->PausePrimary(&context, request, &response), response);
  if (status.ok()) return status;
  return absl::Status(status.code(),
                      absl::StrCat("PausePrimary of shard ", core::ToUInt16(shard_id), " on node ",
                                   core::ToUInt32(node_id), ": ", status.message()));
}

absl::StatusOr<uint64_t> Coordinator::PromoteOnNode(core::ShardId shard_id, core::NodeId node_id,
                                                    uint64_t new_term) {
  if (!client_factory_) return storage::Segment::VersionAt(std::chrono::system_clock::now());
  auto* client = GetOrCreateDataNodeClient(node_id);
  if (!client) {
    return absl::UnavailableError(
        absl::StrCat("No connection to data node ", core::ToUInt32(node_id)));
  }
  proto::internal::PreparePromoteRequest request;
  request.set_shard_id(core::ToUInt16(shard_id));
  request.set_new_term(new_term);
  proto::internal::PreparePromoteResponse response;
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + kPromoteTimeout);
  auto status = RpcResult(client->PreparePromote(&context, request, &response), response);
  if (status.ok()) return response.first_version();
  return absl::Status(
      status.code(), absl::StrCat("PreparePromote of shard ", core::ToUInt16(shard_id), " on node ",
                                  core::ToUInt32(node_id), ": ", status.message()));
}

}  // namespace gvdb::cluster
