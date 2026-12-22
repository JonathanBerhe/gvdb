// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Collection create, drop, lookup and list, and the shard assignment of a
// new collection.

#include <algorithm>
#include <chrono>
#include <mutex>
#include <optional>
#include <ranges>
#include <set>
#include <unordered_map>
#include <utility>
#include <vector>
#include "absl/strings/str_cat.h"
#include "cluster/coordinator/coordinator.h"
#include "cluster/coordinator/internal_client.h"
#include "common/logger.h"
#include "core/collection_name.h"
#include "core/status.h"
#include "core/type_names.h"
#include "rpc/proto_conversions.h"

namespace gvdb::cluster {

namespace {

// The deadline of one segment RPC. A create and a drop hold collection_mutex_
// during these calls, so a data node that hangs must not block them.
constexpr auto kSegmentRpcTimeout = std::chrono::seconds(10);

}  // namespace

absl::StatusOr<core::CollectionId> Coordinator::CreateCollection(
    const std::string& name, core::Dimension dimension, core::MetricType metric_type,
    core::IndexType index_type, size_t replication_factor, size_t num_shards) {
  RETURN_IF_ERROR(core::CheckCollectionName(name));
  RETURN_IF_ERROR(CheckLeader());
  std::unique_lock lock(collection_mutex_);

  if (num_shards == 0) num_shards = 1;

  if (collection_name_to_id_.contains(name)) {
    return absl::AlreadyExistsError(absl::StrCat("Collection already exists: ", name));
  }

  Registry registry = CopyRegistryLocked();
  auto shard_ids = AssignShards(num_shards, replication_factor, registry.shards);
  if (!shard_ids.ok()) {
    return shard_ids.status();
  }

  meta::CollectionMetadata metadata;
  metadata.collection_id = core::MakeCollectionId(registry.next_collection_id++);
  metadata.collection_name = name;
  metadata.dimension = dimension;
  metadata.metric_type = metric_type;
  metadata.index_type = index_type;
  metadata.num_shards = num_shards;
  metadata.replication_factor = replication_factor;
  metadata.shard_ids = std::move(*shard_ids);
  metadata.created_at = GetCurrentTimestamp();
  metadata.updated_at = metadata.created_at;

  if (client_factory_) {
    // The data nodes see the collection ID and the new primaries from here on.
    // The registry gets both first, so that a new leader does not use the ID
    // again.
    RETURN_IF_ERROR(CommitRegistryLocked(registry));
    for (uint32_t i = 0; i < metadata.shard_ids.size(); ++i) {
      auto status = CreateShardSegment(metadata, i);
      if (status.ok()) continue;
      common::Logger::Instance().Error("Collection '{}' not created: {}", name, status.message());
      if (auto cleanup = DeleteCollectionSegments(metadata); !cleanup.ok()) {
        common::Logger::Instance().Warn("Collection '{}' can leave segments on a data node: {}",
                                        name, cleanup.message());
      }
      ReleaseShards(metadata, registry.shards);
      // The shards of a failed release have a primary and no collection. The
      // next collection that uses them gives them a new one.
      CommitRegistryLocked(std::move(registry)).IgnoreError();
      return status;
    }
  }

  registry.collections[metadata.collection_id] = metadata;
  if (auto status = CommitRegistryLocked(std::move(registry)); !status.ok()) {
    // Unavailable means that the collection is in no registry, so nobody drops
    // it later.
    if (client_factory_ && absl::IsUnavailable(status)) {
      DeleteCollectionSegments(metadata).IgnoreError();
    }
    return status;
  }

  common::Logger::Instance().Info(
      "Created collection '{}' ID={} (dim={}, shards={}, replication={})", name,
      core::ToUInt32(metadata.collection_id), dimension, num_shards, replication_factor);
  return metadata.collection_id;
}

absl::Status Coordinator::CreateShardSegment(const meta::CollectionMetadata& metadata,
                                             uint32_t shard_index) {
  const core::ShardId shard_id = metadata.shard_ids[shard_index];
  const core::SegmentId segment_id = core::ShardSegmentId(metadata.collection_id, shard_index);

  auto view = shard_manager_->GetPrimaryNodeAndTerm(shard_id);
  if (!view.ok()) return view.status();
  const core::NodeId node_id = view->node_id;
  auto* client = GetOrCreateDataNodeClient(node_id);
  if (!client) {
    return absl::UnavailableError(absl::StrCat("No connection to data node ",
                                               core::ToUInt32(node_id), " for shard ",
                                               core::ToUInt16(shard_id)));
  }

  // Push the primary record before the segment. The write gate of the data
  // node accepts a write only when the term of the write matches its record.
  // Without this push the record arrives with the next heartbeat, and until
  // then each insert fails. The heartbeat also repairs a failed push, so a
  // failure here does not fail the create.
  if (const auto status = PromoteOnNode(shard_id, node_id, view->term); !status.ok()) {
    common::Logger::Instance().Warn(
        "CreateCollection: the write gate gets its term with the next heartbeat: {}",
        status.message());
  }

  proto::internal::CreateSegmentRequest request;
  request.set_segment_id(core::ToUInt64(segment_id));
  request.set_collection_id(core::ToUInt32(metadata.collection_id));
  request.set_dimension(metadata.dimension);
  request.set_metric_type(core::ToString(metadata.metric_type));
  request.set_index_type(core::ToString(metadata.index_type));
  proto::internal::CreateSegmentResponse response;
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + kSegmentRpcTimeout);
  auto status = RpcResult(client->CreateSegment(&context, request, &response), response);
  if (!status.ok()) {
    return absl::Status(
        status.code(),
        absl::StrCat("Failed to create segment ", core::ToUInt64(segment_id), " on data node ",
                     core::ToUInt32(node_id), ": ", status.message()));
  }
  common::Logger::Instance().Info("Created segment {} (shard {}) on node {}",
                                  core::ToUInt64(segment_id), shard_index, core::ToUInt32(node_id));
  return absl::OkStatus();
}

absl::Status Coordinator::DropCollection(const std::string& name) {
  RETURN_IF_ERROR(CheckLeader());
  std::unique_lock lock(collection_mutex_);

  auto name_it = collection_name_to_id_.find(name);
  if (name_it == collection_name_to_id_.end()) {
    return absl::NotFoundError(absl::StrCat("Collection not found: ", name));
  }

  auto coll_it = collections_.find(name_it->second);
  if (coll_it == collections_.end()) {
    return absl::InternalError("Collection metadata inconsistency");
  }
  const meta::CollectionMetadata metadata = coll_it->second;

  if (client_factory_) {
    if (auto status = DeleteCollectionSegments(metadata); !status.ok()) {
      common::Logger::Instance().Error("Collection '{}' not dropped: {}", name, status.message());
      return status;
    }
  }

  Registry registry = CopyRegistryLocked();
  registry.collections.erase(metadata.collection_id);
  registry.dropped_collections.insert(metadata.collection_id);
  ReleaseShards(metadata, registry.shards);
  RETURN_IF_ERROR(CommitRegistryLocked(std::move(registry)));

  common::Logger::Instance().Info("Dropped collection '{}' (ID: {})", name,
                                  core::ToUInt32(metadata.collection_id));
  return absl::OkStatus();
}

absl::Status Coordinator::DeleteCollectionSegments(const meta::CollectionMetadata& metadata) {
  std::set<core::NodeId> nodes;
  for (const auto& shard_id : metadata.shard_ids) {
    if (auto primary = shard_manager_->GetPrimaryNode(shard_id); primary.ok()) {
      nodes.insert(*primary);
    }
    if (auto replicas = shard_manager_->GetReplicaNodes(shard_id); replicas.ok()) {
      nodes.insert(replicas->begin(), replicas->end());
    }
  }
  nodes.erase(core::kInvalidNodeId);

  absl::Status result = absl::OkStatus();
  for (const auto& node_id : nodes) {
    auto status = DeleteSegmentsOnNode(metadata.collection_id, node_id);
    if (status.ok()) continue;
    result.Update(absl::Status(
        status.code(),
        absl::StrCat("Failed to delete the segments of collection '", metadata.collection_name,
                     "' on data node ", core::ToUInt32(node_id), ": ", status.message())));
  }
  return result;
}

absl::StatusOr<proto::internal::ListSegmentsResponse> Coordinator::ListSegmentsOnNode(
    core::CollectionId collection_id, std::optional<uint32_t> shard_index, core::NodeId node_id) {
  auto* client = GetOrCreateDataNodeClient(node_id);
  if (!client) return absl::UnavailableError("no connection");

  proto::internal::ListSegmentsRequest request;
  request.set_collection_id(core::ToUInt32(collection_id));
  if (shard_index) request.set_shard_id(*shard_index);
  proto::internal::ListSegmentsResponse response;
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + kSegmentRpcTimeout);
  RETURN_IF_ERROR(rpc::FromGrpcStatus(client->ListSegments(&context, request, &response)));
  return response;
}

absl::Status Coordinator::DeleteSegmentsOnNode(core::CollectionId collection_id,
                                               core::NodeId node_id) {
  // The node also holds segments that the coordinator does not know: the ones
  // that replaced a full segment, and the copies of a replica.
  ASSIGN_OR_RETURN(const auto segments, ListSegmentsOnNode(collection_id, std::nullopt, node_id));
  for (const auto& segment : segments.segments()) {
    RETURN_IF_ERROR(DeleteSegmentOnNode(segment.segment_id(), node_id));
  }
  return absl::OkStatus();
}

absl::Status Coordinator::DeleteSegmentOnNode(uint64_t segment_id, core::NodeId node_id) {
  auto* client = GetOrCreateDataNodeClient(node_id);
  if (!client) return absl::UnavailableError("no connection");

  proto::internal::DeleteSegmentRequest request;
  request.set_segment_id(segment_id);
  request.set_force(true);
  proto::internal::DeleteSegmentResponse response;
  grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + kSegmentRpcTimeout);
  return RpcResult(client->DeleteSegment(&context, request, &response), response);
}

bool Coordinator::IsShardInUse(core::ShardId shard_id, core::CollectionId except) const {
  return std::ranges::any_of(collections_, [&](const auto& collection) {
    return collection.first != except &&
           std::ranges::contains(collection.second.shard_ids, shard_id);
  });
}

std::map<core::CollectionId, uint32_t> Coordinator::CollectionsOnShardLocked(
    core::ShardId shard_id) const {
  std::map<core::CollectionId, uint32_t> result;
  for (const auto& [collection_id, metadata] : collections_) {
    const auto it = std::ranges::find(metadata.shard_ids, shard_id);
    if (it == metadata.shard_ids.end()) continue;
    result[collection_id] = static_cast<uint32_t>(it - metadata.shard_ids.begin());
  }
  return result;
}

void Coordinator::ReleaseShards(const meta::CollectionMetadata& metadata,
                                ShardManager& shards) const {
  for (const auto& shard_id : metadata.shard_ids) {
    if (IsShardInUse(shard_id, metadata.collection_id)) continue;
    if (auto status = shards.SetPrimaryNode(shard_id, core::kInvalidNodeId); !status.ok()) {
      common::Logger::Instance().Warn("Failed to clear primary for shard {}: {}",
                                      core::ToUInt16(shard_id), status.message());
    }
    auto replicas = shards.GetReplicaNodes(shard_id);
    if (!replicas.ok()) continue;
    for (const auto& replica : *replicas) {
      if (auto status = shards.RemoveReplica(shard_id, replica); !status.ok()) {
        common::Logger::Instance().Warn("Failed to remove replica {} from shard {}: {}",
                                        core::ToUInt32(replica), core::ToUInt16(shard_id),
                                        status.message());
      }
    }
  }
}

absl::StatusOr<meta::CollectionMetadata> Coordinator::GetCollectionMetadata(
    const std::string& name) const {
  std::shared_lock lock(collection_mutex_);

  auto name_it = collection_name_to_id_.find(name);
  if (name_it == collection_name_to_id_.end()) {
    return absl::NotFoundError(absl::StrCat("Collection not found: ", name));
  }

  auto it = collections_.find(name_it->second);
  if (it == collections_.end()) {
    return absl::InternalError("Collection metadata inconsistency");
  }

  return it->second;
}

absl::StatusOr<meta::CollectionMetadata> Coordinator::GetCollectionMetadata(
    core::CollectionId id) const {
  std::shared_lock lock(collection_mutex_);

  auto it = collections_.find(id);
  if (it == collections_.end()) {
    return absl::NotFoundError(absl::StrCat("Collection not found: ", core::ToUInt32(id)));
  }

  return it->second;
}

std::vector<meta::CollectionMetadata> Coordinator::ListCollections() const {
  std::unordered_map<uint32_t, uint64_t> vectors;
  for (const auto& node : node_registry_->GetHealthyNodes()) {
    for (const auto& [collection_id, count] : node.info.vector_counts().by_collection()) {
      vectors[collection_id] += count;
    }
  }

  std::shared_lock lock(collection_mutex_);
  auto result = collections_ | std::views::values | std::ranges::to<std::vector>();
  for (auto& collection : result) {
    const auto it = vectors.find(core::ToUInt32(collection.collection_id));
    if (it != vectors.end()) collection.total_vectors = it->second;
  }
  return result;
}

absl::StatusOr<std::vector<core::ShardId>> Coordinator::AssignShards(size_t num_shards,
                                                                     size_t replication_factor,
                                                                     ShardManager& shards) const {
  auto data_nodes = GetHealthyNodes(meta::NodeType::DATA_NODE);
  if (data_nodes.empty()) {
    return absl::FailedPreconditionError("No healthy data nodes available");
  }

  if (data_nodes.size() < replication_factor) {
    return absl::FailedPreconditionError(
        absl::StrCat("Not enough data nodes for replication factor ", replication_factor, " (have ",
                     data_nodes.size(), " nodes)"));
  }

  // Shard i of a collection is shard i of the cluster. ShardManager creates
  // the shards 0..GetTotalShards()-1. A hash (AssignShard) is not usable
  // here: it can give two shards of one collection the same cluster shard.
  const size_t cluster_shards = shards.GetTotalShards();
  if (num_shards > cluster_shards) {
    return absl::FailedPreconditionError(
        absl::StrCat("Collection requested ", num_shards,
                     " shards but the cluster's "
                     "ShardManager only has ",
                     cluster_shards, " (start the cluster with at least that many shards)"));
  }

  std::vector<core::ShardId> shard_ids;
  shard_ids.reserve(num_shards);
  for (size_t i = 0; i < num_shards; ++i) {
    const core::ShardId shard_id = core::MakeShardId(static_cast<uint16_t>(i));
    shard_ids.push_back(shard_id);

    // Other collections can use this shard already. Their segments are on its
    // primary, so the primary must stay. GetPrimaryNode gives an error for a
    // shard that has none.
    const auto current = shards.GetPrimaryNode(shard_id);
    core::NodeId primary = data_nodes[i % data_nodes.size()].node_id;
    if (current.ok() && IsShardInUse(shard_id, core::kInvalidCollectionId)) {
      primary = *current;
    } else {
      RETURN_IF_ERROR(shards.SetPrimaryNode(shard_id, primary));
    }

    // Add replicas until the shard has enough of them.
    ASSIGN_OR_RETURN(auto replicas, shards.GetReplicaNodes(shard_id));
    for (size_t r = 1; r <= data_nodes.size() && replicas.size() + 1 < replication_factor; ++r) {
      const core::NodeId replica = data_nodes[(i + r) % data_nodes.size()].node_id;
      if (replica == primary || std::ranges::contains(replicas, replica)) continue;
      RETURN_IF_ERROR(shards.AddReplica(shard_id, replica));
      replicas.push_back(replica);
    }
  }
  return shard_ids;
}

}  // namespace gvdb::cluster
