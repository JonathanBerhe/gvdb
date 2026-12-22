// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// The collection registry and the shard map on disk, as JSON.

#include <chrono>
#include <mutex>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include "absl/strings/numbers.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include "absl/strings/str_split.h"
#include "cluster/coordinator/coordinator.h"
#include "common/file_util.h"
#include "common/json_util.h"
#include "common/logger.h"

namespace gvdb::cluster {

namespace {

// How long a restarted coordinator waits for the first heartbeat of a node
// that has shards. It is longer than the heartbeat timeout, because the data
// nodes can start at the same time as the coordinator and load their segments
// first. A failover in that time loses the writes that no replica has.
constexpr std::chrono::minutes kReturnTime{5};

// The numbers of the array `field` of a JSON object. Empty without the field.
std::vector<uint32_t> ParseIds(const std::string& object, std::string_view field) {
  std::vector<uint32_t> ids;
  const std::string_view array = common::json::ExtractArrayBody(object, field);
  if (array.size() < 2) return ids;
  for (const absl::string_view piece :
       absl::StrSplit(array.substr(1, array.size() - 2), ',', absl::SkipEmpty())) {
    uint32_t id = 0;
    if (absl::SimpleAtoi(piece, &id)) ids.push_back(id);
  }
  return ids;
}

// A JSON array with the numbers of the IDs.
template <typename Ids>
std::string IdArray(const Ids& ids) {
  const auto append = [](std::string* out, auto id) {
    absl::StrAppend(out, std::to_underlying(id));
  };
  return absl::StrCat("[", absl::StrJoin(ids, ",", append), "]");
}

}  // namespace

// =============================================================================
// Registry persistence
// =============================================================================

void Coordinator::PersistRegistry() const {
  std::shared_lock lock(collection_mutex_);
  PersistRegistryLocked();
}

void Coordinator::PersistRegistryLocked() const {
  if (registry_path_.empty()) return;

  std::ostringstream ss;
  ss << "{\"version\":1"
     << ",\"next_collection_id\":" << next_collection_id_.load(std::memory_order_relaxed)
     << ",\"collections\":[";
  bool first = true;
  for (const auto& [id, meta] : collections_) {
    if (!first) ss << ",";
    first = false;
    ss << "{\"collection_id\":" << core::ToUInt32(id) << ",\"name\":\""
       << common::json::EscapeJson(meta.collection_name) << "\""
       << ",\"dimension\":" << meta.dimension
       << ",\"metric\":" << std::to_underlying(meta.metric_type)
       << ",\"index_type\":" << std::to_underlying(meta.index_type)
       << ",\"num_shards\":" << meta.num_shards
       << ",\"replication_factor\":" << meta.replication_factor
       << ",\"created_at\":" << meta.created_at << ",\"updated_at\":" << meta.updated_at
       << ",\"shard_ids\":" << IdArray(meta.shard_ids) << "}";
  }
  ss << "],\"dropped_collections\":" << IdArray(dropped_collections_) << ",\"shards\":[";
  first = true;
  for (const auto& shard : shard_manager_->GetAllShards()) {
    // Only assignments matter for recovery; untouched pool entries
    // (term 0, no primary) are recreated by the ShardManager constructor.
    if (shard.primary_term == 0 && shard.primary_node == core::kInvalidNodeId) {
      continue;
    }
    if (!first) ss << ",";
    first = false;
    ss << "{\"shard_id\":" << core::ToUInt16(shard.shard_id)
       << ",\"primary_node\":" << core::ToUInt32(shard.primary_node)
       << ",\"primary_term\":" << shard.primary_term
       << ",\"replicas\":" << IdArray(shard.replica_nodes) << "}";
  }
  ss << "]}";

  if (auto status = common::WriteFileAtomically(registry_path_, ss.str()); !status.ok()) {
    common::Logger::Instance().Error("Failed to persist the coordinator registry: {}",
                                     status.message());
  }
}

absl::Status Coordinator::LoadRegistry() {
  std::unique_lock lock(collection_mutex_);
  if (registry_path_.empty()) {
    return absl::FailedPreconditionError("LoadRegistry needs CoordinatorOptions::registry_dir");
  }

  auto read = common::ReadFileToString(registry_path_);
  if (absl::IsNotFound(read.status())) {
    common::Logger::Instance().Info("No coordinator registry at {} (first boot)", registry_path_);
    return absl::OkStatus();
  }
  if (!read.ok()) return read.status();
  const std::string doc = std::move(*read);

  uint32_t next_id = 0;
  if (common::json::ParseUint32(doc, "next_collection_id", next_id) && next_id > 0) {
    next_collection_id_.store(next_id, std::memory_order_relaxed);
  }

  auto collections_body = common::json::ExtractArrayBody(doc, "collections");
  size_t loaded = 0;
  for (const auto& obj : common::json::SplitObjects(collections_body)) {
    uint32_t cid = 0;
    std::string name;
    if (!common::json::ParseUint32(obj, "collection_id", cid) ||
        !common::json::ParseString(obj, "name", name)) {
      return absl::DataLossError(
          absl::StrCat("Malformed collection entry in ", registry_path_, ": ", obj));
    }

    meta::CollectionMetadata meta;
    meta.collection_id = core::MakeCollectionId(cid);
    meta.collection_name = name;
    uint32_t dim = 0;
    if (common::json::ParseUint32(obj, "dimension", dim)) {
      meta.dimension = static_cast<core::Dimension>(dim);
    }
    int32_t metric = 0;
    if (common::json::ParseInt32(obj, "metric", metric)) {
      meta.metric_type = static_cast<core::MetricType>(metric);
    }
    int32_t index_type = 0;
    if (common::json::ParseInt32(obj, "index_type", index_type)) {
      meta.index_type = static_cast<core::IndexType>(index_type);
    }
    uint64_t num_shards = 1;
    if (common::json::ParseUint64(obj, "num_shards", num_shards)) {
      meta.num_shards = static_cast<size_t>(num_shards);
    }
    uint64_t replication = 1;
    if (common::json::ParseUint64(obj, "replication_factor", replication)) {
      meta.replication_factor = static_cast<size_t>(replication);
    }
    (void)common::json::ParseUint64(obj, "created_at", meta.created_at);
    (void)common::json::ParseUint64(obj, "updated_at", meta.updated_at);

    for (const uint32_t id : ParseIds(obj, "shard_ids")) {
      meta.shard_ids.push_back(core::MakeShardId(static_cast<uint16_t>(id)));
    }

    collections_[meta.collection_id] = meta;
    collection_name_to_id_[name] = meta.collection_id;
    ++loaded;
  }

  for (const uint32_t id : ParseIds(doc, "dropped_collections")) {
    dropped_collections_.insert(core::MakeCollectionId(id));
  }

  auto shards_body = common::json::ExtractArrayBody(doc, "shards");
  size_t restored_shards = 0;
  for (const auto& obj : common::json::SplitObjects(shards_body)) {
    uint32_t shard_raw = 0;
    uint32_t primary_raw = 0;
    uint64_t term = 0;
    if (!common::json::ParseUint32(obj, "shard_id", shard_raw) ||
        !common::json::ParseUint32(obj, "primary_node", primary_raw) ||
        !common::json::ParseUint64(obj, "primary_term", term)) {
      continue;
    }
    if (term == 0) continue;
    auto shard_id = core::MakeShardId(static_cast<uint16_t>(shard_raw));
    // Term-explicit setter rejects regressions; on a fresh ShardManager
    // (all terms 0) restoring the persisted term always applies.
    auto status = shard_manager_->SetPrimaryNode(shard_id, core::MakeNodeId(primary_raw), term);
    if (!status.ok()) {
      common::Logger::Instance().Warn("Registry: could not restore primary for shard {}: {}",
                                      shard_raw, status.message());
      continue;
    }
    for (const uint32_t id : ParseIds(obj, "replicas")) {
      (void)shard_manager_->AddReplica(shard_id, core::MakeNodeId(id));
    }
    ++restored_shards;
  }
  for (const auto& shard : shard_manager_->GetAllShards()) {
    if (shard.primary_node == core::kInvalidNodeId) continue;
    node_registry_->ExpectNode(core::ToUInt32(shard.primary_node), kReturnTime);
    for (const auto replica : shard.replica_nodes) {
      node_registry_->ExpectNode(core::ToUInt32(replica), kReturnTime);
    }
  }

  common::Logger::Instance().Info(
      "Loaded coordinator registry from {}: {} collection(s), {} shard "
      "assignment(s), next_collection_id={}",
      registry_path_, loaded, restored_shards, next_collection_id_.load(std::memory_order_relaxed));
  return absl::OkStatus();
}

}  // namespace gvdb::cluster
