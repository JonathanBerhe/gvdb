// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "cluster/coordinator/registry.h"

#include <algorithm>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "absl/strings/numbers.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include "absl/strings/str_split.h"
#include "common/json_util.h"

namespace gvdb::cluster {

namespace {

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

std::map<core::ShardId, size_t> CopiesOfShards(
    const std::map<core::CollectionId, meta::CollectionMetadata>& collections) {
  std::map<core::ShardId, size_t> copies;
  for (const auto& [id, metadata] : collections) {
    for (const auto& shard_id : metadata.shard_ids) {
      auto& wanted = copies[shard_id];
      wanted = std::max(wanted, metadata.replication_factor);
    }
  }
  return copies;
}

std::string ToJson(const Registry& registry) {
  std::ostringstream ss;
  ss << "{\"version\":1"
     << ",\"next_collection_id\":" << registry.next_collection_id << ",\"collections\":[";
  bool first = true;
  for (const auto& [id, meta] : registry.collections) {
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
  ss << "],\"dropped_collections\":" << IdArray(registry.dropped_collections) << ",\"shards\":[";
  first = true;
  for (const auto& shard : registry.shards.GetAllShards()) {
    // A shard that no collection used yet has nothing to keep.
    if (shard.max_term == 0) continue;
    if (!first) ss << ",";
    first = false;
    ss << "{\"shard_id\":" << core::ToUInt16(shard.shard_id)
       << ",\"primary_node\":" << core::ToUInt32(shard.primary_node)
       << ",\"primary_term\":" << shard.primary_term << ",\"max_term\":" << shard.max_term
       << ",\"replicas\":" << IdArray(shard.replica_nodes) << ",\"lost_writes\":["
       << absl::StrJoin(shard.lost_writes, ",",
                        [](std::string* out, const VersionRange& lost) {
                          absl::StrAppend(out, "{\"first\":", lost.first, ",\"end\":", lost.end,
                                          "}");
                        })
       << "]}";
  }
  ss << "],\"nodes\":[";
  first = true;
  for (const auto& [id, address] : registry.node_addresses) {
    if (!first) ss << ",";
    first = false;
    ss << "{\"node_id\":" << core::ToUInt32(id) << ",\"address\":\""
       << common::json::EscapeJson(address) << "\"}";
  }
  ss << "],\"draining_nodes\":" << IdArray(registry.draining_nodes) << "}";
  return ss.str();
}

absl::StatusOr<Registry> ParseRegistry(const std::string& document, const ShardManager& shards) {
  const auto damaged = [](std::string_view part, std::string_view text) {
    return absl::DataLossError(
        absl::StrCat("The registry of the coordinators has a bad ", part, ": ", text));
  };
  Registry registry{.shards = shards};
  if (!common::json::ParseUint32(document, "next_collection_id", registry.next_collection_id) ||
      registry.next_collection_id == 0) {
    return damaged("next_collection_id", document.substr(0, 100));
  }

  const auto collections = common::json::ExtractArrayBody(document, "collections");
  for (const auto& obj : common::json::SplitObjects(collections)) {
    meta::CollectionMetadata meta;
    uint32_t id = 0;
    uint32_t dimension = 0;
    int32_t metric = 0;
    int32_t index_type = 0;
    uint64_t num_shards = 0;
    uint64_t replication_factor = 0;
    if (!common::json::ParseUint32(obj, "collection_id", id) ||
        !common::json::ParseString(obj, "name", meta.collection_name) ||
        !common::json::ParseUint32(obj, "dimension", dimension) ||
        !common::json::ParseInt32(obj, "metric", metric) ||
        !common::json::ParseInt32(obj, "index_type", index_type) ||
        !common::json::ParseUint64(obj, "num_shards", num_shards) ||
        !common::json::ParseUint64(obj, "replication_factor", replication_factor) ||
        !common::json::ParseUint64(obj, "created_at", meta.created_at) ||
        !common::json::ParseUint64(obj, "updated_at", meta.updated_at)) {
      return damaged("collection", obj);
    }
    meta.collection_id = core::MakeCollectionId(id);
    meta.dimension = static_cast<core::Dimension>(dimension);
    meta.metric_type = static_cast<core::MetricType>(metric);
    meta.index_type = static_cast<core::IndexType>(index_type);
    meta.num_shards = static_cast<size_t>(num_shards);
    meta.replication_factor = static_cast<size_t>(replication_factor);
    for (const uint32_t shard_id : ParseIds(obj, "shard_ids")) {
      meta.shard_ids.push_back(core::MakeShardId(static_cast<uint16_t>(shard_id)));
    }
    registry.collections[meta.collection_id] = std::move(meta);
  }

  for (const uint32_t id : ParseIds(document, "dropped_collections")) {
    registry.dropped_collections.insert(core::MakeCollectionId(id));
  }

  std::vector<ShardInfo> assignments;
  const auto shard_objects =
      common::json::SplitObjects(common::json::ExtractArrayBody(document, "shards"));
  assignments.reserve(shard_objects.size());
  for (const auto& obj : shard_objects) {
    ShardInfo shard;
    uint32_t shard_id = 0;
    uint32_t primary = 0;
    if (!common::json::ParseUint32(obj, "shard_id", shard_id) ||
        !common::json::ParseUint32(obj, "primary_node", primary) ||
        !common::json::ParseUint64(obj, "primary_term", shard.primary_term) ||
        !common::json::ParseUint64(obj, "max_term", shard.max_term) ||
        shard_id >= shards.GetTotalShards()) {
      return damaged("shard", obj);
    }
    shard.shard_id = core::MakeShardId(static_cast<uint16_t>(shard_id));
    shard.primary_node = core::MakeNodeId(primary);
    for (const uint32_t node_id : ParseIds(obj, "replicas")) {
      shard.replica_nodes.push_back(core::MakeNodeId(node_id));
    }
    for (const auto& range :
         common::json::SplitObjects(common::json::ExtractArrayBody(obj, "lost_writes"))) {
      auto& lost = shard.lost_writes.emplace_back();
      if (!common::json::ParseUint64(range, "first", lost.first) ||
          !common::json::ParseUint64(range, "end", lost.end)) {
        return damaged("shard", obj);
      }
    }
    assignments.push_back(std::move(shard));
  }
  registry.shards.SetShards(assignments);

  for (const auto& obj :
       common::json::SplitObjects(common::json::ExtractArrayBody(document, "nodes"))) {
    uint32_t id = 0;
    std::string address;
    if (!common::json::ParseUint32(obj, "node_id", id) ||
        !common::json::ParseString(obj, "address", address)) {
      return damaged("node", obj);
    }
    registry.node_addresses[core::MakeNodeId(id)] = std::move(address);
  }

  for (const uint32_t id : ParseIds(document, "draining_nodes")) {
    registry.draining_nodes.insert(core::MakeNodeId(id));
  }
  return registry;
}

}  // namespace gvdb::cluster
