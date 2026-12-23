// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "storage/segment/segment_manifest.h"

#include "common/json_util.h"

#include <regex>
#include <sstream>

#include "absl/strings/numbers.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_split.h"
#include "absl/strings/strip.h"

namespace gvdb::storage {

namespace {

// Minimal JSON serialization (avoids adding nlohmann/json dependency).
// Manifest is a simple flat array of objects with fixed fields.

using common::json::EscapeJson;
using common::json::ParseInt32;
using common::json::ParseString;
using common::json::ParseUint32;
using common::json::ParseUint64;

std::string EntryToJson(const ManifestEntry& e) {
  std::ostringstream ss;
  ss << "{"
     << "\"segment_id\":" << e.segment_id << ",\"collection_id\":" << e.collection_id
     << ",\"shard_index\":" << e.shard_index << ",\"dimension\":" << e.dimension
     << ",\"metric\":" << e.metric << ",\"index_type\":" << e.index_type
     << ",\"vector_count\":" << e.vector_count << ",\"version\":" << e.version
     << ",\"first_version\":" << e.first_version << ",\"base_version\":" << e.base_version
     << ",\"size_bytes\":" << e.size_bytes << ",\"uploaded_at\":\"" << EscapeJson(e.uploaded_at)
     << "\""
     << "}";
  return ss.str();
}

absl::StatusOr<ManifestEntry> ParseEntry(const std::string& json) {
  ManifestEntry e;
  if (!ParseUint64(json, "segment_id", e.segment_id) ||
      !ParseUint32(json, "collection_id", e.collection_id) ||
      !ParseUint32(json, "shard_index", e.shard_index) ||
      !ParseInt32(json, "dimension", e.dimension) || !ParseInt32(json, "metric", e.metric) ||
      !ParseInt32(json, "index_type", e.index_type) ||
      !ParseUint64(json, "vector_count", e.vector_count) ||
      !ParseUint64(json, "version", e.version) ||
      !ParseUint64(json, "first_version", e.first_version) ||
      !ParseUint64(json, "base_version", e.base_version) ||
      !ParseUint64(json, "size_bytes", e.size_bytes)) {
    return absl::InvalidArgumentError("Failed to parse manifest entry");
  }
  ParseString(json, "uploaded_at", e.uploaded_at);  // optional
  return e;
}

// Split JSON array into individual object strings
std::vector<std::string> SplitJsonArray(const std::string& json) {
  std::vector<std::string> objects;
  int depth = 0;
  size_t start = 0;
  for (size_t i = 0; i < json.size(); ++i) {
    if (json[i] == '{') {
      if (depth == 0) start = i;
      ++depth;
    } else if (json[i] == '}') {
      --depth;
      if (depth == 0) {
        objects.push_back(json.substr(start, i - start + 1));
      }
    }
  }
  return objects;
}

}  // namespace

std::string SegmentManifest::Serialize(const std::vector<ManifestEntry>& entries) {
  std::ostringstream ss;
  ss << "{\"version\":1,\"segments\":[";
  for (size_t i = 0; i < entries.size(); ++i) {
    if (i > 0) ss << ",";
    ss << EntryToJson(entries[i]);
  }
  ss << "]}";
  return ss.str();
}

absl::StatusOr<std::vector<ManifestEntry>> SegmentManifest::Deserialize(const std::string& json) {
  if (json.empty()) {
    return std::vector<ManifestEntry>{};
  }

  // Find the "segments" array
  auto pos = json.find("\"segments\":[");
  if (pos == std::string::npos) {
    return absl::InvalidArgumentError("Manifest missing 'segments' array");
  }

  // Extract the array portion
  auto array_start = json.find('[', pos);
  auto array_end = json.rfind(']');
  if (array_start == std::string::npos || array_end == std::string::npos ||
      array_end <= array_start) {
    return absl::InvalidArgumentError("Malformed segments array");
  }
  auto array_str = json.substr(array_start, array_end - array_start + 1);

  // Parse individual entries
  auto object_strs = SplitJsonArray(array_str);
  std::vector<ManifestEntry> entries;
  entries.reserve(object_strs.size());
  for (const auto& obj : object_strs) {
    auto entry = ParseEntry(obj);
    if (!entry.ok()) return entry.status();
    entries.push_back(std::move(*entry));
  }
  return entries;
}

std::string SegmentManifest::AddEntry(const std::string& existing_json,
                                      const ManifestEntry& entry) {
  auto result = Deserialize(existing_json);
  std::vector<ManifestEntry> entries;
  if (result.ok()) {
    entries = std::move(*result);
  }

  // Replace if segment_id already exists, otherwise append
  bool found = false;
  for (auto& e : entries) {
    if (e.segment_id == entry.segment_id) {
      e = entry;
      found = true;
      break;
    }
  }
  if (!found) {
    entries.push_back(entry);
  }
  return Serialize(entries);
}

std::string SegmentManifest::RemoveEntry(const std::string& existing_json, uint64_t segment_id) {
  auto result = Deserialize(existing_json);
  if (!result.ok()) return existing_json;

  std::vector<ManifestEntry> filtered;
  for (const auto& e : *result) {
    if (e.segment_id != segment_id) {
      filtered.push_back(e);
    }
  }
  return Serialize(filtered);
}

}  // namespace gvdb::storage
