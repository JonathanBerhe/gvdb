// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// RPCs that a data node answers: segment replication and creation, shard
// queries, the two-phase primary swap, shard backup and restore, and the
// backup write fence.

#include "cluster/datanode/primary_term_tracker.h"

#include <algorithm>
#include <memory>
#include <optional>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>
#include "absl/functional/function_ref.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "cluster/datanode/shard_write_gate.h"
#include "common/logger.h"
#include "core/filter.h"
#include "core/status.h"
#include "core/type_names.h"
#include "core/types.h"
#include "core/vector.h"
#include "rpc/message_limits.h"
#include "rpc/proto_conversions.h"
#include "service/internal/internal_service.h"
#include "service/vectordb/hybrid_search.h"
#include "service/vectordb/segment_locator.h"
#include "storage/backup/backup_manager.h"
#include "storage/backup/restore_manager.h"

namespace gvdb::service {

// =============================================================================
// Segment Replication
// =============================================================================

grpc::Status InternalService::ReplicateSegment(
    grpc::ServerContext* context, grpc::ServerReader<proto::internal::SegmentPart>* reader,
    proto::internal::ReplicateSegmentResponse* response) {
  try {
    proto::internal::SegmentPart part;
    if (!reader->Read(&part)) {
      return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "The segment has no parts");
    }
    const uint64_t segment_id = part.segment_info().segment_id();
    const uint64_t total_bytes = part.total_bytes();
    common::Logger::Instance().Info("ReplicateSegment: segment={}, collection={}, data_size={}",
                                    segment_id, part.segment_info().collection_id(), total_bytes);
    if (segment_id == 0) {
      return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Invalid segment_id");
    }
    if (total_bytes == 0) {
      return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Empty segment data");
    }

    std::string data;
    data.reserve(total_bytes);
    do {
      data.append(part.data());
    } while (data.size() <= total_bytes && reader->Read(&part));
    // The stream also ends when the sender cancels the call.
    if (context->IsCancelled()) {
      return grpc::Status(grpc::StatusCode::CANCELLED, "The sender cancelled the copy");
    }
    if (data.size() != total_bytes) {
      return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                          absl::StrFormat("Segment %d has %d bytes, but its parts have %d",
                                          segment_id, total_bytes, data.size()));
    }

    auto segment = storage::Segment::DeserializeFromBytes(data);
    if (!segment.ok()) {
      response->set_success(false);
      response->set_message(
          absl::StrCat("Failed to deserialize segment: ", segment.status().message()));
      common::Logger::Instance().Error("Deserialization failed: {}", segment.status().message());
      return grpc::Status::OK;
    }
    if (auto status = InstallCopy(std::move(*segment)); !status.ok()) {
      response->set_success(false);
      response->set_message(absl::StrCat("Failed to install segment: ", status.message()));
      common::Logger::Instance().Error("ReplicateSegment: cannot install segment {}: {}",
                                       segment_id, status.message());
      return grpc::Status::OK;
    }

    response->set_success(true);
    response->set_message(
        absl::StrFormat("Segment %d replicated successfully (%d bytes)", segment_id, total_bytes));
    common::Logger::Instance().Info("ReplicateSegment completed: segment={}, {} bytes", segment_id,
                                    total_bytes);
    return grpc::Status::OK;

  } catch (const std::exception& e) {
    common::Logger::Instance().Error("ReplicateSegment failed: {}", e.what());
    return grpc::Status(grpc::StatusCode::INTERNAL, e.what());
  }
}

absl::Status InternalService::InstallCopy(std::unique_ptr<storage::Segment> segment) {
  const auto id = segment->GetId();
  const auto collection_id = segment->GetCollectionId();
  const uint32_t shard = segment->GetShardIndex();
  RETURN_IF_ERROR(segment_store_->ReplaceSegment(std::move(segment), [&]() -> absl::Status {
    // A primary can have writes that the sender of the copy does not have.
    if (primary_term_tracker_ == nullptr || !primary_term_tracker_->Get(shard).is_primary) {
      return absl::OkStatus();
    }
    return absl::FailedPreconditionError(
        absl::StrCat("this node is the primary of shard ", shard, " and takes no copy of it"));
  }));
  if (auto* cache = query_executor_->GetCache()) {
    cache->InvalidateCollection(core::ToUInt32(collection_id));
  }

  // A growing segment has its log on disk. A sealed one is in memory only
  // until its flush.
  const auto installed = segment_store_->GetSegment(id);
  if (absl::IsNotFound(installed.status())) return absl::OkStatus();
  if (!installed.ok()) return installed.status();
  if ((*installed)->GetState() == core::SegmentState::GROWING) return absl::OkStatus();
  return segment_store_->FlushSegment(id);
}

grpc::Status InternalService::GetSegment(grpc::ServerContext* /*context*/,
                                         const proto::internal::GetSegmentRequest* request,
                                         grpc::ServerWriter<proto::internal::SegmentPart>* writer) {
  try {
    const uint64_t segment_id = request->segment_id();
    common::Logger::Instance().Debug("GetSegment: segment={}", segment_id);
    if (segment_id == 0) {
      return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Invalid segment_id");
    }

    const auto found = segment_store_->GetSegment(static_cast<core::SegmentId>(segment_id));
    if (!found.ok()) {
      common::Logger::Instance().Debug("GetSegment: {}", found.status().message());
      return rpc::ToGrpcStatus(found.status());
    }
    const auto& segment = *found;
    auto data = segment->SerializeToBytes();
    if (!data.ok()) {
      common::Logger::Instance().Error("GetSegment: serialization failed: {}",
                                       data.status().message());
      return grpc::Status(grpc::StatusCode::INTERNAL,
                          absl::StrCat("Failed to serialize segment: ", data.status().message()));
    }

    proto::internal::SegmentPart part;
    auto* info = part.mutable_segment_info();
    info->set_segment_id(segment_id);
    info->set_collection_id(core::ToUInt32(segment->GetCollectionId()));
    info->set_shard_id(segment->GetShardIndex());
    info->set_vector_count(segment->GetVectorCount());
    info->set_version(segment->GetVersion());
    part.set_total_bytes(data->size());
    for (size_t offset = 0; offset < data->size(); offset += rpc::kSegmentPartBytes) {
      part.set_data(data->data() + offset, std::min(rpc::kSegmentPartBytes, data->size() - offset));
      if (!writer->Write(part)) {
        return grpc::Status(grpc::StatusCode::CANCELLED, "The reader ended the call");
      }
      // Only the first part has the info and the size.
      part.Clear();
    }
    common::Logger::Instance().Debug("GetSegment: sent segment={} ({} bytes)", segment_id,
                                     data->size());
    return grpc::Status::OK;

  } catch (const std::exception& e) {
    common::Logger::Instance().Error("GetSegment failed: {}", e.what());
    return grpc::Status(grpc::StatusCode::INTERNAL, e.what());
  }
}

grpc::Status InternalService::ListSegments(grpc::ServerContext* /*context*/,
                                           const proto::internal::ListSegmentsRequest* request,
                                           proto::internal::ListSegmentsResponse* response) {
  try {
    const uint32_t collection_id = request->collection_id();
    common::Logger::Instance().Debug("ListSegments: collection={}", collection_id);

    for (const auto& segment : segment_store_->ListSegments()) {
      if (collection_id != 0 && core::ToUInt32(segment.collection_id) != collection_id) continue;
      if (request->has_shard_id() && segment.shard_index != request->shard_id()) continue;
      auto* info = response->add_segments();
      info->set_segment_id(core::ToUInt64(segment.segment_id));
      info->set_collection_id(core::ToUInt32(segment.collection_id));
      info->set_shard_id(segment.shard_index);
      info->set_vector_count(segment.vectors);
      info->set_version(segment.version);
    }

    return grpc::Status::OK;

  } catch (const std::exception& e) {
    common::Logger::Instance().Error("ListSegments failed: {}", e.what());
    return grpc::Status(grpc::StatusCode::INTERNAL, e.what());
  }
}

grpc::Status InternalService::DeleteSegment(grpc::ServerContext* /*context*/,
                                            const proto::internal::DeleteSegmentRequest* request,
                                            proto::internal::DeleteSegmentResponse* response) {
  try {
    uint64_t segment_id = request->segment_id();
    bool force = request->force();

    common::Logger::Instance().Info("DeleteSegment: segment={}, force={}", segment_id, force);

    // Validate segment_id
    if (segment_id == 0) {
      response->set_success(false);
      response->set_message("Invalid segment_id");
      return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Invalid segment_id");
    }

    // GetSegment downloads a segment that is only in the object store, and it
    // fails for a damaged one. Neither must stop the delete.
    const auto seg_id = core::MakeSegmentId(segment_id);
    const auto segments = segment_store_->ListSegments();
    const auto segment =
        std::ranges::find(segments, seg_id, &storage::ISegmentStore::SegmentSummary::segment_id);
    if (segment == segments.end()) {
      response->set_success(false);
      response->set_message(absl::StrCat("Segment not found: ", segment_id));
      return grpc::Status::OK;
    }

    // Delete segment from memory and disk
    auto drop_status = segment_store_->DropSegment(seg_id, true /* delete_files */);
    if (auto* cache = query_executor_->GetCache()) {
      cache->InvalidateCollection(core::ToUInt32(segment->collection_id));
    }
    if (!drop_status.ok()) {
      response->set_success(false);
      response->set_message(absl::StrFormat("Failed to delete segment %lu: %s", segment_id,
                                            std::string(drop_status.message()).c_str()));
      common::Logger::Instance().Error("DeleteSegment failed: {}", drop_status.message());
      return grpc::Status::OK;
    }

    response->set_success(true);
    response->set_message(absl::StrFormat(
        "Segment %lu deleted successfully (removed from memory and disk)", segment_id));
    common::Logger::Instance().Info("DeleteSegment: successfully deleted segment={}", segment_id);

    return grpc::Status::OK;

  } catch (const std::exception& e) {
    common::Logger::Instance().Error("DeleteSegment failed: {}", e.what());
    return grpc::Status(grpc::StatusCode::INTERNAL, e.what());
  }
}

grpc::Status InternalService::CreateSegment(grpc::ServerContext* /*context*/,
                                            const proto::internal::CreateSegmentRequest* request,
                                            proto::internal::CreateSegmentResponse* response) {
  try {
    uint64_t segment_id = request->segment_id();
    uint32_t collection_id = request->collection_id();
    uint32_t dimension = request->dimension();
    const std::string& metric_type_str = request->metric_type();
    const std::string& index_type_str = request->index_type();

    common::Logger::Instance().Info(
        "CreateSegment: segment={}, collection={}, dimension={}, metric={}, index={}", segment_id,
        collection_id, dimension, metric_type_str, index_type_str);

    // Validate inputs
    if (segment_id == 0) {
      response->set_success(false);
      response->set_message("Invalid segment_id");
      return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Invalid segment_id");
    }

    if (collection_id == 0) {
      response->set_success(false);
      response->set_message("Invalid collection_id");
      return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Invalid collection_id");
    }

    if (dimension == 0) {
      response->set_success(false);
      response->set_message("Invalid dimension");
      return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Invalid dimension");
    }

    // Convert string types to enums
    auto metric_result = core::MetricTypeFromString(metric_type_str);
    if (!metric_result.ok()) {
      response->set_success(false);
      response->set_message(std::string(metric_result.status().message()));
      return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                          std::string(metric_result.status().message()));
    }

    auto index_result = core::IndexTypeFromString(index_type_str);
    if (!index_result.ok()) {
      response->set_success(false);
      response->set_message(std::string(index_result.status().message()));
      return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                          std::string(index_result.status().message()));
    }

    // Create segment
    auto seg_id = static_cast<core::SegmentId>(segment_id);
    core::CollectionId coll_id = core::MakeCollectionId(collection_id);
    auto dim = static_cast<core::Dimension>(dimension);

    auto create_status =
        segment_store_->CreateSegmentWithId(seg_id, coll_id, dim, *metric_result, *index_result);

    if (!create_status.ok()) {
      response->set_success(false);
      response->set_message(absl::StrFormat("Failed to create segment: %s",
                                            std::string(create_status.message()).c_str()));
      common::Logger::Instance().Error("CreateSegment failed: {}", create_status.message());
      return grpc::Status::OK;
    }

    response->set_success(true);
    response->set_message(absl::StrFormat("Segment %lu created successfully", segment_id));

    common::Logger::Instance().Info("CreateSegment: successfully created segment={}", segment_id);
    return grpc::Status::OK;

  } catch (const std::exception& e) {
    common::Logger::Instance().Error("CreateSegment failed: {}", e.what());
    return grpc::Status(grpc::StatusCode::INTERNAL, e.what());
  }
}

namespace {

grpc::Status NoShardSegment(uint32_t collection_id, uint32_t shard_id) {
  return grpc::Status(grpc::StatusCode::NOT_FOUND,
                      absl::StrCat("This node has no segment for shard ", shard_id,
                                   " of collection ", collection_id));
}

// INVALID_ARGUMENT when the query vector does not fit the segment.
grpc::Status CheckQueryVector(const storage::Segment& segment, const core::Vector& query) {
  if (query.dimension() != segment.GetDimension()) {
    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                        absl::StrCat("Query dimension mismatch: expected ", segment.GetDimension(),
                                     ", got ", query.dimension()));
  }
  return rpc::ToGrpcStatus(core::CheckVectorForMetric(segment.GetMetric(), query));
}

}  // namespace

grpc::Status InternalService::ExecuteShardQuery(
    grpc::ServerContext* /*context*/, const proto::internal::ExecuteShardQueryRequest* request,
    proto::internal::ExecuteShardQueryResponse* response) {
  try {
    uint32_t collection_id = request->collection_id();
    uint32_t top_k = request->top_k();

    common::Logger::Instance().Debug("ExecuteShardQuery: collection={}, top_k={}", collection_id,
                                     top_k);

    const uint32_t shard_id = request->shard_id();

    const auto shard_segments = SegmentLocator::LocalShardSegments(
        *segment_store_, core::MakeCollectionId(collection_id), shard_id);
    if (!shard_segments.ok()) return rpc::ToGrpcStatus(shard_segments.status());
    const auto& segments = *shard_segments;
    if (segments.empty()) return NoShardSegment(collection_id, shard_id);

    // Convert query vector from proto
    if (request->query_vector().empty()) {
      return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "Query vector is empty");
    }

    std::vector<float> query_data(request->query_vector().begin(), request->query_vector().end());
    core::Vector query(query_data);

    RETURN_IF_ERROR(CheckQueryVector(*segments.front(), query));

    // A bad filter is an INVALID_ARGUMENT error.
    std::unique_ptr<core::FilterNode> filter;
    if (!request->filter().empty()) {
      auto parsed = core::FilterParser::parse(request->filter());
      if (!parsed.ok()) {
        return rpc::ToGrpcStatus(parsed.status());
      }
      filter = std::move(*parsed);
    }

    // Each segment returns its top_k nearest vectors. The nearest top_k of all
    // segments are the result. A vector id that two segments hold counts once,
    // with its nearest distance.
    struct Hit {
      core::SearchResultEntry entry;
      const storage::Segment* segment;
    };
    std::vector<Hit> hits;
    for (const auto& segment : segments) {
      auto search_result =
          filter ? segment->SearchWithFilter(query, top_k, *filter) : segment->Search(query, top_k);
      if (!search_result.ok()) {
        return grpc::Status(grpc::StatusCode::INTERNAL,
                            std::string(search_result.status().message()));
      }
      for (const auto& entry : search_result->entries) hits.push_back({entry, segment.get()});
    }
    std::ranges::stable_sort(
        hits, [](const Hit& a, const Hit& b) { return a.entry.distance < b.entry.distance; });

    // Convert results to proto
    std::unordered_set<uint64_t> seen;
    for (const auto& hit : hits) {
      if (std::cmp_greater_equal(response->results_size(), top_k)) break;
      const uint64_t id = core::ToUInt64(hit.entry.id);
      if (!seen.insert(id).second) continue;
      auto* result = response->add_results();
      result->set_id(id);
      result->set_distance(hit.entry.distance);

      if (request->return_metadata()) {
        auto meta_result = hit.segment->GetMetadata(hit.entry.id);
        if (meta_result.ok()) {
          rpc::ToProto(*meta_result, result->mutable_metadata());
        }
      }
    }

    return grpc::Status::OK;

  } catch (const std::exception& e) {
    common::Logger::Instance().Error("ExecuteShardQuery failed: {}", e.what());
    return grpc::Status(grpc::StatusCode::INTERNAL, e.what());
  }
}

grpc::Status InternalService::ExecuteHybridShardQuery(
    grpc::ServerContext* /*context*/,
    const proto::internal::ExecuteHybridShardQueryRequest* request,
    proto::internal::ExecuteHybridShardQueryResponse* response) {
  const auto shard_segments = SegmentLocator::LocalShardSegments(
      *segment_store_, core::MakeCollectionId(request->collection_id()), request->shard_id());
  if (!shard_segments.ok()) return rpc::ToGrpcStatus(shard_segments.status());
  const auto& segments = *shard_segments;
  if (segments.empty()) return NoShardSegment(request->collection_id(), request->shard_id());

  const auto query = ParseHybridQuery(request->query());
  if (!query.ok()) return rpc::ToGrpcStatus(query.status());
  if (query->dense) RETURN_IF_ERROR(CheckQueryVector(*segments.front(), *query->dense));

  const auto candidates = CollectHybridCandidates(segments, *query);
  if (!candidates.ok()) return rpc::ToGrpcStatus(candidates.status());
  ToProto(*candidates, response);

  if (request->query().return_metadata()) {
    auto& metadata = *response->mutable_metadata();
    for (const auto* list : {&candidates->dense, &candidates->text, &candidates->sparse}) {
      for (const auto& entry : *list) {
        const auto [slot, is_new] = metadata.try_emplace(core::ToUInt64(entry.id));
        if (!is_new) continue;
        const auto found = SegmentLocator::FindMetadata(entry.id, segments);
        if (found) rpc::ToProto(*found, &slot->second);
      }
    }
  }
  return grpc::Status::OK;
}

// =============================================================================
// Two-Phase Primary Swap
// =============================================================================
//
// Both handlers are idempotent: a coordinator that retries after a transient
// failure must not corrupt the local PrimaryTermTracker state.
//
//   PausePrimary: stop accepting writes for `shard_id`. Records
//     last_known_term = new_term - 1 so a subsequent stale-routing write
//     tagged with `term ≤ last_known_term` is rejected with the right
//     error. Then waits for the running writes, so after success the data
//     of the shard stays as it is. Replay (already-not-primary) returns OK.
//
//   PreparePromote: claim primary status at `new_term`. Strictly
//     monotonic: re-promote at an equal or older term returns
//     success=false so a buggy double-promote surfaces loudly. Replay
//     at the same term is OK because RecordPrimary is idempotent on
//     (shard, term) match.
//
// Both calls are no-ops on a non-data-node host (tracker is null);
// they return FAILED_PRECONDITION rather than crashing so a misrouted
// RPC is surfaced to the caller.

grpc::Status InternalService::PausePrimary(grpc::ServerContext* /*context*/,
                                           const proto::internal::PausePrimaryRequest* request,
                                           proto::internal::PausePrimaryResponse* response) {
  if (!primary_term_tracker_) {
    response->set_success(false);
    response->set_message("PausePrimary received on a non-data-node host");
    return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION,
                        "primary_term_tracker not wired on this service");
  }

  const uint32_t shard_id = request->shard_id();
  const uint64_t new_term = request->new_term();
  const uint32_t new_primary = request->new_primary_node_id();

  if (new_term == 0) {
    response->set_success(false);
    response->set_message("new_term must be > 0");
    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "PausePrimary: new_term must be > 0");
  }

  // last_known_term is the term we're being demoted FROM, i.e. the
  // cluster's current term before the swap commits. By contract that's
  // exactly new_term - 1.
  const uint64_t last_known_term = new_term - 1;
  const bool ok = primary_term_tracker_->RecordNotPrimary(shard_id, last_known_term);

  common::Logger::Instance().Info(
      "PausePrimary: shard={} stepping_down_from_term={} new_primary_node={} record_ok={}",
      shard_id, last_known_term, new_primary, ok);

  // A term that is too old changes nothing. After a repeated call this node is
  // not the primary, and that is what the caller wants. But when it is the
  // primary at a newer term, it still takes writes.
  if (!ok && primary_term_tracker_->Get(shard_id).is_primary) {
    response->set_success(false);
    response->set_message(absl::StrCat("this node is the primary of shard ", shard_id, " at term ",
                                       primary_term_tracker_->Get(shard_id).term));
    return grpc::Status::OK;
  }
  if (!primary_term_tracker_->WaitForWrites(shard_id, running_write_limit_)) {
    response->set_success(false);
    response->set_message(absl::StrCat("a write to shard ", shard_id, " still runs"));
    return grpc::Status::OK;
  }
  response->set_success(true);
  response->set_message("paused");
  return grpc::Status::OK;
}

grpc::Status InternalService::PreparePromote(grpc::ServerContext* /*context*/,
                                             const proto::internal::PreparePromoteRequest* request,
                                             proto::internal::PreparePromoteResponse* response) {
  if (!primary_term_tracker_) {
    response->set_success(false);
    response->set_message("PreparePromote received on a non-data-node host");
    return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION,
                        "primary_term_tracker not wired on this service");
  }

  const uint32_t shard_id = request->shard_id();
  const uint64_t new_term = request->new_term();

  if (new_term == 0) {
    response->set_success(false);
    response->set_message("new_term must be > 0");
    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "PreparePromote: new_term must be > 0");
  }

  const auto snap_before = primary_term_tracker_->Get(shard_id);
  const bool ok = primary_term_tracker_->RecordPrimary(shard_id, new_term);

  if (!ok) {
    // Strictly-greater term regression. This is a real coordinator bug:
    // surface it as a hard failure so the orchestrator's reconcile loop
    // logs it and gives up rather than silently overwriting state.
    // Idempotent replay at the SAME term goes through RecordPrimary's
    // ok-on-match path (returns true), so we won't reach this branch
    // for a benign retry.
    response->set_success(false);
    response->set_message(
        "term regression: refusing to promote at term <= currently-recorded term");
    common::Logger::Instance().Warn(
        "PreparePromote rejected: shard={} requested_term={} known_term={} (regression)", shard_id,
        new_term, snap_before.term);
    return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION,
                        "PreparePromote: term must be strictly greater than known term");
  }

  common::Logger::Instance().Info(
      "PreparePromote: shard={} promoted_to_term={} (was_primary={}, prev_term={})", shard_id,
      new_term, snap_before.is_primary, snap_before.term);

  response->set_success(true);
  response->set_message("promoted");
  return grpc::Status::OK;
}

// =============================================================================
// Backup / Restore Orchestration (Coordinator → Data Node)
// =============================================================================

grpc::Status InternalService::BackupShard(grpc::ServerContext* /*context*/,
                                          const proto::internal::BackupShardRequest* request,
                                          proto::internal::BackupShardResponse* response) {
  if (!backup_manager_) {
    return grpc::Status(grpc::StatusCode::UNIMPLEMENTED, "Backup is not configured on this server");
  }
  if (!segment_store_) {
    return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION,
                        "BackupShard requires a segment store");
  }

  auto target = rpc::FromProto(request->target());
  if (!target.ok()) {
    return rpc::ToGrpcStatus(target.status());
  }

  auto result = backup_manager_->RunShardBackup(
      request->backup_id(), core::MakeCollectionId(request->collection_id()),
      core::MakeShardId(static_cast<uint16_t>(request->shard_id())),
      /*primary_term=*/0, *target, segment_store_);
  if (!result.ok()) {
    response->set_success(false);
    response->set_message(std::string(result.status().message()));
    return rpc::ToGrpcStatus(result.status());
  }

  response->set_success(true);
  response->set_message("Shard backup complete");
  response->set_shard_manifest_key(result->shard_manifest_key);
  response->set_bytes_uploaded(result->bytes_uploaded);
  for (const auto& seg : result->segments) {
    auto* entry = response->add_segments();
    entry->set_segment_id(seg.segment_id);
    entry->set_is_growing(seg.is_growing);
    entry->set_vector_count(seg.vector_count);
    entry->set_size_bytes(seg.size_bytes);
    for (const auto& k : seg.object_keys) entry->add_object_keys(k);
  }
  return grpc::Status::OK;
}

grpc::Status InternalService::RestoreShard(grpc::ServerContext* /*context*/,
                                           const proto::internal::RestoreShardRequest* request,
                                           proto::internal::RestoreShardResponse* response) {
  if (!restore_manager_) {
    return grpc::Status(grpc::StatusCode::UNIMPLEMENTED,
                        "Restore is not configured on this server");
  }
  if (!segment_store_) {
    return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION,
                        "RestoreShard requires a segment store");
  }

  auto source = rpc::FromProto(request->source());
  if (!source.ok()) {
    return rpc::ToGrpcStatus(source.status());
  }

  // Each segment is a write to the shard. A pause of the primary waits for it,
  // and after the pause a new segment would stay on this node only.
  const auto commit = [&](absl::FunctionRef<absl::Status()> add) -> absl::Status {
    cluster::PrimaryTermTracker::WriteStart write;
    if (primary_term_tracker_ != nullptr) {
      write = primary_term_tracker_->BeginWrite(request->shard_id(), std::nullopt);
      if (write.decision != cluster::PrimaryTermTracker::AcceptDecision::Accept) {
        return absl::AbortedError(
            absl::StrCat("this node is not the primary of shard ", request->shard_id(),
                         ", so the restore is not complete. Start the restore again."));
      }
    }
    auto status = add();
    // A search before the end of the restore must not hide its vectors.
    if (auto* cache = query_executor_->GetCache()) {
      cache->InvalidateCollection(request->target_collection_id());
    }
    return status;
  };
  auto status = restore_manager_->RunShardRestore(
      *source, request->backup_id(), core::MakeCollectionId(request->target_collection_id()),
      core::MakeShardId(static_cast<uint16_t>(request->shard_id())), segment_store_, commit);
  if (!status.ok()) {
    response->set_success(false);
    response->set_message(std::string(status.message()));
    return rpc::ToGrpcStatus(status);
  }
  response->set_success(true);
  response->set_message("Shard restore complete");
  // Segment count is captured by the per-shard manifest the caller already
  // wrote at backup time; we surface zero here and rely on GetRestoreStatus
  // for progress reporting in a multi-shard restore.
  return grpc::Status::OK;
}

grpc::Status InternalService::FreezeWrites(grpc::ServerContext* /*context*/,
                                           const proto::internal::FreezeWritesRequest* request,
                                           proto::internal::FreezeWritesResponse* response) {
  if (!shard_write_gate_) {
    return grpc::Status(grpc::StatusCode::UNIMPLEMENTED,
                        "Write fence is not configured on this server");
  }
  if (request->fence_token().empty()) {
    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "fence_token is required");
  }
  if (request->lease_ms() <= 0) {
    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "lease_ms must be positive");
  }
  const auto shard_id = core::MakeShardId(static_cast<uint16_t>(request->shard_id()));
  const bool ok = shard_write_gate_->Freeze(shard_id, request->fence_token(), request->lease_ms());
  response->set_success(ok);
  if (!ok) {
    response->set_message("Shard already frozen by another backup token");
    return grpc::Status::OK;
  }
  response->set_message("Writes frozen");
  return grpc::Status::OK;
}

grpc::Status InternalService::UnfreezeWrites(grpc::ServerContext* /*context*/,
                                             const proto::internal::UnfreezeWritesRequest* request,
                                             proto::internal::UnfreezeWritesResponse* response) {
  if (!shard_write_gate_) {
    return grpc::Status(grpc::StatusCode::UNIMPLEMENTED,
                        "Write fence is not configured on this server");
  }
  if (request->fence_token().empty()) {
    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "fence_token is required");
  }
  const auto shard_id = core::MakeShardId(static_cast<uint16_t>(request->shard_id()));
  const bool ok = shard_write_gate_->Unfreeze(shard_id, request->fence_token());
  response->set_success(ok);
  response->set_message(ok ? "Writes unfrozen" : "No matching freeze for token");
  return grpc::Status::OK;
}

}  // namespace gvdb::service
