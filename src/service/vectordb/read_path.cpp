// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// The local read paths. The fan-out to the data nodes is in
// distributed_search.cpp.

#include "service/vectordb/read_path.h"

#include <algorithm>
#include <cmath>
#include <optional>
#include <ranges>
#include <unordered_map>
#include <utility>
#include <vector>

#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "common/metrics.h"
#include "common/timer.h"
#include "core/distance.h"
#include "core/filter.h"
#include "core/status.h"
#include "core/type_names.h"
#include "index/bm25_index.h"
#include "index/sparse_index.h"
#include "rpc/proto_conversions.h"
#include "service/vectordb/request_checks.h"

namespace gvdb::service {

namespace {

// A vector resolved by the fan-out lookup below.
struct FoundVector {
  core::Vector vector;
  core::Metadata metadata;
  bool has_metadata = false;
};

// Look up each requested id across the given segments, stopping at the first
// segment that holds it. Returns a map keyed by the raw uint64 id so callers
// can emit results in their own requested order. include_metadata mirrors the
// per-segment GetVectors contract: when set, a found vector always carries a
// metadata entry (possibly empty), so has_metadata tracks presence of that
// slot rather than of any fields.
std::unordered_map<uint64_t, FoundVector> FetchAcrossSegments(
    const std::vector<std::shared_ptr<storage::Segment>>& segments,
    const std::vector<core::VectorId>& ids, bool include_metadata) {
  std::unordered_map<uint64_t, FoundVector> found;
  std::vector<core::VectorId> remaining = ids;

  for (const auto& segment : segments) {
    if (remaining.empty()) break;
    auto result = segment->GetVectors(remaining, include_metadata);
    for (size_t i = 0; i < result.found_ids.size(); ++i) {
      // Aggregate-init: core::Vector has no default constructor.
      FoundVector fv{std::move(result.found_vectors[i]), core::Metadata{}, false};
      if (include_metadata && i < result.found_metadata.size()) {
        fv.metadata = std::move(result.found_metadata[i]);
        fv.has_metadata = true;
      }
      found.emplace(core::ToUInt64(result.found_ids[i]), std::move(fv));
    }

    std::vector<core::VectorId> next;
    next.reserve(remaining.size());
    for (const auto& id : remaining) {
      if (!found.contains(core::ToUInt64(id))) {
        next.push_back(id);
      }
    }
    remaining = std::move(next);
  }

  return found;
}

// Parses the filter of a request. An empty filter gives no node.
absl::StatusOr<std::unique_ptr<core::FilterNode>> ParseRequestFilter(const std::string& filter) {
  if (filter.empty()) return std::unique_ptr<core::FilterNode>();
  return core::FilterParser::parse(filter);
}

}  // namespace

absl::StatusOr<float> RangeSearchRadius(core::MetricType metric,
                                        const proto::RangeSearchRequest& request) {
  if (metric == core::MetricType::INNER_PRODUCT) {
    if (request.radius() != 0.0F) {
      return absl::InvalidArgumentError(
          "An INNER_PRODUCT range search takes similarity_threshold, the smallest dot product, "
          "not radius");
    }
    if (!request.has_similarity_threshold()) {
      return absl::InvalidArgumentError(
          "An INNER_PRODUCT range search needs similarity_threshold, the smallest dot product");
    }
    if (!std::isfinite(request.similarity_threshold())) {
      return absl::InvalidArgumentError("similarity_threshold must be a finite number");
    }
    return core::CanonicalFromDot(metric, request.similarity_threshold());
  }

  if (request.has_similarity_threshold()) {
    return absl::InvalidArgumentError(
        absl::StrCat("similarity_threshold applies only to INNER_PRODUCT; a ",
                     core::ToString(metric), " range search takes radius, the largest distance"));
  }
  // The negated comparison also rejects NaN.
  if (!(request.radius() > 0.0F) || !std::isfinite(request.radius())) {
    return absl::InvalidArgumentError("radius must be a positive finite number");
  }
  return request.radius();
}

ReadPath::ReadPath(std::shared_ptr<storage::ISegmentStore> segment_store,
                   std::shared_ptr<compute::QueryExecutor> query_executor,
                   ICollectionResolver& resolver, SegmentLocator& locator,
                   std::shared_ptr<const rpc::InternalTls> fan_out_tls)
    : segment_store_(std::move(segment_store)),
      query_executor_(std::move(query_executor)),
      resolver_(resolver),
      locator_(locator),
      fan_out_tls_(std::move(fan_out_tls)) {}

ReadPath::FanOutTargets ReadPath::RouteFanOut(const std::string& collection_name) {
  if (!fan_out_tls_) return std::nullopt;
  return resolver_.GetShardTargets(collection_name);
}

const std::vector<ShardTarget>* ReadPath::FansOut(
    const absl::StatusOr<std::vector<core::SegmentId>>& segment_ids, const FanOutTargets& targets) {
  if (!targets || !targets->ok() || (*targets)->empty()) return nullptr;
  if (segment_ids.ok()) {
    for (const auto& segment_id : *segment_ids) {
      if (segment_store_->GetSegment(segment_id)) return nullptr;
    }
  }
  return &**targets;
}

absl::StatusOr<VectorSpace> ReadPath::CheckQueryVector(const std::string& collection_name,
                                                       const core::Vector& query) {
  ASSIGN_OR_RETURN(auto space, resolver_.GetVectorSpace(collection_name));
  if (static_cast<core::Dimension>(query.dimension()) != space.dimension) {
    return absl::InvalidArgumentError(
        absl::StrFormat("Query vector dimension mismatch: expected %d, got %d", space.dimension,
                        query.dimension()));
  }
  RETURN_IF_ERROR(core::CheckVectorForMetric(space.metric, query));
  return space;
}

grpc::Status ReadPath::Search(const proto::SearchRequest& request,
                              proto::SearchResponse* response) {
  common::Timer search_timer;
  const auto targets = RouteFanOut(request.collection_name());

  // Get collection ID
  auto collection_id_result = resolver_.GetCollectionId(request.collection_name());
  if (!collection_id_result.ok()) {
    common::MetricsRegistry::Instance().RecordSearch(request.collection_name(), false);
    return rpc::ToGrpcStatus(collection_id_result.status());
  }

  // Convert query vector
  auto query_result = rpc::FromProto(request.query_vector());
  if (!query_result.ok()) {
    common::MetricsRegistry::Instance().RecordSearch(request.collection_name(), false);
    return rpc::ToGrpcStatus(query_result.status());
  }
  if (auto space = CheckQueryVector(request.collection_name(), *query_result); !space.ok()) {
    common::MetricsRegistry::Instance().RecordSearch(request.collection_name(), false);
    return rpc::ToGrpcStatus(space.status());
  }

  // The data nodes parse the filter of a fan-out, so a bad filter is caught
  // here first and is an INVALID_ARGUMENT error, not an empty result. The
  // local path parses it in QueryExecutor.
  auto fan_out = [&](const std::vector<ShardTarget>& shard_targets) -> grpc::Status {
    if (auto filter = ParseRequestFilter(request.filter()); !filter.ok()) {
      common::MetricsRegistry::Instance().RecordSearch(request.collection_name(), false);
      return rpc::ToGrpcStatus(filter.status());
    }
    common::MetricsRegistry::Instance().RecordSearch(request.collection_name(), true);
    return SearchDistributed(&request, response, *query_result, shard_targets);
  };

  // Get all segments for this collection
  auto segment_ids_result = resolver_.GetSegmentIds(request.collection_name());
  if (const auto* shard_targets = FansOut(segment_ids_result, targets)) {
    return fan_out(*shard_targets);
  }
  if (!segment_ids_result.ok()) {
    common::MetricsRegistry::Instance().RecordSearch(request.collection_name(), false);
    return rpc::ToGrpcStatus(segment_ids_result.status());
  }

  // Search only when a segment of the collection is here.
  const bool any_local = std::ranges::any_of(*segment_ids_result, [this](core::SegmentId id) {
    return segment_store_->GetSegment(id) != nullptr;
  });
  if (!any_local) {
    common::MetricsRegistry::Instance().RecordSearch(request.collection_name(), false);
    return rpc::ToGrpcStatus(absl::NotFoundError("No segments found"));
  }

  // Delegate search to QueryExecutor (handles caching, filtering, multi-segment merge)
  core::CollectionId collection_id = *collection_id_result;
  auto search_result =
      query_executor_->Search(collection_id, *query_result, request.top_k(), request.filter());

  if (!search_result.ok()) {
    common::MetricsRegistry::Instance().RecordSearch(request.collection_name(), false);
    return rpc::ToGrpcStatus(search_result.status());
  }

  common::MetricsRegistry::Instance().RecordSearch(request.collection_name(), true);

  // The executor searched every local segment of the collection, so the
  // metadata comes from the same segments.
  const auto searched_segments = request.return_metadata()
                                     ? locator_.LocalCollectionSegments(collection_id)
                                     : std::vector<std::shared_ptr<storage::Segment>>{};

  // Build response with optional metadata enrichment
  for (const auto& entry : search_result->entries) {
    auto* proto_entry = response->add_results();
    rpc::ToProto(entry, proto_entry);

    if (request.return_metadata()) {
      if (auto meta = SegmentLocator::FindMetadata(entry.id, searched_segments)) {
        rpc::ToProto(*meta, proto_entry->mutable_metadata());
      }
    }
  }

  response->set_query_time_ms(search_timer.ElapsedMillis());

  total_queries_.fetch_add(1, std::memory_order_relaxed);
  total_query_time_ms_.fetch_add(static_cast<uint64_t>(search_timer.ElapsedMillis()),
                                 std::memory_order_relaxed);

  return grpc::Status::OK;
}

grpc::Status ReadPath::RangeSearch(const proto::RangeSearchRequest& request,
                                   proto::RangeSearchResponse* response) {
  common::Timer timer;
  const auto targets = RouteFanOut(request.collection_name());

  // Parse the filter once for every segment. A bad filter is an
  // INVALID_ARGUMENT error, not an empty result.
  auto filter = ParseRequestFilter(request.filter());
  if (!filter.ok()) {
    return rpc::ToGrpcStatus(filter.status());
  }

  auto query_result = rpc::FromProto(request.query_vector());
  if (!query_result.ok()) {
    return rpc::ToGrpcStatus(query_result.status());
  }
  auto space = CheckQueryVector(request.collection_name(), *query_result);
  if (!space.ok()) {
    return rpc::ToGrpcStatus(space.status());
  }
  // The meaning of the radius depends on the metric of the collection.
  auto radius = RangeSearchRadius(space->metric, request);
  if (!radius.ok()) {
    return rpc::ToGrpcStatus(radius.status());
  }

  auto segment_ids_result = resolver_.GetSegmentIds(request.collection_name());
  if (const auto* shard_targets = FansOut(segment_ids_result, targets)) {
    return RangeSearchDistributed(&request, response, *shard_targets);
  }
  if (!segment_ids_result.ok()) {
    return rpc::ToGrpcStatus(segment_ids_result.status());
  }

  // Every segment of the collection, with the ones that replaced a full
  // shard segment.
  auto segments = locator_.CollectionSegments(request.collection_name());
  if (!segments.ok()) {
    return rpc::ToGrpcStatus(segments.status());
  }

  int max_results = request.max_results() > 0 ? request.max_results() : 1000;

  // Search each segment and merge results
  std::vector<core::SearchResultEntry> all_results;
  for (const auto& segment : *segments) {
    absl::StatusOr<core::SearchResult> seg_result;
    if (!*filter) {
      seg_result = segment->SearchRange(*query_result, *radius, max_results);
    } else {
      seg_result = segment->SearchRangeWithFilter(*query_result, *radius, **filter, max_results);
    }

    if (seg_result.ok()) {
      all_results.insert(all_results.end(), seg_result->entries.begin(), seg_result->entries.end());
    }
  }

  // Sort by distance and limit
  std::ranges::sort(all_results,
                    [](const auto& a, const auto& b) { return a.distance < b.distance; });
  if (static_cast<int>(all_results.size()) > max_results) {
    all_results.resize(max_results);
  }

  // Build response
  for (const auto& entry : all_results) {
    auto* proto_entry = response->add_results();
    rpc::ToProto(entry, proto_entry);

    if (request.return_metadata()) {
      if (auto meta = SegmentLocator::FindMetadata(entry.id, *segments)) {
        rpc::ToProto(*meta, proto_entry->mutable_metadata());
      }
    }
  }

  response->set_query_time_ms(static_cast<float>(timer.ElapsedMillis()));
  total_queries_++;

  return grpc::Status::OK;
}

grpc::Status ReadPath::HybridSearch(const proto::HybridSearchRequest& request,
                                    proto::HybridSearchResponse* response,
                                    std::optional<uint32_t> shard_index) {
  common::Timer search_timer;

  bool has_vector = request.has_query_vector() && request.query_vector().dimension() > 0;
  bool has_text = !request.text_query().empty();
  bool has_sparse = request.has_sparse_query() && request.sparse_query().indices_size() > 0;

  // A bad filter is an INVALID_ARGUMENT error. A valid one limits the
  // candidates of every segment.
  auto filter = ParseRequestFilter(request.filter());
  if (!filter.ok()) {
    return rpc::ToGrpcStatus(filter.status());
  }

  // Resolve collection
  auto collection_id_result = resolver_.GetCollectionId(request.collection_name());
  if (!collection_id_result.ok()) {
    return rpc::ToGrpcStatus(collection_id_result.status());
  }

  // Convert query vector (optional, may be text-only)
  std::optional<core::Vector> query_vector;
  if (has_vector) {
    auto qr = rpc::FromProto(request.query_vector());
    if (!qr.ok()) return rpc::ToGrpcStatus(qr.status());
    if (auto space = CheckQueryVector(request.collection_name(), *qr); !space.ok()) {
      return rpc::ToGrpcStatus(space.status());
    }
    query_vector = std::move(*qr);
  }

  // Convert sparse query (optional)
  std::optional<core::SparseVector> sparse_query;
  if (has_sparse) {
    auto sq = rpc::FromProto(request.sparse_query());
    if (!sq.ok()) return rpc::ToGrpcStatus(sq.status());
    sparse_query = std::move(*sq);
  }

  // Every segment of the collection, with the ones that replaced a full
  // shard segment.
  auto segments = locator_.CollectionSegments(request.collection_name(), shard_index);
  if (!segments.ok()) {
    return rpc::ToGrpcStatus(segments.status());
  }

  // A query that the request has gets its weight, or 0.5 when the request
  // sets none. A missing query gets 0.
  constexpr float kDefaultWeight = 0.5f;
  auto weight_of = [](bool has_query, bool has_weight, float weight) {
    if (!has_query) return 0.0f;
    return has_weight ? weight : kDefaultWeight;
  };
  const float vw = weight_of(has_vector, request.has_vector_weight(), request.vector_weight());
  const float tw = weight_of(has_text, request.has_text_weight(), request.text_weight());
  const float sw = weight_of(has_sparse, request.has_sparse_weight(), request.sparse_weight());
  for (const float weight : {vw, tw, sw}) {
    if (!std::isfinite(weight) || weight < 0.0f) {
      return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                          "Each hybrid search weight must be a finite number of 0 or more");
    }
  }
  if (vw == 0.0f && tw == 0.0f && sw == 0.0f) {
    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT,
                        "At least one query of a hybrid search needs a weight above 0");
  }
  std::string text_field = request.text_field().empty() ? "text" : request.text_field();

  // Build text index on-the-fly for segments that don't have one. A search
  // without the index would miss the matches of the segment, so a failed
  // build fails the request.
  for (const auto& segment : *segments) {
    // Build text index from metadata if not already built
    auto bm25 = std::make_unique<index::BM25Index>();
    if (auto status = segment->BuildTextIndex(std::move(bm25), text_field); !status.ok()) {
      return rpc::ToGrpcStatus(status);
    }

    // Build sparse index from stored sparse vectors if query needs it
    if (has_sparse) {
      auto sparse_idx = std::make_unique<index::SparseIndex>();
      if (auto status = segment->BuildSparseIndex(std::move(sparse_idx)); !status.ok()) {
        return rpc::ToGrpcStatus(status);
      }
    }
  }

  // Search each segment
  std::vector<core::SearchResultEntry> all_entries;
  for (const auto& segment : *segments) {
    const core::SparseVector* sq_ptr = sparse_query ? &*sparse_query : nullptr;

    // Any combination of vector, text and sparse, with RRF fusion. The
    // handler makes sure that the request has at least one of them.
    core::Vector qv = has_vector ? *query_vector : core::ZeroVector(segment->GetDimension());

    auto result = segment->SearchHybrid(qv, request.text_query(), request.top_k(), vw, tw,
                                        text_field, sq_ptr, sw, filter->get());

    // A segment that fails would drop its matches from the result, so its
    // error fails the request.
    if (!result.ok()) {
      return rpc::ToGrpcStatus(result.status());
    }
    for (auto& entry : result->entries) {
      all_entries.push_back(entry);
    }
  }

  // Sort by RRF score (higher = better) and take top_k
  std::ranges::sort(all_entries,
                    [](const auto& a, const auto& b) { return a.distance > b.distance; });

  int top_k = std::min(static_cast<int>(all_entries.size()), static_cast<int>(request.top_k()));

  for (int i = 0; i < top_k; ++i) {
    auto* proto_entry = response->add_results();
    rpc::ToProto(all_entries[i], proto_entry);

    if (request.return_metadata()) {
      if (auto meta = SegmentLocator::FindMetadata(all_entries[i].id, *segments)) {
        rpc::ToProto(*meta, proto_entry->mutable_metadata());
      }
    }
  }

  response->set_query_time_ms(search_timer.ElapsedMillis());
  return grpc::Status::OK;
}

grpc::Status ReadPath::Get(const proto::GetRequest& request, proto::GetResponse* response,
                           std::optional<uint32_t> shard_index) {
  // Consult every segment of the collection, not just the resolver's active
  // one: once a segment rotates, ids move to rotated segments and a
  // single-segment lookup would report them as not found.
  auto segments_result = locator_.CollectionSegments(request.collection_name(), shard_index);
  if (!segments_result.ok()) {
    common::MetricsRegistry::Instance().RecordGet(request.collection_name(), false);
    return rpc::ToGrpcStatus(segments_result.status());
  }

  const auto ids =
      request.ids() | std::views::transform(core::MakeVectorId) | std::ranges::to<std::vector>();

  auto found = FetchAcrossSegments(*segments_result, ids, request.return_metadata());

  // Emit in the requested id order; ids resolved by no segment are reported
  // as not found.
  for (const auto& id : ids) {
    auto it = found.find(core::ToUInt64(id));
    if (it == found.end()) {
      response->add_not_found_ids(core::ToUInt64(id));
      continue;
    }
    auto* proto_vec = response->add_vectors();
    proto_vec->set_id(core::ToUInt64(id));
    rpc::ToProto(it->second.vector, proto_vec->mutable_vector());
    if (request.return_metadata() && it->second.has_metadata) {
      rpc::ToProto(it->second.metadata, proto_vec->mutable_metadata());
    }
  }

  common::MetricsRegistry::Instance().RecordGet(request.collection_name(), true);

  return grpc::Status::OK;
}

grpc::Status ReadPath::ListVectors(const proto::ListVectorsRequest& request,
                                   proto::ListVectorsResponse* response,
                                   std::optional<uint32_t> shard_index) {
  // List across every segment of the collection so rotated segments are
  // included; a single-segment listing would miss everything past the first.
  auto segments_result = locator_.CollectionSegments(request.collection_name(), shard_index);
  if (!segments_result.ok()) {
    return rpc::ToGrpcStatus(segments_result.status());
  }
  const auto& segments = *segments_result;

  std::vector<core::VectorId> all_ids;
  for (const auto& segment : segments) {
    auto seg_ids = segment->GetAllVectorIds();
    all_ids.insert(all_ids.end(), seg_ids.begin(), seg_ids.end());
  }

  uint64_t total = all_ids.size();
  uint32_t limit = request.limit() > 0 ? request.limit() : kDefaultListLimit;
  uint64_t offset = request.offset();

  response->set_total_count(total);
  response->set_has_more(offset + limit < total);

  uint64_t end = std::min(offset + limit, total);
  std::vector<core::VectorId> page_ids;
  if (offset < end) {
    page_ids.assign(all_ids.begin() + offset, all_ids.begin() + end);
  }

  auto found = FetchAcrossSegments(segments, page_ids, request.include_metadata());

  for (const auto& id : page_ids) {
    auto it = found.find(core::ToUInt64(id));
    if (it == found.end()) continue;
    auto* proto_vec = response->add_vectors();
    proto_vec->set_id(core::ToUInt64(id));
    rpc::ToProto(it->second.vector, proto_vec->mutable_vector());
    if (request.include_metadata() && it->second.has_metadata) {
      rpc::ToProto(it->second.metadata, proto_vec->mutable_metadata());
    }
  }

  return grpc::Status::OK;
}

}  // namespace gvdb::service
