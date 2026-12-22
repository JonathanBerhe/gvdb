// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "service/vectordb/hybrid_search.h"

#include <cmath>
#include <utility>

#include "core/status.h"
#include "index/bm25_index.h"
#include "index/sparse_index.h"
#include "rpc/proto_conversions.h"

namespace gvdb::service {

absl::StatusOr<HybridQuery> ParseHybridQuery(const proto::HybridSearchRequest& request) {
  HybridQuery query;
  query.top_k = request.top_k();
  query.text = request.text_query();
  query.text_field = request.text_field().empty() ? "text" : request.text_field();
  if (!request.filter().empty()) {
    ASSIGN_OR_RETURN(query.filter, core::FilterParser::parse(request.filter()));
  }
  if (request.query_vector().dimension() > 0) {
    ASSIGN_OR_RETURN(query.dense, rpc::FromProto(request.query_vector()));
  }
  if (!request.sparse_query().indices().empty()) {
    ASSIGN_OR_RETURN(query.sparse, rpc::FromProto(request.sparse_query()));
  }
  if (!query.dense && query.text.empty() && !query.sparse) {
    return absl::InvalidArgumentError(
        "At least one of query_vector, text_query, or sparse_query must be provided");
  }

  // A query that the request does not have gets weight 0.
  constexpr float kDefaultWeight = 0.5F;
  const auto weight_of = [](bool has_query, bool has_weight, float weight) {
    if (!has_query) return 0.0F;
    return has_weight ? weight : kDefaultWeight;
  };
  auto& weights = query.weights;
  weights.dense =
      weight_of(query.dense.has_value(), request.has_vector_weight(), request.vector_weight());
  weights.text = weight_of(!query.text.empty(), request.has_text_weight(), request.text_weight());
  weights.sparse =
      weight_of(query.sparse.has_value(), request.has_sparse_weight(), request.sparse_weight());
  for (const float weight : {weights.dense, weights.text, weights.sparse}) {
    if (!std::isfinite(weight) || weight < 0.0F) {
      return absl::InvalidArgumentError(
          "Each hybrid search weight must be a finite number of 0 or more");
    }
  }
  if (weights.dense == 0.0F && weights.text == 0.0F && weights.sparse == 0.0F) {
    return absl::InvalidArgumentError(
        "At least one query of a hybrid search needs a weight above 0");
  }
  return query;
}

absl::StatusOr<core::HybridCandidates> CollectHybridCandidates(
    const std::vector<std::shared_ptr<storage::Segment>>& segments, const HybridQuery& query) {
  const size_t count = core::HybridCandidateCount(query.top_k);
  const core::Vector* dense = query.dense && query.weights.dense > 0.0F ? &*query.dense : nullptr;
  const std::string text = query.weights.text > 0.0F ? query.text : "";
  const core::SparseVector* sparse =
      query.sparse && query.weights.sparse > 0.0F ? &*query.sparse : nullptr;

  core::HybridCandidates candidates;
  for (const auto& segment : segments) {
    if (!text.empty()) {
      RETURN_IF_ERROR(
          segment->BuildTextIndex(std::make_unique<index::BM25Index>(), query.text_field));
    }
    if (sparse != nullptr) {
      RETURN_IF_ERROR(segment->BuildSparseIndex(std::make_unique<index::SparseIndex>()));
    }
    ASSIGN_OR_RETURN(const auto found,
                     segment->SearchHybrid(dense, text, sparse, count, query.filter.get()));
    candidates.Append(found);
  }
  candidates.KeepBest(count);
  return candidates;
}

namespace {

using ProtoEntries = google::protobuf::RepeatedPtrField<proto::internal::SearchResult>;

void ToProtoEntries(const std::vector<core::SearchResultEntry>& entries, ProtoEntries* out) {
  out->Reserve(static_cast<int>(entries.size()));
  for (const auto& entry : entries) {
    auto* result = out->Add();
    result->set_id(core::ToUInt64(entry.id));
    result->set_distance(entry.distance);
  }
}

std::vector<core::SearchResultEntry> FromProtoEntries(const ProtoEntries& entries) {
  std::vector<core::SearchResultEntry> out;
  out.reserve(entries.size());
  for (const auto& entry : entries) {
    out.emplace_back(core::MakeVectorId(entry.id()), entry.distance());
  }
  return out;
}

}  // namespace

void ToProto(const core::HybridCandidates& candidates,
             proto::internal::ExecuteHybridShardQueryResponse* response) {
  ToProtoEntries(candidates.dense, response->mutable_dense());
  ToProtoEntries(candidates.text, response->mutable_text());
  ToProtoEntries(candidates.sparse, response->mutable_sparse());
}

core::HybridCandidates FromProto(const proto::internal::ExecuteHybridShardQueryResponse& response) {
  return {.dense = FromProtoEntries(response.dense()),
          .text = FromProtoEntries(response.text()),
          .sparse = FromProtoEntries(response.sparse())};
}

}  // namespace gvdb::service
