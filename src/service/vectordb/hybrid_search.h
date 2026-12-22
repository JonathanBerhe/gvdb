// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// The parts of a hybrid search that every node shares: the checked query, and
// the candidates of a set of segments. A single node uses both in ReadPath. In
// a cluster, the query node checks the query and fuses the ranks, and each
// data node collects the candidates of one shard
// (InternalService::ExecuteHybridShardQuery).

#pragma once

#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "absl/status/statusor.h"
#include "core/filter.h"
#include "core/rank_fusion.h"
#include "core/sparse_vector.h"
#include "core/vector.h"
#include "internal.pb.h"
#include "storage/segment/segment.h"
#include "vectordb.pb.h"

namespace gvdb::service {

struct HybridQuery {
  // The queries that the request has. At least one has a weight above 0.
  std::optional<core::Vector> dense{};
  std::string text{};
  std::optional<core::SparseVector> sparse{};
  core::HybridWeights weights{};

  // The metadata field that the text query searches.
  std::string text_field{};
  // Null when the request has no filter.
  std::unique_ptr<core::FilterNode> filter{};
  size_t top_k = 0;
};

// Reads the query of a request. A query without a weight gets 0.5. A bad
// vector, filter or weight is an InvalidArgument error, and so is a request
// without a query that has a weight above 0.
[[nodiscard]] absl::StatusOr<HybridQuery> ParseHybridQuery(
    const proto::HybridSearchRequest& request);

// The best HybridCandidateCount(top_k) candidates of the segments for each
// query with a weight above 0. A segment that fails gives its error, because
// a result without its matches would look complete.
[[nodiscard]] absl::StatusOr<core::HybridCandidates> CollectHybridCandidates(
    const std::vector<std::shared_ptr<storage::Segment>>& segments, const HybridQuery& query);

// The candidates of one shard in the answer of ExecuteHybridShardQuery.
void ToProto(const core::HybridCandidates& candidates,
             proto::internal::ExecuteHybridShardQueryResponse* response);
[[nodiscard]] core::HybridCandidates FromProto(
    const proto::internal::ExecuteHybridShardQueryResponse& response);

}  // namespace gvdb::service
