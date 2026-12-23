// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <grpcpp/grpcpp.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "absl/status/statusor.h"
#include "compute/query_executor.h"
#include "core/vector.h"
#include "rpc/internal_tls.h"
#include "service/vectordb/collection_resolver.h"
#include "service/vectordb/hybrid_search.h"
#include "service/vectordb/segment_locator.h"
#include "storage/segment/segment_store.h"
#include "vectordb.pb.h"

namespace gvdb::service {

// The canonical radius of a range search request: the largest distance of a
// result. L2 and COSINE take a positive `radius`. INNER_PRODUCT takes
// `similarity_threshold`, the smallest dot product, and no radius. Any other
// combination is an InvalidArgument error.
[[nodiscard]] absl::StatusOr<float> RangeSearchRadius(core::MetricType metric,
                                                      const proto::RangeSearchRequest& request);

// The read side of VectorDBService: search, range search, hybrid search, get
// and list. The three searches run on the local segments. On a query node,
// which holds no segments, they fan out to the data nodes of the shards. The
// handlers check the permission and the request shape first,
// then call these functions. The functions take proto requests but no gRPC
// context, so tests call them without a server.
//
// The resolver and the locator must outlive the read path. `fan_out_tls` is
// the mutual TLS of the fan-out, and only a query node sets it. A data node
// and a single node pass null: they search only their own segments, so a
// read never goes to another node, or back to the same data node.
class ReadPath {
 public:
  ReadPath(std::shared_ptr<storage::ISegmentStore> segment_store,
           std::shared_ptr<compute::QueryExecutor> query_executor, ICollectionResolver& resolver,
           SegmentLocator& locator, std::shared_ptr<const rpc::InternalTls> fan_out_tls);

  [[nodiscard]] grpc::Status Search(const proto::SearchRequest& request,
                                    proto::SearchResponse* response);

  [[nodiscard]] grpc::Status HybridSearch(const proto::HybridSearchRequest& request,
                                          proto::HybridSearchResponse* response);

  // With a `shard_index`, these three read only that shard of the collection.
  // Otherwise they read every shard that this node holds.
  [[nodiscard]] grpc::Status RangeSearch(const proto::RangeSearchRequest& request,
                                         proto::RangeSearchResponse* response,
                                         std::optional<uint32_t> shard_index = std::nullopt);
  [[nodiscard]] grpc::Status Get(const proto::GetRequest& request, proto::GetResponse* response,
                                 std::optional<uint32_t> shard_index = std::nullopt);
  [[nodiscard]] grpc::Status ListVectors(const proto::ListVectorsRequest& request,
                                         proto::ListVectorsResponse* response,
                                         std::optional<uint32_t> shard_index = std::nullopt);

  // The number of searches and range searches since start, and the summed
  // time of the searches. GetStats reports them.
  [[nodiscard]] uint64_t total_queries() const {
    return total_queries_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] uint64_t total_query_time_ms() const {
    return total_query_time_ms_.load(std::memory_order_relaxed);
  }

 private:
  // The shard targets of a search, from RouteQuery, or nullopt on a node
  // without fan_out_tls_. A search calls it first: the collection id of
  // the answer makes the resolver forget the cached metadata of a dropped
  // collection with the same name, so the checks of the search use the
  // collection of this request.
  using FanOutTargets = std::optional<absl::StatusOr<std::vector<ShardTarget>>>;
  [[nodiscard]] FanOutTargets RouteFanOut(const std::string& collection_name);

  // The shard targets to fan the read out to, when this node has none of
  // the segments of the collection and `targets` holds at least one. The error
  // of `targets` when this node has no segment and no target. Otherwise null,
  // and the read runs on the local segments.
  [[nodiscard]] absl::StatusOr<const std::vector<ShardTarget>*> FansOut(
      const absl::StatusOr<std::vector<core::SegmentId>>& segment_ids,
      const FanOutTargets& targets);

  // Fan out search to the data nodes of `targets`, which is not empty.
  grpc::Status SearchDistributed(const proto::SearchRequest* request,
                                 proto::SearchResponse* response, const core::Vector& query,
                                 const std::vector<ShardTarget>& targets);

  // Collects the candidates of every shard in `targets`, which is not empty,
  // and fuses the ranks.
  grpc::Status HybridSearchDistributed(const proto::HybridSearchRequest& request,
                                       const HybridQuery& query,
                                       const std::vector<ShardTarget>& targets,
                                       proto::HybridSearchResponse* response);

  // Merges the nearest `max_results` of every shard in `targets`, which is
  // not empty.
  grpc::Status RangeSearchDistributed(const proto::RangeSearchRequest& request, size_t max_results,
                                      const std::vector<ShardTarget>& targets,
                                      proto::RangeSearchResponse* response);

  // The vector space of the collection when the query fits it. Otherwise
  // InvalidArgument: the query has another dimension, or the metric cannot
  // search with it (a zero vector in a COSINE collection).
  [[nodiscard]] absl::StatusOr<VectorSpace> CheckQueryVector(const std::string& collection_name,
                                                             const core::Vector& query);

  std::shared_ptr<storage::ISegmentStore> segment_store_;
  std::shared_ptr<compute::QueryExecutor> query_executor_;
  ICollectionResolver& resolver_;
  SegmentLocator& locator_;
  std::shared_ptr<const rpc::InternalTls> fan_out_tls_;

  std::atomic<uint64_t> total_queries_{0};
  std::atomic<uint64_t> total_query_time_ms_{0};
};

}  // namespace gvdb::service
