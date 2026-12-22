// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// The searches of a query node, fanned out to the data nodes of the shards.

#include <grpcpp/grpcpp.h>
#include <algorithm>
#include <chrono>
#include <future>
#include <set>
#include <utility>
#include "absl/functional/function_ref.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include "common/logger.h"
#include "common/timer.h"
#include "core/rank_fusion.h"
#include "core/status.h"
#include "internal.grpc.pb.h"
#include "rpc/collection_id_header.h"
#include "rpc/proto_conversions.h"
#include "rpc/replica_fallback.h"
#include "service/vectordb/collection_resolver.h"
#include "service/vectordb/hybrid_search.h"
#include "service/vectordb/read_path.h"

namespace gvdb::service {

namespace {

// One call to a data node of a shard, with a response for each try.
template <typename Response>
using ShardCall = absl::FunctionRef<grpc::Status(
    proto::internal::InternalService::Stub&, grpc::ClientContext*, const ShardTarget&, Response*)>;

// Sends one call to each shard in parallel and fills `responses` in the order
// of `targets`. When a data node does not answer, the call goes to the next
// candidate of the shard: the primary first, then the routable replicas. A
// shard without an answer fails the search, because a result without its
// vectors would look complete.
template <typename Response>
grpc::Status AskEveryShard(const std::vector<ShardTarget>& targets, const rpc::InternalTls& tls,
                           const std::string& operation_label, ShardCall<Response> call,
                           std::vector<Response>* responses) {
  const auto ask = [&](const ShardTarget& target, Response* response) -> grpc::Status {
    if (target.options.empty()) {
      return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, "no routable nodes for shard");
    }
    google::protobuf::RepeatedPtrField<proto::internal::RouteQueryNodeOption> options;
    for (const auto& option : target.options) {
      auto* out = options.Add();
      out->set_node_id(option.node_id);
      out->set_node_address(option.node_address);
      out->set_is_primary(option.is_primary);
    }
    return rpc::CallWithReplicaFallback(
               options, std::chrono::milliseconds(10000), operation_label,
               [&](grpc::ClientContext* context, const std::string& address) {
                 response->Clear();
                 const auto stub =
                     proto::internal::InternalService::NewStub(tls.MakeChannel(address));
                 return call(*stub, context, target, response);
               })
        .final_status;
  };

  responses->assign(targets.size(), Response());
  std::vector<std::future<grpc::Status>> calls;
  calls.reserve(targets.size());
  for (size_t i = 0; i < targets.size(); ++i) {
    calls.push_back(
        std::async(std::launch::async, [&, i] { return ask(targets[i], &(*responses)[i]); }));
  }

  std::vector<uint32_t> failed_shards;
  grpc::Status last_error;
  for (size_t i = 0; i < targets.size(); ++i) {
    auto status = calls[i].get();
    if (status.ok()) continue;
    common::Logger::Instance().Warn("Shard {} {} exhausted candidates: {}", targets[i].shard_id,
                                    operation_label, status.error_message());
    failed_shards.push_back(targets[i].shard_id);
    last_error = std::move(status);
  }
  if (failed_shards.empty()) return grpc::Status::OK;
  return grpc::Status(
      last_error.error_code(),
      absl::StrCat("distributed search incomplete: shards [", absl::StrJoin(failed_shards, ","),
                   "] exhausted all candidates (last error: ", last_error.error_message(), ")"));
}

}  // namespace

grpc::Status ReadPath::SearchDistributed(const proto::SearchRequest* request,
                                         proto::SearchResponse* response, const core::Vector& query,
                                         const std::vector<ShardTarget>& targets) {
  common::Timer timer;
  common::Logger::Instance().Info("Distributed search: {} shards for '{}'", targets.size(),
                                  request->collection_name());

  std::vector<proto::internal::ExecuteShardQueryResponse> shards;
  RETURN_IF_ERROR(AskEveryShard<proto::internal::ExecuteShardQueryResponse>(
      targets, *fan_out_tls_, "search",
      [&](proto::internal::InternalService::Stub& stub, grpc::ClientContext* context,
          const ShardTarget& target, proto::internal::ExecuteShardQueryResponse* shard) {
        proto::internal::ExecuteShardQueryRequest shard_request;
        shard_request.set_collection_id(target.collection_id);
        shard_request.set_shard_id(target.shard_id);
        shard_request.set_top_k(request->top_k());
        shard_request.set_filter(request->filter());
        shard_request.set_return_metadata(request->return_metadata());
        shard_request.mutable_query_vector()->Add(query.data(), query.data() + query.dimension());
        return stub.ExecuteShardQuery(context, shard_request, shard);
      },
      &shards));

  // The nearest top_k of all shards. The metadata is in the hits of the shards.
  std::vector<proto::internal::SearchResult*> hits;
  for (auto& shard : shards) {
    hits.reserve(hits.size() + shard.results_size());
    for (auto& hit : *shard.mutable_results()) hits.push_back(&hit);
  }
  std::ranges::sort(hits, {}, &proto::internal::SearchResult::distance);
  if (hits.size() > request->top_k()) hits.resize(request->top_k());
  for (auto* hit : hits) {
    auto* result = response->add_results();
    result->set_id(hit->id());
    result->set_distance(hit->distance());
    if (request->return_metadata() && hit->metadata().fields_size() > 0) {
      *result->mutable_metadata() = std::move(*hit->mutable_metadata());
    }
  }

  response->set_query_time_ms(timer.ElapsedMillis());

  total_queries_.fetch_add(1, std::memory_order_relaxed);
  total_query_time_ms_.fetch_add(static_cast<uint64_t>(timer.ElapsedMillis()),
                                 std::memory_order_relaxed);

  return grpc::Status::OK;
}

grpc::Status ReadPath::HybridSearchDistributed(const proto::HybridSearchRequest& request,
                                               const HybridQuery& query,
                                               const std::vector<ShardTarget>& targets,
                                               proto::HybridSearchResponse* response) {
  common::Timer timer;
  std::vector<proto::internal::ExecuteHybridShardQueryResponse> shards;
  RETURN_IF_ERROR(AskEveryShard<proto::internal::ExecuteHybridShardQueryResponse>(
      targets, *fan_out_tls_, "hybrid_search",
      [&](proto::internal::InternalService::Stub& stub, grpc::ClientContext* context,
          const ShardTarget& target, proto::internal::ExecuteHybridShardQueryResponse* shard) {
        proto::internal::ExecuteHybridShardQueryRequest shard_request;
        shard_request.set_collection_id(target.collection_id);
        shard_request.set_shard_id(target.shard_id);
        *shard_request.mutable_query() = request;
        return stub.ExecuteHybridShardQuery(context, shard_request, shard);
      },
      &shards));

  core::HybridCandidates candidates;
  for (const auto& shard : shards) candidates.Append(FromProto(shard));
  for (const auto& entry : core::FuseRanks(std::move(candidates), query.weights, query.top_k)) {
    auto* result = response->add_results();
    rpc::ToProto(entry, result);
    if (!request.return_metadata()) continue;
    for (auto& shard : shards) {
      const auto found = shard.mutable_metadata()->find(result->id());
      if (found == shard.mutable_metadata()->end()) continue;
      *result->mutable_metadata() = std::move(found->second);
      break;
    }
  }

  response->set_query_time_ms(static_cast<float>(timer.ElapsedMillis()));
  return grpc::Status::OK;
}

grpc::Status ReadPath::RangeSearchDistributed(const proto::RangeSearchRequest* request,
                                              proto::RangeSearchResponse* response,
                                              const std::vector<ShardTarget>& targets) {
  common::Timer timer;
  const rpc::InternalTls& tls = *fan_out_tls_;
  // The data node resolves the collection by name, so it gets the id too.
  const auto collection_id = core::MakeCollectionId(targets.front().collection_id);

  // Deduplicate node addresses: multiple shards may live on the same
  // node, in which case one RangeSearch RPC covers all of them. We do
  // NOT use replica fallback at the per-node level here: RangeSearch is
  // collection-scoped (no shard selector), so a "replica" of one shard
  // may not host the other shards the original node owned. Falling over
  // to such a replica would return a successful-but-truncated response:
  // re-introducing the silent partial-truncation hazard this PR
  // explicitly fixes elsewhere. Per-shard fallback for RangeSearch
  // requires a shard-scoped RangeSearch RPC and is intentionally
  // deferred; until then, a single-node failure surfaces UNAVAILABLE
  // listing the failed node: visible, not silent.
  std::set<std::string> node_addrs;
  for (const auto& t : targets) {
    if (!t.node_address.empty()) node_addrs.insert(t.node_address);
  }

  struct NodeResult {
    std::string addr;
    proto::RangeSearchResponse resp;
    bool ok = false;
    grpc::StatusCode last_status_code = grpc::StatusCode::OK;
    std::string last_error;
  };

  std::vector<std::future<NodeResult>> futures;
  futures.reserve(node_addrs.size());

  for (const auto& addr : node_addrs) {
    futures.push_back(
        std::async(std::launch::async, [addr, &request, &tls, collection_id]() -> NodeResult {
          NodeResult result;
          result.addr = addr;

          auto channel = tls.MakeChannel(addr);
          auto stub = proto::VectorDBService::NewStub(channel);

          grpc::ClientContext ctx;
          ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
          rpc::StampCollectionIdHeader(&ctx, collection_id);

          auto status = stub->RangeSearch(&ctx, *request, &result.resp);
          result.ok = status.ok();
          result.last_status_code = status.error_code();
          result.last_error = std::string(status.error_message());
          if (!result.ok) {
            common::Logger::Instance().Warn("Distributed RangeSearch failed on {}: {}", result.addr,
                                            result.last_error);
          }
          return result;
        }));
  }

  // Collect and merge results. Surface partial failures explicitly so a
  // caller never gets a successful-looking response that omits a node's
  // contribution.
  int max_results = request->max_results() > 0 ? request->max_results() : 1000;
  std::vector<proto::SearchResultEntry> all_entries;
  std::vector<std::string> failed_nodes;
  std::string last_error_summary;
  grpc::StatusCode last_failed_code = grpc::StatusCode::UNAVAILABLE;

  for (auto& future : futures) {
    auto result = future.get();
    if (result.ok) {
      for (const auto& entry : result.resp.results()) {
        all_entries.push_back(entry);
      }
    } else {
      failed_nodes.push_back(result.addr);
      last_failed_code = result.last_status_code;
      last_error_summary = result.last_error;
    }
  }
  if (!failed_nodes.empty()) {
    std::string addrs;
    for (size_t i = 0; i < failed_nodes.size(); ++i) {
      if (i > 0) addrs += ",";
      addrs += failed_nodes[i];
    }
    return grpc::Status(
        last_failed_code,
        absl::StrCat("distributed range search incomplete: nodes [", addrs,
                     "] exhausted all candidates (last error: ", last_error_summary, ")"));
  }

  // Sort by distance and limit
  std::ranges::sort(all_entries,
                    [](const auto& a, const auto& b) { return a.distance() < b.distance(); });
  if (static_cast<int>(all_entries.size()) > max_results) {
    all_entries.resize(max_results);
  }

  for (auto& entry : all_entries) {
    *response->add_results() = std::move(entry);
  }

  response->set_query_time_ms(static_cast<float>(timer.ElapsedMillis()));
  total_queries_++;

  return grpc::Status::OK;
}

}  // namespace gvdb::service
