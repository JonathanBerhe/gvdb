// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// ReadPath without a gRPC server. The handler tests in
// vectordb_service_search_test.cpp and network_test.cpp cover the results;
// this file covers the query counters that GetStats reports, the paging of
// ListVectors, the segments that replace a full shard segment, and which
// node fans a search out to the data nodes.

#include <doctest/doctest.h>

#include <algorithm>
#include <atomic>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "compute/query_executor.h"
#include "core/status.h"
#include "core/types.h"
#include "index/index_factory.h"
#include "internal.grpc.pb.h"
#include "rpc/proto_conversions.h"
#include "rpc/shard_index_header.h"
#include "service/vectordb/collection_resolver.h"
#include "service/vectordb/read_path.h"
#include "service/vectordb/segment_locator.h"
#include "storage/segment/segment_manager.h"
#include "support/cluster_tls.h"
#include "support/grpc_server.h"
#include "support/temp_dir.h"
#include "support/unloadable_segment_store.h"
#include "support/vectors.h"
#include "vectordb.grpc.pb.h"

namespace {

using namespace gvdb;

constexpr core::Dimension kDimension = 4;
constexpr size_t kVectorCount = 25;

// A single-node store with one collection of one shard that holds the
// vectors 1..25.
struct ReadPathFixture {
  ReadPathFixture() {
    index_factory_ = std::make_unique<index::IndexFactory>();
    segment_store_ =
        std::make_shared<test::UnloadableSegmentStore>(temp_dir_.str(), index_factory_.get());
    query_executor_ = std::make_shared<compute::QueryExecutor>(*segment_store_);
    resolver_ = service::MakeLocalResolver(segment_store_);
    REQUIRE(
        resolver_->CreateCollection("c", kDimension, core::MetricType::L2, core::IndexType::FLAT)
            .ok());
    auto segments = resolver_->GetSegmentIds("c");
    REQUIRE(segments.ok());
    vectors_ = test::RandomVectors(kVectorCount, kDimension, 7);
    REQUIRE(
        segment_store_->WriteVectors((*segments)[0], vectors_, test::SequentialIds(kVectorCount))
            .ok());
    locator_ = std::make_unique<service::SegmentLocator>(segment_store_, *resolver_);
    // A single node never fans out, so it passes no fan-out TLS.
    read_path_ = std::make_unique<service::ReadPath>(segment_store_, query_executor_, *resolver_,
                                                     *locator_, /*fan_out_tls=*/nullptr);
  }

  proto::Vector Query() const {
    proto::Vector query;
    rpc::ToProto(vectors_[0], &query);
    return query;
  }

  test::ScopedTempDir temp_dir_{"gvdb_read_path_test"};
  std::unique_ptr<index::IndexFactory> index_factory_;
  std::shared_ptr<test::UnloadableSegmentStore> segment_store_;
  std::shared_ptr<compute::QueryExecutor> query_executor_;
  std::unique_ptr<service::ICollectionResolver> resolver_;
  std::vector<core::Vector> vectors_;
  std::unique_ptr<service::SegmentLocator> locator_;
  std::unique_ptr<service::ReadPath> read_path_;
};

TEST_CASE_FIXTURE(ReadPathFixture, "ReadPath counts searches and range searches") {
  CHECK_EQ(read_path_->total_queries(), 0);

  proto::SearchRequest search;
  search.set_collection_name("c");
  *search.mutable_query_vector() = Query();
  search.set_top_k(3);
  for (int i = 0; i < 2; ++i) {
    proto::SearchResponse response;
    auto status = read_path_->Search(search, &response);
    INFO(status.error_message());
    REQUIRE(status.ok());
    REQUIRE_EQ(response.results_size(), 3);
    CHECK_EQ(response.results(0).id(), 1);
  }

  proto::RangeSearchRequest range;
  range.set_collection_name("c");
  *range.mutable_query_vector() = Query();
  range.set_radius(1e-3F);
  proto::RangeSearchResponse range_response;
  REQUIRE(read_path_->RangeSearch(range, &range_response).ok());
  CHECK_EQ(range_response.results_size(), 1);

  // A failed search is not counted.
  search.set_collection_name("missing");
  proto::SearchResponse missing;
  CHECK_FALSE(read_path_->Search(search, &missing).ok());

  CHECK_EQ(read_path_->total_queries(), 3);
}

TEST_CASE_FIXTURE(ReadPathFixture, "A range search takes every value of max_results") {
  struct Row {
    uint32_t max_results;
    int expected_count;
  };
  const Row rows[] = {
      {0, kVectorCount},  // the default is 1000
      {3, 3},
      {std::numeric_limits<uint32_t>::max(), kVectorCount},
  };
  for (const Row& row : rows) {
    for (const std::string filter : {"", "n >= 0"}) {
      CAPTURE(row.max_results);
      CAPTURE(filter);
      proto::RangeSearchRequest request;
      request.set_collection_name("c");
      *request.mutable_query_vector() = Query();
      request.set_radius(1e6F);
      request.set_max_results(row.max_results);
      request.set_filter(filter);
      proto::RangeSearchResponse response;
      const auto status = read_path_->RangeSearch(request, &response);
      INFO(status.error_message());
      REQUIRE(status.ok());
      CHECK_EQ(response.results_size(), filter.empty() ? row.expected_count : 0);
    }
  }
}

// A result without the vectors of a segment would look complete.
TEST_CASE_FIXTURE(ReadPathFixture, "A search fails when one of its segments fails") {
  // A segment of another dimension cannot answer the query.
  const auto collection_id = resolver_->GetCollectionId("c");
  REQUIRE(collection_id.ok());
  REQUIRE(segment_store_->CreateSegment(*collection_id, 2 * kDimension, core::MetricType::L2).ok());

  for (const std::string filter : {"", "n >= 0"}) {
    CAPTURE(filter);
    proto::SearchRequest search;
    search.set_collection_name("c");
    *search.mutable_query_vector() = Query();
    search.set_top_k(3);
    search.set_filter(filter);
    proto::SearchResponse search_response;
    CHECK_FALSE(read_path_->Search(search, &search_response).ok());

    proto::RangeSearchRequest range;
    range.set_collection_name("c");
    *range.mutable_query_vector() = Query();
    range.set_radius(1e6F);
    range.set_filter(filter);
    proto::RangeSearchResponse range_response;
    CHECK_FALSE(read_path_->RangeSearch(range, &range_response).ok());
  }

  proto::HybridSearchRequest hybrid;
  hybrid.set_collection_name("c");
  *hybrid.mutable_query_vector() = Query();
  hybrid.set_top_k(3);
  proto::HybridSearchResponse hybrid_response;
  CHECK_FALSE(read_path_->HybridSearch(hybrid, &hybrid_response).ok());
}

TEST_CASE_FIXTURE(ReadPathFixture, "A read fails when a segment does not load") {
  const auto collection_id = resolver_->GetCollectionId("c");
  REQUIRE(collection_id.ok());
  const auto first = resolver_->GetSegmentIds("c")->at(0);
  const auto second =
      segment_store_->CreateSegment(*collection_id, kDimension, core::MetricType::L2);
  REQUIRE(second.ok());

  SUBCASE("the first segment of the shard") { segment_store_->unloadable = {first}; }
  SUBCASE("a later segment") { segment_store_->unloadable = {*second}; }
  SUBCASE("every segment") { segment_store_->unloadable = {first, *second}; }

  for (const std::string filter : {"", "n >= 0"}) {
    CAPTURE(filter);
    proto::SearchRequest search;
    search.set_collection_name("c");
    *search.mutable_query_vector() = Query();
    search.set_top_k(3);
    search.set_filter(filter);
    proto::SearchResponse search_response;
    CHECK_EQ(read_path_->Search(search, &search_response).error_code(),
             grpc::StatusCode::UNAVAILABLE);

    proto::RangeSearchRequest range;
    range.set_collection_name("c");
    *range.mutable_query_vector() = Query();
    range.set_radius(1e6F);
    range.set_filter(filter);
    proto::RangeSearchResponse range_response;
    CHECK_EQ(read_path_->RangeSearch(range, &range_response).error_code(),
             grpc::StatusCode::UNAVAILABLE);
  }

  proto::HybridSearchRequest hybrid;
  hybrid.set_collection_name("c");
  *hybrid.mutable_query_vector() = Query();
  hybrid.set_top_k(3);
  proto::HybridSearchResponse hybrid_response;
  CHECK_EQ(read_path_->HybridSearch(hybrid, &hybrid_response).error_code(),
           grpc::StatusCode::UNAVAILABLE);

  proto::GetRequest get;
  get.set_collection_name("c");
  get.add_ids(1);
  proto::GetResponse get_response;
  CHECK_EQ(read_path_->Get(get, &get_response).error_code(), grpc::StatusCode::UNAVAILABLE);

  proto::ListVectorsRequest list;
  list.set_collection_name("c");
  proto::ListVectorsResponse list_response;
  CHECK_EQ(read_path_->ListVectors(list, &list_response).error_code(),
           grpc::StatusCode::UNAVAILABLE);
}

TEST_CASE_FIXTURE(ReadPathFixture, "ReadPath::ListVectors pages through the collection") {
  struct Row {
    uint32_t limit;
    uint64_t offset;
    int expected_count;
    bool has_more;
  };
  const Row rows[] = {
      {0, 0, 20, true},    // the default limit is 20
      {10, 20, 5, false},  // the last page is short
      {10, 30, 0, false},  // an offset past the end gives an empty page
  };
  for (const Row& row : rows) {
    CAPTURE(row.limit);
    CAPTURE(row.offset);
    proto::ListVectorsRequest request;
    request.set_collection_name("c");
    request.set_limit(row.limit);
    request.set_offset(row.offset);
    proto::ListVectorsResponse response;
    REQUIRE(read_path_->ListVectors(request, &response).ok());
    CHECK_EQ(response.total_count(), kVectorCount);
    CHECK_EQ(response.vectors_size(), row.expected_count);
    CHECK_EQ(response.has_more(), row.has_more);
  }
}

TEST_CASE_FIXTURE(ReadPathFixture, "ReadPath reads one shard of a collection") {
  constexpr uint32_t kShards = 3;
  REQUIRE(resolver_
              ->CreateCollection("sharded", kDimension, core::MetricType::L2, core::IndexType::FLAT,
                                 kShards)
              .ok());
  const auto segments = resolver_->GetSegmentIds("sharded");
  REQUIRE(segments.ok());
  proto::GetRequest get;
  get.set_collection_name("sharded");
  for (uint64_t id = 1; id <= kVectorCount; ++id) {
    const auto segment = (*segments)[core::ShardIndexForVector(id, kShards)];
    REQUIRE(
        segment_store_->WriteVectors(segment, {vectors_[id - 1]}, {core::MakeVectorId(id)}).ok());
    get.add_ids(id);
  }
  proto::ListVectorsRequest list;
  list.set_collection_name("sharded");
  list.set_limit(100);

  proto::GetResponse everything;
  REQUIRE(read_path_->Get(get, &everything).ok());
  CHECK_EQ(everything.vectors_size(), kVectorCount);

  uint64_t total = 0;
  for (uint32_t shard = 0; shard < kShards; ++shard) {
    CAPTURE(shard);
    const auto in_shard = [&](const auto& entry) {
      return core::ShardIndexForVector(entry.id(), kShards) == shard;
    };
    proto::GetResponse got;
    REQUIRE(read_path_->Get(get, &got, shard).ok());
    CHECK(std::ranges::all_of(got.vectors(), in_shard));
    CHECK_EQ(got.vectors_size() + got.not_found_ids_size(), kVectorCount);
    proto::ListVectorsResponse listed;
    REQUIRE(read_path_->ListVectors(list, &listed, shard).ok());
    CHECK(std::ranges::all_of(listed.vectors(), in_shard));
    CHECK_EQ(listed.total_count(), got.vectors_size());
    total += listed.total_count();
  }
  CHECK_EQ(total, kVectorCount);

  // An empty answer would look like a shard without vectors.
  proto::GetResponse missing;
  CHECK_EQ(read_path_->Get(get, &missing, kShards).error_code(), grpc::StatusCode::NOT_FOUND);
}

// When the shard segment is full, new writes go to a new segment of the
// collection. Every search, and the metadata of its results, must include it.
TEST_CASE_FIXTURE(ReadPathFixture, "ReadPath searches the segment that replaced a full one") {
  auto shard_segments = resolver_->GetSegmentIds("c");
  REQUIRE(shard_segments.ok());
  core::IndexConfig flat;
  flat.index_type = core::IndexType::FLAT;
  flat.dimension = kDimension;
  flat.metric_type = core::MetricType::L2;
  REQUIRE(segment_store_->SealSegment((*shard_segments)[0], flat).ok());

  auto collection_id = resolver_->GetCollectionId("c");
  REQUIRE(collection_id.ok());
  auto rotated = segment_store_->GetWritableSegment(*collection_id, 0, 0);
  REQUIRE(rotated != nullptr);
  REQUIRE(rotated->GetId() != (*shard_segments)[0]);

  // The vectors 101 to 103 are far from the 25 random ones, at distances 0, 2
  // and 4 from the query.
  std::vector<core::Vector> vectors;
  std::vector<core::Metadata> metadata;
  for (int i = 0; i < 3; ++i) {
    const auto value = 100.0F + static_cast<float>(i);
    vectors.emplace_back(std::vector<float>(kDimension, value));
    metadata.push_back({{"text", std::string("rotated words")}, {"tag", std::string("new")}});
  }
  REQUIRE(rotated->AddVectorsWithMetadata(vectors, test::SequentialIds(3, 101), metadata).ok());
  proto::Vector query;
  rpc::ToProto(core::Vector(std::vector<float>(kDimension, 100.0F)), &query);
  const std::vector<uint64_t> expected_ids = {101, 102, 103};

  auto check = [&](const auto& results) {
    std::vector<uint64_t> ids;
    for (const auto& result : results) {
      ids.push_back(result.id());
      CHECK(result.metadata().fields().contains("tag"));
    }
    CHECK_EQ(ids, expected_ids);
  };

  SUBCASE("Search returns the metadata of the new segment") {
    proto::SearchRequest request;
    request.set_collection_name("c");
    *request.mutable_query_vector() = query;
    request.set_top_k(3);
    request.set_return_metadata(true);
    proto::SearchResponse response;
    REQUIRE(read_path_->Search(request, &response).ok());
    check(response.results());
  }
  SUBCASE("RangeSearch searches the new segment") {
    proto::RangeSearchRequest request;
    request.set_collection_name("c");
    *request.mutable_query_vector() = query;
    request.set_radius(5.0F);
    request.set_return_metadata(true);
    proto::RangeSearchResponse response;
    REQUIRE(read_path_->RangeSearch(request, &response).ok());
    check(response.results());
  }
  SUBCASE("HybridSearch searches the new segment") {
    proto::HybridSearchRequest request;
    request.set_collection_name("c");
    *request.mutable_query_vector() = query;
    request.set_text_query("rotated");
    request.set_top_k(3);
    request.set_return_metadata(true);
    proto::HybridSearchResponse response;
    REQUIRE(read_path_->HybridSearch(request, &response).ok());
    check(response.results());
  }
}

// A data node at a shard target. It counts the reads that reach it, and
// answers each one with no results.
class CountingDataNode final : public proto::VectorDBService::Service,
                               public proto::internal::InternalService::Service {
 public:
  grpc::Status RangeSearch(grpc::ServerContext* context,
                           const proto::RangeSearchRequest* /*request*/,
                           proto::RangeSearchResponse* /*response*/) override {
    ++range_searches;
    const auto shard_index = rpc::ReadShardIndexHeader(context);
    CHECK(shard_index.ok());
    CHECK_EQ(shard_index.value_or(std::nullopt), 0);
    return grpc::Status::OK;
  }
  grpc::Status ExecuteShardQuery(
      grpc::ServerContext* /*context*/,
      const proto::internal::ExecuteShardQueryRequest* /*request*/,
      proto::internal::ExecuteShardQueryResponse* /*response*/) override {
    ++shard_queries;
    return grpc::Status::OK;
  }
  grpc::Status ExecuteHybridShardQuery(
      grpc::ServerContext* /*context*/,
      const proto::internal::ExecuteHybridShardQueryRequest* request,
      proto::internal::ExecuteHybridShardQueryResponse* /*response*/) override {
    ++hybrid_shard_queries;
    CHECK_EQ(request->shard_id(), 0);
    CHECK_EQ(request->query().top_k(), 3);
    return grpc::Status::OK;
  }

  std::atomic<int> range_searches{0};
  std::atomic<int> shard_queries{0};
  std::atomic<int> hybrid_shard_queries{0};
};

// The local resolver, with `address` as the data node of every shard, like
// the resolver of a node in a cluster.
class ShardTargetResolver final : public service::ICollectionResolver {
 public:
  ShardTargetResolver(std::unique_ptr<service::ICollectionResolver> local, std::string address)
      : local_(std::move(local)), address_(std::move(address)) {}

  absl::StatusOr<core::CollectionId> GetCollectionId(const std::string& name) override {
    return local_->GetCollectionId(name);
  }
  absl::StatusOr<service::VectorSpace> GetVectorSpace(const std::string& name) override {
    if (recreated_dimension_ && routed_) {
      return service::VectorSpace{*recreated_dimension_, core::MetricType::L2};
    }
    return local_->GetVectorSpace(name);
  }
  absl::StatusOr<core::CollectionId> CreateCollection(const std::string& name,
                                                      core::Dimension dimension,
                                                      core::MetricType metric_type,
                                                      core::IndexType index_type, size_t num_shards,
                                                      size_t replication_factor) override {
    return local_->CreateCollection(name, dimension, metric_type, index_type, num_shards,
                                    replication_factor);
  }
  absl::Status DropCollection(const std::string& name) override {
    return local_->DropCollection(name);
  }
  std::vector<service::CollectionInfo> ListCollections() override {
    return local_->ListCollections();
  }
  absl::StatusOr<std::vector<core::SegmentId>> GetSegmentIds(const std::string& name) override {
    return local_->GetSegmentIds(name);
  }
  absl::StatusOr<std::vector<service::ShardTarget>> GetShardTargets(
      const std::string& name) override {
    routed_ = true;
    RETURN_IF_ERROR(route_error);
    ASSIGN_OR_RETURN(const auto collection_id, local_->GetCollectionId(name));
    return std::vector<service::ShardTarget>{
        {.shard_id = 0,
         .collection_id = core::ToUInt32(collection_id),
         .node_address = address_,
         .options = {{.node_id = 1, .node_address = address_, .is_primary = true}}}};
  }

  // Acts like a cache that still holds a dropped collection of the name:
  // GetVectorSpace answers the old dimension until GetShardTargets has seen
  // the new collection, and `dimension` after it.
  void CreateAgainWithDimension(core::Dimension dimension) {
    recreated_dimension_ = dimension;
    routed_ = false;
  }

  // When it is not OK, GetShardTargets returns it.
  absl::Status route_error{};

 private:
  std::unique_ptr<service::ICollectionResolver> local_;
  std::string address_;
  std::optional<core::Dimension> recreated_dimension_;
  bool routed_ = false;
};

// A node in a cluster that holds none of the segments of collection "c":
// its resolver knows the collection and its shard, but the segment of the
// shard is not in its store. In kind, a data node got this state from
// metadata that it kept after the collection was dropped and created again.
struct NoLocalSegmentFixture {
  NoLocalSegmentFixture() {
    REQUIRE(data_node_server_.ok());
    index_factory_ = std::make_unique<index::IndexFactory>();
    segment_store_ =
        std::make_shared<storage::SegmentManager>(temp_dir_.str(), index_factory_.get());
    query_executor_ = std::make_shared<compute::QueryExecutor>(*segment_store_);
    resolver_ = std::make_unique<ShardTargetResolver>(service::MakeLocalResolver(segment_store_),
                                                      data_node_server_.address());
    REQUIRE(
        resolver_
            ->CreateCollection("c", kDimension, core::MetricType::L2, core::IndexType::FLAT, 1, 1)
            .ok());
    auto segments = resolver_->GetSegmentIds("c");
    REQUIRE(segments.ok());
    REQUIRE(segment_store_->DropSegment((*segments)[0]).ok());
    locator_ = std::make_unique<service::SegmentLocator>(segment_store_, *resolver_);
  }

  std::unique_ptr<service::ReadPath> MakeReadPath(
      std::shared_ptr<const rpc::InternalTls> fan_out_tls) {
    return std::make_unique<service::ReadPath>(segment_store_, query_executor_, *resolver_,
                                               *locator_, std::move(fan_out_tls));
  }

  static proto::Vector Query() {
    proto::Vector query;
    rpc::ToProto(core::Vector(std::vector<float>(kDimension, 1.0F)), &query);
    return query;
  }

  static proto::SearchRequest SearchRequest() {
    proto::SearchRequest request;
    request.set_collection_name("c");
    *request.mutable_query_vector() = Query();
    request.set_top_k(3);
    return request;
  }

  static proto::RangeSearchRequest RangeSearchRequest() {
    proto::RangeSearchRequest request;
    request.set_collection_name("c");
    *request.mutable_query_vector() = Query();
    request.set_radius(1.0F);
    return request;
  }

  static proto::HybridSearchRequest HybridSearchRequest() {
    proto::HybridSearchRequest request;
    request.set_collection_name("c");
    *request.mutable_query_vector() = Query();
    request.set_top_k(3);
    return request;
  }

  CountingDataNode data_node_;
  test::TestGrpcServer data_node_server_{
      static_cast<proto::VectorDBService::Service*>(&data_node_),
      static_cast<proto::internal::InternalService::Service*>(&data_node_)};
  test::ScopedTempDir temp_dir_{"gvdb_read_path_fan_out_test"};
  std::unique_ptr<index::IndexFactory> index_factory_;
  std::shared_ptr<storage::ISegmentStore> segment_store_;
  std::shared_ptr<compute::QueryExecutor> query_executor_;
  std::unique_ptr<ShardTargetResolver> resolver_;
  std::unique_ptr<service::SegmentLocator> locator_;
};

TEST_CASE_FIXTURE(NoLocalSegmentFixture, "A search says why it has no data node for a shard") {
  const auto read_path = MakeReadPath(test::ClusterTls());
  resolver_->route_error = absl::UnavailableError("no leader");
  proto::SearchResponse search;
  proto::RangeSearchResponse range;
  proto::HybridSearchResponse hybrid;
  for (const auto& status : {read_path->Search(SearchRequest(), &search),
                             read_path->RangeSearch(RangeSearchRequest(), &range),
                             read_path->HybridSearch(HybridSearchRequest(), &hybrid)}) {
    CHECK_EQ(status.error_code(), grpc::StatusCode::UNAVAILABLE);
    CHECK_EQ(status.error_message(), "no leader");
  }
}

// A data node gets no fan-out TLS. When it has lost the segment of its
// shard, a range search sent it to the data node of the shard, which was the
// same data node, so the call repeated itself.
TEST_CASE_FIXTURE(NoLocalSegmentFixture,
                  "A read path without fan-out TLS reads only its own segments") {
  auto read_path = MakeReadPath(nullptr);

  proto::RangeSearchResponse range_response;
  const auto range_status = read_path->RangeSearch(RangeSearchRequest(), &range_response);
  CHECK_EQ(range_status.error_code(), grpc::StatusCode::NOT_FOUND);
  CHECK_EQ(range_status.error_message(), "Segment not found");

  proto::SearchResponse search_response;
  const auto search_status = read_path->Search(SearchRequest(), &search_response);
  CHECK_EQ(search_status.error_code(), grpc::StatusCode::NOT_FOUND);
  CHECK_EQ(search_status.error_message(), "Segment not found");

  proto::HybridSearchResponse hybrid_response;
  const auto hybrid_status = read_path->HybridSearch(HybridSearchRequest(), &hybrid_response);
  CHECK_EQ(hybrid_status.error_code(), grpc::StatusCode::NOT_FOUND);

  CHECK_EQ(data_node_.hybrid_shard_queries.load(), 0);
  CHECK_EQ(data_node_.range_searches.load(), 0);
  CHECK_EQ(data_node_.shard_queries.load(), 0);
}

// A query node holds no segments, so it sends each search to the data nodes
// of the shards.
TEST_CASE_FIXTURE(NoLocalSegmentFixture,
                  "A read path with fan-out TLS sends a search to the data node of each shard") {
  auto read_path = MakeReadPath(test::ClusterTls());

  proto::RangeSearchResponse range_response;
  const auto range_status = read_path->RangeSearch(RangeSearchRequest(), &range_response);
  INFO(range_status.error_message());
  CHECK(range_status.ok());

  proto::SearchResponse search_response;
  const auto search_status = read_path->Search(SearchRequest(), &search_response);
  INFO(search_status.error_message());
  CHECK(search_status.ok());

  proto::HybridSearchResponse hybrid_response;
  const auto hybrid_status = read_path->HybridSearch(HybridSearchRequest(), &hybrid_response);
  INFO(hybrid_status.error_message());
  CHECK(hybrid_status.ok());

  CHECK_EQ(data_node_.range_searches.load(), 1);
  CHECK_EQ(data_node_.shard_queries.load(), 1);
  CHECK_EQ(data_node_.hybrid_shard_queries.load(), 1);
}

// A query node routes a search first: on a real query node, the collection
// id of the answer makes the resolver forget the cached metadata of a
// dropped collection with the same name. Only then does it check the query
// vector, against the collection of the request.
TEST_CASE_FIXTURE(NoLocalSegmentFixture,
                  "A query node routes a search before it checks the query vector") {
  resolver_->CreateAgainWithDimension(8);
  auto read_path = MakeReadPath(test::ClusterTls());
  proto::Vector query;
  rpc::ToProto(core::Vector(std::vector<float>(8, 1.0F)), &query);

  auto search = SearchRequest();
  *search.mutable_query_vector() = query;
  proto::SearchResponse search_response;
  const auto search_status = read_path->Search(search, &search_response);
  INFO(search_status.error_message());
  CHECK(search_status.ok());

  resolver_->CreateAgainWithDimension(8);
  auto range = RangeSearchRequest();
  *range.mutable_query_vector() = query;
  proto::RangeSearchResponse range_response;
  const auto range_status = read_path->RangeSearch(range, &range_response);
  INFO(range_status.error_message());
  CHECK(range_status.ok());

  CHECK_EQ(data_node_.shard_queries.load(), 1);
  CHECK_EQ(data_node_.range_searches.load(), 1);
}

}  // namespace
