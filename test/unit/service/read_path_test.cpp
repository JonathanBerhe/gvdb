// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// ReadPath without a gRPC server. The handler tests in
// vectordb_service_search_test.cpp and network_test.cpp cover the results;
// this file covers the query counters that GetStats reports, the paging of
// ListVectors, and the segments that replace a full shard segment.

#include <doctest/doctest.h>

#include <algorithm>
#include <memory>
#include <string>
#include <vector>

#include "compute/query_executor.h"
#include "core/types.h"
#include "index/index_factory.h"
#include "rpc/proto_conversions.h"
#include "service/vectordb/collection_resolver.h"
#include "service/vectordb/read_path.h"
#include "service/vectordb/segment_locator.h"
#include "storage/segment/segment_manager.h"
#include "support/temp_dir.h"
#include "support/vectors.h"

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
        std::make_shared<storage::SegmentManager>(temp_dir_.str(), index_factory_.get());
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
    // A local resolver has no shard targets, so the read path never fans
    // out and needs no cluster certificate, as on a single node.
    read_path_ = std::make_unique<service::ReadPath>(segment_store_, query_executor_, *resolver_,
                                                     *locator_, /*internal_tls=*/nullptr);
  }

  proto::Vector Query() const {
    proto::Vector query;
    rpc::ToProto(vectors_[0], &query);
    return query;
  }

  test::ScopedTempDir temp_dir_{"gvdb_read_path_test"};
  std::unique_ptr<index::IndexFactory> index_factory_;
  std::shared_ptr<storage::ISegmentStore> segment_store_;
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
  auto* rotated = segment_store_->GetWritableSegment(*collection_id);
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
    // Hybrid search ranks by fused rank, so only the set of ids counts.
    std::ranges::sort(ids);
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

}  // namespace
