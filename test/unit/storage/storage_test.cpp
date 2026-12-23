// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include <doctest/doctest.h>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <future>
#include <memory>
#include <numbers>
#include <ranges>
#include <set>
#include <string>
#include <thread>
#include <unordered_map>

#include "absl/strings/str_cat.h"
#include "core/filter.h"
#include "core/interfaces.h"
#include "core/type_names.h"
#include "core/types.h"
#include "core/vector.h"
#include "index/index_factory.h"
#include "index/turboquant/turboquant_index.h"
#include "storage/segment/batch_splitter.h"
#include "storage/segment/segment.h"
#include "storage/segment/segment_manager.h"
#include "support/failing_index_factory.h"
#include "support/temp_dir.h"
#include "support/vectors.h"
#include "support/waiting_index.h"

namespace {

using namespace gvdb;

// Parses a filter that the test knows to be valid. The caller of a
// filtered segment search parses the filter once.
std::unique_ptr<core::FilterNode> Filter(const std::string& expression) {
  auto parsed = core::FilterParser::parse(expression);
  REQUIRE(parsed.ok());
  return std::move(*parsed);
}

// The ids of the ten nearest vectors in segment 1 of `store`.
std::vector<core::VectorId> Search(storage::SegmentManager& store, const core::Vector& query) {
  auto segment = store.GetSegment(core::MakeSegmentId(1)).value_or(nullptr);
  REQUIRE_NE(segment, nullptr);
  auto result = segment->Search(query, 10);
  INFO(result.status().message());
  REQUIRE(result.ok());
  std::vector<core::VectorId> ids;
  ids.reserve(result->entries.size());
  for (const auto& entry : result->entries) ids.push_back(entry.id);
  return ids;
}

// Gives a stored vector an expiry time. Only a write can do that, so it puts
// the vector in the segment again.
void SetExpiry(storage::Segment& segment, core::VectorId id, int64_t expiry) {
  auto stored = segment.GetVectors({id}, true);
  REQUIRE_EQ(stored.found_ids.size(), 1);
  REQUIRE(segment
              .UpsertVectors(stored.found_vectors, {id}, stored.found_metadata, {},
                             {{core::ToUInt64(id), expiry}})
              .ok());
}

// Test fixture for storage tests
class StorageTest {
 public:
  StorageTest() {
    // Create index factory
    index_factory_ = std::make_unique<index::IndexFactory>();

    // Default test parameters
    dimension_ = 128;
    metric_ = core::MetricType::L2;
    collection_id_ = core::MakeCollectionId(1);
  }

  // Helper: Create test vectors. Each call uses the next seed, so two calls
  // in one case give different vectors and every run gives the same ones.
  std::vector<core::Vector> CreateTestVectors(size_t count) {
    return test::RandomVectors(count, dimension_, next_seed_++);
  }

  // Helper: Create one test vector (for example a query)
  core::Vector CreateTestVector() { return CreateTestVectors(1).front(); }

  // Helper: Create test vector IDs
  std::vector<core::VectorId> CreateTestVectorIds(size_t count, uint64_t start = 1) {
    return test::SequentialIds(count, start);
  }

  test::ScopedTempDir temp_dir_{"gvdb_storage_test"};
  std::string test_dir_ = temp_dir_.str();
  std::uint32_t next_seed_ = 42;
  std::unique_ptr<index::IndexFactory> index_factory_;
  core::Dimension dimension_;
  core::MetricType metric_;
  core::CollectionId collection_id_;
};

// ============================================================================
// Segment Tests
// ============================================================================

TEST_CASE_FIXTURE(StorageTest, "SegmentSeal") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Add vectors
  auto vectors = CreateTestVectors(100);
  auto ids = CreateTestVectorIds(100);
  REQUIRE(segment.AddVectors(vectors, ids).ok());

  // Create index
  core::IndexConfig config;
  config.index_type = core::IndexType::FLAT;
  config.dimension = dimension_;
  config.metric_type = metric_;

  auto index_result = index_factory_->CreateIndex(config);
  REQUIRE(index_result.ok());

  // Seal segment
  auto seal_status = segment.Seal(std::move(*index_result));
  INFO("Seal failed: " << seal_status.message());
  REQUIRE(seal_status.ok());

  CHECK_EQ(segment.GetState(), core::SegmentState::SEALED);
  CHECK_FALSE(segment.CanAcceptWrites());
}

TEST_CASE_FIXTURE(StorageTest, "SegmentSearch") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Add and seal
  auto vectors = CreateTestVectors(100);
  auto ids = CreateTestVectorIds(100);
  REQUIRE(segment.AddVectors(vectors, ids).ok());

  core::IndexConfig config;
  config.index_type = core::IndexType::FLAT;
  config.dimension = dimension_;
  config.metric_type = metric_;

  auto index_result = index_factory_->CreateIndex(config);
  REQUIRE(index_result.ok());
  REQUIRE(segment.Seal(std::move(*index_result)).ok());

  // Search
  auto query = CreateTestVector();
  auto search_result = segment.Search(query, 10);
  INFO("Search failed: " << search_result.status().message());
  REQUIRE(search_result.ok());

  CHECK_LE(search_result.value().entries.size(), 10);
}

TEST_CASE_FIXTURE(StorageTest, "Readers do not wait for an index build") {
  storage::Segment segment(core::MakeSegmentId(1), collection_id_, dimension_, metric_);
  const auto vectors = CreateTestVectors(10);
  const auto ids = CreateTestVectorIds(10);
  REQUIRE(segment.AddVectors(vectors, ids).ok());
  const auto finds_each_vector = [&] {
    return std::ranges::all_of(std::views::iota(size_t{0}, vectors.size()), [&](size_t i) {
      const auto found = segment.Search(vectors[i], 1);
      return found.ok() && found->entries.size() == 1 && found->entries[0].id == ids[i];
    });
  };

  auto owned = std::make_unique<test::WaitingIndex>(dimension_, metric_);
  auto* index = owned.get();
  std::thread seal([&] { CHECK(segment.Seal(std::move(owned)).ok()); });
  index->started.wait();
  // A reader that waits for the build hangs until the time limit of the test.
  CHECK_EQ(segment.GetVectorCount(), 10);
  CHECK(finds_each_vector());
  CHECK_FALSE(segment.HasIndex());
  CHECK_EQ(segment.GetState(), core::SegmentState::SEALING);
  // The build reads the vectors, so it takes no new ones.
  CHECK_FALSE(segment.CanAcceptWrites());
  CHECK(absl::IsFailedPrecondition(
      segment.AddVectors(CreateTestVectors(1), CreateTestVectorIds(1, 11))));
  const auto bytes = segment.SerializeToBytes();
  REQUIRE(bytes.ok());
  const auto copy = storage::Segment::DeserializeFromBytes(*bytes);
  REQUIRE(copy.ok());
  CHECK_EQ((*copy)->GetVectorCount(), 10);
  CHECK_EQ((*copy)->GetState(), core::SegmentState::SEALED);
  // After a failed build the segment needs its log again, and a flush deletes
  // the log.
  CHECK(absl::IsFailedPrecondition(segment.Flush(test_dir_)));

  index->go_on.count_down();
  seal.join();
  CHECK_EQ(segment.GetState(), core::SegmentState::SEALED);
  CHECK(segment.HasIndex());
  CHECK_EQ(segment.GetVectorCount(), 10);
  CHECK(finds_each_vector());
}

TEST_CASE_FIXTURE(StorageTest, "A segment accepts writes again after a failed index build") {
  storage::Segment segment(core::MakeSegmentId(1), collection_id_, dimension_, metric_);
  REQUIRE(segment.AddVectors(CreateTestVectors(10), CreateTestVectorIds(10)).ok());
  core::IndexConfig config;
  config.dimension = dimension_;
  config.metric_type = metric_;
  test::FailingIndexFactory failing(/*create=*/true);
  CHECK_FALSE(segment.Seal(failing.CreateIndex(config).value()).ok());
  CHECK_EQ(segment.GetState(), core::SegmentState::GROWING);
  CHECK(segment.AddVectors(CreateTestVectors(1), CreateTestVectorIds(1, 11)).ok());
}

TEST_CASE_FIXTURE(StorageTest, "SegmentCannotAddAfterSeal") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  auto vectors = CreateTestVectors(10);
  auto ids = CreateTestVectorIds(10);
  REQUIRE(segment.AddVectors(vectors, ids).ok());

  // Seal
  core::IndexConfig config;
  config.index_type = core::IndexType::FLAT;
  config.dimension = dimension_;
  config.metric_type = metric_;

  auto index_result = index_factory_->CreateIndex(config);
  REQUIRE(index_result.ok());
  REQUIRE(segment.Seal(std::move(*index_result)).ok());

  // Try to add more vectors (should fail)
  auto more_vectors = CreateTestVectors(5);
  auto more_ids = CreateTestVectorIds(5, 100);
  auto status = segment.AddVectors(more_vectors, more_ids);

  CHECK_FALSE(status.ok());
  CHECK(absl::IsFailedPrecondition(status));
}

TEST_CASE_FIXTURE(StorageTest, "SegmentKeepsVectorsAfterSeal") {
  // Test Option 1: Vectors remain in memory after sealing
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Add vectors
  auto vectors = CreateTestVectors(100);
  auto ids = CreateTestVectorIds(100);
  REQUIRE(segment.AddVectors(vectors, ids).ok());
  CHECK_EQ(segment.GetVectorCount(), 100);

  size_t memory_before_seal = segment.GetMemoryUsage();
  CHECK_GT(memory_before_seal, 0);

  // Seal segment
  core::IndexConfig config;
  config.index_type = core::IndexType::FLAT;
  config.dimension = dimension_;
  config.metric_type = metric_;

  auto index_result = index_factory_->CreateIndex(config);
  REQUIRE(index_result.ok());
  REQUIRE(segment.Seal(std::move(*index_result)).ok());

  // CRITICAL TEST: Verify vectors are still readable after sealing
  // This proves Option 1 (in-memory) is active
  std::vector<core::VectorId> query_ids = {core::MakeVectorId(1), core::MakeVectorId(50),
                                           core::MakeVectorId(100)};

  auto read_result = segment.ReadVectors(query_ids);
  INFO("ReadVectors after seal failed: " << read_result.status().message());
  REQUIRE(read_result.ok());

  CHECK_EQ(read_result.value().size(), 3);

  // Verify memory usage is still high (vectors + index in memory)
  size_t memory_after_seal = segment.GetMemoryUsage();
  CHECK_GT(memory_after_seal, 0);

  // For FLAT index: memory should be ~2x (vectors + index both store vectors)
  // This proves vectors weren't cleared
  CHECK_GT(memory_after_seal, memory_before_seal * 0.5);
}

// ============================================================================
// Metadata Tests
// ============================================================================

TEST_CASE_FIXTURE(StorageTest, "SegmentAddVectorsWithMetadata") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Create vectors with metadata
  auto vectors = CreateTestVectors(10);
  auto ids = CreateTestVectorIds(10);

  std::vector<core::Metadata> metadata;
  for (size_t i = 0; i < 10; ++i) {
    core::Metadata meta = {
        {"price", core::MetadataValue(static_cast<int64_t>(100 + i * 10))},
        {"brand", core::MetadataValue(std::string(i % 2 == 0 ? "Nike" : "Adidas"))},
        {"in_stock", core::MetadataValue(i % 3 != 0)}};
    metadata.push_back(meta);
  }

  auto status = segment.AddVectorsWithMetadata(vectors, ids, metadata);
  INFO("AddVectorsWithMetadata failed: " << status.message());
  REQUIRE(status.ok());

  CHECK_EQ(segment.GetVectorCount(), 10);
}

TEST_CASE_FIXTURE(StorageTest, "SegmentGetMetadata") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  auto vectors = CreateTestVectors(5);
  auto ids = CreateTestVectorIds(5);

  std::vector<core::Metadata> metadata;
  for (size_t i = 0; i < 5; ++i) {
    core::Metadata meta = {{"id", core::MetadataValue(static_cast<int64_t>(i))},
                           {"name", core::MetadataValue(std::string("item_") + std::to_string(i))}};
    metadata.push_back(meta);
  }

  REQUIRE(segment.AddVectorsWithMetadata(vectors, ids, metadata).ok());

  // Get metadata for first vector
  auto meta_result = segment.GetMetadata(core::MakeVectorId(1));
  INFO("GetMetadata failed: " << meta_result.status().message());
  REQUIRE(meta_result.ok());

  auto& meta = meta_result.value();
  CHECK_EQ(std::get<int64_t>(meta.at("id")), 0);
  CHECK_EQ(std::get<std::string>(meta.at("name")), "item_0");
}

TEST_CASE_FIXTURE(StorageTest, "SegmentGetMetadataNotFound") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  auto vectors = CreateTestVectors(5);
  auto ids = CreateTestVectorIds(5);

  std::vector<core::Metadata> metadata(5);
  REQUIRE(segment.AddVectorsWithMetadata(vectors, ids, metadata).ok());

  // Try to get metadata for non-existent vector
  auto meta_result = segment.GetMetadata(core::MakeVectorId(999));
  CHECK_FALSE(meta_result.ok());
  CHECK(absl::IsNotFound(meta_result.status()));
}

TEST_CASE_FIXTURE(StorageTest, "SegmentSearchWithFilterGrowing") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  auto vectors = CreateTestVectors(20);
  auto ids = CreateTestVectorIds(20);

  std::vector<core::Metadata> metadata;
  for (size_t i = 0; i < 20; ++i) {
    core::Metadata meta = {
        {"price", core::MetadataValue(static_cast<int64_t>(50 + i * 10))},
        {"brand", core::MetadataValue(std::string(i % 2 == 0 ? "Nike" : "Adidas"))}};
    metadata.push_back(meta);
  }

  REQUIRE(segment.AddVectorsWithMetadata(vectors, ids, metadata).ok());

  // Search with filter: price < 150
  auto query = CreateTestVector();
  auto search_result = segment.SearchWithFilter(query, 5, *Filter("price < 150"));
  INFO("SearchWithFilter failed: " << search_result.status().message());
  REQUIRE(search_result.ok());

  // Should only return vectors with price < 150 (first 10 vectors)
  CHECK_LE(search_result.value().Size(), 5);
  CHECK_GT(search_result.value().Size(), 0);
}

TEST_CASE_FIXTURE(StorageTest, "SegmentSearchWithFilterSealed") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  auto vectors = CreateTestVectors(50);
  auto ids = CreateTestVectorIds(50);

  std::vector<core::Metadata> metadata;
  for (size_t i = 0; i < 50; ++i) {
    core::Metadata meta = {
        {"category", core::MetadataValue(std::string(i < 25 ? "shoes" : "apparel"))},
        {"rating", core::MetadataValue(3.0 + (i % 5) * 0.5)}};
    metadata.push_back(meta);
  }

  REQUIRE(segment.AddVectorsWithMetadata(vectors, ids, metadata).ok());

  // Seal segment
  core::IndexConfig config;
  config.index_type = core::IndexType::FLAT;
  config.dimension = dimension_;
  config.metric_type = metric_;

  auto index_result = index_factory_->CreateIndex(config);
  REQUIRE(index_result.ok());
  REQUIRE(segment.Seal(std::move(*index_result)).ok());

  // Search with filter after sealing
  auto query = CreateTestVector();
  auto search_result =
      segment.SearchWithFilter(query, 10, *Filter("category = 'shoes' AND rating >= 4.0"));
  INFO("SearchWithFilter on sealed segment failed: " << search_result.status().message());
  REQUIRE(search_result.ok());

  CHECK_LE(search_result.value().Size(), 10);
}

// An index reads as many values from the query as its dimension, so every
// segment search refuses a query of another dimension before it searches.
TEST_CASE_FIXTURE(StorageTest, "SegmentSearchesRefuseAQueryOfAnotherDimension") {
  storage::Segment segment(core::MakeSegmentId(1), collection_id_, 4, core::MetricType::L2);
  const std::vector<core::Vector> vectors = {core::Vector(std::vector<float>{1, 0, 0, 0}),
                                             core::Vector(std::vector<float>{0, 1, 0, 0})};
  const std::vector<core::VectorId> ids = {core::MakeVectorId(1), core::MakeVectorId(2)};
  const std::vector<core::Metadata> metadata = {{{"text", core::MetadataValue(std::string("a"))}},
                                                {{"text", core::MetadataValue(std::string("b"))}}};
  REQUIRE(segment.AddVectorsWithMetadata(vectors, ids, metadata).ok());

  const auto check_every_search = [&] {
    const core::Vector query(std::vector<float>{1, 0, 0, 0, 0});
    const auto filter = Filter("text = 'a'");
    CHECK(absl::IsInvalidArgument(segment.Search(query, 2).status()));
    CHECK(absl::IsInvalidArgument(segment.SearchWithFilter(query, 2, *filter).status()));
    CHECK(absl::IsInvalidArgument(segment.SearchRange(query, 10.0F).status()));
    CHECK(absl::IsInvalidArgument(segment.SearchRangeWithFilter(query, 10.0F, *filter).status()));
    CHECK(absl::IsInvalidArgument(segment.SearchHybrid(&query, nullptr, nullptr, 2).status()));
  };

  SUBCASE("a growing segment") { check_every_search(); }

  SUBCASE("a sealed segment") {
    core::IndexConfig config;
    config.index_type = core::IndexType::FLAT;
    config.dimension = 4;
    config.metric_type = core::MetricType::L2;
    auto index_result = index_factory_->CreateIndex(config);
    REQUIRE(index_result.ok());
    REQUIRE(segment.Seal(std::move(*index_result)).ok());
    check_every_search();
  }
}

TEST_CASE_FIXTURE(StorageTest, "SealedSearchFindsTheFarMatchesOfASelectiveFilter") {
  // 1000 vectors on the x axis: vector i is at distance i - 1 from the query.
  // Only the 5 farthest vectors carry rare = 'yes', and the 20 nearest
  // vectors expired.
  constexpr int kCount = 1000;
  storage::Segment segment(core::MakeSegmentId(1), collection_id_, 4, core::MetricType::L2);
  std::vector<core::Vector> vectors;
  std::vector<core::VectorId> ids;
  std::vector<core::Metadata> metadata;
  for (int i = 1; i <= kCount; ++i) {
    vectors.emplace_back(std::vector<float>{static_cast<float>(i - 1), 0.0F, 0.0F, 0.0F});
    ids.push_back(core::MakeVectorId(i));
    metadata.push_back({{"rare", core::MetadataValue(std::string(i > kCount - 5 ? "yes" : "no"))}});
  }
  REQUIRE(segment.AddVectorsWithMetadata(vectors, ids, metadata).ok());
  const int64_t past = storage::Segment::NowEpochSeconds() - 3600;
  for (int i = 0; i < 20; ++i) SetExpiry(segment, ids[i], past);

  core::IndexConfig config;
  config.index_type = core::IndexType::FLAT;
  config.dimension = 4;
  config.metric_type = core::MetricType::L2;
  auto index_result = index_factory_->CreateIndex(config);
  REQUIRE(index_result.ok());
  REQUIRE(segment.Seal(std::move(*index_result)).ok());

  const core::Vector query(std::vector<float>{0.0F, 0.0F, 0.0F, 0.0F});
  const auto ids_of = [](const std::vector<core::SearchResultEntry>& entries) {
    std::vector<uint64_t> out;
    out.reserve(entries.size());
    for (const auto& e : entries) out.push_back(core::ToUInt64(e.id));
    return out;
  };

  SUBCASE("a filter that only far vectors pass") {
    auto result = segment.SearchWithFilter(query, 5, *Filter("rare = 'yes'"));
    REQUIRE(result.ok());
    CHECK_EQ(ids_of(result->entries), std::vector<uint64_t>{996, 997, 998, 999, 1000});
  }

  SUBCASE("top_k above the number of matches returns every match") {
    auto result = segment.SearchWithFilter(query, 8, *Filter("rare = 'yes'"));
    REQUIRE(result.ok());
    CHECK_EQ(result->entries.size(), 5);
  }

  SUBCASE("a hybrid search with a filter that only far vectors pass") {
    auto filter = Filter("rare = 'yes'");
    auto result = segment.SearchHybrid(&query, nullptr, nullptr, 5, filter.get());
    REQUIRE(result.ok());
    CHECK_EQ(ids_of(result->dense), std::vector<uint64_t>{996, 997, 998, 999, 1000});
  }

  SUBCASE("a search without a filter skips the expired nearest vectors") {
    auto result = segment.Search(query, 5);
    REQUIRE(result.ok());
    CHECK_EQ(ids_of(result->entries), std::vector<uint64_t>{21, 22, 23, 24, 25});
  }
}

TEST_CASE_FIXTURE(StorageTest, "SegmentSearchWithFilterComplex") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  auto vectors = CreateTestVectors(30);
  auto ids = CreateTestVectorIds(30);

  std::vector<core::Metadata> metadata;
  for (size_t i = 0; i < 30; ++i) {
    core::Metadata meta = {{"price", core::MetadataValue(static_cast<int64_t>(100 + i * 20))},
                           {"brand", core::MetadataValue(std::string(i % 3 == 0   ? "Nike"
                                                                     : i % 3 == 1 ? "Adidas"
                                                                                  : "Puma"))},
                           {"in_stock", core::MetadataValue(i % 4 != 0)}};
    metadata.push_back(meta);
  }

  REQUIRE(segment.AddVectorsWithMetadata(vectors, ids, metadata).ok());

  // Complex filter: (price < 300 OR brand = 'Nike') AND in_stock = true
  auto query = CreateTestVector();
  auto search_result = segment.SearchWithFilter(
      query, 10, *Filter("(price < 300 OR brand = 'Nike') AND in_stock = true"));
  INFO("Complex filter failed: " << search_result.status().message());
  REQUIRE(search_result.ok());

  CHECK_GT(search_result.value().Size(), 0);
}

TEST_CASE_FIXTURE(StorageTest, "SegmentSearchWithFilterLike") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  auto vectors = CreateTestVectors(15);
  auto ids = CreateTestVectorIds(15);

  std::vector<core::Metadata> metadata;
  for (size_t i = 0; i < 15; ++i) {
    core::Metadata meta = {{"name", core::MetadataValue(std::string(i < 5    ? "Nike Air Max"
                                                                    : i < 10 ? "Nike Pegasus"
                                                                             : "Adidas Ultra"))}};
    metadata.push_back(meta);
  }

  REQUIRE(segment.AddVectorsWithMetadata(vectors, ids, metadata).ok());

  // Filter with LIKE pattern
  auto query = CreateTestVector();
  auto search_result = segment.SearchWithFilter(query, 10, *Filter("name LIKE 'Nike%'"));
  INFO("LIKE filter failed: " << search_result.status().message());
  REQUIRE(search_result.ok());

  // Should return only Nike products (first 10 vectors)
  CHECK_LE(search_result.value().Size(), 10);
  CHECK_GT(search_result.value().Size(), 0);
}

TEST_CASE_FIXTURE(StorageTest, "SegmentSearchWithFilterIn") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  auto vectors = CreateTestVectors(20);
  auto ids = CreateTestVectorIds(20);

  std::vector<core::Metadata> metadata;
  for (size_t i = 0; i < 20; ++i) {
    core::Metadata meta = {{"brand", core::MetadataValue(std::string(i % 4 == 0   ? "Nike"
                                                                     : i % 4 == 1 ? "Adidas"
                                                                     : i % 4 == 2 ? "Puma"
                                                                                  : "Reebok"))}};
    metadata.push_back(meta);
  }

  REQUIRE(segment.AddVectorsWithMetadata(vectors, ids, metadata).ok());

  // Filter with IN operator
  auto query = CreateTestVector();
  auto search_result = segment.SearchWithFilter(query, 10, *Filter("brand IN ('Nike', 'Adidas')"));
  INFO("IN filter failed: " << search_result.status().message());
  REQUIRE(search_result.ok());

  CHECK_GT(search_result.value().Size(), 0);
}

TEST_CASE_FIXTURE(StorageTest, "SegmentAddVectorsWithMetadataSizeMismatch") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  auto vectors = CreateTestVectors(10);
  auto ids = CreateTestVectorIds(10);
  std::vector<core::Metadata> metadata(5);  // Wrong size!

  auto status = segment.AddVectorsWithMetadata(vectors, ids, metadata);
  CHECK_FALSE(status.ok());
  CHECK(absl::IsInvalidArgument(status));
}

TEST_CASE_FIXTURE(StorageTest, "SegmentAddVectorsWithInvalidMetadata") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  auto vectors = CreateTestVectors(5);
  auto ids = CreateTestVectorIds(5);

  std::vector<core::Metadata> metadata;
  for (size_t i = 0; i < 5; ++i) {
    core::Metadata meta;
    // Add too many fields (> 100)
    for (int j = 0; j < 101; ++j) {
      meta["field_" + std::to_string(j)] = core::MetadataValue(static_cast<int64_t>(j));
    }
    metadata.push_back(meta);
  }

  auto status = segment.AddVectorsWithMetadata(vectors, ids, metadata);
  CHECK_FALSE(status.ok());
  CHECK(absl::IsInvalidArgument(status));
}

TEST_CASE_FIXTURE(StorageTest, "SegmentSearchWithFilterNoMatches") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  auto vectors = CreateTestVectors(10);
  auto ids = CreateTestVectorIds(10);

  std::vector<core::Metadata> metadata;
  for (size_t i = 0; i < 10; ++i) {
    core::Metadata meta = {{"price", core::MetadataValue(static_cast<int64_t>(100))}};
    metadata.push_back(meta);
  }

  REQUIRE(segment.AddVectorsWithMetadata(vectors, ids, metadata).ok());

  // Filter that matches nothing
  auto query = CreateTestVector();
  auto search_result = segment.SearchWithFilter(query, 10, *Filter("price > 1000"));
  REQUIRE(search_result.ok());

  // Should return empty result
  CHECK_EQ(search_result.value().Size(), 0);
}

// =============================================================================
// Get Vectors Tests
// =============================================================================

TEST_CASE_FIXTURE(StorageTest, "SegmentGetVectors") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Insert 10 vectors
  auto vectors = CreateTestVectors(10);
  auto ids = CreateTestVectorIds(10);
  REQUIRE(segment.AddVectors(vectors, ids).ok());

  // Get existing vectors
  std::vector<core::VectorId> query_ids = {ids[0], ids[5], ids[9]};
  auto result = segment.GetVectors(query_ids, false);

  CHECK_EQ(result.found_ids.size(), 3);
  CHECK_EQ(result.found_vectors.size(), 3);
  CHECK_EQ(result.not_found_ids.size(), 0);

  // Verify vector content
  CHECK_EQ(result.found_ids[0], ids[0]);
  CHECK_EQ(result.found_vectors[0].dimension(), dimension_);
}

TEST_CASE_FIXTURE(StorageTest, "SegmentGetVectorsPartialMatch") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Insert 5 vectors
  auto vectors = CreateTestVectors(5);
  auto ids = CreateTestVectorIds(5);
  REQUIRE(segment.AddVectors(vectors, ids).ok());

  // Query mix of existing and non-existing IDs
  std::vector<core::VectorId> query_ids = {
      ids[0],                   // exists
      core::MakeVectorId(999),  // doesn't exist
      ids[2],                   // exists
      core::MakeVectorId(888)   // doesn't exist
  };

  auto result = segment.GetVectors(query_ids, false);

  CHECK_EQ(result.found_ids.size(), 2);
  CHECK_EQ(result.found_vectors.size(), 2);
  CHECK_EQ(result.not_found_ids.size(), 2);

  // Verify found IDs
  CHECK_EQ(result.found_ids[0], ids[0]);
  CHECK_EQ(result.found_ids[1], ids[2]);

  // Verify not found IDs
  CHECK_EQ(result.not_found_ids[0], core::MakeVectorId(999));
  CHECK_EQ(result.not_found_ids[1], core::MakeVectorId(888));
}

TEST_CASE_FIXTURE(StorageTest, "SegmentGetVectorsWithMetadata") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Insert vectors with metadata
  auto vectors = CreateTestVectors(5);
  auto ids = CreateTestVectorIds(5);

  std::vector<core::Metadata> metadata;
  for (size_t i = 0; i < 5; ++i) {
    core::Metadata meta = {
        {"id", core::MetadataValue(static_cast<int64_t>(i))},
        {"name", core::MetadataValue(std::string("vector_") + std::to_string(i))}};
    metadata.push_back(meta);
  }

  REQUIRE(segment.AddVectorsWithMetadata(vectors, ids, metadata).ok());

  // Get vectors with metadata
  std::vector<core::VectorId> query_ids = {ids[1], ids[3]};
  auto result = segment.GetVectors(query_ids, true);

  CHECK_EQ(result.found_ids.size(), 2);
  CHECK_EQ(result.found_vectors.size(), 2);
  CHECK_EQ(result.found_metadata.size(), 2);
  CHECK_EQ(result.not_found_ids.size(), 0);

  // Verify metadata
  CHECK_EQ(result.found_metadata[0].size(), 2);
  CHECK_EQ(std::get<std::string>(result.found_metadata[0].at("name")), "vector_1");
  CHECK_EQ(std::get<std::string>(result.found_metadata[1].at("name")), "vector_3");
}

TEST_CASE_FIXTURE(StorageTest, "SegmentGetVectorsAllNotFound") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Insert vectors
  auto vectors = CreateTestVectors(5);
  auto ids = CreateTestVectorIds(5);
  REQUIRE(segment.AddVectors(vectors, ids).ok());

  // Query only non-existing IDs
  std::vector<core::VectorId> query_ids = {core::MakeVectorId(999), core::MakeVectorId(888),
                                           core::MakeVectorId(777)};

  auto result = segment.GetVectors(query_ids, false);

  CHECK_EQ(result.found_ids.size(), 0);
  CHECK_EQ(result.found_vectors.size(), 0);
  CHECK_EQ(result.not_found_ids.size(), 3);
}

TEST_CASE_FIXTURE(StorageTest, "SegmentGetVectorsEmpty") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // No vectors inserted

  // Query should return all as not found
  std::vector<core::VectorId> query_ids = {core::MakeVectorId(1), core::MakeVectorId(2)};

  auto result = segment.GetVectors(query_ids, false);

  CHECK_EQ(result.found_ids.size(), 0);
  CHECK_EQ(result.found_vectors.size(), 0);
  CHECK_EQ(result.not_found_ids.size(), 2);
}

// ============================================================================
// Delete Tests
// ============================================================================

TEST_CASE_FIXTURE(StorageTest, "SegmentDeleteVectors") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Insert 5 vectors
  auto vectors = CreateTestVectors(5);
  auto ids = CreateTestVectorIds(5);
  REQUIRE(segment.AddVectors(vectors, ids).ok());

  CHECK_EQ(segment.GetVectorCount(), 5);

  // Delete 3 vectors
  std::vector<core::VectorId> delete_ids = {ids[0], ids[2], ids[4]};
  auto result = segment.DeleteVectors(delete_ids);

  REQUIRE(result.ok());
  CHECK_EQ(result->deleted_count, 3);
  CHECK_EQ(result->not_found_ids.size(), 0);
  CHECK_EQ(segment.GetVectorCount(), 2);

  // Verify remaining vectors
  auto read_result = segment.ReadVectors({ids[1], ids[3]});
  REQUIRE(read_result.ok());
  CHECK_EQ(read_result->size(), 2);
}

TEST_CASE_FIXTURE(StorageTest, "SegmentDeleteVectorsPartialMatch") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Insert 3 vectors
  auto vectors = CreateTestVectors(3);
  auto ids = CreateTestVectorIds(3);
  REQUIRE(segment.AddVectors(vectors, ids).ok());

  // Try to delete mix of existing and non-existing IDs
  std::vector<core::VectorId> delete_ids = {
      ids[0],                   // exists
      core::MakeVectorId(999),  // doesn't exist
      ids[2],                   // exists
      core::MakeVectorId(888)   // doesn't exist
  };

  auto result = segment.DeleteVectors(delete_ids);

  REQUIRE(result.ok());
  CHECK_EQ(result->deleted_count, 2);
  CHECK_EQ(result->not_found_ids.size(), 2);
  CHECK_EQ(segment.GetVectorCount(), 1);

  // Verify not found IDs
  CHECK_EQ(result->not_found_ids[0], core::MakeVectorId(999));
  CHECK_EQ(result->not_found_ids[1], core::MakeVectorId(888));

  // Verify remaining vector
  auto read_result = segment.ReadVectors({ids[1]});
  REQUIRE(read_result.ok());
}

TEST_CASE_FIXTURE(StorageTest, "SegmentDeleteVectorsWithMetadata") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Insert vectors with metadata
  auto vectors = CreateTestVectors(3);
  auto ids = CreateTestVectorIds(3);
  std::vector<core::Metadata> metadata(3);
  for (int i = 0; i < 3; ++i) {
    metadata[i]["name"] = core::MetadataValue(std::string("vector_") + std::to_string(i));
  }
  REQUIRE(segment.AddVectorsWithMetadata(vectors, ids, metadata).ok());

  // Verify metadata exists
  auto meta_before = segment.GetMetadata(ids[0]);
  REQUIRE(meta_before.ok());

  // Delete vector
  auto result = segment.DeleteVectors({ids[0]});
  REQUIRE(result.ok());
  CHECK_EQ(result->deleted_count, 1);

  // Verify metadata is also deleted
  auto meta_after = segment.GetMetadata(ids[0]);
  CHECK_FALSE(meta_after.ok());
  CHECK_EQ(meta_after.status().code(), absl::StatusCode::kNotFound);
}

TEST_CASE_FIXTURE(StorageTest, "SegmentDeleteVectorsAllNotFound") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Insert 3 vectors
  auto vectors = CreateTestVectors(3);
  auto ids = CreateTestVectorIds(3);
  REQUIRE(segment.AddVectors(vectors, ids).ok());

  // Try to delete non-existent IDs
  std::vector<core::VectorId> delete_ids = {core::MakeVectorId(999), core::MakeVectorId(888),
                                            core::MakeVectorId(777)};

  auto result = segment.DeleteVectors(delete_ids);

  REQUIRE(result.ok());
  CHECK_EQ(result->deleted_count, 0);
  CHECK_EQ(result->not_found_ids.size(), 3);
  CHECK_EQ(segment.GetVectorCount(), 3);  // No vectors deleted
}

// ============================================================================
// UpdateMetadata Tests
// ============================================================================

TEST_CASE_FIXTURE(StorageTest, "SegmentUpdateMetadataReplace") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Insert vector with metadata
  auto vectors = CreateTestVectors(1);
  auto ids = CreateTestVectorIds(1);
  core::Metadata initial_metadata;
  initial_metadata["price"] = core::MetadataValue(100.0);
  initial_metadata["brand"] = core::MetadataValue(std::string("Nike"));
  initial_metadata["in_stock"] = core::MetadataValue(true);

  std::vector<core::Metadata> metadata_vec = {initial_metadata};
  REQUIRE(segment.AddVectorsWithMetadata(vectors, ids, metadata_vec).ok());

  // Update metadata (replace mode)
  core::Metadata new_metadata;
  new_metadata["price"] = core::MetadataValue(80.0);  // New price
  new_metadata["rating"] = core::MetadataValue(4.5);  // New field

  auto status = segment.UpdateMetadata(ids[0], new_metadata, false);
  REQUIRE(status.ok());

  // Verify metadata was replaced
  auto result = segment.GetMetadata(ids[0]);
  REQUIRE(result.ok());

  CHECK_EQ(result->size(), 2);  // Only 2 fields now (price, rating)
  CHECK_EQ(std::get<double>(result->at("price")), 80.0);
  CHECK_EQ(std::get<double>(result->at("rating")), 4.5);
  CHECK_EQ(result->find("brand"), result->end());     // Old field removed
  CHECK_EQ(result->find("in_stock"), result->end());  // Old field removed
}

TEST_CASE_FIXTURE(StorageTest, "SegmentUpdateMetadataMerge") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Insert vector with metadata
  auto vectors = CreateTestVectors(1);
  auto ids = CreateTestVectorIds(1);
  core::Metadata initial_metadata;
  initial_metadata["price"] = core::MetadataValue(100.0);
  initial_metadata["brand"] = core::MetadataValue(std::string("Nike"));
  initial_metadata["in_stock"] = core::MetadataValue(true);

  std::vector<core::Metadata> metadata_vec = {initial_metadata};
  REQUIRE(segment.AddVectorsWithMetadata(vectors, ids, metadata_vec).ok());

  // Update metadata (merge mode)
  core::Metadata update_metadata;
  update_metadata["price"] = core::MetadataValue(80.0);  // Update existing
  update_metadata["rating"] = core::MetadataValue(4.5);  // Add new

  auto status = segment.UpdateMetadata(ids[0], update_metadata, true);
  REQUIRE(status.ok());

  // Verify metadata was merged
  auto result = segment.GetMetadata(ids[0]);
  REQUIRE(result.ok());

  CHECK_EQ(result->size(), 4);                                   // All 4 fields present
  CHECK_EQ(std::get<double>(result->at("price")), 80.0);         // Updated
  CHECK_EQ(std::get<std::string>(result->at("brand")), "Nike");  // Preserved
  CHECK_EQ(std::get<bool>(result->at("in_stock")), true);        // Preserved
  CHECK_EQ(std::get<double>(result->at("rating")), 4.5);         // Added
}

TEST_CASE_FIXTURE(StorageTest, "SegmentUpdateMetadataNoExisting") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Insert vector without metadata
  auto vectors = CreateTestVectors(1);
  auto ids = CreateTestVectorIds(1);
  REQUIRE(segment.AddVectors(vectors, ids).ok());

  // Add metadata via update
  core::Metadata metadata;
  metadata["price"] = core::MetadataValue(100.0);
  metadata["brand"] = core::MetadataValue(std::string("Nike"));

  auto status = segment.UpdateMetadata(ids[0], metadata, true);
  REQUIRE(status.ok());

  // Verify metadata was added
  auto result = segment.GetMetadata(ids[0]);
  REQUIRE(result.ok());
  CHECK_EQ(result->size(), 2);
  CHECK_EQ(std::get<double>(result->at("price")), 100.0);
}

TEST_CASE_FIXTURE(StorageTest, "SegmentUpdateMetadataNotFound") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Try to update metadata for non-existent vector
  core::Metadata metadata;
  metadata["price"] = core::MetadataValue(100.0);

  auto status = segment.UpdateMetadata(core::MakeVectorId(999), metadata, false);

  CHECK_FALSE(status.ok());
  CHECK_EQ(status.code(), absl::StatusCode::kNotFound);
}

// A filtered search on a growing segment takes its candidates from the scalar
// indexes of the metadata fields, then evaluates the filter on each candidate.
// A vector that is missing from the index of its new value is not found.
TEST_CASE_FIXTURE(StorageTest, "A filtered search sees the metadata that UpdateMetadata wrote") {
  storage::Segment segment(core::MakeSegmentId(1), collection_id_, dimension_, metric_);
  auto text = [](const char* value) { return core::MetadataValue(std::string(value)); };

  // Vector 1 is Nike at 100, 2 is Adidas at 200 in blue, 3 is Puma at 300.
  // Every field has a scalar index after the insert. The prices are doubles,
  // so the filters compare them with double literals.
  const std::vector<core::Metadata> metadata = {
      {{"brand", text("Nike")}, {"price", core::MetadataValue(100.0)}},
      {{"brand", text("Adidas")}, {"price", core::MetadataValue(200.0)}, {"color", text("blue")}},
      {{"brand", text("Puma")}, {"price", core::MetadataValue(300.0)}},
  };
  REQUIRE(
      segment.AddVectorsWithMetadata(CreateTestVectors(3), CreateTestVectorIds(3), metadata).ok());

  const auto query = CreateTestVector();
  auto matching = [&](const std::string& filter) {
    auto result = segment.SearchWithFilter(query, 10, *Filter(filter));
    REQUIRE(result.ok());
    std::set<uint64_t> ids;
    for (const auto& entry : result->entries) ids.insert(core::ToUInt64(entry.id));
    return ids;
  };
  const auto vector_1 = core::MakeVectorId(1);

  SUBCASE("Replace") {
    REQUIRE(segment
                .UpdateMetadata(vector_1,
                                {{"brand", text("Reebok")}, {"price", core::MetadataValue(50.0)}},
                                false)
                .ok());
    CHECK_EQ(matching("brand = 'Reebok'"), std::set<uint64_t>{1});
    CHECK_EQ(matching("brand IN ('Reebok', 'Puma')"), std::set<uint64_t>{1, 3});
    CHECK_EQ(matching("brand LIKE 'Ree%'"), std::set<uint64_t>{1});
    CHECK_EQ(matching("price < 60.0"), std::set<uint64_t>{1});
    CHECK_EQ(matching("brand = 'Nike'"), std::set<uint64_t>{});
    CHECK_EQ(matching("price >= 100.0"), std::set<uint64_t>{2, 3});
  }

  SUBCASE("Merge") {
    // The merge changes the price, adds a color and keeps the brand.
    REQUIRE(segment
                .UpdateMetadata(
                    vector_1, {{"price", core::MetadataValue(80.0)}, {"color", text("red")}}, true)
                .ok());
    CHECK_EQ(matching("color = 'red'"), std::set<uint64_t>{1});
    CHECK_EQ(matching("price < 90.0"), std::set<uint64_t>{1});
    CHECK_EQ(matching("brand = 'Nike' AND color = 'red'"), std::set<uint64_t>{1});
    CHECK_EQ(matching("color = 'blue'"), std::set<uint64_t>{2});
    CHECK_EQ(matching("price = 100.0"), std::set<uint64_t>{});
  }
}

// ========== Segment Serialization Tests ==========

TEST_CASE_FIXTURE(StorageTest, "SegmentSerializeDeserializeEmpty") {
  auto segment_id = core::MakeSegmentId(42);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Serialize empty segment
  auto serialize_result = segment.SerializeToBytes();
  INFO(serialize_result.status());
  REQUIRE(serialize_result.ok());

  const auto& bytes = serialize_result.value();
  CHECK_GT(bytes.size(), 0);

  // Deserialize
  auto deserialize_result = storage::Segment::DeserializeFromBytes(bytes);
  INFO(deserialize_result.status());
  REQUIRE(deserialize_result.ok());

  auto deserialized = std::move(deserialize_result.value());
  CHECK_EQ(deserialized->GetId(), segment_id);
  CHECK_EQ(deserialized->GetCollectionId(), collection_id_);
  CHECK_EQ(deserialized->GetDimension(), dimension_);
  CHECK_EQ(deserialized->GetMetric(), metric_);
  CHECK_EQ(deserialized->GetVectorCount(), 0);
}

TEST_CASE_FIXTURE(StorageTest, "SegmentSerializeDeserializeWithVectors") {
  auto segment_id = core::MakeSegmentId(100);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Add vectors
  auto vectors = CreateTestVectors(10);
  auto ids = CreateTestVectorIds(10);
  REQUIRE(segment.AddVectors(vectors, ids).ok());

  // Serialize
  auto serialize_result = segment.SerializeToBytes();
  INFO(serialize_result.status());
  REQUIRE(serialize_result.ok());

  // Deserialize
  auto deserialize_result = storage::Segment::DeserializeFromBytes(serialize_result.value());
  INFO(deserialize_result.status());
  REQUIRE(deserialize_result.ok());

  auto deserialized = std::move(deserialize_result.value());

  // Verify metadata
  CHECK_EQ(deserialized->GetId(), segment_id);
  CHECK_EQ(deserialized->GetVectorCount(), 10);

  // Verify vectors match
  auto read_result = deserialized->ReadVectors(ids);
  REQUIRE(read_result.ok());
  REQUIRE_EQ(read_result->size(), 10);

  for (size_t i = 0; i < vectors.size(); ++i) {
    const auto& original = vectors[i];
    const auto& read = read_result->at(i);
    REQUIRE_EQ(original.size(), read.size());
    for (size_t j = 0; j < original.size(); ++j) {
      CHECK(original[j] == doctest::Approx(read[j]));
    }
  }
}

TEST_CASE_FIXTURE(StorageTest, "SegmentSerializeDeserializeWithMetadata") {
  auto segment_id = core::MakeSegmentId(200);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Add vectors
  auto vectors = CreateTestVectors(5);
  auto ids = CreateTestVectorIds(5);
  REQUIRE(segment.AddVectors(vectors, ids).ok());

  // Add metadata to each vector
  for (size_t i = 0; i < ids.size(); ++i) {
    core::Metadata metadata;
    metadata["index"] = core::MetadataValue(static_cast<int64_t>(i));
    metadata["price"] = core::MetadataValue(static_cast<double>(i * 10.5));
    metadata["name"] = core::MetadataValue(std::string("vector_") + std::to_string(i));
    metadata["active"] = core::MetadataValue(i % 2 == 0);

    REQUIRE(segment.UpdateMetadata(ids[i], metadata, false).ok());
  }

  // Serialize
  auto serialize_result = segment.SerializeToBytes();
  INFO(serialize_result.status());
  REQUIRE(serialize_result.ok());

  // Deserialize
  auto deserialize_result = storage::Segment::DeserializeFromBytes(serialize_result.value());
  INFO(deserialize_result.status());
  REQUIRE(deserialize_result.ok());

  auto deserialized = std::move(deserialize_result.value());

  // Verify metadata for each vector
  for (size_t i = 0; i < ids.size(); ++i) {
    auto metadata_result = deserialized->GetMetadata(ids[i]);
    REQUIRE(metadata_result.ok());
    const auto& metadata = *metadata_result;

    CHECK_EQ(std::get<int64_t>(metadata.at("index")), static_cast<int64_t>(i));
    CHECK(std::get<double>(metadata.at("price")) == doctest::Approx(i * 10.5));
    CHECK_EQ(std::get<std::string>(metadata.at("name")),
             std::string("vector_") + std::to_string(i));
    CHECK_EQ(std::get<bool>(metadata.at("active")), i % 2 == 0);
  }
}

// A replicated segment and a growing segment from a backup come from
// DeserializeFromBytes and take writes. A filtered search takes its candidates
// from the scalar indexes, so the indexes must list the loaded vectors too.
TEST_CASE_FIXTURE(StorageTest, "A loaded segment finds its vectors by a filter after an insert") {
  storage::Segment segment(core::MakeSegmentId(1), collection_id_, dimension_, metric_);
  auto text = [](const char* value) { return core::MetadataValue(std::string(value)); };
  REQUIRE(segment
              .AddVectorsWithMetadata(
                  CreateTestVectors(2), CreateTestVectorIds(2),
                  {{{"brand", text("Nike")}, {"price", core::MetadataValue(100.0)}},
                   {{"brand", text("Puma")}, {"price", core::MetadataValue(300.0)}}})
              .ok());

  auto bytes = segment.SerializeToBytes();
  REQUIRE(bytes.ok());
  auto loaded_or = storage::Segment::DeserializeFromBytes(*bytes);
  REQUIRE(loaded_or.ok());
  auto loaded = std::move(*loaded_or);
  REQUIRE(loaded->CanAcceptWrites());

  // The insert gives the brand and price fields an index entry for vector 3.
  REQUIRE(loaded
              ->AddVectorsWithMetadata(
                  CreateTestVectors(1), CreateTestVectorIds(1, 3),
                  {{{"brand", text("Adidas")}, {"price", core::MetadataValue(200.0)}}})
              .ok());

  const auto query = CreateTestVector();
  auto matching = [&](const std::string& filter) {
    auto result = loaded->SearchWithFilter(query, 10, *Filter(filter));
    REQUIRE(result.ok());
    std::set<uint64_t> ids;
    for (const auto& entry : result->entries) ids.insert(core::ToUInt64(entry.id));
    return ids;
  };
  CHECK_EQ(matching("brand = 'Nike'"), std::set<uint64_t>{1});
  CHECK_EQ(matching("brand IN ('Nike', 'Adidas')"), std::set<uint64_t>{1, 3});
  CHECK_EQ(matching("brand LIKE 'Pu%'"), std::set<uint64_t>{2});
  CHECK_EQ(matching("price >= 150.0"), std::set<uint64_t>{2, 3});
}

TEST_CASE_FIXTURE(StorageTest, "SegmentSerializeDeserializeLargeSegment") {
  auto segment_id = core::MakeSegmentId(300);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Add many vectors
  auto vectors = CreateTestVectors(100);
  auto ids = CreateTestVectorIds(100);
  REQUIRE(segment.AddVectors(vectors, ids).ok());

  // Add metadata to subset
  for (size_t i = 0; i < 50; ++i) {
    core::Metadata metadata;
    metadata["batch"] = core::MetadataValue(static_cast<int64_t>(i / 10));
    metadata["score"] = core::MetadataValue(static_cast<double>(i) * 0.1);
    REQUIRE(segment.UpdateMetadata(ids[i], metadata, false).ok());
  }

  // Serialize
  auto serialize_result = segment.SerializeToBytes();
  INFO(serialize_result.status());
  REQUIRE(serialize_result.ok());

  // Should have reasonable size
  const auto& bytes = serialize_result.value();
  size_t expected_min_size = size_t{100} * dimension_ * sizeof(float);  // Just vectors
  CHECK_GT(bytes.size(), expected_min_size);

  // Deserialize
  auto deserialize_result = storage::Segment::DeserializeFromBytes(bytes);
  INFO(deserialize_result.status());
  REQUIRE(deserialize_result.ok());

  auto deserialized = std::move(deserialize_result.value());
  CHECK_EQ(deserialized->GetVectorCount(), 100);

  // Spot check a few vectors
  std::vector<core::VectorId> check_ids = {ids[0], ids[49], ids[99]};
  auto read_result = deserialized->ReadVectors(check_ids);
  REQUIRE(read_result.ok());
  CHECK_EQ(read_result->size(), 3);
}

TEST_CASE_FIXTURE(StorageTest, "SegmentSerializeDeserializeStatePreservation") {
  auto segment_id = core::MakeSegmentId(400);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Add vectors
  auto vectors = CreateTestVectors(5);
  auto ids = CreateTestVectorIds(5);
  REQUIRE(segment.AddVectors(vectors, ids).ok());

  // Initial state should be GROWING
  CHECK_EQ(segment.GetState(), core::SegmentState::GROWING);

  // Serialize and deserialize
  auto serialize_result = segment.SerializeToBytes();
  REQUIRE(serialize_result.ok());

  auto deserialize_result = storage::Segment::DeserializeFromBytes(serialize_result.value());
  REQUIRE(deserialize_result.ok());

  auto deserialized = std::move(deserialize_result.value());

  // State should be preserved
  CHECK_EQ(deserialized->GetState(), core::SegmentState::GROWING);
  CHECK_EQ(deserialized->GetVectorCount(), 5);
}

TEST_CASE_FIXTURE(StorageTest, "Bytes that are not a complete segment do not load") {
  storage::Segment segment(core::MakeSegmentId(1), collection_id_, dimension_, metric_);
  REQUIRE(segment.AddVectors(CreateTestVectors(5), CreateTestVectorIds(5)).ok());
  const auto bytes = segment.SerializeToBytes();
  REQUIRE(bytes.ok());
  REQUIRE(storage::Segment::DeserializeFromBytes(*bytes).ok());

  std::string invalid;
  SUBCASE("no data") {}
  SUBCASE("random data") { invalid = std::string(100, 'x'); }
  SUBCASE("the header is cut") { invalid = bytes->substr(0, 20); }
  SUBCASE("the vectors are cut") { invalid = bytes->substr(0, 100); }
  SUBCASE("another version of the format") {
    invalid = *bytes;
    invalid[7] = '1';
  }
  CHECK(absl::IsInvalidArgument(storage::Segment::DeserializeFromBytes(invalid).status()));
}

// ============================================================================
// Persistence Round-Trip Tests
// ============================================================================

TEST_CASE_FIXTURE(StorageTest, "FlushAndLoadSegmentWithVectors") {
  // Use SegmentManager for proper directory creation
  auto sm = std::make_shared<storage::SegmentManager>(test_dir_, index_factory_.get());

  auto seg_result = sm->CreateSegment(core::CollectionId(1), 4, core::MetricType::L2);
  REQUIRE(seg_result.ok());
  core::SegmentId seg_id = *seg_result;

  // Insert vectors
  std::vector<core::Vector> vectors;
  std::vector<core::VectorId> ids;
  for (int i = 1; i <= 5; ++i) {
    std::vector<float> data = {static_cast<float>(i), 0.0f, 0.0f, 0.0f};
    vectors.emplace_back(data);
    ids.push_back(core::MakeVectorId(i));
  }
  REQUIRE(sm->WriteVectors(seg_id, vectors, ids).ok());

  // Seal and flush
  core::IndexConfig idx_cfg;
  idx_cfg.index_type = core::IndexType::FLAT;
  idx_cfg.dimension = 4;
  idx_cfg.metric_type = core::MetricType::L2;
  REQUIRE(sm->SealSegment(seg_id, idx_cfg).ok());
  REQUIRE(sm->FlushSegment(seg_id).ok());

  // Load from disk into a NEW segment
  auto loaded = storage::Segment::Load(test_dir_, seg_id);
  INFO(loaded.status().message());
  REQUIRE(loaded.ok());

  // Verify vectors survived the round-trip
  CHECK_EQ((*loaded)->GetVectorCount(), 5);
  CHECK_EQ((*loaded)->GetDimension(), 4);

  auto result = (*loaded)->GetVectors(ids, false);
  CHECK_EQ(result.found_ids.size(), 5);
  CHECK_EQ(result.not_found_ids.size(), 0);
}

// Counts how often a store builds an index from the vectors.
class BuildCountingFactory : public core::IIndexFactory {
 public:
  absl::StatusOr<std::unique_ptr<core::IVectorIndex>> CreateIndex(
      const core::IndexConfig& config) override {
    return std::make_unique<Index>(config.dimension, config.metric_type, builds);
  }

  int builds = 0;

 private:
  class Index : public index::turboquant::TurboQuantIndex {
   public:
    Index(core::Dimension dimension, core::MetricType metric, int& builds)
        : TurboQuantIndex(dimension, metric), builds_(builds) {}

    absl::Status Build(const std::vector<core::Vector>& vectors,
                       const std::vector<core::VectorId>& ids) override {
      ++builds_;
      return TurboQuantIndex::Build(vectors, ids);
    }

   private:
    int& builds_;
  };
};

TEST_CASE_FIXTURE(StorageTest, "A load reads the saved index and builds only a missing one") {
  BuildCountingFactory factory;
  core::IndexConfig config;
  config.index_type = core::IndexType::TURBOQUANT;
  config.dimension = dimension_;
  config.metric_type = metric_;
  core::SegmentId id{};
  {
    storage::SegmentManager store(test_dir_, &factory);
    id = *store.CreateSegment(collection_id_, dimension_, metric_);
    REQUIRE(store.WriteVectors(id, CreateTestVectors(20), test::SequentialIds(20)).ok());
    REQUIRE(store.SealSegment(id, config).ok());
    REQUIRE(store.FlushSegment(id).ok());
    // The index still has the vector that goes away.
    REQUIRE(store.GetSegment(id).value()->DeleteVectors({core::MakeVectorId(1)}).ok());
  }
  REQUIRE_EQ(factory.builds, 1);

  for (const bool file_exists : {true, false}) {
    CAPTURE(file_exists);
    factory.builds = 0;
    if (!file_exists) {
      REQUIRE(std::filesystem::remove(std::filesystem::path(test_dir_) /
                                      absl::StrCat("segment_", core::ToUInt64(id)) /
                                      "index.faiss"));
    }
    storage::SegmentManager store(test_dir_, &factory);
    REQUIRE(store.LoadAllSegments().ok());
    CHECK_EQ(factory.builds, file_exists ? 0 : 1);
    auto segment = store.GetSegment(id).value_or(nullptr);
    REQUIRE_NE(segment, nullptr);
    CHECK(segment->HasIndex());
    CHECK(segment->GetState() == core::SegmentState::SEALED);
    CHECK_EQ(segment->GetVectorCount(), 19);
  }
}

TEST_CASE_FIXTURE(StorageTest, "A flush does not stop inserts, and a drop waits for it") {
  constexpr auto kLimit = std::chrono::seconds(5);
  const auto id = core::ShardSegmentId(collection_id_, 0);
  auto owned =
      std::make_unique<test::WaitingIndex>(dimension_, metric_, test::WaitingIndex::Step::kWrite);
  auto* index = owned.get();
  bool drop = false;
  SUBCASE("a drop") { drop = true; }
  SUBCASE("a new copy") {}
  {
    storage::SegmentManager store(test_dir_, index_factory_.get());
    REQUIRE(store
                .CreateSegmentWithId(id, collection_id_, dimension_, metric_,
                                     core::IndexType::TURBOQUANT)
                .ok());
    REQUIRE(store.WriteVectors(id, CreateTestVectors(4), test::SequentialIds(4)).ok());
    REQUIRE(store.GetSegment(id).value()->Seal(std::move(owned)).ok());
    auto copy = std::make_unique<storage::Segment>(id, collection_id_, dimension_, metric_);
    REQUIRE(copy->AddVectors(CreateTestVectors(2), test::SequentialIds(2)).ok());

    auto flush = std::async(std::launch::async, [&] { return store.FlushSegment(id); });
    index->started.wait();
    auto insert = std::async(std::launch::async, [&] {
      const auto segment = store.GetWritableSegment(collection_id_, 0, 0);
      return segment != nullptr && segment->GetId() != id;
    });
    CHECK_EQ(insert.wait_for(kLimit), std::future_status::ready);
    auto change = std::async(std::launch::async, [&] {
      return drop ? store.DropSegment(id, true)
                  : store.ReplaceSegment(std::move(copy), [] { return absl::OkStatus(); });
    });
    CHECK_EQ(change.wait_for(std::chrono::milliseconds(50)), std::future_status::timeout);
    index->go_on.count_down();
    CHECK(flush.get().ok());
    CHECK(insert.get());
    CHECK(change.get().ok());
  }

  // The files of the flush do not come back.
  storage::SegmentManager store(test_dir_, index_factory_.get());
  REQUIRE(store.LoadAllSegments().ok());
  const auto segment = store.GetSegment(id).value_or(nullptr);
  CHECK_EQ(segment == nullptr, drop);
  if (segment != nullptr) CHECK_EQ(segment->GetVectorCount(), 2);
}

TEST_CASE_FIXTURE(StorageTest, "A sealed segment works without its index") {
  constexpr size_t kVectors = 20;
  const auto id = core::ShardSegmentId(collection_id_, 0);
  const auto folder =
      std::filesystem::path(test_dir_) / absl::StrCat("segment_", core::ToUInt64(id));
  const auto vectors = CreateTestVectors(kVectors);
  std::vector<core::Metadata> metadata(kVectors);
  for (size_t i = 0; i < kVectors; ++i) metadata[i]["even"] = i % 2 == 0;
  const auto even = core::FilterParser::parse("even = true");
  REQUIRE(even.ok());
  core::IndexConfig flat;
  flat.index_type = core::IndexType::FLAT;
  flat.dimension = dimension_;
  flat.metric_type = metric_;

  const auto results = [&](const storage::Segment& segment) {
    std::vector<uint64_t> ids;
    for (const auto& found : {segment.Search(vectors[4], 5), segment.SearchRange(vectors[4], 1e6F),
                              segment.SearchWithFilter(vectors[4], 5, **even),
                              segment.SearchRangeWithFilter(vectors[4], 1e6F, **even)}) {
      INFO(found.status().message());
      REQUIRE(found.ok());
      REQUIRE_FALSE(found->entries.empty());
      for (const auto& entry : found->entries) ids.push_back(core::ToUInt64(entry.id));
    }
    return ids;
  };

  std::vector<uint64_t> expected;
  {
    storage::SegmentManager store(test_dir_, index_factory_.get());
    REQUIRE(
        store.CreateSegmentWithId(id, collection_id_, dimension_, metric_, flat.index_type).ok());
    const auto segment = store.GetSegment(id).value();
    REQUIRE(segment->AddVectorsWithMetadata(vectors, CreateTestVectorIds(kVectors), metadata).ok());
    REQUIRE(store.SealSegment(id, flat).ok());
    REQUIRE(store.FlushSegment(id).ok());
    expected = results(*segment);
  }
  std::filesystem::remove(folder / "index.faiss");

  bool create = false;
  bool copy = false;
  SUBCASE("A load cannot create the index") {}
  SUBCASE("A load cannot build the index") { create = true; }
  SUBCASE("A copy cannot create the index") { copy = true; }
  SUBCASE("A copy cannot build the index") { create = copy = true; }
  test::FailingIndexFactory failing(create);
  {
    storage::SegmentManager store(test_dir_, &failing);
    REQUIRE(store.LoadAllSegments().ok());
    if (copy) {
      const auto bytes = store.GetSegment(id).value()->SerializeToBytes();
      REQUIRE(bytes.ok());
      REQUIRE(store.DropSegment(id, /*delete_files=*/true).ok());
      auto received = storage::Segment::DeserializeFromBytes(*bytes);
      REQUIRE(received.ok());
      REQUIRE(store.ReplaceSegment(std::move(*received), [] { return absl::OkStatus(); }).ok());
      REQUIRE(store.FlushSegment(id).ok());
    }
    const auto segment = store.GetSegment(id).value_or(nullptr);
    REQUIRE_NE(segment, nullptr);
    CHECK_FALSE(segment->HasIndex());
    CHECK_GE(segment->GetMemoryUsage(), kVectors * dimension_ * sizeof(float));
    CHECK_EQ(results(*segment), expected);
    // The segment has no log, so a restart loses a change of it.
    const auto write = segment->AddVectors(CreateTestVectors(1), CreateTestVectorIds(1, 100));
    CHECK_EQ(write.code(), absl::StatusCode::kFailedPrecondition);
  }

  // The next start of the node builds the index.
  storage::SegmentManager store(test_dir_, index_factory_.get());
  REQUIRE(store.LoadAllSegments().ok());
  const auto segment = store.GetSegment(id).value_or(nullptr);
  REQUIRE_NE(segment, nullptr);
  CHECK(segment->HasIndex());
  CHECK_EQ(segment->GetVectorCount(), kVectors);
  CHECK_EQ(results(*segment), expected);
}

TEST_CASE_FIXTURE(StorageTest, "A flush without an index deletes the index of an older copy") {
  constexpr size_t kVectors = 20;
  const auto id = core::ShardSegmentId(collection_id_, 0);
  core::IndexConfig config;
  config.index_type = core::IndexType::TURBOQUANT;
  config.dimension = dimension_;
  config.metric_type = metric_;
  const auto write_segment = [&](storage::SegmentManager& store,
                                 const std::vector<core::Vector>& vectors) {
    REQUIRE(
        store.CreateSegmentWithId(id, collection_id_, dimension_, metric_, config.index_type).ok());
    REQUIRE(store.WriteVectors(id, vectors, CreateTestVectorIds(kVectors)).ok());
    REQUIRE(store.SealSegment(id, config).ok());
  };
  {
    storage::SegmentManager store(test_dir_, index_factory_.get());
    write_segment(store, CreateTestVectors(kVectors));
    REQUIRE(store.FlushSegment(id).ok());
  }
  const auto vectors = CreateTestVectors(kVectors);
  const test::ScopedTempDir other_dir{"gvdb_other_node"};
  storage::SegmentManager other(other_dir.str(), index_factory_.get());
  write_segment(other, vectors);
  auto copy = storage::Segment::DeserializeFromBytes(
      other.GetSegment(id).value()->SerializeToBytes().value());
  REQUIRE(copy.ok());
  {
    test::FailingIndexFactory failing(/*create=*/false);
    storage::SegmentManager store(test_dir_, &failing);
    REQUIRE(store.ReplaceSegment(std::move(*copy), [] { return absl::OkStatus(); }).ok());
    REQUIRE(store.FlushSegment(id).ok());
  }

  storage::SegmentManager store(test_dir_, index_factory_.get());
  REQUIRE(store.LoadAllSegments().ok());
  for (size_t i = 0; i < kVectors; ++i) {
    const auto found = store.GetSegment(id).value()->Search(vectors[i], 1);
    REQUIRE(found.ok());
    REQUIRE_EQ(found->entries.size(), 1);
    CHECK_EQ(core::ToUInt64(found->entries[0].id), i + 1);
  }
}

// The index of each type gives the same results after a load. A damaged file,
// or the file of another segment, never makes a segment fail or lose vectors.
TEST_CASE_FIXTURE(StorageTest, "A load gives the same results with a good and a bad index file") {
  // IVF_PQ needs 256 vectors to train.
  constexpr size_t kVectors = 300;
  constexpr core::Dimension kDimension = 16;
  const auto vectors = test::RandomVectors(kVectors, kDimension, 7);
  const auto write_segment = [&](const std::string& dir, core::IndexType type, size_t count) {
    storage::SegmentManager store(dir, index_factory_.get());
    const auto id = core::MakeSegmentId(1);
    REQUIRE(store.CreateSegmentWithId(id, collection_id_, kDimension, metric_, type).ok());
    REQUIRE(store
                .WriteVectors(id, {vectors.begin(), vectors.begin() + count},
                              test::SequentialIds(count))
                .ok());
    core::IndexConfig config;
    config.index_type = type;
    config.dimension = kDimension;
    config.metric_type = metric_;
    REQUIRE(store.SealSegment(id, config).ok());
    REQUIRE(store.FlushSegment(id).ok());
    return Search(store, vectors[3]);
  };

  for (const auto type : {core::IndexType::FLAT, core::IndexType::HNSW, core::IndexType::IVF_FLAT,
                          core::IndexType::IVF_PQ, core::IndexType::IVF_SQ,
                          core::IndexType::TURBOQUANT, core::IndexType::IVF_TURBOQUANT}) {
    CAPTURE(core::ToString(type));
    const auto root = std::filesystem::path(test_dir_) / core::ToString(type);
    const auto expected = write_segment((root / "good").string(), type, kVectors);
    write_segment((root / "other").string(), type, kVectors - 1);
    const auto file = root / "good" / "segment_1" / "index.faiss";
    const auto size = std::filesystem::file_size(file);

    const auto load_and_search = [&](const core::Vector& query) {
      storage::SegmentManager store((root / "good").string(), index_factory_.get());
      REQUIRE(store.LoadAllSegments().ok());
      return Search(store, query);
    };
    CHECK_EQ(load_and_search(vectors[3]), expected);

    for (const auto cut : {size - 1, size / 2, uintmax_t{30}, uintmax_t{0}}) {
      CAPTURE(cut);
      std::filesystem::resize_file(file, cut);
      CHECK(std::ranges::contains(load_and_search(vectors[3]), core::MakeVectorId(4)));
    }
    // The other index does not have the last vector.
    std::filesystem::copy_file(root / "other" / "segment_1" / "index.faiss", file,
                               std::filesystem::copy_options::overwrite_existing);
    CHECK(std::ranges::contains(load_and_search(vectors.back()), core::MakeVectorId(kVectors)));
  }
}

// Records the index types that a store asks for.
class RecordingFactory : public core::IIndexFactory {
 public:
  absl::StatusOr<std::unique_ptr<core::IVectorIndex>> CreateIndex(
      const core::IndexConfig& config) override {
    requested.push_back(config.index_type);
    return factory_.CreateIndex(config);
  }

  std::vector<core::IndexType> requested;

 private:
  index::IndexFactory factory_;
};

// Each segment of an AUTO collection gets the index type that fits its size,
// also when an older segment of the collection came from the disk.
TEST_CASE_FIXTURE(StorageTest, "A collection keeps the index type AUTO after a load") {
  constexpr size_t kVectors = 20;
  const auto id = core::ShardSegmentId(collection_id_, 0);
  const auto vectors = CreateTestVectors(kVectors);
  auto type = core::IndexType::FLAT;
  SUBCASE("FLAT") {}
  SUBCASE("HNSW") { type = core::IndexType::HNSW; }
  {
    storage::SegmentManager store(test_dir_, index_factory_.get());
    REQUIRE(
        store.CreateSegmentWithId(id, collection_id_, dimension_, metric_, core::IndexType::AUTO)
            .ok());
    REQUIRE(store.WriteVectors(id, vectors, CreateTestVectorIds(kVectors)).ok());
    core::IndexConfig config;
    config.index_type = type;
    config.dimension = dimension_;
    config.metric_type = metric_;
    REQUIRE(store.SealSegment(id, config).ok());
    REQUIRE(store.FlushSegment(id).ok());
  }

  RecordingFactory factory;
  storage::SegmentManager store(test_dir_, &factory);
  REQUIRE(store.LoadAllSegments().ok());
  // A load that cannot use the saved index asks for a second one.
  CHECK_EQ(factory.requested, std::vector{type});
  const auto loaded = store.GetSegment(id).value_or(nullptr);
  REQUIRE_NE(loaded, nullptr);
  CHECK(loaded->HasIndex());
  CHECK_EQ(loaded->GetIndexType(), core::IndexType::AUTO);

  const auto next = store.GetWritableSegment(collection_id_, 0, 0);
  REQUIRE_NE(next, nullptr);
  CHECK_NE(next->GetId(), id);
  CHECK_EQ(next->GetIndexType(), core::IndexType::AUTO);
}

// A flush and a load keep the sparse vectors and the TTL expiry times. Before
// the fix, Load returned the segment without them: an expired vector came
// back, and a sparse search found nothing.
TEST_CASE_FIXTURE(StorageTest, "FlushAndLoadKeepSparseVectorsAndExpiry") {
  auto sm = std::make_shared<storage::SegmentManager>(test_dir_, index_factory_.get());
  auto seg_result = sm->CreateSegment(core::CollectionId(1), 4, core::MetricType::L2);
  REQUIRE(seg_result.ok());
  const core::SegmentId seg_id = *seg_result;

  std::vector<core::Vector> vectors;
  std::vector<core::VectorId> ids;
  for (int i = 1; i <= 3; ++i) {
    vectors.emplace_back(std::vector<float>{static_cast<float>(i), 0.0F, 0.0F, 0.0F});
    ids.push_back(core::MakeVectorId(i));
  }
  const std::unordered_map<uint64_t, core::SparseVector> sparse = {
      {1, core::SparseVector({{5, 1.0F}})}, {2, core::SparseVector({{7, 2.0F}})}};
  // Vector 3 expired ten seconds ago.
  const std::unordered_map<uint64_t, int64_t> expiry = {
      {3, storage::Segment::NowEpochSeconds() - 10}};
  auto segment = sm->GetSegment(seg_id).value_or(nullptr);
  REQUIRE_NE(segment, nullptr);
  const std::vector<core::Metadata> metadata(3);
  auto added = segment->AddVectorsWithSparse(vectors, ids, metadata, sparse, expiry);
  INFO(added.message());
  REQUIRE(added.ok());

  core::IndexConfig idx_cfg;
  idx_cfg.index_type = core::IndexType::FLAT;
  idx_cfg.dimension = 4;
  idx_cfg.metric_type = core::MetricType::L2;
  REQUIRE(sm->SealSegment(seg_id, idx_cfg).ok());
  REQUIRE(sm->FlushSegment(seg_id).ok());

  auto loaded = storage::Segment::Load(test_dir_, seg_id);
  INFO(loaded.status().message());
  REQUIRE(loaded.ok());
  CHECK_EQ((*loaded)->GetIndexType(), core::IndexType::FLAT);

  // The expired vector stays hidden after the load.
  auto found = (*loaded)->GetVectors(ids, false);
  CHECK_EQ(found.found_ids.size(), 2);
  REQUIRE_EQ(found.not_found_ids.size(), 1);
  CHECK_EQ(found.not_found_ids[0], core::MakeVectorId(3));

  // The sparse vectors survive: a sparse-only search finds vector 2.
  const core::SparseVector query({{7, 1.0F}});
  auto result = (*loaded)->SearchHybrid(nullptr, nullptr, &query, 5);
  REQUIRE(result.ok());
  CHECK(result->dense.empty());
  REQUIRE_FALSE(result->sparse.empty());
  CHECK_EQ(result->sparse[0].id, core::MakeVectorId(2));
}

// Hybrid search skips expired vectors in each of its searches, as Search
// and Get do. Before the fix, it returned them.
TEST_CASE_FIXTURE(StorageTest, "SearchHybridSkipsExpiredVectors") {
  storage::Segment segment(core::MakeSegmentId(1), collection_id_, 4, core::MetricType::L2);
  std::vector<core::Vector> vectors;
  std::vector<core::VectorId> ids;
  std::vector<core::Metadata> metadata;
  for (int i = 1; i <= 3; ++i) {
    vectors.emplace_back(std::vector<float>{static_cast<float>(i), 0.0F, 0.0F, 0.0F});
    ids.push_back(core::MakeVectorId(i));
    metadata.push_back(
        {{"text", core::MetadataValue(std::string("trail shoes ") + std::to_string(i))}});
  }
  // Vector 3 expired ten seconds ago.
  REQUIRE(segment
              .AddVectorsWithMetadata(vectors, ids, metadata,
                                      {{3, storage::Segment::NowEpochSeconds() - 10}})
              .ok());

  // The query vector is vector 3, and the text matches every vector.
  const core::Vector query(std::vector<float>{3.0F, 0.0F, 0.0F, 0.0F});
  const storage::Segment::TextQuery text{.field = "text", .text = "shoes"};
  auto result = segment.SearchHybrid(&query, &text, nullptr, 5);
  REQUIRE(result.ok());
  for (const auto& list : {result->dense, result->text}) {
    CHECK_EQ(list.size(), 2);
    for (const auto& entry : list) CHECK_NE(entry.id, core::MakeVectorId(3));
  }
}

// ============================================================================
// Upsert Tests
// ============================================================================

TEST_CASE_FIXTURE(StorageTest, "SegmentUpsertInsertNew") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  auto vectors = CreateTestVectors(5);
  auto ids = CreateTestVectorIds(5);
  std::vector<core::Metadata> metadata(5);
  for (size_t i = 0; i < 5; ++i) {
    metadata[i]["name"] = std::string("vec_" + std::to_string(i));
  }

  auto result = segment.UpsertVectors(vectors, ids, metadata);
  REQUIRE(result.ok());
  CHECK_EQ(result->inserted_count, 5);
  CHECK_EQ(result->updated_count, 0);
  CHECK_EQ(segment.GetVectorCount(), 5);
}

TEST_CASE_FIXTURE(StorageTest, "SegmentUpsertReplaceExisting") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  auto vectors = CreateTestVectors(3);
  auto ids = CreateTestVectorIds(3);
  std::vector<core::Metadata> meta1(3);
  meta1[0]["label"] = std::string("original");

  REQUIRE(segment.UpsertVectors(vectors, ids, meta1).ok());
  CHECK_EQ(segment.GetVectorCount(), 3);

  // Upsert same IDs with new data
  auto new_vectors = CreateTestVectors(3);
  std::vector<core::Metadata> meta2(3);
  meta2[0]["label"] = std::string("updated");

  auto result = segment.UpsertVectors(new_vectors, ids, meta2);
  REQUIRE(result.ok());
  CHECK_EQ(result->inserted_count, 0);
  CHECK_EQ(result->updated_count, 3);
  CHECK_EQ(segment.GetVectorCount(), 3);

  // Verify metadata was updated
  auto md = segment.GetMetadata(ids[0]);
  REQUIRE(md.ok());
  auto label = std::get<std::string>(md->at("label"));
  CHECK_EQ(label, "updated");
}

TEST_CASE_FIXTURE(StorageTest, "SegmentUpsertMixed") {
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  auto vectors1 = CreateTestVectors(3);
  auto ids1 = CreateTestVectorIds(3, 1);  // IDs 1,2,3
  std::vector<core::Metadata> meta1(3);
  REQUIRE(segment.UpsertVectors(vectors1, ids1, meta1).ok());

  // Upsert: IDs 2,3 exist, 4,5 are new
  auto vectors2 = CreateTestVectors(4);
  auto ids2 = CreateTestVectorIds(4, 2);  // IDs 2,3,4,5
  std::vector<core::Metadata> meta2(4);

  auto result = segment.UpsertVectors(vectors2, ids2, meta2);
  REQUIRE(result.ok());
  CHECK_EQ(result->inserted_count, 2);
  CHECK_EQ(result->updated_count, 2);
  CHECK_EQ(segment.GetVectorCount(), 5);  // 1 + (2,3 replaced) + 4,5
}

TEST_CASE_FIXTURE(StorageTest, "A segment counts the bytes of its sparse vectors") {
  storage::Segment segment(core::MakeSegmentId(1), collection_id_, 4, core::MetricType::L2);
  const std::vector<core::Vector> vectors = {core::Vector(std::vector<float>{1, 0, 0, 0}),
                                             core::Vector(std::vector<float>{0, 1, 0, 0})};
  const auto ids = CreateTestVectorIds(2);
  const std::unordered_map<uint64_t, core::SparseVector> sparse = {
      {core::ToUInt64(ids[0]), core::SparseVector({{5, 1.0F}, {9, 1.0F}})}};
  const size_t dense_bytes = vectors[0].byte_size() + vectors[1].byte_size();
  const size_t sparse_bytes = sparse.begin()->second.byte_size();
  REQUIRE_GT(sparse_bytes, 0);

  // A second upsert of the same vectors takes no more memory.
  for (int i = 0; i < 2; ++i) {
    REQUIRE(segment.UpsertVectors(vectors, ids, {}, sparse).ok());
    CHECK_EQ(segment.GetMemoryUsage(), dense_bytes + sparse_bytes);
  }

  // A loaded segment counts the same bytes, and a delete gives them back.
  auto bytes = segment.SerializeToBytes();
  REQUIRE(bytes.ok());
  auto loaded = storage::Segment::DeserializeFromBytes(*bytes);
  INFO(loaded.status().message());
  REQUIRE(loaded.ok());
  CHECK_EQ((*loaded)->GetMemoryUsage(), dense_bytes + sparse_bytes);
  REQUIRE((*loaded)->DeleteVectors(ids).ok());
  CHECK_EQ((*loaded)->GetMemoryUsage(), 0);
}

// ============================================================================
// Range Search Tests
// ============================================================================

TEST_CASE_FIXTURE(StorageTest, "SegmentRangeSearchGrowing") {
  dimension_ = 4;
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Create vectors at known distances from origin
  std::vector<core::Vector> vectors;
  vectors.push_back(core::Vector({0.1f, 0.0f, 0.0f, 0.0f}));  // dist ~0.01
  vectors.push_back(core::Vector({1.0f, 0.0f, 0.0f, 0.0f}));  // dist ~1.0
  vectors.push_back(core::Vector({5.0f, 0.0f, 0.0f, 0.0f}));  // dist ~25.0
  auto ids = CreateTestVectorIds(3);

  REQUIRE(segment.AddVectors(vectors, ids).ok());

  core::Vector query({0.0f, 0.0f, 0.0f, 0.0f});

  // Radius 2.0 (L2 distance) should find first two vectors
  auto result = segment.SearchRange(query, 2.0f);
  REQUIRE(result.ok());
  CHECK_EQ(result->entries.size(), 2);
  // Should be sorted by distance
  CHECK_LT(result->entries[0].distance, result->entries[1].distance);
}

TEST_CASE_FIXTURE(StorageTest, "SegmentRangeSearchSealed") {
  dimension_ = 4;
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  std::vector<core::Vector> vectors;
  vectors.push_back(core::Vector({0.1f, 0.0f, 0.0f, 0.0f}));
  vectors.push_back(core::Vector({1.0f, 0.0f, 0.0f, 0.0f}));
  vectors.push_back(core::Vector({5.0f, 0.0f, 0.0f, 0.0f}));
  auto ids = CreateTestVectorIds(3);

  REQUIRE(segment.AddVectors(vectors, ids).ok());

  // Seal segment
  core::IndexConfig config;
  config.index_type = core::IndexType::FLAT;
  config.dimension = dimension_;
  config.metric_type = metric_;
  auto index_result = index_factory_->CreateIndex(config);
  REQUIRE(index_result.ok());
  REQUIRE(segment.Seal(std::move(*index_result)).ok());

  core::Vector query({0.0f, 0.0f, 0.0f, 0.0f});
  auto result = segment.SearchRange(query, 2.0f);
  REQUIRE(result.ok());
  CHECK_GE(result->entries.size(), 1);  // At least the close vector
}

TEST_CASE_FIXTURE(StorageTest, "SegmentRangeSearchMaxResults") {
  dimension_ = 4;
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Add 10 vectors all very close to origin
  std::vector<core::Vector> vectors;
  vectors.reserve(10);
  for (int i = 0; i < 10; ++i) {
    vectors.push_back(core::Vector({0.01f * (i + 1), 0.0f, 0.0f, 0.0f}));
  }
  auto ids = CreateTestVectorIds(10);
  REQUIRE(segment.AddVectors(vectors, ids).ok());

  core::Vector query({0.0f, 0.0f, 0.0f, 0.0f});
  // All within radius 1.0, but limit to 3
  auto result = segment.SearchRange(query, 1.0f, 3);
  REQUIRE(result.ok());
  CHECK_EQ(result->entries.size(), 3);
}

// ============================================================================
// Growing Segment Metric Tests
// ============================================================================
//
// A GROWING segment answers Search by brute force with the segment metric.
// COSINE returns the cosine distance (1 - cosine similarity) and
// INNER_PRODUCT returns the negated dot product, so the smallest value ranks
// first for every metric. The expected values are computed by hand from small
// 4-dimensional vectors.

// Checks one ranked position of a search result.
void CheckRankedEntry(const core::SearchResultEntry& entry, uint64_t expected_id,
                      float expected_distance) {
  CHECK_EQ(core::ToUInt64(entry.id), expected_id);
  CHECK(entry.distance == doctest::Approx(expected_distance));
}

// Checks two adjacent positions that hold identical vectors. They tie on
// distance and the search does not order ties, so either id can come first.
void CheckTiedPair(const core::SearchResultEntry& a, const core::SearchResultEntry& b,
                   uint64_t lower_id, uint64_t higher_id, float expected_distance) {
  const uint64_t id_a = core::ToUInt64(a.id);
  const uint64_t id_b = core::ToUInt64(b.id);
  CHECK_EQ(std::min(id_a, id_b), lower_id);
  CHECK_EQ(std::max(id_a, id_b), higher_id);
  CHECK(a.distance == doctest::Approx(expected_distance));
  CHECK_EQ(a.distance, b.distance);
}

TEST_CASE_FIXTURE(StorageTest, "SegmentGrowingSearchCosine") {
  dimension_ = 4;
  storage::Segment segment(core::MakeSegmentId(1), collection_id_, dimension_,
                           core::MetricType::COSINE);

  // The query points along the x axis. Ids 3 and 4 hold the same vector.
  // Under L2, id 1 would rank last (distance 9). Under COSINE only the
  // direction counts, so it ranks first.
  std::vector<core::Vector> vectors = {
      core::Vector({10.0f, 0.0f, 0.0f, 0.0f}),  // id 1: same direction
      core::Vector({3.0f, 4.0f, 0.0f, 0.0f}),   // id 2: similarity 3/5
      core::Vector({1.0f, 1.0f, 0.0f, 0.0f}),   // id 3: similarity 1/sqrt(2)
      core::Vector({1.0f, 1.0f, 0.0f, 0.0f}),   // id 4: identical to id 3
      core::Vector({0.0f, 0.5f, 0.0f, 0.0f}),   // id 5: orthogonal
      core::Vector({-2.0f, 0.0f, 0.0f, 0.0f}),  // id 6: opposite direction
  };
  REQUIRE(segment.AddVectors(vectors, CreateTestVectorIds(6)).ok());
  REQUIRE_EQ(segment.GetState(), core::SegmentState::GROWING);

  const core::Vector query({1.0f, 0.0f, 0.0f, 0.0f});
  const float diagonal_distance = 1.0f - 1.0f / std::numbers::sqrt2_v<float>;

  SUBCASE("top_k below the vector count returns the closest vectors") {
    auto result = segment.Search(query, 3);
    REQUIRE(result.ok());
    const auto& entries = result->entries;
    REQUIRE_EQ(entries.size(), 3);
    CheckRankedEntry(entries[0], 1, 0.0f);
    CheckTiedPair(entries[1], entries[2], 3, 4, diagonal_distance);
  }

  SUBCASE("top_k above the vector count returns every vector") {
    auto result = segment.Search(query, 10);
    REQUIRE(result.ok());
    const auto& entries = result->entries;
    REQUIRE_EQ(entries.size(), 6);
    CheckRankedEntry(entries[0], 1, 0.0f);
    CheckTiedPair(entries[1], entries[2], 3, 4, diagonal_distance);
    CheckRankedEntry(entries[3], 2, 1.0f - 3.0f / 5.0f);
    CheckRankedEntry(entries[4], 5, 1.0f);
    CheckRankedEntry(entries[5], 6, 2.0f);
  }
}

TEST_CASE_FIXTURE(StorageTest, "SegmentGrowingSearchInnerProduct") {
  dimension_ = 4;
  storage::Segment segment(core::MakeSegmentId(1), collection_id_, dimension_,
                           core::MetricType::INNER_PRODUCT);

  // Ids 4 and 5 are both copies of the query. Inner product ranks by the
  // largest dot product, so the longer id 3 ranks above both copies.
  std::vector<core::Vector> vectors = {
      core::Vector({3.0f, 0.0f, 0.0f, 0.0f}),   // id 1: dot 3
      core::Vector({0.0f, 1.0f, 0.0f, 0.0f}),   // id 2: dot 2
      core::Vector({2.0f, 2.0f, 1.0f, 0.0f}),   // id 3: dot 6
      core::Vector({1.0f, 2.0f, 0.0f, 0.0f}),   // id 4: dot 5
      core::Vector({1.0f, 2.0f, 0.0f, 0.0f}),   // id 5: identical to id 4
      core::Vector({-1.0f, 0.0f, 0.0f, 0.0f}),  // id 6: dot -1
  };
  REQUIRE(segment.AddVectors(vectors, CreateTestVectorIds(6)).ok());
  REQUIRE_EQ(segment.GetState(), core::SegmentState::GROWING);

  const core::Vector query({1.0f, 2.0f, 0.0f, 0.0f});

  SUBCASE("top_k below the vector count returns the closest vectors") {
    auto result = segment.Search(query, 3);
    REQUIRE(result.ok());
    const auto& entries = result->entries;
    REQUIRE_EQ(entries.size(), 3);
    CheckRankedEntry(entries[0], 3, -6.0f);
    CheckTiedPair(entries[1], entries[2], 4, 5, -5.0f);
  }

  SUBCASE("top_k above the vector count returns every vector") {
    auto result = segment.Search(query, 10);
    REQUIRE(result.ok());
    const auto& entries = result->entries;
    REQUIRE_EQ(entries.size(), 6);
    CheckRankedEntry(entries[0], 3, -6.0f);
    CheckTiedPair(entries[1], entries[2], 4, 5, -5.0f);
    CheckRankedEntry(entries[3], 1, -3.0f);
    CheckRankedEntry(entries[4], 2, -2.0f);
    CheckRankedEntry(entries[5], 6, 1.0f);
  }
}

// ============================================================================
// Scalar Index Tests
// ============================================================================

TEST_CASE_FIXTURE(StorageTest, "ScalarIndexBasicLookup") {
  storage::ScalarIndex idx;

  idx.Add(1, core::MetadataValue(std::string("Nike")));
  idx.Add(2, core::MetadataValue(std::string("Adidas")));
  idx.Add(3, core::MetadataValue(std::string("Nike")));

  auto result = idx.LookupEqual(core::MetadataValue(std::string("Nike")));
  CHECK_EQ(result.size(), 2);
  CHECK(result.count(1));
  CHECK(result.count(3));
}

TEST_CASE_FIXTURE(StorageTest, "ScalarIndexRangeLookup") {
  storage::ScalarIndex idx;

  idx.Add(1, core::MetadataValue(static_cast<int64_t>(10)));
  idx.Add(2, core::MetadataValue(static_cast<int64_t>(50)));
  idx.Add(3, core::MetadataValue(static_cast<int64_t>(100)));
  idx.Add(4, core::MetadataValue(static_cast<int64_t>(200)));

  core::MetadataValue max_val(static_cast<int64_t>(100));
  auto result = idx.LookupRange(nullptr, &max_val);
  CHECK_GE(result.size(), 3);  // IDs 1,2,3 (value <= 100)
  CHECK(result.count(1));
  CHECK(result.count(2));
  CHECK(result.count(3));
}

TEST_CASE_FIXTURE(StorageTest, "ScalarIndexInLookup") {
  storage::ScalarIndex idx;

  idx.Add(1, core::MetadataValue(std::string("shoes")));
  idx.Add(2, core::MetadataValue(std::string("electronics")));
  idx.Add(3, core::MetadataValue(std::string("clothing")));
  idx.Add(4, core::MetadataValue(std::string("shoes")));

  std::vector<core::MetadataValue> values = {core::MetadataValue(std::string("shoes")),
                                             core::MetadataValue(std::string("clothing"))};
  auto result = idx.LookupIn(values);
  CHECK_EQ(result.size(), 3);  // IDs 1,3,4
}

TEST_CASE_FIXTURE(StorageTest, "ScalarIndexPrefixLookup") {
  storage::ScalarIndex idx;

  idx.Add(1, core::MetadataValue(std::string("Nike Air Max")));
  idx.Add(2, core::MetadataValue(std::string("Nike Dunk")));
  idx.Add(3, core::MetadataValue(std::string("Adidas Ultra")));

  auto result = idx.LookupPrefix("Nike");
  CHECK_EQ(result.size(), 2);
  CHECK(result.count(1));
  CHECK(result.count(2));
}

TEST_CASE_FIXTURE(StorageTest, "ScalarIndexSetBuildAndEvaluate") {
  storage::ScalarIndexSet idx_set;

  std::unordered_map<uint64_t, core::Metadata> metadata_map;
  metadata_map[1] = {{"brand", core::MetadataValue(std::string("Nike"))},
                     {"price", core::MetadataValue(static_cast<int64_t>(100))}};
  metadata_map[2] = {{"brand", core::MetadataValue(std::string("Adidas"))},
                     {"price", core::MetadataValue(static_cast<int64_t>(150))}};
  metadata_map[3] = {{"brand", core::MetadataValue(std::string("Nike"))},
                     {"price", core::MetadataValue(static_cast<int64_t>(200))}};

  idx_set.BuildFromMetadata(metadata_map);
  CHECK(idx_set.HasIndexes());

  // Test: brand = 'Nike'
  core::ComparisonNode filter("brand", core::ComparisonOp::EQUAL,
                              core::MetadataValue(std::string("Nike")));
  auto result = idx_set.Evaluate(filter);
  REQUIRE(result.has_value());
  CHECK_EQ(result->size(), 2);
  CHECK(result->count(1));
  CHECK(result->count(3));
}

TEST_CASE_FIXTURE(StorageTest, "ScalarIndexSearchWithFilterAcceleration") {
  dimension_ = 4;
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  // Insert vectors with metadata
  std::vector<core::Vector> vectors;
  std::vector<core::VectorId> ids;
  std::vector<core::Metadata> metadata;

  for (int i = 0; i < 20; ++i) {
    vectors.push_back(core::Vector({static_cast<float>(i) * 0.1f, 0.0f, 0.0f, 0.0f}));
    ids.push_back(core::MakeVectorId(i + 1));
    core::Metadata md;
    md["category"] = (i < 10) ? core::MetadataValue(std::string("shoes"))
                              : core::MetadataValue(std::string("electronics"));
    md["price"] = core::MetadataValue(static_cast<int64_t>(50 + i * 10));
    metadata.push_back(md);
  }

  REQUIRE(segment.AddVectorsWithMetadata(vectors, ids, metadata).ok());

  core::Vector query({0.0f, 0.0f, 0.0f, 0.0f});

  // Search with filter: category = 'shoes', scalar index narrows to 10 vectors
  auto result = segment.SearchWithFilter(query, 5, *Filter("category = 'shoes'"));
  REQUIRE(result.ok());
  CHECK_EQ(result->entries.size(), 5);

  // All returned vectors should be in shoes category (IDs 1-10)
  for (const auto& entry : result->entries) {
    CHECK_LE(core::ToUInt64(entry.id), 10);
  }
}

TEST_CASE_FIXTURE(StorageTest, "ScalarIndexAndFilter") {
  dimension_ = 4;
  auto segment_id = core::MakeSegmentId(1);
  storage::Segment segment(segment_id, collection_id_, dimension_, metric_);

  std::vector<core::Vector> vectors;
  std::vector<core::VectorId> ids;
  std::vector<core::Metadata> metadata;

  for (int i = 0; i < 10; ++i) {
    vectors.push_back(core::Vector({static_cast<float>(i) * 0.1f, 0.0f, 0.0f, 0.0f}));
    ids.push_back(core::MakeVectorId(i + 1));
    core::Metadata md;
    md["brand"] = (i % 2 == 0) ? core::MetadataValue(std::string("Nike"))
                               : core::MetadataValue(std::string("Adidas"));
    md["price"] = core::MetadataValue(static_cast<int64_t>(100 + i * 50));
    metadata.push_back(md);
  }

  REQUIRE(segment.AddVectorsWithMetadata(vectors, ids, metadata).ok());

  core::Vector query({0.0f, 0.0f, 0.0f, 0.0f});

  // AND filter: brand = 'Nike' AND price < 300
  auto result = segment.SearchWithFilter(query, 10, *Filter("brand = 'Nike' AND price < 300"));
  REQUIRE(result.ok());
  // Nike: IDs 1,3,5,7,9 (even indices 0,2,4,6,8)
  // Price < 300: IDs with price 100,150,200,250 (indices 0,1,2,3)
  // Intersection (Nike AND price < 300): indices 0,2 -> IDs 1,3
  CHECK_GE(result->entries.size(), 2);
}

// ============================================================================
// Segment Rotation Tests (auto-seal)
// ============================================================================

// Fixture with tiny segment size for fast rotation testing
class RotationTest {
 public:
  // 1KB max segment size: each 4D float32 vector is 16 bytes, so ~64 vectors to fill
  static constexpr size_t kTinyMaxSize = 1024;

  RotationTest() {
    index_factory_ = std::make_unique<index::IndexFactory>();
    manager_ =
        std::make_unique<storage::SegmentManager>(test_dir_, index_factory_.get(), kTinyMaxSize);

    collection_id_ = core::MakeCollectionId(1);
    dimension_ = 4;
    metric_ = core::MetricType::L2;
  }

  // Each call uses the next seed, so two calls in one case give different
  // vectors and every run gives the same ones.
  std::vector<core::Vector> MakeVectors(size_t count) {
    return test::RandomVectors(count, dimension_, next_seed_++);
  }

  std::vector<core::VectorId> MakeIds(size_t count, uint64_t start = 1) {
    return test::SequentialIds(count, start);
  }

  // Declared first, so the folder is removed after the manager is destroyed.
  test::ScopedTempDir temp_dir_{"gvdb_rotation_test"};
  std::string test_dir_ = temp_dir_.str();
  std::uint32_t next_seed_ = 42;
  std::unique_ptr<index::IndexFactory> index_factory_;
  std::unique_ptr<storage::SegmentManager> manager_;
  core::CollectionId collection_id_;
  core::Dimension dimension_;
  core::MetricType metric_;
};

TEST_CASE_FIXTURE(RotationTest, "ConfigurableMaxSize") {
  // Segment with tiny max size rejects at that limit, not at 512MB
  auto seg_id = core::MakeSegmentId(100);
  storage::Segment segment(seg_id, collection_id_, dimension_, metric_, kTinyMaxSize);

  // 4D * 4 bytes = 16 bytes per vector; 1024 / 16 = 64 vectors fit
  auto vecs = MakeVectors(60);
  auto ids = MakeIds(60);
  auto status = segment.AddVectors(vecs, ids);
  CHECK(status.ok());

  // Adding 10 more (160 bytes) when segment has 960 bytes → exceeds 1024
  auto vecs2 = MakeVectors(10);
  auto ids2 = MakeIds(10, 61);
  status = segment.AddVectors(vecs2, ids2);
  CHECK(absl::IsResourceExhausted(status));
}

TEST_CASE_FIXTURE(RotationTest, "CanFit_ChecksCapacity") {
  auto seg_id = core::MakeSegmentId(100);
  storage::Segment segment(seg_id, collection_id_, dimension_, metric_, kTinyMaxSize);

  CHECK(segment.CanFit(16));          // Empty segment, 16 bytes fits
  CHECK(segment.CanFit(1024));        // Exactly at limit
  CHECK_FALSE(segment.CanFit(1025));  // Over limit

  // Fill to 960 bytes (60 vectors * 16 bytes)
  auto vecs = MakeVectors(60);
  auto ids = MakeIds(60);
  REQUIRE(segment.AddVectors(vecs, ids).ok());

  CHECK(segment.CanFit(64));        // 960 + 64 = 1024 → fits
  CHECK_FALSE(segment.CanFit(65));  // 960 + 65 > 1024 → doesn't fit
}

TEST_CASE_FIXTURE(RotationTest, "GetWritableSegment_RotatesOnExhaustion") {
  // This is the core bug fix test
  auto seg_result = manager_->CreateSegment(collection_id_, dimension_, metric_);
  REQUIRE(seg_result.ok());
  auto original_id = *seg_result;

  // Fill segment to near capacity (60 * 16 = 960 bytes, capacity is 1024)
  auto vecs = MakeVectors(60);
  auto ids = MakeIds(60);
  auto seg = manager_->GetSegment(original_id).value_or(nullptr);
  REQUIRE(seg != nullptr);
  REQUIRE(seg->AddVectors(vecs, ids).ok());

  // Segment can still accept writes (960 < 1024)
  CHECK(seg->CanAcceptWrites());

  // But it can't fit a batch of 10 vectors (160 bytes → 960 + 160 > 1024)
  size_t batch_bytes = size_t{10} * dimension_ * sizeof(float);  // 160 bytes

  // GetWritableSegment with required_bytes should trigger rotation
  auto new_seg = manager_->GetWritableSegment(collection_id_, 0, batch_bytes);
  REQUIRE(new_seg != nullptr);
  CHECK_NE(new_seg->GetId(), original_id);  // Must be a different segment
  CHECK(new_seg->CanAcceptWrites());
  CHECK(new_seg->CanFit(batch_bytes));

  // Verify 10 vectors now succeed on the new segment
  auto vecs2 = MakeVectors(10);
  auto ids2 = MakeIds(10, 61);
  CHECK(new_seg->AddVectors(vecs2, ids2).ok());
}

TEST_CASE_FIXTURE(RotationTest, "SealCallback_InvokedOnRotation") {
  auto seg_result = manager_->CreateSegment(collection_id_, dimension_, metric_);
  REQUIRE(seg_result.ok());
  auto original_id = *seg_result;

  // Track seal callback invocations
  std::vector<core::SegmentId> sealed_ids;
  std::vector<core::IndexType> sealed_types;
  manager_->SetSealCallback([&sealed_ids, &sealed_types](core::SegmentId sid, core::IndexType idx) {
    sealed_ids.push_back(sid);
    sealed_types.push_back(idx);
  });

  // Fill the segment completely (64 vectors * 16 bytes = 1024 = max)
  auto vecs = MakeVectors(64);
  auto ids = MakeIds(64);
  auto seg = manager_->GetSegment(original_id).value();
  REQUIRE(seg->AddVectors(vecs, ids).ok());

  // Segment is now full: CanAcceptWrites = false (memory >= max)
  CHECK_FALSE(seg->CanAcceptWrites());

  // GetWritableSegment should fire callback for the full segment
  auto new_seg = manager_->GetWritableSegment(collection_id_, 0, 0);
  REQUIRE(new_seg != nullptr);
  CHECK_NE(new_seg->GetId(), original_id);

  // Callback should have been called with the original segment
  REQUIRE_EQ(sealed_ids.size(), 1);
  CHECK_EQ(sealed_ids[0], original_id);
}

TEST_CASE_FIXTURE(RotationTest, "RotationPreservesCollectionMapping") {
  // Create segments in two collections
  auto cid1 = core::MakeCollectionId(10);
  auto cid2 = core::MakeCollectionId(20);

  auto seg1 = manager_->CreateSegment(cid1, dimension_, metric_);
  auto seg2 = manager_->CreateSegment(cid2, dimension_, metric_);
  REQUIRE(seg1.ok());
  REQUIRE(seg2.ok());

  // Fill collection 1's segment completely
  auto vecs = MakeVectors(64);
  auto ids = MakeIds(64);
  auto s1 = manager_->GetSegment(*seg1).value();
  REQUIRE(s1->AddVectors(vecs, ids).ok());

  // Rotate collection 1: should not affect collection 2
  auto new_seg = manager_->GetWritableSegment(cid1, 0, 0);
  REQUIRE(new_seg != nullptr);
  CHECK_EQ(new_seg->GetCollectionId(), cid1);

  // Collection 2's segment should be unchanged
  auto s2 = manager_->GetWritableSegment(cid2, 0, 0);
  REQUIRE(s2 != nullptr);
  CHECK_EQ(s2->GetId(), *seg2);
}

TEST_CASE_FIXTURE(RotationTest, "Each shard rotates to a segment of its own") {
  const auto shard_segment = [&](uint32_t shard) {
    return core::ShardSegmentId(collection_id_, shard);
  };
  for (uint32_t shard = 0; shard < 2; ++shard) {
    REQUIRE(manager_
                ->CreateSegmentWithId(shard_segment(shard), collection_id_, dimension_, metric_,
                                      core::IndexType::FLAT)
                .ok());
  }
  std::vector<core::SegmentId> sealed;
  manager_->SetSealCallback(
      [&sealed](core::SegmentId id, core::IndexType) { sealed.push_back(id); });
  // The segment of shard 1 is full. Shard 0 has room, but not for shard 1.
  REQUIRE(manager_->WriteVectors(shard_segment(1), MakeVectors(64), MakeIds(64)).ok());
  const auto second = manager_->GetWritableSegment(collection_id_, 1, 0);
  REQUIRE(second != nullptr);
  const auto second_id = second->GetId();
  CHECK(second_id != shard_segment(0));
  CHECK_EQ(second->GetShardIndex(), 1);
  CHECK_EQ(second->GetIndexType(), core::IndexType::FLAT);
  CHECK_EQ(sealed, std::vector{shard_segment(1)});
  CHECK_EQ(manager_->GetWritableSegment(collection_id_, 0, 0)->GetId(), shard_segment(0));

  // This node has no segment of shard 7 yet. The new one takes its
  // configuration from the other shards.
  const auto first_of_shard = manager_->GetWritableSegment(collection_id_, 7, 0);
  REQUIRE(first_of_shard != nullptr);
  CHECK_EQ(first_of_shard->GetShardIndex(), 7);
  CHECK_EQ(first_of_shard->GetDimension(), dimension_);

  // The shard of a segment comes back from its log and from its flushed
  // files.
  REQUIRE(manager_->WriteVectors(second_id, MakeVectors(4), MakeIds(4, 65)).ok());
  const auto shard_1 = std::vector{shard_segment(1), second_id};
  bool flush = false;
  SUBCASE("from the log") {}
  SUBCASE("from the flushed files") { flush = true; }
  if (flush) {
    core::IndexConfig flat;
    flat.index_type = core::IndexType::FLAT;
    flat.dimension = dimension_;
    flat.metric_type = metric_;
    REQUIRE(manager_->SealSegment(second_id, flat).ok());
    REQUIRE(manager_->FlushSegment(second_id).ok());
  }
  manager_.reset();
  manager_ =
      std::make_unique<storage::SegmentManager>(test_dir_, index_factory_.get(), kTinyMaxSize);
  REQUIRE(manager_->LoadAllSegments().ok());
  auto loaded = manager_->GetShardSegments(collection_id_, 1);
  std::ranges::sort(loaded);
  CHECK_EQ(loaded, shard_1);
}

TEST_CASE_FIXTURE(RotationTest, "A rotated segment never takes the id of a shard") {
  // Two shards of collection 2, of which this node holds the first one.
  const auto other = core::MakeCollectionId(2);
  const auto first_shard = core::ShardSegmentId(other, 0);
  const auto second_shard = core::ShardSegmentId(other, 1);
  const auto full = core::ShardSegmentId(collection_id_, 0);
  const auto create = [&](core::SegmentId id, core::CollectionId collection) {
    return manager_->CreateSegmentWithId(id, collection, dimension_, metric_,
                                         core::IndexType::FLAT);
  };
  core::IndexConfig flat;
  flat.index_type = core::IndexType::FLAT;
  flat.dimension = dimension_;
  flat.metric_type = metric_;
  REQUIRE(create(full, collection_id_).ok());
  REQUIRE(create(first_shard, other).ok());
  for (const auto id : {full, first_shard}) {
    REQUIRE(manager_->WriteVectors(id, MakeVectors(4), MakeIds(4)).ok());
    REQUIRE(manager_->SealSegment(id, flat).ok());
    REQUIRE(manager_->FlushSegment(id).ok());
  }

  // After a restart both segments are sealed, so a write to collection 1
  // makes a new segment.
  manager_ =
      std::make_unique<storage::SegmentManager>(test_dir_, index_factory_.get(), kTinyMaxSize);
  REQUIRE(manager_->LoadAllSegments().ok());
  auto rotated = manager_->GetWritableSegment(collection_id_, 0, 0);
  REQUIRE(rotated != nullptr);
  CHECK_GE(core::ToUInt64(rotated->GetId()), core::kFirstStoreSegmentId);

  // The second shard of collection 2 moves to this node.
  CHECK(create(second_shard, other).ok());
}

// Two data nodes start at the same time and copy their segments to each other.
TEST_CASE_FIXTURE(RotationTest, "Two stores never give the same id to a new segment") {
  const test::ScopedTempDir other_dir{"gvdb_other_node"};
  storage::SegmentManager other(other_dir.str(), index_factory_.get(), kTinyMaxSize);
  std::set<core::SegmentId> ids;
  constexpr size_t kSegments = 50;
  for (size_t i = 0; i < kSegments; ++i) {
    for (auto* store : {manager_.get(), &other}) {
      const auto id = store->CreateSegment(collection_id_, dimension_, metric_);
      REQUIRE(id.ok());
      CHECK_GE(core::ToUInt64(*id), core::kFirstStoreSegmentId);
      ids.insert(*id);
    }
  }
  CHECK_EQ(ids.size(), 2 * kSegments);
}

// The single node builds the index in the write that finds the segment full.
TEST_CASE_FIXTURE(RotationTest, "Only one write waits for the index build of a full segment") {
  const auto full = *manager_->CreateSegment(collection_id_, dimension_, metric_);
  REQUIRE(manager_->WriteVectors(full, MakeVectors(64), MakeIds(64)).ok());
  auto owned = std::make_unique<test::WaitingIndex>(dimension_, metric_);
  auto* index = owned.get();
  int seals = 0;
  manager_->SetSealCallback([&](core::SegmentId id, core::IndexType) {
    ++seals;
    CHECK(manager_->GetSegment(id).value()->Seal(std::move(owned)).ok());
  });
  std::shared_ptr<storage::Segment> of_first;
  std::thread first([&] { of_first = manager_->GetWritableSegment(collection_id_, 0, 16); });
  index->started.wait();

  // A write that waits for the build hangs until the time limit of the test.
  const auto next = manager_->GetWritableSegment(collection_id_, 0, 16);
  REQUIRE(next != nullptr);
  CHECK(next->GetId() != full);
  // The full segment accepts writes again if its build fails.
  CHECK(std::ranges::all_of(manager_->ListSegments(),
                            &storage::ISegmentStore::SegmentSummary::growing));
  index->go_on.count_down();
  first.join();
  CHECK_EQ(of_first, next);
  CHECK_EQ(seals, 1);
}

TEST_CASE_FIXTURE(RotationTest, "SetSealCallback_ThreadSafe") {
  auto seg_result = manager_->CreateSegment(collection_id_, dimension_, metric_);
  REQUIRE(seg_result.ok());

  // Fill segment to trigger rotation path in GetWritableSegment
  auto vecs = MakeVectors(64);
  auto ids = MakeIds(64);
  auto seg = manager_->GetSegment(*seg_result).value();
  REQUIRE(seg->AddVectors(vecs, ids).ok());

  std::atomic<bool> done{false};

  // Thread that repeatedly sets the seal callback
  std::thread setter([&]() {
    while (!done.load(std::memory_order_relaxed)) {
      manager_->SetSealCallback([](core::SegmentId, core::IndexType) {});
    }
  });

  // Main thread calls GetWritableSegment (reads seal_callback_)
  for (int i = 0; i < 100; ++i) {
    auto ws = manager_->GetWritableSegment(collection_id_, 0, 0);
    CHECK(ws != nullptr);
  }

  done.store(true, std::memory_order_relaxed);
  setter.join();
}

TEST_CASE_FIXTURE(RotationTest, "SealCallback_ModifiesMap_NoInvalidation") {
  auto seg_result = manager_->CreateSegment(collection_id_, dimension_, metric_);
  REQUIRE(seg_result.ok());

  // Register a callback that modifies collection_segments_ by creating a new segment.
  // Before the iterator-safety fix, this would corrupt the iteration in
  // GetWritableSegment because the callback runs while the lock is released.
  auto cid = collection_id_;
  auto dim = dimension_;
  auto metric = metric_;
  manager_->SetSealCallback([&](core::SegmentId, core::IndexType) {
    // This calls CreateSegment which appends to collection_segments_[cid]
    auto new_seg = manager_->CreateSegment(cid, dim, metric);
    CHECK(new_seg.ok());
  });

  // Fill segment completely (64 * 16 = 1024 = max)
  auto vecs = MakeVectors(64);
  auto ids = MakeIds(64);
  auto seg = manager_->GetSegment(*seg_result).value();
  REQUIRE(seg->AddVectors(vecs, ids).ok());

  // GetWritableSegment triggers rotation → callback → CreateSegment.
  // Must not crash from iterator invalidation.
  auto new_seg = manager_->GetWritableSegment(collection_id_, 0, 0);
  REQUIRE(new_seg != nullptr);
  CHECK(new_seg->CanAcceptWrites());
}

// ============================================================================
// TTL Tests
// ============================================================================

// Segment compares expiry timestamps with the clock in whole epoch seconds
// and treats a vector as expired when now >= expiry. A timestamp one hour
// ahead is still live and one hour back is already expired, however slow the
// run is, so the TTL cases move the expiry instead of waiting for the clock.
int64_t EpochSecondsNow() {
  return std::chrono::duration_cast<std::chrono::seconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

int64_t FutureExpiry() { return EpochSecondsNow() + 3600; }

int64_t PastExpiry() { return EpochSecondsNow() - 3600; }

TEST_CASE_FIXTURE(StorageTest, "SegmentTTL_BasicExpiry") {
  auto seg_id = core::MakeSegmentId(1);
  storage::Segment segment(seg_id, collection_id_, dimension_, metric_);

  auto vecs = CreateTestVectors(3);
  auto ids = CreateTestVectorIds(3);
  REQUIRE(segment.AddVectors(vecs, ids).ok());

  // Expiry in the future: vector 1 should be found
  SetExpiry(segment, ids[0], FutureExpiry());
  auto result = segment.GetVectors({ids[0]}, false);
  CHECK_EQ(result.found_ids.size(), 1);

  // Expiry moved into the past: vector 1 should be expired (not found)
  SetExpiry(segment, ids[0], PastExpiry());
  auto result2 = segment.GetVectors({ids[0]}, false);
  CHECK_EQ(result2.found_ids.size(), 0);
  CHECK_EQ(result2.not_found_ids.size(), 1);

  // Vectors 2 and 3 (no TTL) should still be found
  auto result3 = segment.GetVectors({ids[1], ids[2]}, false);
  CHECK_EQ(result3.found_ids.size(), 2);
}

TEST_CASE_FIXTURE(StorageTest, "SegmentTTL_BruteForceSearch") {
  auto seg_id = core::MakeSegmentId(1);
  storage::Segment segment(seg_id, collection_id_, dimension_, metric_);

  auto vecs = CreateTestVectors(5);
  auto ids = CreateTestVectorIds(5);
  REQUIRE(segment.AddVectors(vecs, ids).ok());

  // Expiry in the future for the first 3 vectors
  SetExpiry(segment, ids[0], FutureExpiry());
  SetExpiry(segment, ids[1], FutureExpiry());
  SetExpiry(segment, ids[2], FutureExpiry());

  // Before expiry: search should return up to 5 results
  auto query = CreateTestVector();
  auto r1 = segment.Search(query, 10);
  REQUIRE(r1.ok());
  CHECK_EQ(r1->entries.size(), 5);

  // Expiry moved into the past for the same 3 vectors
  SetExpiry(segment, ids[0], PastExpiry());
  SetExpiry(segment, ids[1], PastExpiry());
  SetExpiry(segment, ids[2], PastExpiry());

  // Now: search should return only 2 (non-expired)
  auto r2 = segment.Search(query, 10);
  REQUIRE(r2.ok());
  CHECK_EQ(r2->entries.size(), 2);
}

TEST_CASE_FIXTURE(StorageTest, "SegmentTTL_RangeSearch") {
  storage::Segment segment(core::MakeSegmentId(1), collection_id_, 4, core::MetricType::L2);
  std::vector<core::Vector> vectors;
  std::vector<core::VectorId> ids;
  for (int i = 1; i <= 4; ++i) {
    vectors.emplace_back(std::vector<float>{static_cast<float>(i), 0.0F, 0.0F, 0.0F});
    ids.push_back(core::MakeVectorId(i));
  }
  REQUIRE(segment.AddVectors(vectors, ids).ok());
  // Vector 1 is the nearest to the query, and it expired.
  SetExpiry(segment, ids[0], PastExpiry());
  SetExpiry(segment, ids[1], FutureExpiry());

  SUBCASE("growing segment") {}
  SUBCASE("sealed segment") {
    core::IndexConfig config;
    config.index_type = core::IndexType::FLAT;
    config.dimension = 4;
    config.metric_type = core::MetricType::L2;
    auto index_result = index_factory_->CreateIndex(config);
    REQUIRE(index_result.ok());
    REQUIRE(segment.Seal(std::move(*index_result)).ok());
  }

  const core::Vector query(std::vector<float>{0.0F, 0.0F, 0.0F, 0.0F});
  auto all = segment.SearchRange(query, 10.0F, 0);
  REQUIRE(all.ok());
  REQUIRE_EQ(all->entries.size(), 3);
  CHECK_EQ(all->entries[0].id, ids[1]);
  CHECK_EQ(all->entries[1].id, ids[2]);
  CHECK_EQ(all->entries[2].id, ids[3]);

  // The expired vector does not take a place under max_results.
  auto capped = segment.SearchRange(query, 10.0F, 1);
  REQUIRE(capped.ok());
  REQUIRE_EQ(capped->entries.size(), 1);
  CHECK_EQ(capped->entries[0].id, ids[1]);
}

TEST_CASE_FIXTURE(StorageTest, "SegmentTTL_SweepExpired") {
  auto seg_id = core::MakeSegmentId(1);
  storage::Segment segment(seg_id, collection_id_, dimension_, metric_);

  auto vecs = CreateTestVectors(5);
  auto ids = CreateTestVectorIds(5);
  REQUIRE(segment.AddVectors(vecs, ids).ok());
  CHECK_EQ(segment.GetVectorCount(), 5);

  // Expiry in the past for the first 2 vectors
  SetExpiry(segment, ids[0], PastExpiry());
  SetExpiry(segment, ids[1], PastExpiry());

  size_t swept = segment.SweepExpired();
  CHECK_EQ(swept, 2);
  CHECK_EQ(segment.GetVectorCount(), 3);
}

TEST_CASE_FIXTURE(StorageTest, "SegmentTTL_SerializationRoundTrip") {
  auto seg_id = core::MakeSegmentId(1);
  storage::Segment segment(seg_id, collection_id_, dimension_, metric_);

  auto vecs = CreateTestVectors(3);
  auto ids = CreateTestVectorIds(3);
  REQUIRE(segment.AddVectors(vecs, ids).ok());

  SetExpiry(segment, ids[0], FutureExpiry());

  // Serialize and deserialize
  auto bytes = segment.SerializeToBytes();
  REQUIRE(bytes.ok());
  auto restored = storage::Segment::DeserializeFromBytes(*bytes);
  REQUIRE(restored.ok());

  // Vector 0 should still be found (TTL hasn't expired)
  auto result = (*restored)->GetVectors({ids[0]}, false);
  CHECK_EQ(result.found_ids.size(), 1);
}

TEST_CASE_FIXTURE(StorageTest, "SegmentTTL_SerializationExpiredFiltered") {
  auto seg_id = core::MakeSegmentId(1);
  storage::Segment segment(seg_id, collection_id_, dimension_, metric_);

  auto vecs = CreateTestVectors(3);
  auto ids = CreateTestVectorIds(3);
  REQUIRE(segment.AddVectors(vecs, ids).ok());

  // Set TTL that has already expired
  SetExpiry(segment, ids[0], PastExpiry());

  // Serialize and deserialize
  auto bytes = segment.SerializeToBytes();
  REQUIRE(bytes.ok());
  auto restored = storage::Segment::DeserializeFromBytes(*bytes);
  REQUIRE(restored.ok());

  // Vector 0 should be expired (filtered out in GetVectors)
  auto result = (*restored)->GetVectors({ids[0]}, false);
  CHECK_EQ(result.found_ids.size(), 0);
  CHECK_EQ(result.not_found_ids.size(), 1);

  // Vectors 1 and 2 should still be found
  auto result2 = (*restored)->GetVectors({ids[1], ids[2]}, false);
  CHECK_EQ(result2.found_ids.size(), 2);
}

TEST_CASE_FIXTURE(StorageTest, "SegmentTTL_AtomicInsertWithExpiry") {
  auto seg_id = core::MakeSegmentId(1);
  storage::Segment segment(seg_id, collection_id_, dimension_, metric_);

  auto vecs = CreateTestVectors(3);
  auto ids = CreateTestVectorIds(3);

  // Insert with expiry entries atomically
  std::unordered_map<uint64_t, int64_t> expiry_entries;
  expiry_entries[core::ToUInt64(ids[0])] = FutureExpiry();
  expiry_entries[core::ToUInt64(ids[1])] = PastExpiry();

  REQUIRE(segment.AddVectors(vecs, ids, expiry_entries).ok());

  // Vector 0: future TTL → found
  auto r0 = segment.GetVectors({ids[0]}, false);
  CHECK_EQ(r0.found_ids.size(), 1);

  // Vector 1: past TTL → expired
  auto r1 = segment.GetVectors({ids[1]}, false);
  CHECK_EQ(r1.found_ids.size(), 0);
  CHECK_EQ(r1.not_found_ids.size(), 1);

  // Vector 2: no TTL → found
  auto r2 = segment.GetVectors({ids[2]}, false);
  CHECK_EQ(r2.found_ids.size(), 1);
}

TEST_CASE_FIXTURE(StorageTest, "SegmentTTL_DeleteCleansExpiry") {
  auto seg_id = core::MakeSegmentId(1);
  storage::Segment segment(seg_id, collection_id_, dimension_, metric_);

  auto vecs = CreateTestVectors(2);
  auto ids = CreateTestVectorIds(2);
  REQUIRE(segment.AddVectors(vecs, ids).ok());

  SetExpiry(segment, ids[0], FutureExpiry());

  // Delete vector 0
  auto del = segment.DeleteVectors({ids[0]});
  REQUIRE(del.ok());
  CHECK_EQ(del->deleted_count, 1);
  CHECK_EQ(segment.GetVectorCount(), 1);
}

// ============================================================================
// Batch Splitter Tests
// ============================================================================

TEST_CASE("SplitBatchBySizeEmptyBatch") {
  auto ranges = storage::SplitBatchBySize({}, 1024);
  REQUIRE(ranges.ok());
  CHECK(ranges->empty());
}

TEST_CASE("SplitBatchBySizeSingleRangeWhenFits") {
  auto ranges = storage::SplitBatchBySize({100, 200, 300}, 1024);
  REQUIRE(ranges.ok());
  REQUIRE_EQ(ranges->size(), 1);
  CHECK_EQ((*ranges)[0], std::make_pair<size_t, size_t>(0, 3));
}

TEST_CASE("SplitBatchBySizeSplitsAtCapacity") {
  // 400 + 400 fits 1000; adding the third 400 does not.
  auto ranges = storage::SplitBatchBySize({400, 400, 400, 400, 400}, 1000);
  REQUIRE(ranges.ok());
  REQUIRE_EQ(ranges->size(), 3);
  CHECK_EQ((*ranges)[0], std::make_pair<size_t, size_t>(0, 2));
  CHECK_EQ((*ranges)[1], std::make_pair<size_t, size_t>(2, 4));
  CHECK_EQ((*ranges)[2], std::make_pair<size_t, size_t>(4, 5));
}

TEST_CASE("SplitBatchBySizeExactBoundary") {
  // Items summing exactly to max stay in one range.
  auto ranges = storage::SplitBatchBySize({500, 500}, 1000);
  REQUIRE(ranges.ok());
  REQUIRE_EQ(ranges->size(), 1);
  CHECK_EQ((*ranges)[0], std::make_pair<size_t, size_t>(0, 2));
}

TEST_CASE("SplitBatchBySizeOversizedItemFails") {
  auto ranges = storage::SplitBatchBySize({100, 2000, 100}, 1000);
  REQUIRE_FALSE(ranges.ok());
  CHECK(absl::IsInvalidArgument(ranges.status()));
  // The error should say which item and both figures.
  auto msg = std::string(ranges.status().message());
  CHECK(msg.find("index 1") != std::string::npos);
  CHECK(msg.find("2000") != std::string::npos);
  CHECK(msg.find("1000") != std::string::npos);
}

TEST_CASE("SplitBatchBySizeRangesCoverAllItemsInOrder") {
  std::vector<size_t> costs = {300, 300, 300, 100, 900, 50, 50, 1000};
  auto ranges = storage::SplitBatchBySize(costs, 1000);
  REQUIRE(ranges.ok());
  size_t expected_begin = 0;
  for (const auto& [begin, end] : *ranges) {
    CHECK_EQ(begin, expected_begin);
    CHECK_LT(begin, end);
    size_t sum = 0;
    for (size_t i = begin; i < end; ++i) sum += costs[i];
    CHECK_LE(sum, 1000);
    expected_begin = end;
  }
  CHECK_EQ(expected_begin, costs.size());
}

}  // namespace
