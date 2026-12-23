// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include <doctest/doctest.h>
#include <grpcpp/grpcpp.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "absl/functional/function_ref.h"
#include "compute/query_cache.h"
#include "compute/query_executor.h"
#include "core/config.h"
#include "core/types.h"
#include "index/index_factory.h"
#include "service/vectordb/collection_resolver.h"
#include "service/vectordb/request_checks.h"
#include "service/vectordb/vectordb_service.h"
#include "service/vectordb/write_path.h"
#include "storage/backup/backup_manager.h"
#include "storage/segment/segment_manager.h"
#include "support/grpc_server.h"
#include "support/held_index_builder.h"
#include "support/temp_dir.h"
#include "support/wait.h"
#include "support/write_gate.h"
#include "vectordb.grpc.pb.h"

namespace {

using namespace gvdb;

// ============================================================================
// Helpers
// ============================================================================

constexpr uint32_t kDim = 4;

// Builds a VectorWithId. An empty name means no metadata; a zero ttl means
// the vector never expires.
proto::VectorWithId MakeVector(uint64_t id, const std::vector<float>& values,
                               const std::string& name = "", uint32_t ttl_seconds = 0) {
  proto::VectorWithId v;
  v.set_id(id);
  v.mutable_vector()->set_dimension(static_cast<uint32_t>(values.size()));
  for (float f : values) v.mutable_vector()->add_values(f);
  if (!name.empty()) {
    (*v.mutable_metadata()->mutable_fields())["name"].set_string_value(name);
  }
  if (ttl_seconds > 0) v.set_ttl_seconds(ttl_seconds);
  return v;
}

// The same vector with a sparse vector that has the value 1 at `index`.
proto::VectorWithId WithSparse(proto::VectorWithId v, uint32_t index) {
  v.mutable_sparse_vector()->add_indices(index);
  v.mutable_sparse_vector()->add_values(1.0F);
  return v;
}

proto::Vector MakeQuery(const std::vector<float>& values) {
  proto::Vector q;
  q.set_dimension(static_cast<uint32_t>(values.size()));
  for (float f : values) q.add_values(f);
  return q;
}

// Returns the "name" metadata field of a fetched vector, or nullopt when the
// vector carries no such field.
std::optional<std::string> NameOf(const proto::VectorWithId& v) {
  if (!v.has_metadata()) return std::nullopt;
  auto it = v.metadata().fields().find("name");
  if (it == v.metadata().fields().end()) return std::nullopt;
  return it->second.string_value();
}

void CheckValues(const proto::Vector& actual, const std::vector<float>& expected) {
  REQUIRE_EQ(static_cast<size_t>(actual.values_size()), expected.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    CHECK(actual.values(static_cast<int>(i)) == doctest::Approx(expected[i]));
  }
}

// Result ids of a Search or RangeSearch response.
template <typename SearchResponse>
std::set<uint64_t> IdsOf(const SearchResponse& response) {
  std::set<uint64_t> ids;
  for (const auto& r : response.results()) ids.insert(r.id());
  return ids;
}

std::set<uint64_t> IdsOf(const proto::GetResponse& response) {
  std::set<uint64_t> ids;
  for (const auto& v : response.vectors()) ids.insert(v.id());
  return ids;
}

std::set<uint64_t> NotFoundOf(const proto::GetResponse& response) {
  return {response.not_found_ids().begin(), response.not_found_ids().end()};
}

int64_t EpochMillis() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

// A store that can refuse the changes of one segment, and that calls
// `on_change` before each change.
class RefusingSegmentStore : public storage::SegmentManager {
 public:
  using SegmentManager::SegmentManager;

  std::optional<core::SegmentId> refused;
  std::function<void()> on_change;

  absl::Status ChangeSegment(core::SegmentId id,
                             absl::FunctionRef<absl::Status(storage::Segment&)> change) override {
    if (on_change) on_change();
    if (id == refused) return absl::UnavailableError("injected write failure");
    return SegmentManager::ChangeSegment(id, change);
  }
};

// ============================================================================
// Test fixture: VectorDBService in local (single-node) mode
// ============================================================================

class ServiceWriteTest {
 public:
  // A null cache turns off the query cache.
  explicit ServiceWriteTest(size_t max_segment_bytes = storage::Segment::kMaxSegmentSize,
                            service::VectorDBServiceOptions options = {},
                            std::shared_ptr<compute::QueryCache> cache = nullptr) {
    index_factory_ = std::make_unique<index::IndexFactory>();
    segment_store_ = std::make_shared<RefusingSegmentStore>(test_dir_.str(), index_factory_.get(),
                                                            max_segment_bytes);
    query_executor_ =
        std::make_shared<compute::QueryExecutor>(*segment_store_, nullptr, std::move(cache));

    auto resolver = service::MakeLocalResolver(segment_store_);
    service_ = std::make_unique<service::VectorDBService>(segment_store_, query_executor_,
                                                          std::move(resolver), std::move(options));
  }

  ~ServiceWriteTest() {
    service_.reset();
    query_executor_.reset();
    segment_store_.reset();
    index_factory_.reset();
    // test_dir_ is the first member, so it removes the folder last.
  }

  // A num_shards of 0 takes the default shard count.
  void CreateCollection(
      const std::string& name, uint32_t dim = kDim,
      proto::CreateCollectionRequest::MetricType metric = proto::CreateCollectionRequest::L2,
      uint32_t num_shards = 0) {
    grpc::ServerContext ctx;
    proto::CreateCollectionRequest req;
    req.set_collection_name(name);
    req.set_dimension(dim);
    req.set_metric(metric);
    req.set_index_type(proto::CreateCollectionRequest::FLAT);
    req.set_num_shards(num_shards);
    proto::CreateCollectionResponse resp;
    auto status = service_->CreateCollection(&ctx, &req, &resp);
    INFO(status.error_message());
    REQUIRE(status.ok());
  }

  grpc::Status Insert(const std::string& name, const std::vector<proto::VectorWithId>& vectors,
                      proto::InsertResponse* resp) {
    grpc::ServerContext ctx;
    proto::InsertRequest req;
    req.set_collection_name(name);
    for (const auto& v : vectors) *req.add_vectors() = v;
    return service_->Insert(&ctx, &req, resp);
  }

  void InsertOk(const std::string& name, const std::vector<proto::VectorWithId>& vectors) {
    proto::InsertResponse resp;
    auto status = Insert(name, vectors, &resp);
    INFO(status.error_message());
    REQUIRE(status.ok());
    REQUIRE_EQ(resp.inserted_count(), vectors.size());
  }

  grpc::Status Upsert(const std::string& name, const std::vector<proto::VectorWithId>& vectors,
                      proto::UpsertResponse* resp) {
    grpc::ServerContext ctx;
    proto::UpsertRequest req;
    req.set_collection_name(name);
    for (const auto& v : vectors) *req.add_vectors() = v;
    return service_->Upsert(&ctx, &req, resp);
  }

  proto::GetResponse Get(const std::string& name, const std::vector<uint64_t>& ids) {
    grpc::ServerContext ctx;
    proto::GetRequest req;
    req.set_collection_name(name);
    for (uint64_t id : ids) req.add_ids(id);
    req.set_return_metadata(true);
    proto::GetResponse resp;
    auto status = service_->Get(&ctx, &req, &resp);
    INFO(status.error_message());
    REQUIRE(status.ok());
    return resp;
  }

  // Fetches one id that must exist.
  proto::VectorWithId GetOne(const std::string& name, uint64_t id) {
    auto resp = Get(name, {id});
    REQUIRE_EQ(resp.vectors_size(), 1);
    REQUIRE_EQ(resp.vectors(0).id(), id);
    return resp.vectors(0);
  }

  proto::SearchResponse Search(const std::string& name, const std::vector<float>& query,
                               uint32_t top_k, const std::string& filter = "") {
    grpc::ServerContext ctx;
    proto::SearchRequest req;
    req.set_collection_name(name);
    *req.mutable_query_vector() = MakeQuery(query);
    req.set_top_k(top_k);
    req.set_filter(filter);
    proto::SearchResponse resp;
    auto status = service_->Search(&ctx, &req, &resp);
    INFO(status.error_message());
    REQUIRE(status.ok());
    return resp;
  }

  // RangeSearch with metadata in the results.
  proto::RangeSearchResponse RangeSearch(const std::string& name, const std::vector<float>& query,
                                         float radius, const std::string& filter = "") {
    grpc::ServerContext ctx;
    proto::RangeSearchRequest req;
    req.set_collection_name(name);
    *req.mutable_query_vector() = MakeQuery(query);
    req.set_radius(radius);
    req.set_filter(filter);
    req.set_return_metadata(true);
    proto::RangeSearchResponse resp;
    auto status = service_->RangeSearch(&ctx, &req, &resp);
    INFO(status.error_message());
    REQUIRE(status.ok());
    return resp;
  }

  // The ids that have a value at `index` in their sparse vector.
  std::set<uint64_t> SparseSearch(const std::string& name, uint32_t index) {
    grpc::ServerContext ctx;
    proto::HybridSearchRequest req;
    req.set_collection_name(name);
    req.mutable_sparse_query()->add_indices(index);
    req.mutable_sparse_query()->add_values(1.0F);
    req.set_sparse_weight(1.0F);
    req.set_top_k(10);
    proto::HybridSearchResponse resp;
    auto status = service_->HybridSearch(&ctx, &req, &resp);
    INFO(status.error_message());
    REQUIRE(status.ok());
    std::set<uint64_t> ids;
    for (const auto& r : resp.results()) ids.insert(r.id());
    return ids;
  }

  uint64_t TotalCount(const std::string& name) {
    grpc::ServerContext ctx;
    proto::ListVectorsRequest req;
    req.set_collection_name(name);
    req.set_limit(1);
    proto::ListVectorsResponse resp;
    auto status = service_->ListVectors(&ctx, &req, &resp);
    INFO(status.error_message());
    REQUIRE(status.ok());
    return resp.total_count();
  }

  // The segment of the collection that holds the vector.
  std::shared_ptr<storage::Segment> SegmentOf(const std::string& name, uint64_t id) {
    grpc::ServerContext ctx;
    proto::ListCollectionsRequest req;
    proto::ListCollectionsResponse resp;
    REQUIRE(service_->ListCollections(&ctx, &req, &resp).ok());
    for (const auto& c : resp.collections()) {
      if (c.collection_name() != name) continue;
      for (const auto& segment_id :
           segment_store_->GetCollectionSegments(core::MakeCollectionId(c.collection_id()))) {
        auto segment = segment_store_->GetSegment(segment_id).value_or(nullptr);
        REQUIRE(segment != nullptr);
        if (!segment->HeldIds({id}).empty()) return segment;
      }
    }
    FAIL("no segment of '" << name << "' holds vector " << id);
    return nullptr;
  }

  // Seals the segment of the collection that holds the vector.
  void SealSegmentOf(const std::string& name, uint64_t id) {
    core::IndexConfig flat;
    flat.index_type = core::IndexType::FLAT;
    flat.dimension = kDim;
    flat.metric_type = core::MetricType::L2;
    REQUIRE(segment_store_->SealSegment(SegmentOf(name, id)->GetId(), flat).ok());
  }

  test::ScopedTempDir test_dir_{"gvdb_service_write_test"};
  std::unique_ptr<index::IndexFactory> index_factory_;
  std::shared_ptr<RefusingSegmentStore> segment_store_;
  std::shared_ptr<compute::QueryExecutor> query_executor_;
  std::unique_ptr<service::VectorDBService> service_;
};

// Same service, also served by a real in-process gRPC server on an
// ephemeral port, for the client-streaming RPC.
class ServiceWriteServerTest : public ServiceWriteTest {
 public:
  explicit ServiceWriteServerTest(size_t max_segment_bytes = storage::Segment::kMaxSegmentSize,
                                  service::VectorDBServiceOptions options = {},
                                  std::shared_ptr<compute::QueryCache> cache = nullptr)
      : ServiceWriteTest(max_segment_bytes, std::move(options), std::move(cache)) {
    REQUIRE(server_.ok());
    stub_ = proto::VectorDBService::NewStub(server_.NewChannel());
  }

  // Drops the stub, then shuts the server down before the base class
  // destroys the service.
  ~ServiceWriteServerTest() {
    stub_.reset();
    server_.Shutdown();
  }

  // Sends every message on one StreamInsert call and returns the final status.
  grpc::Status StreamInsert(const std::vector<proto::InsertRequest>& messages,
                            proto::InsertResponse* resp) {
    grpc::ClientContext ctx;
    ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
    auto writer = stub_->StreamInsert(&ctx, resp);
    for (const auto& msg : messages) {
      // A false return means the server already ended the call; Finish
      // reports why.
      if (!writer->Write(msg)) break;
    }
    writer->WritesDone();
    return writer->Finish();
  }

  // The base class is built first, so the service exists here.
  test::TestGrpcServer server_{service_.get()};
  std::unique_ptr<proto::VectorDBService::Stub> stub_;
};

// ============================================================================
// Upsert
// ============================================================================

TEST_CASE_FIXTURE(ServiceWriteTest, "UpsertInsertsNewIds") {
  CreateCollection("upsert_new");

  proto::UpsertResponse resp;
  auto status = Upsert("upsert_new",
                       {MakeVector(1, {1, 0, 0, 0}, "one"), MakeVector(2, {0, 1, 0, 0}, "two"),
                        MakeVector(3, {0, 0, 1, 0})},
                       &resp);
  INFO(status.error_message());
  REQUIRE(status.ok());
  CHECK_EQ(resp.upserted_count(), 3);
  CHECK_EQ(resp.inserted_count(), 3);
  CHECK_EQ(resp.updated_count(), 0);
  CHECK_FALSE(resp.message().empty());

  CHECK_EQ(TotalCount("upsert_new"), 3);

  auto one = GetOne("upsert_new", 1);
  CheckValues(one.vector(), {1, 0, 0, 0});
  CHECK_EQ(NameOf(one), std::optional<std::string>("one"));

  auto two = GetOne("upsert_new", 2);
  CheckValues(two.vector(), {0, 1, 0, 0});
  CHECK_EQ(NameOf(two), std::optional<std::string>("two"));

  auto three = GetOne("upsert_new", 3);
  CheckValues(three.vector(), {0, 0, 1, 0});
  CHECK_FALSE(NameOf(three).has_value());

  // Upserted vectors are searchable: exact match first, at distance 0.
  auto search = Search("upsert_new", {0, 1, 0, 0}, 10);
  REQUIRE_EQ(search.results_size(), 3);
  CHECK_EQ(search.results(0).id(), 2);
  CHECK(search.results(0).distance() == doctest::Approx(0.0f));
}

TEST_CASE_FIXTURE(ServiceWriteTest, "UpsertReplacesVectorAndMetadataOfExistingIds") {
  CreateCollection("upsert_replace");
  InsertOk("upsert_replace", {MakeVector(1, {0.1f, 0, 0, 0}, "original_1"),
                              MakeVector(2, {0.5f, 0, 0, 0}, "original_2"),
                              MakeVector(3, {1.0f, 0, 0, 0}, "original_3")});

  // Id 2 gets a new vector and new metadata; id 3 gets a new vector and no
  // metadata, which replaces (clears) its old metadata.
  proto::UpsertResponse resp;
  auto status =
      Upsert("upsert_replace",
             {MakeVector(2, {0.9f, 0, 0, 0}, "updated_2"), MakeVector(3, {0, 0, 0, 3.0f})}, &resp);
  INFO(status.error_message());
  REQUIRE(status.ok());
  CHECK_EQ(resp.upserted_count(), 2);
  CHECK_EQ(resp.inserted_count(), 0);
  CHECK_EQ(resp.updated_count(), 2);

  // Replacement, not a second copy.
  CHECK_EQ(TotalCount("upsert_replace"), 3);

  auto two = GetOne("upsert_replace", 2);
  CheckValues(two.vector(), {0.9f, 0, 0, 0});
  CHECK_EQ(NameOf(two), std::optional<std::string>("updated_2"));

  auto three = GetOne("upsert_replace", 3);
  CheckValues(three.vector(), {0, 0, 0, 3.0f});
  CHECK_FALSE(NameOf(three).has_value());

  // Id 1 is untouched.
  auto one = GetOne("upsert_replace", 1);
  CheckValues(one.vector(), {0.1f, 0, 0, 0});
  CHECK_EQ(NameOf(one), std::optional<std::string>("original_1"));

  // Search sees the new vector of id 2 and each id exactly once.
  auto search = Search("upsert_replace", {0.9f, 0, 0, 0}, 10);
  REQUIRE_EQ(search.results_size(), 3);
  CHECK_EQ(search.results(0).id(), 2);
  CHECK(search.results(0).distance() == doctest::Approx(0.0f));
  CHECK_EQ(IdsOf(search), std::set<uint64_t>{1, 2, 3});
}

TEST_CASE_FIXTURE(ServiceWriteTest, "UpsertMixedBatchInsertsAndUpdates") {
  CreateCollection("upsert_mixed");
  InsertOk("upsert_mixed", {MakeVector(1, {0.1f, 0, 0, 0}, "original_1"),
                            MakeVector(2, {0.5f, 0, 0, 0}, "original_2"),
                            MakeVector(3, {1.0f, 0, 0, 0}, "original_3")});

  // Update id 2, insert id 4.
  proto::UpsertResponse resp;
  auto status =
      Upsert("upsert_mixed",
             {MakeVector(2, {0.9f, 0, 0, 0}, "updated_2"), MakeVector(4, {2.0f, 0, 0, 0}, "new_4")},
             &resp);
  INFO(status.error_message());
  REQUIRE(status.ok());
  CHECK_EQ(resp.upserted_count(), 2);
  CHECK_EQ(resp.inserted_count(), 1);
  CHECK_EQ(resp.updated_count(), 1);

  CHECK_EQ(TotalCount("upsert_mixed"), 4);

  auto two = GetOne("upsert_mixed", 2);
  CheckValues(two.vector(), {0.9f, 0, 0, 0});
  CHECK_EQ(NameOf(two), std::optional<std::string>("updated_2"));

  auto four = GetOne("upsert_mixed", 4);
  CheckValues(four.vector(), {2.0f, 0, 0, 0});
  CHECK_EQ(NameOf(four), std::optional<std::string>("new_4"));

  // RangeSearch sees one copy of the replaced id, at its new vector, and
  // filters on the metadata that the upsert wrote.
  const std::vector<float> origin = {0, 0, 0, 0};
  {
    auto range = RangeSearch("upsert_mixed", origin, 100.0f);
    CHECK_EQ(range.results_size(), 4);
    CHECK_EQ(IdsOf(range), std::set<uint64_t>{1, 2, 3, 4});

    auto updated = RangeSearch("upsert_mixed", origin, 100.0f, "name = 'updated_2'");
    REQUIRE_EQ(updated.results_size(), 1);
    CHECK_EQ(updated.results(0).id(), 2);
    CHECK(updated.results(0).distance() == doctest::Approx(0.9f));
    REQUIRE(updated.results(0).has_metadata());
    CHECK_EQ(updated.results(0).metadata().fields().at("name").string_value(), "updated_2");

    CHECK_EQ(RangeSearch("upsert_mixed", origin, 100.0f, "name = 'original_2'").results_size(), 0);
  }

  // A filtered Search, which reads the scalar indexes that the upsert
  // updated, agrees.
  {
    auto updated = Search("upsert_mixed", {0.9f, 0, 0, 0}, 10, "name = 'updated_2'");
    REQUIRE_EQ(updated.results_size(), 1);
    CHECK_EQ(updated.results(0).id(), 2);
    CHECK(updated.results(0).distance() == doctest::Approx(0.0f));

    CHECK_EQ(Search("upsert_mixed", {0.9f, 0, 0, 0}, 10, "name = 'original_2'").results_size(), 0);
  }

  // A second mixed batch: one existing id and one far-away new id.
  proto::UpsertResponse resp2;
  status = Upsert("upsert_mixed", {MakeVector(1, {0, 1, 0, 0}), MakeVector(99999, {0, 0, 1, 0})},
                  &resp2);
  INFO(status.error_message());
  REQUIRE(status.ok());
  CHECK_EQ(resp2.upserted_count(), 2);
  CHECK_EQ(resp2.inserted_count(), 1);
  CHECK_EQ(resp2.updated_count(), 1);
  CHECK_EQ(TotalCount("upsert_mixed"), 5);

  auto all = Get("upsert_mixed", {1, 2, 3, 4, 99999});
  CHECK_EQ(IdsOf(all), std::set<uint64_t>{1, 2, 3, 4, 99999});
  CHECK_EQ(all.not_found_ids_size(), 0);

  // Id 1 was replaced without metadata, so no filter matches its old name.
  CHECK_EQ(Search("upsert_mixed", {0, 1, 0, 0}, 10, "name = 'original_1'").results_size(), 0);
  CHECK_EQ(RangeSearch("upsert_mixed", origin, 100.0f, "name = 'original_1'").results_size(), 0);
}

TEST_CASE_FIXTURE(ServiceWriteTest, "UpsertRejectsInvalidRequests") {
  CreateCollection("upsert_invalid");
  InsertOk("upsert_invalid", {MakeVector(1, {1, 0, 0, 0}, "original_1")});

  SUBCASE("dimension mismatch rejects the whole batch") {
    // The first vector is valid; the second has 3 values in a 4-dim
    // collection. Nothing may be written.
    proto::UpsertResponse resp;
    auto status =
        Upsert("upsert_invalid",
               {MakeVector(1, {0, 0, 0, 9}, "changed_1"), MakeVector(2, {1, 2, 3})}, &resp);
    CHECK_FALSE(status.ok());
    CHECK_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);

    CHECK_EQ(TotalCount("upsert_invalid"), 1);
    auto one = GetOne("upsert_invalid", 1);
    CheckValues(one.vector(), {1, 0, 0, 0});
    CHECK_EQ(NameOf(one), std::optional<std::string>("original_1"));
  }

  SUBCASE("declared dimension disagrees with the value count") {
    auto bad = MakeVector(2, {1, 2, 3, 4});
    bad.mutable_vector()->set_dimension(5);
    proto::UpsertResponse resp;
    auto status = Upsert("upsert_invalid", {bad}, &resp);
    CHECK_FALSE(status.ok());
    CHECK_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
    CHECK_EQ(TotalCount("upsert_invalid"), 1);
  }

  SUBCASE("metadata key or sparse vector that is not valid") {
    // Vector 1 is valid. Vector 2 is not, so nothing may be written.
    auto bad_key = MakeVector(2, {1, 2, 3, 4});
    (*bad_key.mutable_metadata()->mutable_fields())["not-a-key"].set_int_value(1);
    auto bad_sparse = MakeVector(2, {1, 2, 3, 4});
    bad_sparse.mutable_sparse_vector()->add_indices(3);  // an index without a value
    for (const auto& bad : {bad_key, bad_sparse}) {
      proto::UpsertResponse resp;
      auto status =
          Upsert("upsert_invalid", {MakeVector(1, {0, 0, 0, 9}, "changed_1"), bad}, &resp);
      CHECK_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
      CHECK_EQ(TotalCount("upsert_invalid"), 1);
      CHECK_EQ(NameOf(GetOne("upsert_invalid", 1)), "original_1");
    }
  }

  SUBCASE("empty vector list") {
    proto::UpsertResponse resp;
    auto status = Upsert("upsert_invalid", {}, &resp);
    CHECK_FALSE(status.ok());
    CHECK_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
  }

  SUBCASE("empty collection name") {
    proto::UpsertResponse resp;
    auto status = Upsert("", {MakeVector(2, {1, 2, 3, 4})}, &resp);
    CHECK_FALSE(status.ok());
    CHECK_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
  }

  SUBCASE("unknown collection") {
    proto::UpsertResponse resp;
    auto status = Upsert("no_such_collection", {MakeVector(2, {1, 2, 3, 4})}, &resp);
    CHECK_FALSE(status.ok());
    CHECK_EQ(status.error_code(), grpc::StatusCode::NOT_FOUND);
  }
}

TEST_CASE_FIXTURE(ServiceWriteTest, "An upsert replaces a vector in the segment that holds it") {
  // Each shard has its own segment, and an insert writes to the newest one.
  CreateCollection("upsert_shards", kDim, proto::CreateCollectionRequest::L2, 3);
  InsertOk("upsert_shards",
           {MakeVector(1, {1, 0, 0, 0}, "old"), MakeVector(2, {0, 1, 0, 0}, "old")});

  proto::UpsertResponse resp;
  auto status = Upsert("upsert_shards", {MakeVector(1, {0, 0, 1, 0}, "new")}, &resp);
  INFO(status.error_message());
  REQUIRE(status.ok());
  CHECK_EQ(resp.updated_count(), 1);
  CHECK_EQ(resp.inserted_count(), 0);
  CHECK_EQ(TotalCount("upsert_shards"), 2);

  auto one = GetOne("upsert_shards", 1);
  CheckValues(one.vector(), {0, 0, 1, 0});
  CHECK_EQ(NameOf(one), "new");
  CHECK_EQ(RangeSearch("upsert_shards", {0, 0, 0, 0}, 100.0f).results_size(), 2);
}

TEST_CASE_FIXTURE(ServiceWriteTest, "An upsert writes the sparse vectors of the request") {
  CreateCollection("upsert_sparse");
  InsertOk("upsert_sparse", {WithSparse(MakeVector(1, {1, 0, 0, 0}), 3)});
  REQUIRE_EQ(SparseSearch("upsert_sparse", 3), std::set<uint64_t>{1});

  // Vector 1 gets another sparse vector, and vector 2 is new.
  proto::UpsertResponse resp;
  auto status = Upsert(
      "upsert_sparse",
      {WithSparse(MakeVector(1, {1, 0, 0, 0}), 5), WithSparse(MakeVector(2, {0, 1, 0, 0}), 5)},
      &resp);
  INFO(status.error_message());
  REQUIRE(status.ok());
  CHECK_EQ(SparseSearch("upsert_sparse", 5), std::set<uint64_t>{1, 2});
  CHECK_EQ(SparseSearch("upsert_sparse", 3), std::set<uint64_t>{});

  // An upsert replaces the whole vector, so without a sparse vector in the
  // request the old one goes away.
  status = Upsert("upsert_sparse", {MakeVector(1, {1, 0, 0, 0})}, &resp);
  INFO(status.error_message());
  REQUIRE(status.ok());
  CHECK_EQ(SparseSearch("upsert_sparse", 5), std::set<uint64_t>{2});
}

TEST_CASE_FIXTURE(ServiceWriteTest, "An upsert replaces a vector in a sealed segment") {
  CreateCollection("upsert_sealed");
  InsertOk("upsert_sealed", {MakeVector(1, {1, 0, 0, 0}, "old")});
  SealSegmentOf("upsert_sealed", 1);
  InsertOk("upsert_sealed", {MakeVector(2, {0, 1, 0, 0}, "old")});

  // Vector 2 is in a segment that accepts writes, and vector 3 is new.
  proto::UpsertResponse resp;
  const auto status =
      Upsert("upsert_sealed",
             {MakeVector(2, {0, 0, 1, 0}, "new"), MakeVector(3, {0, 0, 0, 1}, "new"),
              MakeVector(1, {0, 0, 1, 1}, "new")},
             &resp);
  INFO(status.error_message());
  REQUIRE(status.ok());
  CHECK_EQ(resp.updated_count(), 2);
  CHECK_EQ(resp.inserted_count(), 1);
  CHECK_EQ(TotalCount("upsert_sealed"), 3);
  for (const uint64_t id : {1, 2, 3}) CHECK_EQ(NameOf(GetOne("upsert_sealed", id)), "new");
  CheckValues(GetOne("upsert_sealed", 1).vector(), {0, 0, 1, 1});
}

// An expired vector does not exist for a client, so it does not stop an
// upsert, and its old metadata does not come back.
TEST_CASE_FIXTURE(ServiceWriteTest, "An upsert ignores an expired vector in a sealed segment") {
  CreateCollection("upsert_expired");
  InsertOk("upsert_expired", {MakeVector(2, {0, 1, 0, 0}, "old")});
  REQUIRE(SegmentOf("upsert_expired", 2)
              ->AddVectorsWithMetadata({core::Vector(std::vector<float>{1, 0, 0, 0})},
                                       {core::MakeVectorId(1)},
                                       {{{"name", core::MetadataValue(std::string("old"))}}},
                                       /*expiry_entries=*/{{1, 1}})
              .ok());
  SealSegmentOf("upsert_expired", 2);

  proto::UpsertResponse resp;
  auto status = Upsert("upsert_expired", {MakeVector(1, {0, 0, 1, 1}, "new")}, &resp);
  INFO(status.error_message());
  REQUIRE(status.ok());
  CHECK_EQ(resp.inserted_count(), 1);
  CHECK_EQ(resp.updated_count(), 0);
  auto range = RangeSearch("upsert_expired", {0, 0, 0, 0}, 100.0f);
  CHECK_EQ(range.results_size(), 2);
  CHECK_EQ(NameOf(GetOne("upsert_expired", 1)), "new");
}

// Segments of 64 bytes, for four vectors of dimension 4. A full segment stays
// in the growing state, because this store has no seal callback.
class SmallSegmentUpsertTest : public ServiceWriteTest {
 public:
  SmallSegmentUpsertTest() : ServiceWriteTest(64) {}
};

TEST_CASE_FIXTURE(SmallSegmentUpsertTest, "An upsert continues in new segments") {
  CreateCollection("upsert_full");
  std::vector<proto::VectorWithId> vectors;
  for (uint64_t id = 1; id <= 10; ++id) {
    vectors.push_back(MakeVector(id, {static_cast<float>(id), 0, 0, 0}));
  }
  proto::UpsertResponse resp;
  auto status = Upsert("upsert_full", vectors, &resp);
  INFO(status.error_message());
  REQUIRE(status.ok());
  CHECK_EQ(resp.inserted_count(), 10);
  CHECK_EQ(resp.updated_count(), 0);
  CHECK_EQ(TotalCount("upsert_full"), 10);
  CHECK_EQ(segment_store_->GetSegmentCount(), 3);

  // The same upsert again replaces each vector, also in the full segments.
  for (auto& v : vectors) v.mutable_vector()->set_values(1, 5);
  status = Upsert("upsert_full", vectors, &resp);
  INFO(status.error_message());
  REQUIRE(status.ok());
  CHECK_EQ(resp.inserted_count(), 0);
  CHECK_EQ(resp.updated_count(), 10);
  CHECK_EQ(TotalCount("upsert_full"), 10);
  CHECK_EQ(segment_store_->GetSegmentCount(), 3);
  for (uint64_t id = 1; id <= 10; ++id) {
    CheckValues(GetOne("upsert_full", id).vector(), {static_cast<float>(id), 5, 0, 0});
  }
}

TEST_CASE_FIXTURE(SmallSegmentUpsertTest, "Each segment has the vectors of one shard") {
  constexpr uint32_t kShards = 3;
  CreateCollection("sharded", kDim, proto::CreateCollectionRequest::L2, kShards);
  std::vector<proto::VectorWithId> vectors;
  for (uint64_t id = 1; id <= 30; ++id) {
    vectors.push_back(MakeVector(id, {static_cast<float>(id), 0, 0, 0}));
  }
  SUBCASE("insert") { InsertOk("sharded", vectors); }
  SUBCASE("upsert") {
    proto::UpsertResponse response;
    REQUIRE(Upsert("sharded", vectors, &response).ok());
    CHECK_EQ(response.inserted_count(), 30);
  }

  // Each shard has 10 vectors, and a segment has room for four.
  const auto collection = core::MakeCollectionId(1);
  for (uint32_t shard = 0; shard < kShards; ++shard) {
    CAPTURE(shard);
    const auto segments = segment_store_->GetShardSegments(collection, shard);
    CHECK_EQ(segments.size(), 3);
    size_t count = 0;
    for (const auto segment : segments) {
      for (const auto id : segment_store_->GetSegment(segment).value()->GetAllVectorIds()) {
        CHECK_EQ(core::ShardIndexForVector(core::ToUInt64(id), kShards), shard);
        ++count;
      }
    }
    CHECK_EQ(count, 10);
  }
}

TEST_CASE_FIXTURE(ServiceWriteTest, "A collection has at most 1000 shards") {
  const auto create = [&](const std::string& name, uint32_t num_shards) {
    grpc::ServerContext context;
    proto::CreateCollectionRequest request;
    request.set_collection_name(name);
    request.set_dimension(kDim);
    request.set_metric(proto::CreateCollectionRequest::L2);
    request.set_num_shards(num_shards);
    proto::CreateCollectionResponse response;
    return service_->CreateCollection(&context, &request, &response).error_code();
  };
  CHECK_EQ(create("too_many", 1001), grpc::StatusCode::INVALID_ARGUMENT);
  CHECK_EQ(create("most", 1000), grpc::StatusCode::OK);
  // The segment IDs of the next collection start after the last shard.
  CHECK_EQ(create("next", 1), grpc::StatusCode::OK);
}

TEST_CASE_FIXTURE(SmallSegmentUpsertTest, "The last entry of an id wins in an upsert") {
  CreateCollection("upsert_twice");
  // The two entries of id 1 are too far apart to go to one segment.
  std::vector<proto::VectorWithId> vectors = {MakeVector(1, {1, 0, 0, 0}, "first", 3600)};
  for (uint64_t id = 2; id <= 6; ++id) vectors.push_back(MakeVector(id, {0, 1, 0, 0}));
  vectors.push_back(MakeVector(1, {0, 0, 0, 1}, "last"));

  proto::UpsertResponse resp;
  auto status = Upsert("upsert_twice", vectors, &resp);
  INFO(status.error_message());
  REQUIRE(status.ok());
  CHECK_EQ(resp.upserted_count(), 7);
  CHECK_EQ(resp.inserted_count(), 6);
  CHECK_EQ(resp.updated_count(), 1);
  CHECK_EQ(TotalCount("upsert_twice"), 6);
  auto one = GetOne("upsert_twice", 1);
  CheckValues(one.vector(), {0, 0, 0, 1});
  CHECK_EQ(NameOf(one), "last");
}

TEST_CASE_FIXTURE(SmallSegmentUpsertTest, "Parallel upserts of the same ids add one copy") {
  CreateCollection("upsert_parallel");
  std::vector<proto::VectorWithId> vectors;
  for (uint64_t id = 1; id <= 40; ++id) vectors.push_back(MakeVector(id, {1, 0, 0, 0}));

  std::atomic<int> failed{0};
  std::vector<std::thread> writers;
  writers.reserve(8);
  for (int i = 0; i < 8; ++i) {
    writers.emplace_back([&] {
      proto::UpsertResponse resp;
      if (!Upsert("upsert_parallel", vectors, &resp).ok()) ++failed;
    });
  }
  for (auto& writer : writers) writer.join();
  CHECK_EQ(failed.load(), 0);
  CHECK_EQ(TotalCount("upsert_parallel"), 40);
}

// ============================================================================
// TTL (Insert and Upsert with ttl_seconds)
// ============================================================================
//
// ttl_seconds is whole seconds and the server stores expiry as
// "insert second + ttl", with a vector expired once the wall-clock second
// reaches that value. So ttl_seconds = 1 expires at the next second
// boundary, 0 to 1 s after the write. The API has no finer unit and no
// injectable clock, so this one test waits for real time to pass, about
// 1.5 s at most: up to 0.5 s to start early in a second (so the "still
// visible" checks have at least 0.5 s of margin) and up to 1 s for the
// boundary. Both waits poll with WaitFor, whose timeout only stops a broken
// run.

TEST_CASE_FIXTURE(ServiceWriteTest, "TtlVectorsExpireFromGetAndSearch") {
  const std::string coll = "ttl_coll";
  CreateCollection(coll);
  // Every vector of this collection has a TTL, so it ends up empty.
  const std::string ttl_only = "ttl_only_coll";
  CreateCollection(ttl_only);

  // Permanent vectors (no TTL).
  InsertOk(coll, {MakeVector(100, {100, 0, 0, 1}), MakeVector(101, {101, 0, 0, 1}),
                  MakeVector(102, {102, 0, 0, 1}), MakeVector(103, {103, 0, 0, 1}),
                  MakeVector(104, {104, 0, 0, 1})});
  // Wait until the wall clock is in the first half of a second.
  REQUIRE(test::WaitFor([] { return EpochMillis() % 1000 < 500; }));
  const auto ttl_start = std::chrono::steady_clock::now();

  // Insert with TTL: ids 1-5 in a dense-only batch, ids 6 and 8 with
  // metadata (the metadata write path also carries expiry).
  InsertOk(coll, {MakeVector(1, {1, 0, 0, 1}, "", 1), MakeVector(2, {2, 0, 0, 1}, "", 1),
                  MakeVector(3, {3, 0, 0, 1}, "", 1), MakeVector(4, {4, 0, 0, 1}, "", 1),
                  MakeVector(5, {5, 0, 0, 1}, "", 1)});
  InsertOk(coll,
           {MakeVector(6, {6, 0, 0, 1}, "ttl_6", 1), MakeVector(8, {8, 0, 0, 1}, "ttl_8", 1)});
  InsertOk(ttl_only, {MakeVector(1, {1, 0, 0, 1}, "", 1), MakeVector(2, {2, 0, 0, 1}, "", 1),
                      MakeVector(3, {3, 0, 0, 1}, "", 1)});
  InsertOk(ttl_only, {MakeVector(4, {4, 0, 0, 1}, "ttl_only_4", 1)});
  const std::vector<uint64_t> ttl_only_ids = {1, 2, 3, 4};
  const std::set<uint64_t> ttl_only_set(ttl_only_ids.begin(), ttl_only_ids.end());

  // Upsert with TTL: id 7 is new, id 100 was permanent and now gets a TTL.
  // Id 6 is replaced without a TTL, so it no longer expires.
  {
    proto::UpsertResponse resp;
    auto status =
        Upsert(coll,
               {MakeVector(7, {7, 0, 0, 1}, "", 1), MakeVector(100, {100, 0, 0, 2}, "", 1),
                MakeVector(6, {6, 0, 0, 2}, "permanent_6")},
               &resp);
    INFO(status.error_message());
    REQUIRE(status.ok());
    CHECK_EQ(resp.inserted_count(), 1);
    CHECK_EQ(resp.updated_count(), 2);
  }

  const std::vector<uint64_t> all_ids = {1, 2, 3, 4, 5, 6, 7, 8, 100, 101, 102, 103, 104};
  const std::set<uint64_t> expiring = {1, 2, 3, 4, 5, 7, 8, 100};
  const std::set<uint64_t> permanent = {6, 101, 102, 103, 104};

  // Before expiry: everything is visible to Get and Search.
  {
    auto got = Get(coll, all_ids);
    CHECK_EQ(IdsOf(got), std::set<uint64_t>(all_ids.begin(), all_ids.end()));
    CHECK_EQ(got.not_found_ids_size(), 0);

    auto search = Search(coll, {0, 0, 0, 1}, 20);
    CHECK_EQ(IdsOf(search), std::set<uint64_t>(all_ids.begin(), all_ids.end()));

    CHECK_EQ(IdsOf(Get(ttl_only, ttl_only_ids)), ttl_only_set);
    CHECK_EQ(IdsOf(Search(ttl_only, {0, 0, 0, 1}, 20)), ttl_only_set);
  }
  // INFO evaluates lazily, so take the time now.
  const auto visible_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                              std::chrono::steady_clock::now() - ttl_start)
                              .count();
  INFO("visibility checks finished " << visible_ms << " ms after the TTL writes started");

  // Poll until every TTL vector of both collections is gone from Get.
  const std::vector<uint64_t> expiring_ids(expiring.begin(), expiring.end());
  REQUIRE(test::WaitFor([&] {
    return Get(coll, expiring_ids).vectors_size() == 0 &&
           Get(ttl_only, ttl_only_ids).vectors_size() == 0;
  }));

  // After expiry: Get reports TTL ids as not found and keeps the rest.
  auto got = Get(coll, all_ids);
  CHECK_EQ(IdsOf(got), permanent);
  CHECK_EQ(NotFoundOf(got), expiring);
  auto six = GetOne(coll, 6);
  CheckValues(six.vector(), {6, 0, 0, 2});
  CHECK_EQ(NameOf(six), std::optional<std::string>("permanent_6"));

  // Search (different query than before) returns only the permanent ids.
  auto search = Search(coll, {50, 0, 0, 1}, 20);
  CHECK_EQ(IdsOf(search), permanent);

  // In the collection where every vector expired, Search is OK and empty,
  // and Get reports every id as not found.
  CHECK_EQ(Search(ttl_only, {50, 0, 0, 1}, 20).results_size(), 0);
  auto ttl_only_got = Get(ttl_only, ttl_only_ids);
  CHECK_EQ(ttl_only_got.vectors_size(), 0);
  CHECK_EQ(NotFoundOf(ttl_only_got), ttl_only_set);
}

// ============================================================================
// StreamInsert over a real gRPC server
// ============================================================================

constexpr uint32_t kStreamDim = 8;

// Deterministic, distinct vector for an id.
std::vector<float> StreamVector(uint64_t id) {
  std::vector<float> v(kStreamDim);
  for (uint32_t d = 0; d < kStreamDim; ++d) {
    v[d] = static_cast<float>((id * 31 + uint64_t{d} * 17) % 97) / 10.0f +
           static_cast<float>(d == id % kStreamDim) * 5.0f;
  }
  return v;
}

proto::InsertRequest StreamMessage(const std::string& coll, uint64_t first_id, uint64_t count,
                                   bool with_metadata) {
  proto::InsertRequest req;
  req.set_collection_name(coll);
  for (uint64_t id = first_id; id < first_id + count; ++id) {
    *req.add_vectors() =
        MakeVector(id, StreamVector(id), with_metadata ? "item_" + std::to_string(id) : "");
  }
  return req;
}

TEST_CASE_FIXTURE(ServiceWriteServerTest, "StreamInsertWritesEveryMessage") {
  const std::string coll = "stream_coll";
  CreateCollection(coll, kStreamDim);

  // 200 vectors in 4 messages of 50 (as the SDK batches them); the second
  // and fourth messages carry metadata.
  std::vector<proto::InsertRequest> messages = {
      StreamMessage(coll, 1, 50, false),
      StreamMessage(coll, 51, 50, true),
      StreamMessage(coll, 101, 50, false),
      StreamMessage(coll, 151, 50, true),
  };

  proto::InsertResponse resp;
  auto status = StreamInsert(messages, &resp);
  INFO(status.error_message());
  REQUIRE(status.ok());
  CHECK_EQ(resp.inserted_count(), 200);
  CHECK_FALSE(resp.message().empty());

  CHECK_EQ(TotalCount(coll), 200);

  // Spot-check vectors from every message, with metadata where it was sent.
  auto got = Get(coll, {1, 50, 51, 100, 101, 150, 151, 200});
  REQUIRE_EQ(got.vectors_size(), 8);
  CHECK_EQ(got.not_found_ids_size(), 0);
  for (const auto& v : got.vectors()) {
    INFO("id " << v.id());
    CheckValues(v.vector(), StreamVector(v.id()));
    const bool has_meta = (v.id() >= 51 && v.id() <= 100) || v.id() >= 151;
    if (has_meta) {
      CHECK_EQ(NameOf(v), std::optional<std::string>("item_" + std::to_string(v.id())));
    } else {
      CHECK_FALSE(NameOf(v).has_value());
    }
  }

  // Streamed vectors are searchable: an exact query finds its id first at
  // distance 0, results are sorted by distance, top_k is honored.
  for (uint64_t id : {7u, 77u, 137u, 199u}) {
    INFO("query id " << id);
    auto search = Search(coll, StreamVector(id), 10);
    REQUIRE_EQ(search.results_size(), 10);
    CHECK_EQ(search.results(0).id(), id);
    CHECK(search.results(0).distance() == doctest::Approx(0.0f));
    for (int i = 1; i < search.results_size(); ++i) {
      CHECK_GE(search.results(i).distance(), search.results(i - 1).distance());
    }
  }
}

TEST_CASE_FIXTURE(ServiceWriteServerTest, "StreamInsertRejectsDimensionMismatch") {
  const std::string coll = "stream_bad_dim";
  CreateCollection(coll, kStreamDim);

  proto::InsertRequest bad;
  bad.set_collection_name(coll);
  *bad.add_vectors() = MakeVector(1000, {1, 2, 3});

  proto::InsertResponse resp;
  auto status = StreamInsert({StreamMessage(coll, 1, 10, false), bad}, &resp);
  CHECK_FALSE(status.ok());
  CHECK_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);

  // The bad vector was never stored.
  auto got = Get(coll, {1000});
  CHECK_EQ(got.vectors_size(), 0);
}

// ============================================================================
// Zero vectors in COSINE collections
// ============================================================================

TEST_CASE_FIXTURE(ServiceWriteServerTest, "CosineCollectionsRejectZeroVectors") {
  const std::string coll = "cosine_zero";
  CreateCollection(coll, kDim, proto::CreateCollectionRequest::COSINE);
  InsertOk(coll, {MakeVector(1, {1, 0, 0, 0}), MakeVector(2, {0, 1, 0, 0})});

  const std::vector<float> zero(kDim, 0.0F);
  // Shorter than the smallest norm that has a direction (1e-8).
  const std::vector<float> tiny(kDim, 1e-10F);
  const auto check_invalid = [](const grpc::Status& status) {
    INFO(status.error_message());
    CHECK_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
  };

  for (const auto& bad : {zero, tiny}) {
    CAPTURE(bad[0]);

    SUBCASE("Insert stores nothing of a batch with a zero vector") {
      proto::InsertResponse resp;
      check_invalid(Insert(coll, {MakeVector(10, {0, 0, 1, 0}), MakeVector(11, bad)}, &resp));
      CHECK(IdsOf(Get(coll, {10, 11})).empty());
    }

    SUBCASE("Upsert stores nothing of a batch with a zero vector") {
      proto::UpsertResponse resp;
      check_invalid(Upsert(coll, {MakeVector(1, {0, 0, 1, 0}), MakeVector(12, bad)}, &resp));
      CHECK(IdsOf(Get(coll, {12})).empty());
      // Vector 1 keeps its old value.
      CheckValues(GetOne(coll, 1).vector(), {1, 0, 0, 0});
    }

    SUBCASE("StreamInsert") {
      proto::InsertRequest message;
      message.set_collection_name(coll);
      *message.add_vectors() = MakeVector(13, bad);
      proto::InsertResponse resp;
      check_invalid(StreamInsert({message}, &resp));
      CHECK(IdsOf(Get(coll, {13})).empty());
    }

    SUBCASE("Search, RangeSearch and HybridSearch with a zero query") {
      grpc::ServerContext ctx;
      proto::SearchRequest search;
      search.set_collection_name(coll);
      *search.mutable_query_vector() = MakeQuery(bad);
      search.set_top_k(2);
      proto::SearchResponse search_resp;
      check_invalid(service_->Search(&ctx, &search, &search_resp));

      proto::RangeSearchRequest range;
      range.set_collection_name(coll);
      *range.mutable_query_vector() = MakeQuery(bad);
      range.set_radius(1.5F);
      proto::RangeSearchResponse range_resp;
      check_invalid(service_->RangeSearch(&ctx, &range, &range_resp));

      proto::HybridSearchRequest hybrid;
      hybrid.set_collection_name(coll);
      *hybrid.mutable_query_vector() = MakeQuery(bad);
      hybrid.set_top_k(2);
      proto::HybridSearchResponse hybrid_resp;
      check_invalid(service_->HybridSearch(&ctx, &hybrid, &hybrid_resp));
    }
  }
}

TEST_CASE_FIXTURE(ServiceWriteTest, "L2CollectionsAcceptZeroVectors") {
  const std::string coll = "l2_zero";
  CreateCollection(coll);
  InsertOk(coll, {MakeVector(1, {0, 0, 0, 0}), MakeVector(2, {3, 4, 0, 0})});

  auto resp = Search(coll, {0, 0, 0, 0}, 2);
  REQUIRE_EQ(resp.results_size(), 2);
  CHECK_EQ(resp.results(0).id(), 1);
  CHECK(resp.results(0).distance() == doctest::Approx(0.0F));
  CHECK(resp.results(1).distance() == doctest::Approx(5.0F));
}

// StreamInsert writes each message like an Insert request: with sparse
// vectors and TTL, with the batch limit, the batch split and the write gate.
// A vector of a batch can come without metadata, before or after vectors
// with metadata, and with or without a sparse vector.
TEST_CASE_FIXTURE(ServiceWriteTest, "An insert takes vectors without metadata in any order") {
  CreateCollection("mixed_metadata");
  auto sparse = [](proto::VectorWithId vector, uint32_t index) {
    vector.mutable_sparse_vector()->add_indices(index);
    vector.mutable_sparse_vector()->add_values(1.0F);
    return vector;
  };

  SUBCASE("Dense vectors") {
    InsertOk("mixed_metadata", {MakeVector(1, {1, 0, 0, 0}), MakeVector(2, {0, 1, 0, 0}, "two"),
                                MakeVector(3, {0, 0, 1, 0})});
  }
  SUBCASE("Sparse vectors") {
    InsertOk("mixed_metadata",
             {sparse(MakeVector(1, {1, 0, 0, 0}), 1), sparse(MakeVector(2, {0, 1, 0, 0}, "two"), 2),
              sparse(MakeVector(3, {0, 0, 1, 0}), 3)});
  }

  auto resp = Get("mixed_metadata", {1, 2, 3});
  REQUIRE_EQ(resp.vectors_size(), 3);
  for (const auto& v : resp.vectors()) {
    CAPTURE(v.id());
    CHECK_EQ(NameOf(v), v.id() == 2 ? std::optional<std::string>("two") : std::nullopt);
  }
}

TEST_CASE_FIXTURE(ServiceWriteTest, "An insert of sparse vectors needs no metadata") {
  CreateCollection("sparse_no_metadata");
  std::vector<proto::VectorWithId> vectors;
  for (uint64_t id = 1; id <= 3; ++id) {
    vectors.push_back(
        WithSparse(MakeVector(id, {static_cast<float>(id), 0, 0, 0}), static_cast<uint32_t>(id)));
  }
  InsertOk("sparse_no_metadata", vectors);
  CHECK_EQ(TotalCount("sparse_no_metadata"), 3);
}

TEST_CASE_FIXTURE(ServiceWriteServerTest, "StreamInsertWritesSparseVectorsAndTtl") {
  const std::string coll = "stream_sparse_ttl";
  CreateCollection(coll);

  proto::InsertRequest message;
  message.set_collection_name(coll);
  *message.add_vectors() = WithSparse(MakeVector(1, {1, 0, 0, 0}, "one", 1), 3);
  *message.add_vectors() = MakeVector(2, {2, 0, 0, 0}, "two");

  proto::InsertResponse resp;
  auto status = StreamInsert({message}, &resp);
  INFO(status.error_message());
  REQUIRE(status.ok());
  CHECK_EQ(resp.inserted_count(), 2);

  // A sparse-only hybrid search finds the vector by its sparse vector.
  CHECK_EQ(SparseSearch(coll, 3), std::set<uint64_t>{1});

  // Only the vector with ttl_seconds expires. A ttl of 1 second expires at
  // the next wall-clock second, so the wait is at most 2 seconds.
  REQUIRE(test::WaitFor([&] { return Get(coll, {1}).vectors_size() == 0; }));
  CHECK_EQ(Get(coll, {2}).vectors_size(), 1);
}

TEST_CASE_FIXTURE(ServiceWriteServerTest, "StreamInsertChecksEveryMessageLikeInsert") {
  const std::string coll = "stream_checks";
  const std::string other = "stream_checks_other";
  CreateCollection(coll);
  CreateCollection(other);
  proto::InsertResponse resp;

  SUBCASE("a message over the batch limit") {
    proto::InsertRequest big;
    big.set_collection_name(coll);
    for (uint64_t id = 1; id <= service::kMaxInsertBatch + 1; ++id) {
      *big.add_vectors() = MakeVector(id, {static_cast<float>(id), 0, 0, 0});
    }
    CHECK_EQ(StreamInsert({big}, &resp).error_code(), grpc::StatusCode::INVALID_ARGUMENT);
    CHECK_EQ(TotalCount(coll), 0);
  }
  SUBCASE("a message for another collection") {
    proto::InsertRequest first;
    first.set_collection_name(coll);
    *first.add_vectors() = MakeVector(1, {1, 0, 0, 0});
    proto::InsertRequest second;
    second.set_collection_name(other);
    *second.add_vectors() = MakeVector(2, {2, 0, 0, 0});
    CHECK_EQ(StreamInsert({first, second}, &resp).error_code(), grpc::StatusCode::INVALID_ARGUMENT);
    CHECK_EQ(TotalCount(other), 0);
  }
}

// With a segment of 1200 bytes, a message of 20 vectors of dimension 64 does
// not fit one segment, so the write splits it over new segments.
class SmallSegmentStreamTest : public ServiceWriteServerTest {
 public:
  SmallSegmentStreamTest() : ServiceWriteServerTest(1200) {}
};

TEST_CASE_FIXTURE(SmallSegmentStreamTest, "StreamInsertSplitsAMessageLargerThanASegment") {
  const std::string coll = "stream_split";
  CreateCollection(coll, 64);
  proto::InsertRequest message;
  message.set_collection_name(coll);
  for (uint64_t id = 1; id <= 20; ++id) {
    *message.add_vectors() = MakeVector(id, std::vector<float>(64, static_cast<float>(id)));
  }
  proto::InsertResponse resp;
  auto status = StreamInsert({message}, &resp);
  INFO(status.error_message());
  REQUIRE(status.ok());
  CHECK_EQ(resp.inserted_count(), 20);
  CHECK_EQ(TotalCount(coll), 20);
  CHECK_GT(segment_store_->GetSegmentCount(), 1);
}

TEST_CASE("StreamInsertWaitsForABackup") {
  const auto backups = std::make_shared<storage::BackupManager>(storage::BackupManagerOptions{});
  ServiceWriteServerTest f(storage::Segment::kMaxSegmentSize, {.backup_manager = backups});
  const std::string coll = "stream_backup";
  f.CreateCollection(coll);
  proto::InsertRequest message;
  message.set_collection_name(coll);
  *message.add_vectors() = MakeVector(1, {1, 0, 0, 0});

  auto pause = backups->WriteGate().PauseWrites(0, std::chrono::milliseconds(0));
  REQUIRE(pause.ok());
  auto insert = std::async(std::launch::async, [&] {
    proto::InsertResponse resp;
    return f.StreamInsert({message}, &resp).error_code();
  });
  CHECK_EQ(insert.wait_for(std::chrono::milliseconds(100)), std::future_status::timeout);
  CHECK_EQ(f.TotalCount(coll), 0);
  pause->unlock();
  CHECK_EQ(insert.get(), grpc::StatusCode::OK);
  CHECK_EQ(f.TotalCount(coll), 1);
}

TEST_CASE("NewVectorsWaitForTheIndexBuilds") {
  // The first collection of the service.
  test::HeldIndexBuilder builds(core::MakeCollectionId(1));
  const auto backups = std::make_shared<storage::BackupManager>(storage::BackupManagerOptions{});
  ServiceWriteServerTest f(storage::Segment::kMaxSegmentSize,
                           {.backup_manager = backups, .index_builder = builds.Get()});
  const std::string coll = "behind";
  f.CreateCollection(coll);
  f.InsertOk(coll, {MakeVector(1, {1, 0, 0, 0})});
  // The next write of new vectors has a long turn before it.
  builds.Get()->PaceWrite(core::MakeCollectionId(1), test::kHugeWrite);

  std::vector<std::future<grpc::StatusCode>> writes;
  writes.push_back(std::async(std::launch::async, [&] {
    proto::InsertResponse resp;
    return f.Insert(coll, {MakeVector(2, {1, 0, 0, 0})}, &resp).error_code();
  }));
  writes.push_back(std::async(std::launch::async, [&] {
    proto::InsertRequest message;
    message.set_collection_name(coll);
    *message.add_vectors() = MakeVector(3, {1, 0, 0, 0});
    proto::InsertResponse resp;
    return f.StreamInsert({message}, &resp).error_code();
  }));
  writes.push_back(std::async(std::launch::async, [&] {
    proto::UpsertResponse resp;
    return f.Upsert(coll, {MakeVector(4, {1, 0, 0, 0})}, &resp).error_code();
  }));
  for (const auto& write : writes) {
    CHECK_EQ(write.wait_for(std::chrono::milliseconds(100)), std::future_status::timeout);
  }
  CHECK_EQ(f.TotalCount(coll), 1);
  // A backup and a primary swap must not wait for these writes.
  CHECK(test::CanPauseWrites(backups->WriteGate(), 0));

  builds.Release();
  for (auto& write : writes) CHECK_EQ(write.get(), grpc::StatusCode::OK);
  CHECK_EQ(f.TotalCount(coll), 4);
}

TEST_CASE_FIXTURE(ServiceWriteServerTest, "StreamInsertUnknownCollectionFails") {
  proto::InsertResponse resp;
  auto status = StreamInsert({StreamMessage("no_such_collection", 1, 5, false)}, &resp);
  CHECK_FALSE(status.ok());
  CHECK_EQ(status.error_code(), grpc::StatusCode::NOT_FOUND);
}

// ============================================================================
// Query cache
// ============================================================================

// The service with a query cache, as in the single-node server and the data
// nodes. A search result stays in the cache until a write clears it.
class CachedWriteTest : public ServiceWriteServerTest {
 public:
  explicit CachedWriteTest(size_t max_segment_bytes = storage::Segment::kMaxSegmentSize)
      : ServiceWriteServerTest(max_segment_bytes, {}, std::make_shared<compute::QueryCache>(100)) {}

  // The query of the searches. Vector 1 is the nearest of the three vectors
  // of CreateThreeVectors, then 2, then 3.
  static inline const std::vector<float> kQuery = {0.9f, 0.1f, 0, 0};

  // Creates a collection with 1 at (1, 0, 0, 0) and 2 at (0, 1, 0, 0), both
  // named "a", and 3 at (0, 0, 1, 0), named "b".
  void CreateThreeVectors(const std::string& name, uint32_t num_shards = 0) {
    CreateCollection(name, kDim, proto::CreateCollectionRequest::L2, num_shards);
    InsertOk(name, {MakeVector(1, {1, 0, 0, 0}, "a"), MakeVector(2, {0, 1, 0, 0}, "a"),
                    MakeVector(3, {0, 0, 1, 0}, "b")});
  }

  // The id of the vector nearest to kQuery that matches the filter.
  uint64_t Nearest(const std::string& name, const std::string& filter = "") {
    auto resp = Search(name, kQuery, 1, filter);
    REQUIRE_EQ(resp.results_size(), 1);
    return resp.results(0).id();
  }

  grpc::Status Delete(const std::string& name, const std::vector<uint64_t>& ids) {
    grpc::ServerContext ctx;
    proto::DeleteRequest req;
    req.set_collection_name(name);
    for (uint64_t id : ids) req.add_ids(id);
    proto::DeleteResponse resp;
    return service_->Delete(&ctx, &req, &resp);
  }

  // Replaces the metadata of a vector with one "name" field.
  grpc::Status Rename(const std::string& name, uint64_t id, const std::string& new_name) {
    grpc::ServerContext ctx;
    proto::UpdateMetadataRequest req;
    req.set_collection_name(name);
    req.set_id(id);
    (*req.mutable_metadata()->mutable_fields())["name"].set_string_value(new_name);
    proto::UpdateMetadataResponse resp;
    return service_->UpdateMetadata(&ctx, &req, &resp);
  }

  static proto::InsertRequest Message(const std::string& name,
                                      const std::vector<proto::VectorWithId>& vectors) {
    proto::InsertRequest message;
    message.set_collection_name(name);
    for (const auto& v : vectors) *message.add_vectors() = v;
    return message;
  }
};

TEST_CASE_FIXTURE(CachedWriteTest, "A search after a write sees the write") {
  // Each row searches once, so the cache holds the result, then writes, then
  // runs the same search again.
  struct Row {
    const char* write;
    const char* filter;
    uint64_t before;  // the nearest id before the write
    std::function<grpc::Status(const std::string&)> apply;
    uint64_t after;  // the nearest id after the write
  };
  const Row rows[] = {
      {"Insert", "", 1,
       [&](const std::string& c) {
         proto::InsertResponse resp;
         return Insert(c, {MakeVector(4, kQuery)}, &resp);
       },
       4},
      {"StreamInsert", "", 1,
       [&](const std::string& c) {
         proto::InsertResponse resp;
         return StreamInsert({Message(c, {MakeVector(4, kQuery)})}, &resp);
       },
       4},
      {"Upsert", "", 1,
       [&](const std::string& c) {
         proto::UpsertResponse resp;
         return Upsert(c, {MakeVector(2, kQuery, "a")}, &resp);
       },
       2},
      {"Delete", "", 1, [&](const std::string& c) { return Delete(c, {1}); }, 2},
      {"UpdateMetadata", "name = 'b'", 3, [&](const std::string& c) { return Rename(c, 1, "b"); },
       1},
  };

  int n = 0;
  for (const auto& row : rows) {
    INFO(std::string(row.write));
    const std::string collection = "cache_" + std::to_string(n++);
    CreateThreeVectors(collection);
    CHECK_EQ(Nearest(collection, row.filter), row.before);

    auto status = row.apply(collection);
    INFO(status.error_message());
    REQUIRE(status.ok());
    CHECK_EQ(Nearest(collection, row.filter), row.after);
  }
}

// Segments of 512 bytes. A vector of dimension 4 costs 16 bytes, and 1040
// bytes with metadata, because the write path counts 1024 bytes for the
// metadata of a vector. So no vector with metadata fits a segment.
class SmallSegmentCachedWriteTest : public CachedWriteTest {
 public:
  SmallSegmentCachedWriteTest() : CachedWriteTest(512) {}
};

TEST_CASE_FIXTURE(SmallSegmentCachedWriteTest,
                  "An insert that fails after a partial write clears the cache") {
  // With two shards, the write path writes the vectors of shard 0 (even
  // ids) before the vectors of shard 1 (odd ids). Vector 11 of shard 1 has
  // metadata, so it fits no segment, and its batch fails.
  CreateCollection("insert_fails", kDim, proto::CreateCollectionRequest::L2, 2);
  InsertOk("insert_fails", {MakeVector(1, {1, 0, 0, 0}), MakeVector(2, {0, 1, 0, 0})});
  CHECK_EQ(Nearest("insert_fails"), 1);

  proto::InsertResponse resp;
  auto status =
      Insert("insert_fails", {MakeVector(10, kQuery), MakeVector(11, {0, 0, 0, 1}, "c")}, &resp);
  INFO(status.error_message());
  REQUIRE_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
  REQUIRE_EQ(IdsOf(Get("insert_fails", {10, 11})), std::set<uint64_t>{10});
  CHECK_EQ(Nearest("insert_fails"), 10);
}

TEST_CASE_FIXTURE(CachedWriteTest, "A sealed segment takes deletes and metadata updates") {
  CreateThreeVectors("sealed");
  SealSegmentOf("sealed", 1);
  CHECK_EQ(Nearest("sealed"), 1);

  REQUIRE(Delete("sealed", {1}).ok());
  CHECK_EQ(Nearest("sealed"), 2);
  CHECK_EQ(NotFoundOf(Get("sealed", {1, 2})), std::set<uint64_t>{1});
  CHECK_EQ(TotalCount("sealed"), 2);

  REQUIRE(Rename("sealed", 2, "c").ok());
  CHECK_EQ(NameOf(GetOne("sealed", 2)), "c");
  CHECK_EQ(Nearest("sealed", "name = 'c'"), 2);
  CHECK_EQ(Rename("sealed", 1, "c").error_code(), grpc::StatusCode::NOT_FOUND);
}

TEST_CASE_FIXTURE(CachedWriteTest, "A delete waits for the upsert of the same collection") {
  CreateThreeVectors("both");
  SealSegmentOf("both", 1);
  // Without the wait, the upsert finds vector 1, and then the segment that must
  // replace it does not have it any more.
  std::atomic<bool> first{true};
  std::future<bool> deleted;
  segment_store_->on_change = [&] {
    if (!first.exchange(false)) return;
    deleted = std::async(std::launch::async, [&] { return Delete("both", {1}).ok(); });
    CHECK_EQ(deleted.wait_for(std::chrono::milliseconds(50)), std::future_status::timeout);
  };
  proto::UpsertResponse resp;
  const auto status = Upsert("both", {MakeVector(1, {0, 0, 1, 1}, "new")}, &resp);
  INFO(status.error_message());
  CHECK(status.ok());
  CHECK(deleted.get());
  CHECK_EQ(NotFoundOf(Get("both", {1})), std::set<uint64_t>{1});
}

TEST_CASE_FIXTURE(CachedWriteTest, "A write that fails after a partial write clears the cache") {
  SUBCASE("Delete") {
    // A write goes to the newest writable segment of the collection. With
    // two shards, vector 1 goes to the second segment and vector 2 goes to
    // the first one. Delete goes through the segments in order: it deletes
    // vector 2, then fails.
    CreateCollection("delete_fails", kDim, proto::CreateCollectionRequest::L2, 2);
    InsertOk("delete_fails", {MakeVector(1, {1, 0, 0, 0}), MakeVector(2, kQuery)});
    segment_store_->refused = SegmentOf("delete_fails", 1)->GetId();
    CHECK_EQ(Nearest("delete_fails"), 2);

    auto status = Delete("delete_fails", {2, 1});
    INFO(status.error_message());
    REQUIRE_FALSE(status.ok());
    REQUIRE_EQ(IdsOf(Get("delete_fails", {1, 2})), std::set<uint64_t>{1});
    CHECK_EQ(Nearest("delete_fails"), 1);
  }

  SUBCASE("StreamInsert") {
    // The first message is written. The second one has the wrong dimension.
    CreateThreeVectors("stream_fails");
    CHECK_EQ(Nearest("stream_fails"), 1);

    proto::InsertResponse resp;
    auto status = StreamInsert({Message("stream_fails", {MakeVector(4, kQuery)}),
                                Message("stream_fails", {MakeVector(5, {1, 0, 0})})},
                               &resp);
    INFO(status.error_message());
    REQUIRE_EQ(status.error_code(), grpc::StatusCode::INVALID_ARGUMENT);
    REQUIRE_EQ(IdsOf(Get("stream_fails", {4, 5})), std::set<uint64_t>{4});
    CHECK_EQ(Nearest("stream_fails"), 4);
  }
}

}  // namespace
