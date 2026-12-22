// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// WritePath without a gRPC server. The handler tests in
// vectordb_service_write_test.cpp and network_test.cpp cover the writes; this
// file covers the write gate, which only the integration tests reached
// before.

#include <doctest/doctest.h>

#include <chrono>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "cluster/datanode/primary_term_tracker.h"
#include "compute/query_executor.h"
#include "core/types.h"
#include "index/index_factory.h"
#include "rpc/primary_term_header.h"
#include "service/vectordb/collection_resolver.h"
#include "service/vectordb/segment_locator.h"
#include "service/vectordb/write_path.h"
#include "storage/backup/shard_write_gate.h"
#include "storage/segment/segment_manager.h"
#include "support/file_size_limit.h"
#include "support/temp_dir.h"
#include "support/unloadable_segment_store.h"
#include "support/vectors.h"
#include "support/wait.h"
#include "support/write_gate.h"

namespace {

using namespace gvdb;

// Calls `after_choice` with each segment that a write gets, before the write
// uses it.
class RacingSegmentStore : public test::UnloadableSegmentStore {
 public:
  using UnloadableSegmentStore::UnloadableSegmentStore;

  std::function<void(storage::Segment&)> after_choice;

  std::shared_ptr<storage::Segment> GetWritableSegment(core::CollectionId collection_id,
                                                       uint32_t shard_index,
                                                       size_t required_bytes) override {
    auto segment =
        UnloadableSegmentStore::GetWritableSegment(collection_id, shard_index, required_bytes);
    if (segment != nullptr && after_choice) after_choice(*segment);
    return segment;
  }
};

// A single-node store with one collection of one shard, so every vector id
// maps to shard 0.
struct WritePathFixture {
  explicit WritePathFixture(size_t max_segment_size = storage::Segment::kMaxSegmentSize) {
    index_factory_ = std::make_unique<index::IndexFactory>();
    segment_store_ = std::make_shared<RacingSegmentStore>(temp_dir_.str(), index_factory_.get(),
                                                          max_segment_size);
    query_executor_ = std::make_shared<compute::QueryExecutor>(*segment_store_);
    resolver_ = service::MakeLocalResolver(segment_store_);
    REQUIRE(resolver_->CreateCollection("c", 4, core::MetricType::L2, core::IndexType::FLAT).ok());
    locator_ = std::make_unique<service::SegmentLocator>(segment_store_, *resolver_);
  }

  service::WritePath MakeWritePath(cluster::PrimaryTermTracker* tracker,
                                   storage::ShardWriteGate* gate) {
    return {segment_store_, query_executor_, *resolver_, *locator_, tracker, gate, nullptr};
  }

  test::ScopedTempDir temp_dir_{"gvdb_write_path_test"};
  std::unique_ptr<index::IndexFactory> index_factory_;
  std::shared_ptr<RacingSegmentStore> segment_store_;
  std::shared_ptr<compute::QueryExecutor> query_executor_;
  std::unique_ptr<service::ICollectionResolver> resolver_;
  std::unique_ptr<service::SegmentLocator> locator_;
};

enum class Tracker { kNone, kEmpty, kPrimaryAt5, kNotPrimaryAt7 };

TEST_CASE_FIXTURE(WritePathFixture, "WritePath::BeginWrite decisions") {
  const rpc::PrimaryTermFromHeader no_header{};
  const rpc::PrimaryTermFromHeader malformed{.has_term = true, .parse_error = true, .term = 0};
  auto term = [](uint64_t t) { return rpc::PrimaryTermFromHeader{.has_term = true, .term = t}; };

  struct Row {
    const char* name;
    Tracker tracker;
    const char* collection;
    rpc::PrimaryTermFromHeader header;
    grpc::StatusCode expected;
  };
  const Row rows[] = {
      {"no tracker", Tracker::kNone, "c", term(1), grpc::StatusCode::OK},
      {"unknown collection defers to the handler", Tracker::kPrimaryAt5, "missing", term(4),
       grpc::StatusCode::OK},
      {"no term header, primary", Tracker::kPrimaryAt5, "c", no_header, grpc::StatusCode::OK},
      {"no term header, not the primary", Tracker::kNotPrimaryAt7, "c", no_header,
       grpc::StatusCode::ABORTED},
      {"malformed term header", Tracker::kPrimaryAt5, "c", malformed,
       grpc::StatusCode::INVALID_ARGUMENT},
      {"primary at the request term", Tracker::kPrimaryAt5, "c", term(5), grpc::StatusCode::OK},
      {"stale term", Tracker::kPrimaryAt5, "c", term(4), grpc::StatusCode::ABORTED},
      {"not the primary", Tracker::kNotPrimaryAt7, "c", term(7), grpc::StatusCode::ABORTED},
      {"unknown shard", Tracker::kEmpty, "c", term(3), grpc::StatusCode::FAILED_PRECONDITION},
  };

  for (const Row& row : rows) {
    CAPTURE(row.name);
    cluster::PrimaryTermTracker tracker;
    if (row.tracker == Tracker::kPrimaryAt5) REQUIRE(tracker.RecordPrimary(0, 5));
    if (row.tracker == Tracker::kNotPrimaryAt7) REQUIRE(tracker.RecordNotPrimary(0, 7));
    storage::ShardWriteGate gate;
    auto write_path = MakeWritePath(row.tracker == Tracker::kNone ? nullptr : &tracker, &gate);
    service::WritePath::RunningWrites running;
    const uint64_t id = 42;
    auto status = write_path.BeginWrite(row.header, row.collection, {&id, 1}, &running);
    CHECK_EQ(status.error_code(), row.expected);
    // The write runs until the caller lets it go.
    const bool runs = status.ok() && row.collection[0] == 'c';
    CHECK_EQ(test::CanPauseWrites(gate, 0), !runs);
    CHECK_EQ(tracker.WaitForWrites(0, std::chrono::milliseconds(0)),
             !runs || row.tracker == Tracker::kNone);
    running.clear();
    CHECK(test::CanPauseWrites(gate, 0));
    CHECK(tracker.WaitForWrites(0, std::chrono::milliseconds(0)));
  }
}

TEST_CASE_FIXTURE(WritePathFixture, "A write waits for a backup, and then for the right primary") {
  cluster::PrimaryTermTracker tracker;
  REQUIRE(tracker.RecordPrimary(0, 5));
  storage::ShardWriteGate gate;
  auto write_path = MakeWritePath(&tracker, &gate);
  auto pause = gate.PauseWrites(0, std::chrono::milliseconds(0));
  REQUIRE(pause.ok());
  auto write = std::async(std::launch::async, [&] {
    service::WritePath::RunningWrites running;
    const uint64_t id = 42;
    return write_path.BeginWrite({}, "c", {&id, 1}, &running).error_code();
  });
  CHECK_EQ(write.wait_for(std::chrono::milliseconds(50)), std::future_status::timeout);
  // A primary swap does not wait for a write that did not begin.
  CHECK(tracker.WaitForWrites(0, std::chrono::milliseconds(0)));

  auto expected = grpc::StatusCode::OK;
  SUBCASE("The shard has the same primary") {}
  SUBCASE("The shard has another primary now") {
    REQUIRE(tracker.RecordNotPrimary(0, 6));
    expected = grpc::StatusCode::ABORTED;
  }
  pause->unlock();
  CHECK_EQ(write.get(), expected);
}

// A request can have vectors of several shards. This node is the primary of
// shard 0 only.
TEST_CASE_FIXTURE(WritePathFixture, "The write gate checks the shard of every vector") {
  REQUIRE(
      resolver_->CreateCollection("two", 4, core::MetricType::L2, core::IndexType::FLAT, 2).ok());
  cluster::PrimaryTermTracker tracker;
  REQUIRE(tracker.RecordPrimary(0, 5));
  REQUIRE(tracker.RecordNotPrimary(1, 5));
  auto write_path = MakeWritePath(&tracker, nullptr);
  const auto begin = [&](const std::vector<uint64_t>& ids) {
    service::WritePath::RunningWrites running;
    return write_path.BeginWrite({}, "two", ids, &running).error_code();
  };
  CHECK_EQ(begin({2, 4, 6}), grpc::StatusCode::OK);
  CHECK_EQ(begin({2, 4, 7}), grpc::StatusCode::ABORTED);
  CHECK_EQ(begin({3}), grpc::StatusCode::ABORTED);
}

// NOT_FOUND would tell the client that its vectors or its collection are gone.
TEST_CASE_FIXTURE(WritePathFixture, "A write fails when a segment does not load") {
  auto write_path = MakeWritePath(nullptr, nullptr);
  segment_store_->unloadable = *resolver_->GetSegmentIds("c");
  proto::VectorWithId vector;
  vector.set_id(1);
  vector.mutable_vector()->set_dimension(4);
  for (int d = 0; d < 4; ++d) vector.mutable_vector()->add_values(1);

  proto::InsertRequest insert;
  insert.set_collection_name("c");
  *insert.add_vectors() = vector;
  size_t inserted = 0;
  CHECK_EQ(write_path.Insert({}, insert, &inserted).error_code(), grpc::StatusCode::UNAVAILABLE);

  proto::UpsertRequest upsert;
  upsert.set_collection_name("c");
  *upsert.add_vectors() = vector;
  storage::Segment::UpsertResult upserted;
  CHECK_EQ(write_path.Upsert(upsert, &upserted).error_code(), grpc::StatusCode::UNAVAILABLE);

  proto::DeleteRequest remove;
  remove.set_collection_name("c");
  remove.add_ids(1);
  service::WritePath::DeleteOutcome outcome;
  CHECK_EQ(write_path.Delete(remove, &outcome).error_code(), grpc::StatusCode::UNAVAILABLE);
}

// Another request can use the segment between the choice of the segment and
// the write. The write then goes to the next segment.
TEST_CASE("A write works when its segment fills up or gets sealed") {
  struct Row {
    bool seals;
    bool upserts;
  };
  for (const auto& [seals, upserts] :
       {Row{false, false}, Row{false, true}, Row{true, false}, Row{true, true}}) {
    CAPTURE(seals);
    CAPTURE(upserts);
    constexpr size_t kPerSegment = 4;
    WritePathFixture f(kPerSegment * 4 * sizeof(float));
    constexpr size_t kRaces = 3;
    size_t races = 0;
    f.segment_store_->after_choice = [&](storage::Segment& segment) {
      if (races == kRaces) return;
      const std::vector<core::Vector> vectors(kPerSegment,
                                              core::Vector(std::vector<float>(4, 1.0F)));
      const auto ids = test::SequentialIds(kPerSegment, 1000 + kPerSegment * races);
      REQUIRE(segment.AddVectors(vectors, ids).ok());
      ++races;
      if (!seals) return;
      core::IndexConfig config;
      config.index_type = core::IndexType::FLAT;
      config.dimension = 4;
      config.metric_type = core::MetricType::L2;
      REQUIRE(f.segment_store_->SealSegment(segment.GetId(), config).ok());
    };

    auto write_path = f.MakeWritePath(nullptr, nullptr);
    const auto fill = [](auto& request) {
      request.set_collection_name("c");
      for (uint64_t id = 1; id <= 2; ++id) {
        auto* vector = request.add_vectors();
        vector->set_id(id);
        vector->mutable_vector()->set_dimension(4);
        for (int d = 0; d < 4; ++d) vector->mutable_vector()->add_values(1);
      }
    };
    grpc::Status status;
    size_t written = 0;
    if (upserts) {
      proto::UpsertRequest request;
      fill(request);
      storage::Segment::UpsertResult upserted{0, 0};
      status = write_path.Upsert(request, &upserted);
      written = upserted.inserted_count;
    } else {
      proto::InsertRequest request;
      fill(request);
      status = write_path.Insert({}, request, &written);
    }
    CAPTURE(status.error_message());
    CHECK(status.ok());
    CHECK_EQ(written, 2);

    size_t vectors = 0;
    size_t copies = 0;
    for (const auto& summary : f.segment_store_->ListSegments()) {
      vectors += summary.vectors;
      const auto segment = f.segment_store_->GetSegment(summary.segment_id);
      REQUIRE(segment.ok());
      copies += (*segment)->HeldIds({1, 2}).size();
    }
    CHECK_EQ(copies, 2);
    CHECK_EQ(vectors, kPerSegment * races + 2);
  }
}

// Another segment gives the same error, so the write must not go on with one.
TEST_CASE_FIXTURE(WritePathFixture, "A write to a full disk uses one segment only") {
  int choices = 0;
  segment_store_->after_choice = [&](storage::Segment&) { REQUIRE_LT(++choices, 5); };
  auto write_path = MakeWritePath(nullptr, nullptr);
  const auto fill = [](auto& request) {
    request.set_collection_name("c");
    auto* vector = request.add_vectors();
    vector->set_id(1);
    vector->mutable_vector()->set_dimension(4);
    for (int d = 0; d < 4; ++d) vector->mutable_vector()->add_values(1);
  };
  proto::InsertRequest insert;
  fill(insert);
  proto::UpsertRequest upsert;
  fill(upsert);

  size_t inserted = 0;
  storage::Segment::UpsertResult upserted{0, 0};
  grpc::Status insert_status;
  grpc::Status upsert_status;
  {
    const test::FileSizeLimit limit(1);
    insert_status = write_path.Insert({}, insert, &inserted);
    upsert_status = write_path.Upsert(upsert, &upserted);
  }
  CHECK_EQ(insert_status.error_code(), grpc::StatusCode::INTERNAL);
  CHECK_EQ(upsert_status.error_code(), grpc::StatusCode::INTERNAL);
  CHECK_EQ(choices, 2);
}

// A primary swap copies the shard after the pause. An insert that passed the
// gate before the pause must not add vectors after that copy.
TEST_CASE_FIXTURE(WritePathFixture, "No insert changes the shard after the pause") {
  cluster::PrimaryTermTracker tracker;
  REQUIRE(tracker.RecordPrimary(0, 5));
  auto write_path = MakeWritePath(&tracker, nullptr);
  const auto vectors = [&] {
    size_t count = 0;
    for (const auto& segment : segment_store_->ListSegments()) count += segment.vectors;
    return count;
  };

  grpc::Status last;
  std::thread writer([&] {
    const rpc::PrimaryTermFromHeader header{.has_term = true, .term = 5};
    for (uint64_t next_id = 1; last.ok(); next_id += 100) {
      proto::InsertRequest request;
      request.set_collection_name("c");
      for (uint64_t id = next_id; id < next_id + 100; ++id) {
        auto* vector = request.add_vectors();
        vector->set_id(id);
        vector->mutable_vector()->set_dimension(4);
        for (int d = 0; d < 4; ++d) vector->mutable_vector()->add_values(1);
      }
      size_t inserted = 0;
      last = write_path.Insert(header, request, &inserted);
    }
  });
  const bool started = test::WaitFor([&] { return vectors() > 0; }, std::chrono::seconds(30));
  tracker.RecordNotPrimary(0, 5);
  const bool ended = tracker.WaitForWrites(0, std::chrono::seconds(30));
  const size_t at_pause = vectors();
  writer.join();

  CHECK(started);
  CHECK(ended);
  CHECK_EQ(last.error_code(), grpc::StatusCode::ABORTED);
  CHECK_EQ(vectors(), at_pause);
}

}  // namespace
