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
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "cluster/datanode/primary_term_tracker.h"
#include "cluster/datanode/shard_write_gate.h"
#include "compute/query_executor.h"
#include "core/types.h"
#include "index/index_factory.h"
#include "rpc/primary_term_header.h"
#include "service/vectordb/collection_resolver.h"
#include "service/vectordb/segment_locator.h"
#include "service/vectordb/write_path.h"
#include "storage/segment/segment_manager.h"
#include "support/temp_dir.h"
#include "support/unloadable_segment_store.h"
#include "support/wait.h"

namespace {

using namespace gvdb;

// A single-node store with one collection of one shard, so every vector id
// maps to shard 0.
struct WritePathFixture {
  WritePathFixture() {
    index_factory_ = std::make_unique<index::IndexFactory>();
    segment_store_ =
        std::make_shared<test::UnloadableSegmentStore>(temp_dir_.str(), index_factory_.get());
    query_executor_ = std::make_shared<compute::QueryExecutor>(*segment_store_);
    resolver_ = service::MakeLocalResolver(segment_store_);
    REQUIRE(resolver_->CreateCollection("c", 4, core::MetricType::L2, core::IndexType::FLAT).ok());
    locator_ = std::make_unique<service::SegmentLocator>(segment_store_, *resolver_);
  }

  service::WritePath MakeWritePath(cluster::PrimaryTermTracker* tracker,
                                   cluster::ShardWriteGate* gate) {
    return {segment_store_, query_executor_, *resolver_, *locator_, tracker, gate};
  }

  test::ScopedTempDir temp_dir_{"gvdb_write_path_test"};
  std::unique_ptr<index::IndexFactory> index_factory_;
  std::shared_ptr<test::UnloadableSegmentStore> segment_store_;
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
    bool freeze_gate;  // a freeze gate is plumbed in
    bool frozen;       // shard 0 is frozen for a backup
    const char* collection;
    rpc::PrimaryTermFromHeader header;
    grpc::StatusCode expected;
  };
  const Row rows[] = {
      {"no tracker and no freeze gate", Tracker::kNone, false, false, "c", term(1),
       grpc::StatusCode::OK},
      {"freeze gate, shard not frozen", Tracker::kNone, true, false, "c", no_header,
       grpc::StatusCode::OK},
      {"freeze gate, shard frozen", Tracker::kNone, true, true, "c", no_header,
       grpc::StatusCode::RESOURCE_EXHAUSTED},
      {"the freeze wins over a valid term", Tracker::kPrimaryAt5, true, true, "c", term(5),
       grpc::StatusCode::RESOURCE_EXHAUSTED},
      {"unknown collection defers to the handler", Tracker::kPrimaryAt5, false, false, "missing",
       term(4), grpc::StatusCode::OK},
      {"no term header, primary", Tracker::kPrimaryAt5, false, false, "c", no_header,
       grpc::StatusCode::OK},
      {"no term header, not the primary", Tracker::kNotPrimaryAt7, false, false, "c", no_header,
       grpc::StatusCode::ABORTED},
      {"malformed term header", Tracker::kPrimaryAt5, false, false, "c", malformed,
       grpc::StatusCode::INVALID_ARGUMENT},
      {"primary at the request term", Tracker::kPrimaryAt5, false, false, "c", term(5),
       grpc::StatusCode::OK},
      {"stale term", Tracker::kPrimaryAt5, false, false, "c", term(4), grpc::StatusCode::ABORTED},
      {"not the primary", Tracker::kNotPrimaryAt7, false, false, "c", term(7),
       grpc::StatusCode::ABORTED},
      {"unknown shard", Tracker::kEmpty, false, false, "c", term(3),
       grpc::StatusCode::FAILED_PRECONDITION},
  };

  for (const Row& row : rows) {
    CAPTURE(row.name);
    cluster::PrimaryTermTracker tracker;
    if (row.tracker == Tracker::kPrimaryAt5) REQUIRE(tracker.RecordPrimary(0, 5));
    if (row.tracker == Tracker::kNotPrimaryAt7) REQUIRE(tracker.RecordNotPrimary(0, 7));
    cluster::ShardWriteGate gate;
    if (row.frozen) REQUIRE(gate.Freeze(core::MakeShardId(0), "backup", 60'000));

    auto write_path = MakeWritePath(row.tracker == Tracker::kNone ? nullptr : &tracker,
                                    row.freeze_gate ? &gate : nullptr);
    service::WritePath::RunningWrites running;
    const uint64_t id = 42;
    auto status = write_path.BeginWrite(row.header, row.collection, {&id, 1}, &running);
    CHECK_EQ(status.error_code(), row.expected);
    // The write runs until the caller lets it go.
    const bool runs = row.tracker != Tracker::kNone && status.ok() && row.collection[0] == 'c';
    CHECK_EQ(tracker.WaitForWrites(0, std::chrono::milliseconds(0)), !runs);
    running.clear();
    CHECK(tracker.WaitForWrites(0, std::chrono::milliseconds(0)));
  }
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
