// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// The log of a growing segment: what a segment store has again after a
// restart, and what it does with a log that a crash damaged.

#include <doctest/doctest.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <vector>

#include "common/file_util.h"
#include "core/filter.h"
#include "index/index_factory.h"
#include "storage/segment/segment.h"
#include "storage/segment/segment_log.h"
#include "storage/segment/segment_manager.h"
#include "support/file_size_limit.h"
#include "support/temp_dir.h"

namespace gvdb::storage {
namespace {

namespace fs = std::filesystem;

constexpr core::Dimension kDimension = 4;
const auto kSegment = core::MakeSegmentId(1000);
const auto kCollection = core::MakeCollectionId(1);

core::VectorId Id(uint64_t id) { return core::MakeVectorId(id); }

core::Vector VectorOf(float value) {
  return core::Vector(std::vector<float>{value, 0.0F, 0.0F, 1.0F});
}

core::Metadata Color(const std::string& color) { return {{"color", core::MetadataValue(color)}}; }

// A folder with one segment store at a time.
class LogFixture {
 public:
  explicit LogFixture(size_t max_segment_size = Segment::kMaxSegmentSize)
      : max_segment_size_(max_segment_size), store_(Open(root())) {
    REQUIRE(store_
                ->CreateSegmentWithId(kSegment, kCollection, kDimension, core::MetricType::L2,
                                      core::IndexType::HNSW)
                .ok());
  }

  [[nodiscard]] std::string root() const { return (dir_ / "segments").string(); }
  [[nodiscard]] fs::path segment_dir() const { return fs::path(root()) / "segment_1000"; }
  [[nodiscard]] std::string log_path() const { return (segment_dir() / "wal.log").string(); }

  SegmentManager& store() { return *store_; }
  Segment& segment() { return Find(*store_); }

  // Ends the store and starts a new one in the same folder.
  Segment& Restart() {
    store_.reset();
    store_ = Open(root());
    REQUIRE(store_->LoadAllSegments().ok());
    return segment();
  }

  void Stop() { store_.reset(); }

  // What a new process finds when this one is killed now: the store is still
  // there and it wrote nothing at its end.
  Segment& AfterKill() {
    const auto copy = dir_ / "after_kill";
    fs::remove_all(copy);
    fs::copy(root(), copy, fs::copy_options::recursive);
    killed_ = Open(copy.string());
    REQUIRE(killed_->LoadAllSegments().ok());
    return Find(*killed_);
  }

 private:
  std::unique_ptr<SegmentManager> Open(const std::string& path) {
    return std::make_unique<SegmentManager>(path, &index_factory_, max_segment_size_);
  }
  static Segment& Find(SegmentManager& store) {
    auto segment = store.GetSegment(kSegment).value_or(nullptr);
    REQUIRE_NE(segment, nullptr);
    return *segment;
  }

  test::ScopedTempDir dir_{"gvdb_segment_log"};
  index::IndexFactory index_factory_;
  size_t max_segment_size_;
  std::unique_ptr<SegmentManager> store_;
  std::unique_ptr<SegmentManager> killed_;
};

// The first value of each stored vector, by id. 0 for an id that is absent.
std::vector<float> Values(const Segment& segment, const std::vector<uint64_t>& ids) {
  std::vector<float> values;
  values.reserve(ids.size());
  for (const auto id : ids) {
    auto found = segment.GetVectors({Id(id)}, false);
    values.push_back(found.found_vectors.empty() ? 0.0F : found.found_vectors[0][0]);
  }
  return values;
}

void Add(Segment& segment, uint64_t id) {
  REQUIRE(segment.AddVectors({VectorOf(static_cast<float>(id))}, {Id(id)}).ok());
}

void FlipByte(const std::string& path, uint64_t offset) {
  std::fstream file(path, std::ios::binary | std::ios::in | std::ios::out);
  file.seekg(static_cast<std::streamoff>(offset));
  const auto byte = static_cast<char>(file.get() + 90);
  file.seekp(static_cast<std::streamoff>(offset));
  file.put(byte);
}

TEST_CASE("A growing segment has every change again after a restart or a kill") {
  LogFixture f;
  auto& written = f.segment();
  const int64_t now = Segment::NowEpochSeconds();
  const core::SparseVector sparse({{7, 1.0F}, {9, 2.0F}});

  REQUIRE(written.AddVectors({VectorOf(1), VectorOf(2)}, {Id(1), Id(2)}).ok());
  REQUIRE(written
              .AddVectorsWithMetadata({VectorOf(3), VectorOf(4)}, {Id(3), Id(4)},
                                      {Color("red"), Color("blue")}, {{4, now - 10}})
              .ok());
  REQUIRE(written
              .AddVectorsWithSparse({VectorOf(5), VectorOf(6)}, {Id(5), Id(6)},
                                    {Color("red"), Color("red")}, {{5, sparse}}, {{6, now + 3600}})
              .ok());
  REQUIRE(written.UpsertVectors({VectorOf(20), VectorOf(7)}, {Id(2), Id(7)}, {}).ok());
  REQUIRE(written.UpdateMetadata(Id(3), Color("green"), /*merge=*/false).ok());
  REQUIRE(written.DeleteVectors({Id(1)}).ok());

  Segment* loaded = nullptr;
  SUBCASE("after a restart") { loaded = &f.Restart(); }
  SUBCASE("after a kill") { loaded = &f.AfterKill(); }
  SUBCASE("after a sweep and two restarts") {
    CHECK_EQ(written.SweepExpired(), 1);
    f.Restart();
    loaded = &f.Restart();
    CHECK_EQ(loaded->GetVectorCount(), 5);
  }
  REQUIRE_NE(loaded, nullptr);

  CHECK(loaded->GetState() == core::SegmentState::GROWING);
  CHECK(loaded->GetIndexType() == core::IndexType::HNSW);
  CHECK(loaded->GetCollectionId() == kCollection);
  CHECK_EQ(Values(*loaded, {1, 2, 3, 4, 5, 6, 7}), std::vector<float>{0, 20, 3, 0, 5, 6, 7});
  CHECK_EQ(*loaded->GetMetadata(Id(3)), Color("green"));
  CHECK(absl::IsNotFound(loaded->GetMetadata(Id(7)).status()));

  // The indexes of the metadata and the sparse vectors are there too.
  auto filter = core::FilterParser::parse("color = 'red'");
  REQUIRE(filter.ok());
  auto filtered = loaded->SearchWithFilter(VectorOf(5), 10, **filter);
  REQUIRE(filtered.ok());
  REQUIRE_EQ(filtered->entries.size(), 2);
  CHECK(filtered->entries[0].id == Id(5));
  auto hybrid = loaded->SearchHybrid(nullptr, nullptr, &sparse, 1);
  REQUIRE(hybrid.ok());
  REQUIRE_EQ(hybrid->sparse.size(), 1);
  CHECK(hybrid->sparse[0].id == Id(5));
}

TEST_CASE("An expiry time in the log belongs to its vector only") {
  LogFixture f;
  // The sweep deletes vector 1. Then a new vector takes the id, without a TTL.
  REQUIRE(
      f.segment().AddVectors({VectorOf(1)}, {Id(1)}, {{1, Segment::NowEpochSeconds() - 10}}).ok());
  REQUIRE_EQ(f.segment().SweepExpired(), 1);
  REQUIRE(f.segment().AddVectors({VectorOf(2)}, {Id(1)}).ok());

  CHECK_EQ(Values(f.Restart(), {1}), std::vector<float>{2});
}

TEST_CASE("An insert with the id of an expired vector replaces it") {
  LogFixture f;
  // The sweep did not run yet.
  REQUIRE(f.segment()
              .AddVectorsWithMetadata({VectorOf(1)}, {Id(1)}, {Color("red")},
                                      {{1, Segment::NowEpochSeconds() - 10}})
              .ok());
  REQUIRE(f.segment().AddVectors({VectorOf(2)}, {Id(1)}).ok());

  for (auto* segment : {&f.segment(), &f.AfterKill()}) {
    CHECK_EQ(Values(*segment, {1}), std::vector<float>{2});
    CHECK_EQ(segment->GetVectorCount(), 1);
    CHECK(absl::IsNotFound(segment->GetMetadata(Id(1)).status()));
    CHECK_EQ(segment->SweepExpired(), 0);
  }
}

TEST_CASE("A segment holds the right vectors after many mixed changes and a restart") {
  LogFixture f;
  std::mt19937 random(7);  // NOLINT(bugprone-random-generator-seed): the same changes in each run
  const auto pick = [&](uint64_t count) { return random() % count; };
  constexpr uint64_t kIds = 40;
  // The value of each id. 0 means that the id is absent.
  std::vector<float> expected(kIds, 0.0F);
  std::vector<uint64_t> all;
  all.reserve(kIds);
  for (uint64_t id = 0; id < kIds; ++id) all.push_back(id);

  for (int round = 1; round <= 2000; ++round) {
    const auto value = static_cast<float>(round);
    const uint64_t a = pick(kIds);
    const uint64_t b = pick(kIds);
    switch (pick(4)) {
      case 0:
        REQUIRE(f.segment().DeleteVectors({Id(a), Id(b), Id(a)}).ok());
        expected[a] = expected[b] = 0.0F;
        break;
      case 1:
        // An insert can store an id two times.
        REQUIRE(f.segment().AddVectors({VectorOf(value)}, {Id(a)}).ok());
        if (expected[a] == 0.0F) {
          expected[a] = value;
        } else {
          REQUIRE_EQ(f.segment().DeleteVectors({Id(a)})->deleted_count, 1);
          expected[a] = 0.0F;
        }
        break;
      default:
        REQUIRE(f.segment()
                    .UpsertVectors({VectorOf(value), VectorOf(-value)}, {Id(a), Id(b)}, {})
                    .ok());
        expected[a] = value;
        expected[b] = -value;
    }
    if (round % 100 == 0) REQUIRE_EQ(Values(f.segment(), all), expected);
  }

  const auto& loaded = f.Restart();
  CHECK_EQ(Values(loaded, all), expected);
  CHECK_EQ(loaded.GetVectorCount(), kIds - std::ranges::count(expected, 0.0F));
}

TEST_CASE("An empty segment and a rotated segment come back") {
  // One segment can take four vectors.
  constexpr size_t kVectorBytes = kDimension * sizeof(float);
  LogFixture f(4 * kVectorBytes);
  CHECK_EQ(f.Restart().GetVectorCount(), 0);

  for (uint64_t id = 1; id <= 4; ++id) Add(f.segment(), id);
  auto second = f.store().GetWritableSegment(kCollection, 0, kVectorBytes);
  REQUIRE_NE(second, nullptr);
  const auto second_id = second->GetId();
  REQUIRE(second_id != kSegment);
  Add(*second, 5);

  CHECK_EQ(f.Restart().GetVectorCount(), 4);
  CHECK_EQ(f.store().GetCollectionSegments(kCollection).size(), 2);
  second = f.store().GetSegment(second_id).value_or(nullptr);
  REQUIRE_NE(second, nullptr);
  CHECK_EQ(Values(*second, {5}), std::vector<float>{5});
  // The limit of the size still counts what is in the segment.
  CHECK_FALSE(f.segment().CanFit(kVectorBytes));
  CHECK(f.store().GetWritableSegment(kCollection, 0, kVectorBytes) == second);
}

TEST_CASE("A log that a crash cut ends at its last complete record") {
  LogFixture f;
  Add(f.segment(), 1);
  const auto good_size = fs::file_size(f.log_path());
  Add(f.segment(), 2);
  const auto full_size = fs::file_size(f.log_path());
  f.Stop();

  uint64_t size = 0;
  SUBCASE("no byte of the record is there") { size = good_size; }
  SUBCASE("a part of the length") { size = good_size + 3; }
  SUBCASE("the length and the checksum only") { size = good_size + 12; }
  SUBCASE("all but the last byte") { size = full_size - 1; }
  SUBCASE("only zeros, as after a power loss") { size = 0; }
  fs::resize_file(f.log_path(), size == 0 ? good_size : size);
  if (size == 0) fs::resize_file(f.log_path(), full_size);

  auto& loaded = f.Restart();
  CHECK_EQ(Values(loaded, {1, 2}), std::vector<float>{1, 0});
  // The next change comes after the good record, not after the cut one.
  Add(loaded, 3);
  CHECK_EQ(Values(f.Restart(), {1, 2, 3}), std::vector<float>{1, 0, 3});

  const auto cut = common::ReadFileToString(f.log_path() + ".cut");
  CHECK_EQ(cut.ok(), size != good_size);
  if (cut.ok()) CHECK_EQ(cut->size(), (size == 0 ? full_size : size) - good_size);
}

TEST_CASE("A damaged record ends the log, and the bytes from it on are kept") {
  LogFixture f;
  Add(f.segment(), 1);
  const auto good_size = fs::file_size(f.log_path());
  Add(f.segment(), 2);
  Add(f.segment(), 3);
  const auto full_size = fs::file_size(f.log_path());
  f.Stop();
  const auto before = common::ReadFileToString(f.log_path());

  uint64_t offset = 0;
  SUBCASE("in the data") { offset = good_size + 20; }
  SUBCASE("in the checksum") { offset = good_size + 9; }
  SUBCASE("in the length") { offset = good_size; }
  SUBCASE("in the high part of the length") { offset = good_size + 7; }
  FlipByte(f.log_path(), offset);

  CHECK_EQ(Values(f.Restart(), {1, 2, 3}), std::vector<float>{1, 0, 0});
  CHECK_EQ(fs::file_size(f.log_path()), good_size);
  auto cut = common::ReadFileToString(f.log_path() + ".cut");
  REQUIRE(cut.ok());
  REQUIRE_EQ(cut->size(), full_size - good_size);
  // Only the byte that the test changed is different.
  CHECK_EQ(cut->substr(offset - good_size + 1), before->substr(offset + 1));
}

TEST_CASE("A file that is not a log of the segment does not load and does not change") {
  LogFixture f;
  Add(f.segment(), 1);
  const auto size = fs::file_size(f.log_path());
  f.Stop();

  std::string path = f.log_path();
  SUBCASE("another format") { FlipByte(path, 7); }
  SUBCASE("a damaged header") { FlipByte(path, 22); }
  SUBCASE("the log of another segment") {
    const auto other = fs::path(f.root()) / "segment_1001";
    fs::rename(f.segment_dir(), other);
    path = (other / "wal.log").string();
  }

  index::IndexFactory index_factory;
  SegmentManager store(f.root(), &index_factory);
  CHECK(store.LoadAllSegments().ok());
  CHECK_EQ(store.GetSegmentCount(), 0);
  CHECK_EQ(fs::file_size(path), size);
}

TEST_CASE("A flush replaces the log with the flushed files") {
  LogFixture f;
  Add(f.segment(), 1);
  Add(f.segment(), 2);
  fs::copy_file(f.log_path(), f.root() + "/log_copy");
  core::IndexConfig config;
  config.index_type = core::IndexType::FLAT;
  config.dimension = kDimension;
  config.metric_type = core::MetricType::L2;
  REQUIRE(f.store().SealSegment(kSegment, config).ok());

  SUBCASE("the process stops before the flush: the segment grows again") {
    auto& loaded = f.AfterKill();
    CHECK(loaded.GetState() == core::SegmentState::GROWING);
    CHECK_EQ(Values(loaded, {1, 2}), std::vector<float>{1, 2});
  }
  SUBCASE("after the flush") {
    REQUIRE(f.store().FlushSegment(kSegment).ok());
    CHECK_FALSE(fs::exists(f.log_path()));
    for (const char* name : {"index.faiss", "vectors.bin", "metadata.txt"}) {
      CAPTURE(name);
      CHECK(fs::exists(f.segment_dir() / name));
      CHECK_FALSE(fs::exists(f.segment_dir() / (std::string(name) + ".tmp")));
    }

    // The process can stop before it deletes the log.
    fs::copy_file(f.root() + "/log_copy", f.log_path());
    auto& loaded = f.Restart();
    CHECK(loaded.GetState() != core::SegmentState::GROWING);
    CHECK_EQ(Values(loaded, {1, 2}), std::vector<float>{1, 2});
    CHECK_FALSE(fs::exists(f.log_path()));
  }
  SUBCASE("the process stops in the middle of the flush") {
    std::ofstream(f.segment_dir() / "index.faiss") << "part of an index";
    std::ofstream(f.segment_dir() / "vectors.bin.tmp") << "part of the vectors";
    CHECK_EQ(Values(f.AfterKill(), {1, 2}), std::vector<float>{1, 2});
  }
}

TEST_CASE("A dropped growing segment does not come back") {
  LogFixture f;
  Add(f.segment(), 1);
  bool delete_files = false;
  SUBCASE("with its files") { delete_files = true; }
  SUBCASE("without its files") {}
  REQUIRE(f.store().DropSegment(kSegment, delete_files).ok());
  CHECK_FALSE(fs::exists(f.segment_dir()));

  // A new segment can take the id.
  REQUIRE(f.store()
              .CreateSegmentWithId(kSegment, kCollection, kDimension, core::MetricType::L2,
                                   core::IndexType::FLAT)
              .ok());
  Add(f.segment(), 2);
  CHECK_EQ(Values(f.Restart(), {1, 2}), std::vector<float>{0, 2});
}

TEST_CASE("A start deletes the log of a segment that never got into the store") {
  LogFixture f;
  Add(f.segment(), 1);
  f.Stop();
  const auto orphan = fs::path(f.root()) / "segment_2000";
  fs::create_directories(orphan);
  // With a log of the store beside it, only the temporary one goes.
  fs::copy_file(f.log_path(), orphan / "wal.log.new");
  fs::copy_file(f.log_path(), f.segment_dir() / "wal.log.new");

  CHECK_EQ(f.Restart().GetVectorCount(), 1);
  CHECK_FALSE(fs::exists(orphan));
  CHECK_FALSE(fs::exists(f.segment_dir() / "wal.log.new"));
}

TEST_CASE("The version of a later change is greater") {
  const std::chrono::system_clock::time_point now{std::chrono::days(20'000)};
  const auto second = std::chrono::seconds(1);
  const uint64_t version = Segment::NextVersion(0, now);
  // Another node changes its copy in the same millisecond.
  CHECK_NE(Segment::NextVersion(0, now), version);
  CHECK_GT(Segment::NextVersion(0, now + second), version);
  // The clock of the next node is behind.
  const uint64_t next = Segment::NextVersion(version, now - second);
  CHECK_GT(next, version);
  CHECK_NE(Segment::NextVersion(version, now - second), next);

  // A thousand changes in one millisecond stay near the clock.
  uint64_t last = version;
  for (int i = 0; i < 1000; ++i) {
    const uint64_t after = Segment::NextVersion(last, now);
    REQUIRE_GT(after, last);
    last = after;
  }
  CHECK_LT(last, Segment::NextVersion(0, now + second));
}

TEST_CASE("Each change of a segment gives it a new version") {
  LogFixture f;
  CHECK_EQ(f.segment().GetVersion(), 0);
  std::set<uint64_t> versions{0};
  const auto check_new_version = [&] {
    CHECK(versions.insert(f.segment().GetVersion()).second);
    // A replica compares the versions, also after a restart of a node.
    CHECK_EQ(f.AfterKill().GetVersion(), f.segment().GetVersion());
  };
  Add(f.segment(), 1);
  check_new_version();
  REQUIRE(f.segment().UpsertVectors({VectorOf(2)}, {Id(1)}, {}).ok());
  check_new_version();
  REQUIRE(f.segment().UpdateMetadata(Id(1), Color("red"), /*merge=*/false).ok());
  check_new_version();
  REQUIRE(f.segment().DeleteVectors({Id(1)}).ok());
  check_new_version();

  // Calls that change nothing.
  const uint64_t version = f.segment().GetVersion();
  REQUIRE(f.segment().DeleteVectors({Id(1)}).ok());
  CHECK_FALSE(f.segment().UpdateMetadata(Id(1), Color("red"), /*merge=*/false).ok());
  CHECK_EQ(f.segment().GetVersion(), version);
}

TEST_CASE("A segment keeps the version of its first change") {
  LogFixture f;
  CHECK_EQ(f.segment().GetFirstVersion(), 0);
  const uint64_t before = Segment::VersionAt(std::chrono::system_clock::now());
  Add(f.segment(), 1);
  const uint64_t first = f.segment().GetVersion();
  CHECK_GE(first, before);
  CHECK_EQ(f.segment().GetFirstVersion(), first);
  CHECK_EQ(f.AfterKill().GetFirstVersion(), first);

  // Also when nothing of the first change is left.
  REQUIRE(f.segment().UpsertVectors({VectorOf(2)}, {Id(1)}, {}).ok());
  CHECK_GT(f.segment().GetVersion(), first);
  CHECK_EQ(f.segment().GetFirstVersion(), first);
  const auto copy = Segment::DeserializeFromBytes(*f.segment().SerializeToBytes());
  REQUIRE(copy.ok());
  CHECK_EQ((*copy)->GetFirstVersion(), first);
  // The store writes a new log for the copy.
  REQUIRE(
      f.store()
          .ReplaceSegment(Segment::DeserializeFromBytes(*f.segment().SerializeToBytes()).value(),
                          [] { return absl::OkStatus(); })
          .ok());
  CHECK_EQ(f.Restart().GetFirstVersion(), first);
}

TEST_CASE("Two copies of a segment have the same version after they delete expired vectors") {
  LogFixture f;
  Add(f.segment(), 1);
  REQUIRE(
      f.segment().AddVectors({VectorOf(2)}, {Id(2)}, {{2, Segment::NowEpochSeconds() - 1}}).ok());
  const auto bytes = f.segment().SerializeToBytes();
  REQUIRE(bytes.ok());
  const auto copy = Segment::DeserializeFromBytes(*bytes);
  REQUIRE(copy.ok());
  CHECK_EQ((*copy)->GetVersion(), f.segment().GetVersion());

  CHECK_EQ(f.segment().SweepExpired(), 1);
  CHECK_EQ(f.segment().GetVectorCount(), 1);
  CHECK_EQ((*copy)->GetVersion(), f.segment().GetVersion());
  CHECK_EQ(f.Restart().GetVersion(), (*copy)->GetVersion());
}

TEST_CASE("A flushed segment has its version after a restart") {
  LogFixture f;
  Add(f.segment(), 1);
  const uint64_t first_version = f.segment().GetFirstVersion();
  REQUIRE(f.segment().UpsertVectors({VectorOf(2)}, {Id(1)}, {}).ok());
  const uint64_t version = f.segment().GetVersion();
  core::IndexConfig config;
  config.index_type = core::IndexType::FLAT;
  config.dimension = kDimension;
  config.metric_type = core::MetricType::L2;
  REQUIRE(f.store().SealSegment(kSegment, config).ok());
  REQUIRE(f.store().FlushSegment(kSegment).ok());
  CHECK_EQ(f.Restart().GetVersion(), version);
  CHECK_EQ(f.segment().GetFirstVersion(), first_version);
}

TEST_CASE("A copy of a growing segment has the same shard and index type") {
  LogFixture f;
  const auto source = f.store().GetWritableSegment(kCollection, 2, 0);
  REQUIRE_NE(source, nullptr);
  const auto bytes = source->SerializeToBytes();
  REQUIRE(bytes.ok());
  const auto copy = Segment::DeserializeFromBytes(*bytes);
  REQUIRE(copy.ok());
  CHECK_EQ((*copy)->GetShardIndex(), 2);
  CHECK_EQ((*copy)->GetIndexType(), core::IndexType::HNSW);
}

TEST_CASE("A copy of a growing segment is on disk before its first change") {
  // 3000 vectors need more than one record.
  Segment source(core::MakeSegmentId(5), core::MakeCollectionId(9), kDimension,
                 core::MetricType::L2);
  std::vector<core::Vector> vectors;
  std::vector<core::VectorId> ids;
  std::vector<core::Metadata> metadata;
  for (uint64_t id = 1; id <= 3000; ++id) {
    vectors.push_back(VectorOf(static_cast<float>(id)));
    ids.push_back(Id(id));
    metadata.push_back(Color(std::to_string(id)));
  }
  REQUIRE(source.AddVectorsWithMetadata(vectors, ids, metadata).ok());
  REQUIRE(source.AddVectors({VectorOf(4000)}, {Id(4000)}).ok());
  auto bytes = source.SerializeToBytes();
  REQUIRE(bytes.ok());
  auto copy = Segment::DeserializeFromBytes(*bytes);
  REQUIRE(copy.ok());

  test::ScopedTempDir dir("gvdb_segment_log");
  index::IndexFactory index_factory;
  auto growing = SegmentManager::GrowingSegments::kKeep;
  SUBCASE("in a store that keeps growing segments") {}
  SUBCASE("a store of copies writes no files") {
    growing = SegmentManager::GrowingSegments::kForget;
  }
  const auto open = [&] {
    return std::make_unique<SegmentManager>(dir.path().string(), &index_factory,
                                            Segment::kMaxSegmentSize, growing);
  };
  auto store = open();
  REQUIRE(store->AddReplicatedSegment(std::move(*copy)).ok());
  store.reset();

  if (growing == SegmentManager::GrowingSegments::kForget) {
    CHECK(fs::is_empty(dir.path()));
    return;
  }
  store = open();
  REQUIRE(store->LoadAllSegments().ok());
  const auto loaded = store->GetSegment(core::MakeSegmentId(5)).value_or(nullptr);
  REQUIRE_NE(loaded, nullptr);
  CHECK_EQ(loaded->GetVectorCount(), 3001);
  CHECK_EQ(Values(*loaded, {1, 1024, 1025, 3000, 4000}),
           std::vector<float>{1, 1024, 1025, 3000, 4000});
  CHECK_EQ(*loaded->GetMetadata(Id(2049)), Color("2049"));
  CHECK(absl::IsNotFound(loaded->GetMetadata(Id(4000)).status()));
}

TEST_CASE("A change that the log cannot take is not made") {
  LogFixture f;
  REQUIRE(f.segment().AddVectorsWithMetadata({VectorOf(1)}, {Id(1)}, {Color("red")}).ok());
  const auto size = fs::file_size(f.log_path());
  {
    // A part of the next record fits.
    const test::FileSizeLimit limit(size + 20);
    CHECK(absl::IsInternal(f.segment().AddVectors({VectorOf(2)}, {Id(2)})));
    CHECK(absl::IsInternal(f.segment().UpsertVectors({VectorOf(9)}, {Id(1)}, {}).status()));
    CHECK(absl::IsInternal(f.segment().UpdateMetadata(Id(1), Color("blue"), false)));
    CHECK(absl::IsInternal(f.segment().DeleteVectors({Id(1)}).status()));
  }
  CHECK_EQ(fs::file_size(f.log_path()), size);
  CHECK_EQ(Values(f.segment(), {1, 2}), std::vector<float>{1, 0});
  CHECK_EQ(*f.segment().GetMetadata(Id(1)), Color("red"));

  // When the disk has space again, the segment continues.
  Add(f.segment(), 3);
  CHECK_EQ(Values(f.Restart(), {1, 2, 3}), std::vector<float>{1, 0, 3});
}

TEST_CASE("A log does not grow without limit when the same vectors change") {
  test::ScopedTempDir dir("gvdb_segment_log");
  index::IndexFactory index_factory;
  constexpr core::Dimension kWide = 1024;
  constexpr uint64_t kVectors = 1000;
  constexpr uint64_t kRounds = 20;
  bool sealed = false;
  bool flushed = false;
  SUBCASE("a growing segment") {}
  SUBCASE("a sealed segment that is not on the disk yet") { sealed = true; }
  SUBCASE("a flushed segment") { sealed = flushed = true; }
  const auto log_path = dir / "segment_1000" / (flushed ? "changes.log" : "wal.log");

  auto store = std::make_unique<SegmentManager>(dir.path().string(), &index_factory);
  REQUIRE(store
              ->CreateSegmentWithId(kSegment, kCollection, kWide, core::MetricType::L2,
                                    core::IndexType::FLAT)
              .ok());
  std::vector<core::VectorId> ids;
  ids.reserve(kVectors);
  for (uint64_t id = 1; id <= kVectors; ++id) ids.push_back(Id(id));
  const uint64_t round_bytes = kVectors * kWide * sizeof(float);
  REQUIRE_GT(kRounds * round_bytes, SegmentLog::kMinRewriteBytes);

  for (uint64_t round = 1; round <= kRounds; ++round) {
    const core::Vector vector(std::vector<float>(kWide, static_cast<float>(round)));
    const std::vector<core::Vector> vectors(kVectors, vector);
    REQUIRE(store->GetSegment(kSegment).value()->UpsertVectors(vectors, ids, {}).ok());
    if (sealed && round == 1) {
      core::IndexConfig flat;
      flat.index_type = core::IndexType::FLAT;
      flat.dimension = kWide;
      REQUIRE(store->SealSegment(kSegment, flat).ok());
      if (flushed) REQUIRE(store->FlushSegment(kSegment).ok());
      continue;
    }
    CHECK_LT(fs::file_size(log_path), SegmentLog::kMinRewriteBytes + 2 * round_bytes);
  }
  // The log was rewritten when it had 17 rounds: one round, and then the last
  // ones.
  CHECK_LT(fs::file_size(log_path), 4 * round_bytes + round_bytes / 2);

  store = std::make_unique<SegmentManager>(dir.path().string(), &index_factory);
  REQUIRE(store->LoadAllSegments().ok());
  const auto loaded = store->GetSegment(kSegment).value_or(nullptr);
  REQUIRE_NE(loaded, nullptr);
  CHECK_EQ(loaded->GetVectorCount(), kVectors);
  CHECK_EQ(Values(*loaded, {1, kVectors}), std::vector<float>{kRounds, kRounds});
}

TEST_CASE("One upsert does not write a large log again") {
  test::ScopedTempDir dir("gvdb_segment_log");
  index::IndexFactory index_factory;
  constexpr core::Dimension kWide = 1024;
  constexpr uint64_t kVectors = 1000;
  const std::string log_path = (dir / "segment_1000/wal.log").string();

  auto store = std::make_unique<SegmentManager>(dir.path().string(), &index_factory);
  REQUIRE(store
              ->CreateSegmentWithId(kSegment, kCollection, kWide, core::MetricType::L2,
                                    core::IndexType::FLAT)
              .ok());
  const core::Vector vector(std::vector<float>(kWide, 1.0F));
  uint64_t next = 1;
  while (fs::file_size(log_path) <= SegmentLog::kMinRewriteBytes) {
    std::vector<core::VectorId> ids;
    ids.reserve(kVectors);
    for (uint64_t i = 0; i < kVectors; ++i) ids.push_back(Id(next++));
    REQUIRE(store->GetSegment(kSegment)
                .value()
                ->AddVectors(std::vector<core::Vector>(kVectors, vector), ids)
                .ok());
  }

  // Also a store that loads the log knows that all of it is in use.
  for (const uint64_t id : {1, 2}) {
    const auto size = fs::file_size(log_path);
    REQUIRE(store->GetSegment(kSegment).value()->UpsertVectors({vector}, {Id(id)}, {}).ok());
    CHECK_GT(fs::file_size(log_path), size);
    store = std::make_unique<SegmentManager>(dir.path().string(), &index_factory);
    REQUIRE(store->LoadAllSegments().ok());
    CHECK_EQ(store->GetSegment(kSegment).value()->GetVectorCount(), next - 1);
  }
}

TEST_CASE("A delete counts an id once, and it deletes no other vector") {
  LogFixture f;
  for (uint64_t id = 1; id <= 4; ++id) Add(f.segment(), id);

  auto result = f.segment().DeleteVectors({Id(2), Id(9), Id(2), Id(9)});
  REQUIRE(result.ok());
  CHECK_EQ(result->deleted_count, 1);
  CHECK(result->not_found_ids == std::vector<core::VectorId>{Id(9)});
  CHECK_EQ(Values(f.segment(), {1, 2, 3, 4}), std::vector<float>{1, 0, 3, 4});
}

TEST_CASE("No write accepts metadata that a load refuses") {
  LogFixture f;
  const auto fields = [](const std::string& prefix) {
    core::Metadata metadata;
    for (int i = 0; i < 60; ++i) {
      metadata[prefix + std::to_string(i)] = core::MetadataValue(int64_t{i});
    }
    return metadata;
  };
  REQUIRE(f.segment().AddVectorsWithMetadata({VectorOf(1)}, {Id(1)}, {fields("a")}).ok());

  // Each part has 60 fields, but the limit for a vector is 100.
  CHECK(absl::IsInvalidArgument(f.segment().UpdateMetadata(Id(1), fields("b"), /*merge=*/true)));
  CHECK_EQ(*f.segment().GetMetadata(Id(1)), fields("a"));
  CHECK(f.segment().UpdateMetadata(Id(1), fields("a"), /*merge=*/true).ok());

  auto too_many = fields("a");
  too_many.merge(fields("b"));
  CHECK(absl::IsInvalidArgument(
      f.segment().UpsertVectors({VectorOf(1)}, {Id(1)}, {too_many}).status()));
  CHECK_EQ(*f.Restart().GetMetadata(Id(1)), fields("a"));
}

}  // namespace
}  // namespace gvdb::storage
