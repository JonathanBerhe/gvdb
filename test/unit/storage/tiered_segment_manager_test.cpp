// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// TieredSegmentManager behavior that SegmentManager does not have: uploads,
// the manifest, retries and remote copies. The ISegmentStore behavior that
// both stores share is in segment_store_contract_test.cpp.

#include "storage/segment/tiered_segment_manager.h"
#include "index/index_factory.h"
#include "storage/objstore/object_store.h"
#include "support/hooked_object_store.h"
#include "support/segment_changes.h"
#include "support/temp_dir.h"
#include "support/vectors.h"
#include "support/wait.h"

#include <doctest/doctest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace gvdb::storage {
namespace {

const std::string kPrefix = "test-prefix";
const std::string kManifestKey = kPrefix + "/manifest.json";

// Object store that fails the first N Put operations, then behaves like the
// in-memory store. Models a transient object-store outage (e.g. MinIO
// XMinioStorageFull) that later recovers. Each failed upload attempt consumes
// exactly one failing Put because UploadSegmentToS3 returns on the first error.
class FlakyObjectStore : public InMemoryObjectStore {
 public:
  explicit FlakyObjectStore(int put_failures) : remaining_failures_(put_failures) {}

  // Ends the outage: every later Put succeeds.
  void StopFailing() { remaining_failures_.store(0); }

  // How many Put operations the store has rejected so far. Each rejected
  // Put is one failed upload attempt.
  int RejectedPuts() const { return rejected_puts_.load(); }

  absl::Status PutObject(const std::string& key, const std::string& data) override {
    if (ConsumeFailure()) {
      return absl::InternalError("injected object-store put failure");
    }
    return InMemoryObjectStore::PutObject(key, data);
  }

  absl::Status PutObjectFromFile(const std::string& key,
                                 const std::string& local_file_path) override {
    if (ConsumeFailure()) {
      return absl::InternalError("injected object-store put failure");
    }
    return InMemoryObjectStore::PutObjectFromFile(key, local_file_path);
  }

 private:
  // Returns true (and burns one failure) while failures remain.
  bool ConsumeFailure() {
    int cur = remaining_failures_.load();
    while (cur > 0) {
      if (remaining_failures_.compare_exchange_weak(cur, cur - 1)) {
        rejected_puts_.fetch_add(1);
        return true;
      }
    }
    return false;
  }

  std::atomic<int> remaining_failures_;
  std::atomic<int> rejected_puts_{0};
};

// In-memory object store that rejects every file upload of one segment, so
// that segment's upload always fails and GetFailedUploads() reports it.
class SegmentRejectingObjectStore : public InMemoryObjectStore {
 public:
  // Call before any segment is flushed. Upload threads read the value only
  // after FlushSegment hands them the task through the pool's queue lock.
  void RejectSegment(core::SegmentId id) {
    rejected_key_part_ = "/segments/" + std::to_string(core::ToUInt64(id)) + "/";
  }

  absl::Status PutObjectFromFile(const std::string& key,
                                 const std::string& local_file_path) override {
    if (!rejected_key_part_.empty() && key.contains(rejected_key_part_)) {
      return absl::InternalError("injected put failure for a rejected segment");
    }
    return InMemoryObjectStore::PutObjectFromFile(key, local_file_path);
  }

 private:
  std::string rejected_key_part_;
};

// In-memory object store whose first file upload waits until Release(), so
// a test can act while an upload runs.
class BlockingObjectStore : public InMemoryObjectStore {
 public:
  // True once the first file upload waits.
  bool Blocked() const { return blocked_.load(); }
  void Release() {
    {
      std::scoped_lock lock(mutex_);
      released_ = true;
    }
    released_cv_.notify_all();
  }

  absl::Status PutObjectFromFile(const std::string& key,
                                 const std::string& local_file_path) override {
    if (!first_put_done_.exchange(true)) {
      blocked_.store(true);
      std::unique_lock lock(mutex_);
      released_cv_.wait(lock, [this] { return released_; });
    }
    return InMemoryObjectStore::PutObjectFromFile(key, local_file_path);
  }

 private:
  std::atomic<bool> first_put_done_{false};
  std::atomic<bool> blocked_{false};
  std::mutex mutex_;
  std::condition_variable released_cv_;
  bool released_ = false;
};

void CopyObjects(InMemoryObjectStore& source, InMemoryObjectStore& target) {
  const auto keys = source.ListObjects("");
  REQUIRE(keys.ok());
  for (const auto& key : *keys) {
    const auto data = source.GetObject(key);
    REQUIRE(data.ok());
    REQUIRE(target.PutObject(key, *data).ok());
  }
}

// The objects of another store, and a count of the file uploads. The caller
// shares the count, so it can read it after the manager and the store are gone.
class CountingObjectStore : public InMemoryObjectStore {
 public:
  CountingObjectStore(InMemoryObjectStore& source, std::shared_ptr<std::atomic<int>> file_uploads)
      : file_uploads_(std::move(file_uploads)) {
    CopyObjects(source, *this);
  }

  absl::Status PutObjectFromFile(const std::string& key,
                                 const std::string& local_file_path) override {
    file_uploads_->fetch_add(1);
    return InMemoryObjectStore::PutObjectFromFile(key, local_file_path);
  }

 private:
  std::shared_ptr<std::atomic<int>> file_uploads_;
};

// Object store that can refuse the reads and the writes of the manifest. The
// other objects are not affected.
class ManifestOutageObjectStore : public InMemoryObjectStore {
 public:
  void RefuseReads(bool refuse) { refuse_reads_.store(refuse); }
  void RefuseNextWrite() { refuse_next_write_.store(true); }

  absl::StatusOr<std::string> GetObject(const std::string& key) override {
    if (key == kManifestKey && refuse_reads_.load()) {
      return absl::UnavailableError("injected manifest read failure");
    }
    return InMemoryObjectStore::GetObject(key);
  }

  absl::Status PutObject(const std::string& key, const std::string& data) override {
    if (key == kManifestKey && refuse_next_write_.exchange(false)) {
      return absl::UnavailableError("injected manifest write failure");
    }
    return InMemoryObjectStore::PutObject(key, data);
  }

 private:
  std::atomic<bool> refuse_reads_{false};
  std::atomic<bool> refuse_next_write_{false};
};

struct TieredTest {
  // Holds the local and the cache folder, and removes both at the end.
  test::ScopedTempDir temp_dir_{"gvdb_tiered_test"};
  std::unique_ptr<index::IndexFactory> index_factory_;
  core::Dimension dimension_ = static_cast<core::Dimension>(128);
  core::MetricType metric_ = core::MetricType::L2;
  core::CollectionId collection_id_ = core::CollectionId(1);
  const std::string test_dir_ = (temp_dir_ / "local").string();
  const std::string cache_dir_ = (temp_dir_ / "cache").string();
  std::uint32_t next_seed_ = 42;

  TieredTest() {
    std::filesystem::create_directories(test_dir_);
    index_factory_ = std::make_unique<index::IndexFactory>();
  }

  // A tiered manager on the fixture's dirs, and a non-owning pointer to its
  // object store for inspection.
  template <typename Store>
  struct TieredWith {
    std::unique_ptr<TieredSegmentManager> tiered;
    Store* store;  // non-owning
  };

  template <typename Store>
  TieredWith<Store> MakeTieredOver(
      std::unique_ptr<Store> object_store, int upload_threads,
      std::chrono::milliseconds retry_delay, size_t cache_bytes = size_t{256} * 1024 * 1024,
      std::chrono::milliseconds changes_delay = std::chrono::hours(1)) {
    auto* store_ptr = object_store.get();
    auto local = std::make_unique<SegmentManager>(test_dir_, index_factory_.get());
    auto cache = std::make_unique<SegmentCache>(cache_dir_, cache_bytes);
    auto tiered = std::make_unique<TieredSegmentManager>(std::move(local), std::move(object_store),
                                                         std::move(cache), kPrefix, upload_threads,
                                                         retry_delay, changes_delay);
    return {std::move(tiered), store_ptr};
  }

  // A healthy in-memory store never fails an upload, so no retry runs and
  // the retry delay does not matter.
  TieredWith<InMemoryObjectStore> MakeTieredWithStore(int upload_threads = 1) {
    return MakeTieredOver(std::make_unique<InMemoryObjectStore>(), upload_threads,
                          std::chrono::seconds(3));
  }

  // Tiered manager backed by a FlakyObjectStore with a millisecond-scale retry
  // delay so background retries can be observed quickly in tests.
  TieredWith<FlakyObjectStore> MakeTieredFlaky(int put_failures,
                                               std::chrono::milliseconds retry_delay) {
    return MakeTieredOver(std::make_unique<FlakyObjectStore>(put_failures),
                          /*upload_threads=*/1, retry_delay);
  }

  // The room that `segments` segments of MakeRemoteOnly need in the cache.
  size_t CacheBytesFor(size_t segments) const {
    return segments * 10 * static_cast<size_t>(dimension_) * sizeof(float);
  }

  // A manager after a restart on a new local disk: `segments` segments of 10
  // vectors each are only in its object store.
  TieredWith<test::HookedObjectStore> MakeRemoteOnly(size_t segments,
                                                     size_t cache_bytes = size_t{256} * 1024 *
                                                                          1024) {
    auto objects = std::make_unique<test::HookedObjectStore>();
    {
      auto [tiered, store] = MakeTieredWithStore();
      for (size_t i = 0; i < segments; ++i) {
        const auto id = SealOneSegment(*tiered, 10, /*first_id=*/(i * 10) + 1);
        REQUIRE(tiered->FlushSegment(id).ok());
      }
      REQUIRE_EQ(WaitForManifestEntries(*store, segments).size(), segments);
      CopyObjects(*store, *objects);
    }
    std::filesystem::remove_all(test_dir_);
    std::filesystem::create_directories(test_dir_);
    auto remote_only = MakeTieredOver(std::move(objects), /*upload_threads=*/1,
                                      std::chrono::seconds(3), cache_bytes);
    REQUIRE(remote_only.tiered->LoadAllSegments().ok());
    REQUIRE_EQ(remote_only.tiered->GetCollectionSegments(collection_id_).size(), segments);
    return remote_only;
  }

  absl::StatusOr<size_t> CountFound(TieredSegmentManager& tiered) {
    const auto found = tiered.SearchCollection(collection_id_, MakeVectors(1)[0], /*k=*/1000);
    if (!found.ok()) return found.status();
    return found->entries.size();
  }

  core::IndexConfig FlatIndexConfig() const {
    core::IndexConfig config;
    config.index_type = core::IndexType::FLAT;
    config.dimension = dimension_;
    config.metric_type = metric_;
    return config;
  }

  // Create, populate and seal a segment; returns its id.
  core::SegmentId SealOneSegment(TieredSegmentManager& tiered, size_t count,
                                 uint64_t first_id = 1) {
    auto seg_id = *tiered.CreateSegment(collection_id_, dimension_, metric_);
    auto vectors = MakeVectors(count);
    auto ids = MakeIds(count, first_id);
    REQUIRE(tiered.WriteVectors(seg_id, vectors, ids).ok());
    REQUIRE(tiered.SealSegment(seg_id, FlatIndexConfig()).ok());
    return seg_id;
  }

  // Create, populate, seal, and flush a segment; returns its id.
  core::SegmentId FlushOneSegment(TieredSegmentManager& tiered, size_t count) {
    auto seg_id = SealOneSegment(tiered, count);
    REQUIRE(tiered.FlushSegment(seg_id).ok());
    return seg_id;
  }

  // Each call uses the next seed, so two calls in one case give different
  // vectors and every run gives the same ones.
  std::vector<core::Vector> MakeVectors(size_t count) {
    return test::RandomVectors(count, dimension_, next_seed_++);
  }

  std::vector<core::VectorId> MakeIds(size_t count, uint64_t start = 1) {
    return test::SequentialIds(count, start);
  }

  // A change for ChangeSegment.
  static std::function<absl::Status(Segment&)> DeleteVector(uint64_t id) {
    return
        [id](Segment& segment) { return segment.DeleteVectors({core::MakeVectorId(id)}).status(); };
  }

  // Waits until the only entry of the manifest has this version.
  static bool WaitForVersion(InMemoryObjectStore& store, uint64_t version) {
    return test::WaitFor([&] {
      const auto entries = WaitForManifestEntries(store, 1);
      return entries.size() == 1 && entries[0].version == version;
    });
  }

  // Object-store key prefix of a segment in the fixture's collection.
  std::string SegmentKeyPrefix(core::SegmentId id) const {
    return kPrefix + "/collections/" + std::to_string(core::ToUInt32(collection_id_)) +
           "/segments/" + std::to_string(core::ToUInt64(id)) + "/";
  }

  // Polls the manifest until it lists `expected` entries. Returns the entries
  // of the last successful read, so a timeout shows up as a size mismatch.
  static std::vector<ManifestEntry> WaitForManifestEntries(InMemoryObjectStore& store,
                                                           size_t expected) {
    std::vector<ManifestEntry> entries;
    (void)test::WaitFor([&] {
      auto manifest = store.GetObject(kManifestKey);
      if (!manifest.ok()) return false;
      auto parsed = SegmentManifest::Deserialize(*manifest);
      if (!parsed.ok()) return false;
      entries = std::move(*parsed);
      return entries.size() == expected;
    });
    return entries;
  }
};

TEST_CASE_FIXTURE(TieredTest, "ManifestDiscovery") {
  // Phase 1: Create, write, seal, flush to populate S3
  auto [tiered1, store1] = MakeTieredWithStore();
  auto seg_id = *tiered1->CreateSegment(collection_id_, dimension_, metric_);

  auto vectors = MakeVectors(50);
  auto ids = MakeIds(50);
  REQUIRE(tiered1->WriteVectors(seg_id, vectors, ids).ok());

  core::IndexConfig config;
  config.index_type = core::IndexType::FLAT;
  config.dimension = dimension_;
  config.metric_type = metric_;
  REQUIRE(tiered1->SealSegment(seg_id, config).ok());
  REQUIRE(tiered1->FlushSegment(seg_id).ok());

  // Wait for the upload. The helper reads and deserializes the manifest, so
  // one entry back means the manifest was created and parses.
  auto entries = WaitForManifestEntries(*store1, 1);
  REQUIRE_EQ(entries.size(), 1);
  CHECK_EQ(entries[0].vector_count, 50);
}

TEST_CASE_FIXTURE(TieredTest,
                  "An upload keeps the entries of a manifest that startup did not read") {
  ManifestEntry uploaded;
  uploaded.segment_id = 7;
  uploaded.collection_id = 9;
  uploaded.dimension = dimension_;
  uploaded.vector_count = 50;
  auto [tiered, store] = MakeTieredOver(std::make_unique<ManifestOutageObjectStore>(),
                                        /*upload_threads=*/1, std::chrono::milliseconds(10));
  REQUIRE(store->PutObject(kManifestKey, SegmentManifest::Serialize({uploaded})).ok());

  // The object store does not answer at startup, nor for the first upload.
  store->RefuseReads(true);
  REQUIRE(tiered->LoadAllSegments().ok());
  const auto flushed = FlushOneSegment(*tiered, 20);
  REQUIRE(test::WaitFor([&, &tiered = tiered] { return !tiered->GetFailedUploads().empty(); }));

  store->RefuseReads(false);
  const auto entries = WaitForManifestEntries(*store, 2);
  REQUIRE_EQ(entries.size(), 2);
  CHECK_EQ(entries[0].segment_id, 7);
  CHECK_EQ(entries[1].segment_id, core::ToUInt64(flushed));
  // The late read also finds the segment that is only in the object store.
  CHECK_EQ(tiered->GetCollectionSegments(core::MakeCollectionId(9)).size(), 1);
}

TEST_CASE_FIXTURE(TieredTest, "An upload whose manifest entry is not written runs again") {
  auto [tiered, store] = MakeTieredOver(std::make_unique<ManifestOutageObjectStore>(),
                                        /*upload_threads=*/1, std::chrono::milliseconds(10));
  store->RefuseNextWrite();
  const auto flushed = FlushOneSegment(*tiered, 20);

  const auto entries = WaitForManifestEntries(*store, 1);
  REQUIRE_EQ(entries.size(), 1);
  CHECK_EQ(entries[0].segment_id, core::ToUInt64(flushed));
}

TEST_CASE_FIXTURE(TieredTest, "ListSegments does not load a segment that is only remote") {
  ManifestEntry uploaded;
  uploaded.segment_id = 7;
  uploaded.collection_id = core::ToUInt32(collection_id_);
  uploaded.dimension = dimension_;
  uploaded.vector_count = 50;
  // The manifest is the only object, so a load of the segment would fail.
  auto object_store = std::make_unique<InMemoryObjectStore>();
  REQUIRE(object_store->PutObject(kManifestKey, SegmentManifest::Serialize({uploaded})).ok());
  auto tiered =
      MakeTieredOver(std::move(object_store), /*upload_threads=*/1, std::chrono::seconds(3)).tiered;
  REQUIRE(tiered->LoadAllSegments().ok());

  const auto counts = tiered->ListSegments();
  REQUIRE_EQ(counts.size(), 1);
  CHECK_EQ(counts[0].segment_id, core::MakeSegmentId(7));
  CHECK_EQ(counts[0].collection_id, collection_id_);
  CHECK_EQ(counts[0].vectors, 50);
}

TEST_CASE_FIXTURE(TieredTest, "A drop of a segment that is only remote needs no download") {
  auto [tiered, store] = MakeRemoteOnly(1);
  store->on_download = [](const std::string& /*key*/) {
    return absl::InternalError("the segment is damaged");
  };
  const auto segments = tiered->ListSegments();
  REQUIRE_EQ(segments.size(), 1);
  const auto id = segments[0].segment_id;

  CHECK(tiered->DropSegment(id, /*delete_files=*/true).ok());
  CHECK(tiered->ListSegments().empty());
  CHECK_EQ(store->ListObjects("").value(), std::vector<std::string>{kManifestKey});
  CHECK(absl::IsNotFound(tiered->DropSegment(id, /*delete_files=*/true)));
}

TEST_CASE_FIXTURE(TieredTest, "A collection that is only remote takes the segments of an import") {
  auto tiered = MakeRemoteOnly(1).tiered;

  auto segment = tiered->MakeSegment(collection_id_, 0);
  REQUIRE(segment.ok());
  CHECK_EQ((*segment)->GetDimension(), dimension_);
  REQUIRE((*segment)->AddVectors(MakeVectors(5), MakeIds(5, 101)).ok());
  std::vector<std::unique_ptr<Segment>> segments;
  segments.push_back(std::move(*segment));
  REQUIRE(tiered->AddSegments(std::move(segments)).ok());
  CHECK_EQ(tiered->GetCollectionSegments(collection_id_).size(), 2);
}

TEST_CASE_FIXTURE(TieredTest, "An import does not take a segment that does not load for none") {
  auto [tiered, store] = MakeRemoteOnly(1);
  store->on_download = [](const std::string& /*key*/) {
    return absl::InternalError("injected download failure");
  };
  CHECK(absl::IsUnavailable(tiered->MakeSegment(collection_id_, 0).status()));
}

TEST_CASE_FIXTURE(TieredTest, "A search does not skip a segment that does not load") {
  auto [tiered, store] = MakeRemoteOnly(2);
  const auto ids = tiered->GetCollectionSegments(collection_id_);
  store->on_download = [&](const std::string& key) -> absl::Status {
    if (!key.starts_with(SegmentKeyPrefix(ids[1]))) return absl::OkStatus();
    return absl::InternalError("injected download failure");
  };
  const auto during_outage = CountFound(*tiered);
  CHECK(absl::IsUnavailable(during_outage.status()));
  CHECK(during_outage.status().message().contains("injected download failure"));

  store->on_download = nullptr;
  const auto after_outage = CountFound(*tiered);
  REQUIRE(after_outage.ok());
  CHECK_EQ(*after_outage, 20);
}

TEST_CASE_FIXTURE(TieredTest, "A segment whose files are gone is not an empty one") {
  auto [tiered, store] = MakeRemoteOnly(1);
  const auto id = tiered->GetCollectionSegments(collection_id_)[0];
  REQUIRE(store->DeleteObject(SegmentKeyPrefix(id) + "vectors.bin").ok());
  CHECK(absl::IsUnavailable(CountFound(*tiered).status()));
}

TEST_CASE_FIXTURE(TieredTest, "A restart does not use the files of a download that stopped") {
  auto objects = std::make_unique<InMemoryObjectStore>();
  {
    auto [tiered, store] = MakeRemoteOnly(1);
    store->on_download = [](const std::string& key) -> absl::Status {
      if (key.ends_with("/metadata.txt")) return absl::OkStatus();
      return absl::InternalError("injected download failure");
    };
    CHECK_FALSE(CountFound(*tiered).ok());
    CopyObjects(*store, *objects);
  }
  auto tiered =
      MakeTieredOver(std::move(objects), /*upload_threads=*/1, std::chrono::seconds(3)).tiered;
  REQUIRE(tiered->LoadAllSegments().ok());
  const auto segments = tiered->ListSegments();
  REQUIRE_EQ(segments.size(), 1);
  CHECK_EQ(segments[0].vectors, 10);
  const auto found = CountFound(*tiered);
  REQUIRE(found.ok());
  CHECK_EQ(*found, 10);
}

TEST_CASE_FIXTURE(TieredTest, "Readers that load a segment at the same time all get it") {
  auto [tiered, store] = MakeRemoteOnly(1);
  const auto id = tiered->GetCollectionSegments(collection_id_)[0];
  std::atomic<int> downloads{0};
  store->on_download = [&](const std::string& /*key*/) {
    downloads.fetch_add(1);
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    return absl::OkStatus();
  };
  std::atomic<int> loaded{0};
  {
    std::vector<std::thread> readers;
    readers.reserve(8);
    for (int i = 0; i < 8; ++i) {
      readers.emplace_back([&] {
        if (tiered->GetSegment(id).ok()) loaded.fetch_add(1);
      });
    }
    for (auto& reader : readers) reader.join();
  }
  CHECK_EQ(loaded.load(), 8);
  CHECK_EQ(downloads.load(), 4);  // one for each file
}

TEST_CASE_FIXTURE(TieredTest, "A search covers more segments than the cache can hold") {
  auto tiered = MakeRemoteOnly(3, CacheBytesFor(1)).tiered;
  const auto found = CountFound(*tiered);
  REQUIRE(found.ok());
  CHECK_EQ(*found, 30);
}

TEST_CASE_FIXTURE(TieredTest,
                  "The cache drops the segment that was not read for the longest time") {
  auto [tiered, store] = MakeRemoteOnly(3, CacheBytesFor(2));
  const auto ids = tiered->GetCollectionSegments(collection_id_);
  std::set<std::string> downloaded;
  store->on_download = [&](const std::string& key) {
    downloaded.insert(key.substr(0, key.rfind('/') + 1));
    return absl::OkStatus();
  };
  // The third load needs room, and the first segment was read again.
  for (const auto i : {0, 1, 0, 2}) REQUIRE(tiered->GetSegment(ids[i]).ok());
  REQUIRE_EQ(downloaded.size(), 3);

  downloaded.clear();
  REQUIRE(tiered->GetSegment(ids[0]).ok());
  CHECK(downloaded.empty());
  REQUIRE(tiered->GetSegment(ids[1]).ok());
  CHECK_EQ(downloaded, std::set{SegmentKeyPrefix(ids[1])});
}

TEST_CASE_FIXTURE(TieredTest, "A drop waits for the load of its segment") {
  auto [tiered, store] = MakeRemoteOnly(1);
  const auto id = tiered->GetCollectionSegments(collection_id_)[0];
  std::thread dropper;
  store->on_download = [&, &manager = *tiered](const std::string& /*key*/) {
    if (dropper.joinable()) return absl::OkStatus();
    dropper = std::thread([&] { (void)manager.DropSegment(id, /*delete_files=*/true); });
    // Time for the drop to delete the objects, when it does not wait.
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    return absl::OkStatus();
  };
  CHECK(tiered->GetSegment(id).ok());
  REQUIRE(dropper.joinable());
  dropper.join();
  CHECK(tiered->GetCollectionSegments(collection_id_).empty());
}

TEST_CASE_FIXTURE(TieredTest, "A new copy of a segment replaces the uploaded one") {
  auto [tiered, store] = MakeTieredWithStore();
  const auto seg_id = FlushOneSegment(*tiered, 10);
  REQUIRE_EQ(WaitForManifestEntries(*store, 1).size(), 1);

  Segment source(seg_id, collection_id_, dimension_, metric_);
  REQUIRE(source.AddVectors(MakeVectors(20), MakeIds(20)).ok());
  auto copy = Segment::DeserializeFromBytes(*source.SerializeToBytes());
  REQUIRE(copy.ok());
  REQUIRE(tiered->ReplaceSegment(std::move(*copy), [] { return absl::OkStatus(); }).ok());

  // The object store does not keep the old one.
  CHECK(WaitForManifestEntries(*store, 0).empty());
  CHECK(store->ListObjects(SegmentKeyPrefix(seg_id))->empty());

  // The new one gets its own upload after its flush.
  REQUIRE(tiered->SealSegment(seg_id, FlatIndexConfig()).ok());
  REQUIRE(tiered->FlushSegment(seg_id).ok());
  const auto entries = WaitForManifestEntries(*store, 1);
  REQUIRE_EQ(entries.size(), 1);
  CHECK_EQ(entries[0].vector_count, 20);
  CHECK_EQ(entries[0].version, source.GetVersion());
  CHECK_EQ(entries[0].first_version, source.GetFirstVersion());
}

TEST_CASE_FIXTURE(TieredTest, "A refused copy does not stop the upload of a segment") {
  auto parts = MakeTieredOver(std::make_unique<BlockingObjectStore>(), /*upload_threads=*/1,
                              std::chrono::minutes(5));
  const auto seg_id = FlushOneSegment(*parts.tiered, 10);
  REQUIRE(test::WaitFor([&] { return parts.store->Blocked(); }));

  Segment source(seg_id, collection_id_, dimension_, metric_);
  REQUIRE(source.AddVectors(MakeVectors(20), MakeIds(20)).ok());
  auto copy = Segment::DeserializeFromBytes(*source.SerializeToBytes());
  REQUIRE(copy.ok());
  std::thread release([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    parts.store->Release();
  });
  const auto status = parts.tiered->ReplaceSegment(
      std::move(*copy), [] { return absl::FailedPreconditionError("not now"); });
  release.join();
  CHECK_EQ(status.message(), "not now");

  const auto entries = WaitForManifestEntries(*parts.store, 1);
  REQUIRE_EQ(entries.size(), 1);
  CHECK_EQ(entries[0].vector_count, 10);
}

TEST_CASE_FIXTURE(TieredTest, "DropUploadedSegmentRemovesRemoteCopy") {
  // A long retry delay keeps the marker's failed upload in place for the
  // whole test.
  auto parts = MakeTieredOver(std::make_unique<SegmentRejectingObjectStore>(),
                              /*upload_threads=*/1, std::chrono::minutes(5));
  auto& tiered = parts.tiered;
  auto* store = parts.store;

  auto seg_id = SealOneSegment(*tiered, 30);
  auto marker_id = SealOneSegment(*tiered, 10, /*first_id=*/1001);
  store->RejectSegment(marker_id);
  REQUIRE(tiered->FlushSegment(seg_id).ok());
  REQUIRE(tiered->FlushSegment(marker_id).ok());

  // DropSegment removes the remote copy only of a segment it already tracks
  // as remote, and an upload writes the manifest before it starts tracking
  // the segment. So the manifest entry of seg_id is not a safe signal. The
  // failed marker upload is: with one upload thread, uploads run one at a
  // time in flush order, so once GetFailedUploads() lists the marker, the
  // upload of seg_id has returned, tracking included.
  bool marker_failed = test::WaitFor([&] {
    auto failed = tiered->GetFailedUploads();
    return std::ranges::find(failed, marker_id) != failed.end();
  });
  REQUIRE(marker_failed);
  CHECK_EQ(tiered->GetFailedUploads().size(), 1);

  auto before = WaitForManifestEntries(*store, 1);
  REQUIRE_EQ(before.size(), 1);
  CHECK_EQ(before[0].segment_id, core::ToUInt64(seg_id));
  auto objects_before = store->ListObjects(SegmentKeyPrefix(seg_id));
  REQUIRE(objects_before.ok());
  CHECK_FALSE(objects_before->empty());

  REQUIRE(tiered->DropSegment(seg_id, /*delete_files=*/true).ok());

  // The manifest stays and still parses, with no entries left.
  auto manifest = store->GetObject(kManifestKey);
  REQUIRE(manifest.ok());
  auto entries = SegmentManifest::Deserialize(*manifest);
  REQUIRE(entries.ok());
  CHECK(entries->empty());

  // The segment's files are gone from the object store and from local disk.
  auto objects_after = store->ListObjects(SegmentKeyPrefix(seg_id));
  REQUIRE(objects_after.ok());
  CHECK(objects_after->empty());
  CHECK_FALSE(
      std::filesystem::exists(test_dir_ + "/segment_" + std::to_string(core::ToUInt64(seg_id))));

  // Only the marker is left. The dropped segment is not tracked as remote any
  // more, so it is not counted as a remote-only segment.
  CHECK_EQ(tiered->GetSegmentCount(), 1);
}

// A drop during an upload waits until the upload stops, and the stopped
// upload leaves nothing behind: no remote copy, no manifest entry, no
// tracking and no retry. With delete_files false, the local files stay, so
// an upload that does not stop goes on to read the dropped segment.
TEST_CASE_FIXTURE(TieredTest, "DropDuringAnUploadWaitsAndLeavesNothing") {
  bool delete_files = true;
  SUBCASE("delete the local files") { delete_files = true; }
  SUBCASE("keep the local files") { delete_files = false; }
  CAPTURE(delete_files);

  auto parts = MakeTieredOver(std::make_unique<BlockingObjectStore>(), /*upload_threads=*/1,
                              std::chrono::milliseconds(10));
  auto& tiered = parts.tiered;
  auto* store = parts.store;

  auto seg_id = FlushOneSegment(*tiered, 30);
  REQUIRE(test::WaitFor([&] { return store->Blocked(); }));

  std::atomic<bool> dropped{false};
  absl::Status drop_status;
  std::thread dropper([&] {
    drop_status = tiered->DropSegment(seg_id, delete_files);
    dropped.store(true);
  });
  // The drop waits for the upload, which waits for Release().
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  CHECK_FALSE(dropped.load());

  store->Release();
  dropper.join();
  REQUIRE(drop_status.ok());

  auto objects = store->ListObjects(SegmentKeyPrefix(seg_id));
  REQUIRE(objects.ok());
  CHECK(objects->empty());
  CHECK_FALSE(store->GetObject(kManifestKey).ok());
  CHECK_EQ(tiered->GetSegmentCount(), 0);
  CHECK(tiered->GetFailedUploads().empty());
}

TEST_CASE_FIXTURE(TieredTest, "MultipleCollectionsUploadAndSearch") {
  auto [tiered, store] = MakeTieredWithStore();
  const auto collection2 = core::CollectionId(2);

  auto seg1 = *tiered->CreateSegment(collection_id_, dimension_, metric_);
  auto vectors1 = MakeVectors(50);
  auto ids1 = MakeIds(50, 1);
  REQUIRE(tiered->WriteVectors(seg1, vectors1, ids1).ok());

  auto seg2 = *tiered->CreateSegment(collection2, dimension_, metric_);
  auto vectors2 = MakeVectors(50);
  auto ids2 = MakeIds(50, 1000);
  REQUIRE(tiered->WriteVectors(seg2, vectors2, ids2).ok());

  REQUIRE(tiered->SealSegment(seg1, FlatIndexConfig()).ok());
  REQUIRE(tiered->SealSegment(seg2, FlatIndexConfig()).ok());
  REQUIRE(tiered->FlushSegment(seg1).ok());
  REQUIRE(tiered->FlushSegment(seg2).ok());

  // Both uploads land in the one manifest, one entry per collection.
  auto entries = WaitForManifestEntries(*store, 2);
  REQUIRE_EQ(entries.size(), 2);
  std::vector<uint32_t> collections = {entries[0].collection_id, entries[1].collection_id};
  std::ranges::sort(collections);
  const std::vector<uint32_t> expected_collections = {1, 2};
  CHECK_EQ(collections, expected_collections);

  // Each collection still searches on its own after the upload: the query's
  // own id is the top hit, and no hit comes from the other collection.
  auto r1 = tiered->SearchCollection(collection_id_, vectors1[0], 3);
  REQUIRE(r1.ok());
  REQUIRE_FALSE(r1->entries.empty());
  CHECK_EQ(r1->entries[0].id, ids1[0]);
  for (const auto& entry : r1->entries) {
    CHECK_LE(core::ToUInt64(entry.id), uint64_t{50});
  }

  auto r2 = tiered->SearchCollection(collection2, vectors2[0], 3);
  REQUIRE(r2.ok());
  REQUIRE_FALSE(r2->entries.empty());
  CHECK_EQ(r2->entries[0].id, ids2[0]);
  for (const auto& entry : r2->entries) {
    CHECK_GE(core::ToUInt64(entry.id), uint64_t{1000});
  }
}

TEST_CASE_FIXTURE(TieredTest, "ConcurrentFlushesAllReachManifest") {
  // Three upload threads, so the uploads and their manifest updates can
  // overlap.
  auto [tiered, store] = MakeTieredWithStore(/*upload_threads=*/3);

  // Seal all three before flushing any, so the uploads are queued together.
  std::vector<core::SegmentId> seg_ids;
  seg_ids.reserve(3);
  for (uint64_t i = 0; i < 3; ++i) {
    seg_ids.push_back(SealOneSegment(*tiered, 50, /*first_id=*/i * 100 + 1));
  }
  for (auto seg_id : seg_ids) {
    REQUIRE(tiered->FlushSegment(seg_id).ok());
  }

  auto entries = WaitForManifestEntries(*store, 3);
  REQUIRE_EQ(entries.size(), 3);
  std::vector<uint64_t> listed;
  for (const auto& entry : entries) {
    listed.push_back(entry.segment_id);
    CHECK_EQ(entry.vector_count, 50);
  }
  std::vector<uint64_t> expected;
  expected.reserve(seg_ids.size());
  for (auto seg_id : seg_ids) {
    expected.push_back(core::ToUInt64(seg_id));
  }
  std::ranges::sort(listed);
  std::ranges::sort(expected);
  CHECK_EQ(listed, expected);
  CHECK(tiered->GetFailedUploads().empty());
}

TEST_CASE_FIXTURE(TieredTest, "FailedUploadRetriesAndRecovers") {
  // The store rejects every upload until the test has seen the failed state
  // and two rejected attempts (so one retry ran with a doubled backoff),
  // then succeeds. So the failed state cannot come and go between two polls.
  // A short retry base delay keeps the exponential backoff inside the test.
  auto [tiered, store] = MakeTieredFlaky(
      /*put_failures=*/1000000, std::chrono::milliseconds(25));
  auto seg_id = FlushOneSegment(*tiered, 50);

  // The first attempt fails, so the segment must surface as a failed upload.
  std::vector<core::SegmentId> failed;
  bool saw_failure = test::WaitFor([&] {
    failed = tiered->GetFailedUploads();
    return !failed.empty() && store->RejectedPuts() >= 2;
  });
  REQUIRE(saw_failure);
  CHECK_EQ(failed.size(), 1);
  CHECK_EQ(core::ToUInt64(failed[0]), core::ToUInt64(seg_id));

  // The outage ends.
  store->StopFailing();

  // The background retry thread eventually re-drives the upload to success.
  // The manifest is written after the segment files, so wait for it too.
  bool recovered = test::WaitFor([&] {
    return tiered->GetFailedUploads().empty() && store->GetObject("test-prefix/manifest.json").ok();
  });
  CHECK(recovered);
  CHECK(tiered->GetFailedUploads().empty());
  CHECK(store->ObjectCount() > 0);
  CHECK(store->GetObject("test-prefix/manifest.json").ok());
}

TEST_CASE_FIXTURE(TieredTest, "DestructorWithPendingFailedUploadShutsDownCleanly") {
  // Store never recovers, so the segment stays in the failed set indefinitely.
  auto parts = MakeTieredFlaky(
      /*put_failures=*/1000000, std::chrono::milliseconds(25));
  auto& tiered = parts.tiered;
  FlushOneSegment(*tiered, 20);

  // Wait until the upload has failed often enough to reach the error
  // threshold of the retry loop (5 attempts), and is queued for retry again.
  bool failed = test::WaitFor(
      [&] { return parts.store->RejectedPuts() >= 5 && !tiered->GetFailedUploads().empty(); });
  CHECK(failed);

  // Destroying the manager while a failed upload is pending must not hang or
  // crash: the retry thread and upload pool shut down cleanly.
  tiered.reset();
  CHECK(tiered == nullptr);
}

TEST_CASE_FIXTURE(TieredTest, "StartupRedrivesUnuploadedSegments") {
  // Phase 1: flush a segment while every upload is rejected, so it lands on
  // local disk but never reaches the remote manifest.
  {
    auto parts = MakeTieredFlaky(
        /*put_failures=*/1000000, std::chrono::milliseconds(25));
    FlushOneSegment(*parts.tiered, 20);
    bool failed = test::WaitFor([&] { return !parts.tiered->GetFailedUploads().empty(); });
    CHECK(failed);
  }

  // Phase 2: a fresh manager with a healthy store on the same local dirs.
  // Startup reconciliation detects the FLUSHED-but-unlisted segment and
  // re-drives its upload.
  auto [tiered2, store2] = MakeTieredWithStore();
  REQUIRE(tiered2->LoadAllSegments().ok());

  bool uploaded =
      test::WaitFor([&] { return store2->GetObject("test-prefix/manifest.json").ok(); });
  CHECK(uploaded);
  CHECK(store2->ObjectCount() > 0);
  CHECK(tiered2->GetFailedUploads().empty());
}

TEST_CASE_FIXTURE(TieredTest, "RestartUploadsOnlyWhatTheManifestDoesNotDescribe") {
  auto [first, first_store] = MakeTieredWithStore();
  const auto seg_id = FlushOneSegment(*first, 20);
  auto entries = WaitForManifestEntries(*first_store, 1);
  REQUIRE_EQ(entries.size(), 1);

  auto uploads = std::make_shared<std::atomic<int>>(0);
  const auto restart = [&] {
    return MakeTieredOver(std::make_unique<CountingObjectStore>(*first_store, uploads),
                          /*upload_threads=*/1, std::chrono::seconds(3));
  };

  SUBCASE("an uploaded segment is not uploaded again") {
    auto parts = restart();
    REQUIRE(parts.tiered->LoadAllSegments().ok());
    CHECK_EQ(parts.tiered->GetSegmentCount(), 1);
    CHECK_EQ(parts.tiered->GetCollectionSegments(collection_id_).size(), 1);
    // The destructor waits for the uploads in the pool.
    parts.tiered.reset();
    CHECK_EQ(uploads->load(), 0);
  }
  SUBCASE("a drop removes the uploaded segment from the bucket") {
    auto parts = restart();
    REQUIRE(parts.tiered->LoadAllSegments().ok());
    REQUIRE(parts.tiered->DropSegment(seg_id, /*delete_files=*/true).ok());
    CHECK_EQ(parts.tiered->GetSegmentCount(), 0);
    CHECK(WaitForManifestEntries(*parts.store, 0).empty());
    CHECK(parts.store->ListObjects(SegmentKeyPrefix(seg_id))->empty());
  }
  SUBCASE("a segment that differs from its entry is uploaded") {
    entries[0].version += 1;
    entries[0].base_version += 1;
    REQUIRE(first_store->PutObject(kManifestKey, SegmentManifest::Serialize(entries)).ok());
    auto parts = restart();
    REQUIRE(parts.tiered->LoadAllSegments().ok());
    parts.tiered.reset();
    CHECK_EQ(uploads->load(), 3);
  }
  SUBCASE("only the changes of an uploaded segment are uploaded") {
    REQUIRE(first->ChangeSegment(seg_id, DeleteVector(1)).ok());
    const auto version = (*first->GetSegment(seg_id))->GetVersion();
    auto parts = restart();
    REQUIRE(parts.tiered->LoadAllSegments().ok());
    CHECK(WaitForVersion(*parts.store, version));
    parts.tiered.reset();
    CHECK_EQ(uploads->load(), 1);
  }
}

TEST_CASE_FIXTURE(TieredTest, "The object store gets the new files of a rebuilt segment") {
  auto [tiered, store] =
      MakeTieredOver(std::make_unique<test::HookedObjectStore>(), /*upload_threads=*/1,
                     std::chrono::hours(1), size_t{1024} * 1024, std::chrono::milliseconds(5));
  const auto id =
      *tiered->CreateSegment(collection_id_, test::kChangesDimension, core::MetricType::L2);
  REQUIRE(test::AddSixVectors(**tiered->GetSegment(id)).ok());
  auto config = FlatIndexConfig();
  config.dimension = test::kChangesDimension;
  REQUIRE(tiered->SealSegment(id, config).ok());
  REQUIRE(tiered->FlushSegment(id).ok());
  REQUIRE_EQ(WaitForManifestEntries(*store, 1).size(), 1);

  const auto index_key = SegmentKeyPrefix(id) + "index.faiss";
  const auto changes_key = SegmentKeyPrefix(id) + "changes.log";
  absl::Status rebuilt_during_upload;
  bool index_with_new_vectors = false;
  bool upload_fails = false;
  SUBCASE("the upload ends") {}
  SUBCASE("the upload stops before the index") { upload_fails = true; }
  store->on_upload = [&, tiered = tiered.get(), store = store](const std::string& key) {
    if (key == changes_key) rebuilt_during_upload = tiered->RebuildSegment(id);
    if (key.ends_with("/vectors.bin")) index_with_new_vectors = *store->ObjectExists(index_key);
    if (upload_fails && key == index_key) return absl::UnavailableError("down");
    return absl::OkStatus();
  };
  REQUIRE(tiered->ChangeSegment(id, test::ChangeFourVectors).ok());
  const auto version = (*tiered->GetSegment(id))->GetVersion();
  REQUIRE(WaitForVersion(*store, version));
  // An upload reads the files, so a rebuild does not replace them.
  CHECK(absl::IsUnavailable(rebuilt_during_upload));

  CHECK_EQ(tiered->SegmentsToRebuild(), std::vector{id});
  // The upload can still hold the files for a moment.
  REQUIRE(test::WaitFor([&, tiered = tiered.get()] { return tiered->RebuildSegment(id).ok(); }));
  if (upload_fails) {
    REQUIRE(test::WaitFor(
        [&, tiered = tiered.get()] { return tiered->GetFailedUploads().size() == 1; }));
  } else {
    REQUIRE(test::WaitFor([&, store = store] {
      const auto entries = WaitForManifestEntries(*store, 1);
      return entries.size() == 1 && entries[0].base_version == version;
    }));
    CHECK(*store->ObjectExists(index_key));
    CHECK_FALSE(*store->ObjectExists(changes_key));
  }
  // An index must not be there with the vectors of another base.
  CHECK_FALSE(index_with_new_vectors);

  // A node with an empty disk gets the segment with its current vectors.
  auto objects = std::make_unique<InMemoryObjectStore>();
  CopyObjects(*store, *objects);
  tiered.reset();
  std::filesystem::remove_all(test_dir_);
  std::filesystem::create_directories(test_dir_);
  auto other =
      MakeTieredOver(std::move(objects), /*upload_threads=*/1, std::chrono::seconds(3)).tiered;
  REQUIRE(other->LoadAllSegments().ok());
  const auto segment = other->GetSegment(id);
  REQUIRE(segment.ok());
  test::CheckFourChanges(**segment);
  CHECK((*segment)->HasIndex());
  CHECK_EQ((*segment)->GetIndexedCount(), 5);
  CHECK_EQ((*segment)->GetVersion(), version);
}

TEST_CASE_FIXTURE(TieredTest, "The object store gets the changes of an uploaded segment") {
  auto [tiered, store] =
      MakeTieredOver(std::make_unique<test::HookedObjectStore>(), /*upload_threads=*/1,
                     std::chrono::seconds(3), size_t{1024} * 1024, std::chrono::milliseconds(5));
  const auto id =
      *tiered->CreateSegment(collection_id_, test::kChangesDimension, core::MetricType::L2);
  REQUIRE(test::AddSixVectors(**tiered->GetSegment(id)).ok());
  auto config = FlatIndexConfig();
  config.dimension = test::kChangesDimension;
  REQUIRE(tiered->SealSegment(id, config).ok());

  std::mutex mutex;
  std::vector<std::string> keys;
  bool change_during_upload = false;
  SUBCASE("a change after the upload") {}
  SUBCASE("a change during the upload") { change_during_upload = true; }
  store->on_upload = [&, tiered = tiered.get()](const std::string& key) {
    std::unique_lock lock(mutex);
    keys.push_back(key);
    if (!change_during_upload || !key.ends_with("/index.faiss")) return absl::OkStatus();
    lock.unlock();
    return tiered->ChangeSegment(id, test::ChangeFourVectors);
  };
  REQUIRE(tiered->FlushSegment(id).ok());
  REQUIRE_EQ(WaitForManifestEntries(*store, 1).size(), 1);
  if (!change_during_upload) {
    REQUIRE(tiered->ChangeSegment(id, test::ChangeFourVectors).ok());
  }
  CHECK(WaitForVersion(*store, (*tiered->GetSegment(id))->GetVersion()));
  CHECK(tiered->GetFailedUploads().empty());
  {
    // The large files are uploaded once.
    const std::scoped_lock lock(mutex);
    CHECK_EQ(std::ranges::count(keys, SegmentKeyPrefix(id) + "vectors.bin"), 1);
    CHECK_EQ(std::ranges::count(keys, SegmentKeyPrefix(id) + "index.faiss"), 1);
  }

  // A node with an empty disk gets the segment with its changes.
  auto objects = std::make_unique<InMemoryObjectStore>();
  CopyObjects(*store, *objects);
  tiered.reset();
  std::filesystem::remove_all(test_dir_);
  std::filesystem::create_directories(test_dir_);
  auto other =
      MakeTieredOver(std::move(objects), /*upload_threads=*/1, std::chrono::seconds(3)).tiered;
  REQUIRE(other->LoadAllSegments().ok());
  CHECK_EQ(other->ListSegments()[0].vectors, 5);
  const auto segment = other->GetSegment(id);
  REQUIRE(segment.ok());
  test::CheckFourChanges(**segment);
}

TEST_CASE_FIXTURE(TieredTest, "A first upload removes the changes of an older segment") {
  auto [tiered, store] = MakeTieredWithStore();
  const auto id = SealOneSegment(*tiered, 10);
  const auto key = SegmentKeyPrefix(id) + "changes.log";
  REQUIRE(store->PutObject(key, "old changes").ok());
  REQUIRE(tiered->FlushSegment(id).ok());
  REQUIRE_EQ(WaitForManifestEntries(*store, 1).size(), 1);
  CHECK(absl::IsNotFound(store->GetObject(key).status()));
}

TEST_CASE_FIXTURE(TieredTest, "A change loads a segment, and no eviction loses it") {
  auto [tiered, store] = MakeRemoteOnly(2, CacheBytesFor(1));
  const auto ids = tiered->GetCollectionSegments(collection_id_);
  const auto first = (*tiered->GetSegment(ids[0]))->GetAllVectorIds()[0];
  // This load evicts the first segment.
  REQUIRE(tiered->GetSegment(ids[1]).ok());
  std::atomic<int> downloads{0};
  store->on_download = [&](const std::string& /*key*/) {
    downloads.fetch_add(1);
    return absl::OkStatus();
  };
  REQUIRE(tiered->ChangeSegment(ids[0], DeleteVector(core::ToUInt64(first))).ok());
  CHECK_EQ(downloads.load(), 4);

  REQUIRE(tiered->GetSegment(ids[1]).ok());
  CHECK_EQ(downloads.load(), 8);
  const auto segment = tiered->GetSegment(ids[0]);
  REQUIRE(segment.ok());
  CHECK_EQ((*segment)->GetVectorCount(), 9);
  CHECK_EQ(downloads.load(), 8);
}

TEST_CASE_FIXTURE(TieredTest, "A drop removes a segment whose changes wait for their upload") {
  auto [tiered, store] = MakeTieredWithStore();
  const auto id = FlushOneSegment(*tiered, 10);
  REQUIRE_EQ(WaitForManifestEntries(*store, 1).size(), 1);
  REQUIRE(tiered->ChangeSegment(id, DeleteVector(1)).ok());
  CHECK(tiered->GetFailedUploads().empty());
  REQUIRE(tiered->DropSegment(id, /*delete_files=*/true).ok());
  CHECK(WaitForManifestEntries(*store, 0).empty());
  CHECK(store->ListObjects(SegmentKeyPrefix(id))->empty());
}

}  // namespace
}  // namespace gvdb::storage
