// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Unit tests for BackupManager and RestoreManager. The exercised path is
// the single-shard, single-node configuration that ships in this commit;
// multi-shard coordinator orchestration lands in a later commit and
// reuses RunShardBackup / RunShardRestore directly. The tests rely on
// InMemoryObjectStore as the IObjectStore so they're hermetic and fast.

#include <doctest/doctest.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <future>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <thread>
#include <vector>

#include "absl/strings/str_cat.h"
#include "core/config.h"
#include "core/types.h"
#include "core/vector.h"
#include "index/index_factory.h"
#include "storage/backup/backup_manager.h"
#include "storage/backup/backup_manifest.h"
#include "storage/backup/restore_manager.h"
#include "storage/objstore/object_store.h"
#include "storage/segment/segment_manager.h"
#include "support/failing_index_factory.h"
#include "support/hooked_object_store.h"
#include "support/next_index_factory.h"
#include "support/segment_changes.h"
#include "support/temp_dir.h"
#include "support/unloadable_segment_store.h"
#include "support/vectors.h"
#include "support/wait.h"
#include "support/waiting_index.h"
#include "support/write_gate.h"

namespace {

namespace fs = std::filesystem;
using namespace gvdb;
using namespace gvdb::storage;

// Wait for a backup to terminate. Returns its final state, or RUNNING when
// it is still not done after the WaitFor timeout, so the suite never hangs.
BackupState WaitForBackup(BackupManager& mgr, const std::string& id) {
  BackupState state = BackupState::RUNNING;
  const bool done = gvdb::test::WaitFor([&] {
    auto s = mgr.GetStatus(id);
    REQUIRE(s.ok());
    state = s->state;
    return state == BackupState::COMPLETED || state == BackupState::FAILED ||
           state == BackupState::CANCELLED;
  });
  return done ? state : BackupState::RUNNING;  // RUNNING: timed out
}

BackupState WaitForRestore(RestoreManager& mgr, const std::string& id) {
  BackupState state = BackupState::RUNNING;
  const bool done = gvdb::test::WaitFor([&] {
    auto s = mgr.GetStatus(id);
    REQUIRE(s.ok());
    state = s->state;
    return state == BackupState::COMPLETED || state == BackupState::FAILED;
  });
  return done ? state : BackupState::RUNNING;  // RUNNING: timed out
}

// Calls `on_get` with the ID of each segment that the caller asks for.
class WatchedSegmentStore : public gvdb::test::UnloadableSegmentStore {
 public:
  using UnloadableSegmentStore::UnloadableSegmentStore;

  std::function<void(core::SegmentId)> on_get;
  // ListSegments says that this segment is only in object storage.
  std::optional<core::SegmentId> only_remote;

  std::vector<SegmentSummary> ListSegments() const override {
    auto summaries = UnloadableSegmentStore::ListSegments();
    for (auto& summary : summaries) summary.only_remote = summary.segment_id == only_remote;
    return summaries;
  }

  absl::StatusOr<std::shared_ptr<Segment>> GetSegment(core::SegmentId id) override {
    if (on_get) on_get(id);
    return UnloadableSegmentStore::GetSegment(id);
  }
};

struct BackupFixture {
  // Declared first, so the folder is removed after everything that uses it.
  gvdb::test::ScopedTempDir scoped_dir{"gvdb_backup_test"};
  std::string test_dir = scoped_dir.str();
  std::string flushed_root;
  std::string tmp_root;
  std::unique_ptr<gvdb::test::NextIndexFactory> factory;
  std::shared_ptr<WatchedSegmentStore> store;
  std::unique_ptr<gvdb::test::HookedObjectStore> object_store;
  core::CollectionId collection_id{1};
  core::Dimension dimension = 4;
  core::MetricType metric = core::MetricType::L2;
  core::IndexType index_type = core::IndexType::FLAT;

  BackupFixture() {
    flushed_root = test_dir + "/segments";
    tmp_root = test_dir + "/tmp";
    fs::create_directories(flushed_root);
    fs::create_directories(tmp_root);
    factory = std::make_unique<gvdb::test::NextIndexFactory>();
    store = std::make_shared<WatchedSegmentStore>(flushed_root, factory.get());
    object_store = std::make_unique<gvdb::test::HookedObjectStore>();
  }

  // Adds the vectors with the ids `first` to `first + n - 1` to a segment.
  void WriteIds(core::SegmentId segment, uint64_t first, size_t n) {
    REQUIRE(store
                ->WriteVectors(segment, gvdb::test::RandomVectors(n, dimension, first),
                               gvdb::test::SequentialIds(n, first))
                .ok());
  }

  // Seed a growing segment with `n` deterministic vectors.
  core::SegmentId SeedGrowingSegment(size_t n) {
    auto sid_or = store->CreateSegment(collection_id, dimension, metric);
    REQUIRE(sid_or.ok());
    auto seg = store->GetSegment(*sid_or).value_or(nullptr);
    REQUIRE(seg != nullptr);
    std::vector<core::Vector> vectors;
    std::vector<core::VectorId> ids;
    vectors.reserve(n);
    ids.reserve(n);
    for (size_t i = 0; i < n; ++i) {
      std::vector<float> v(dimension);
      for (size_t d = 0; d < static_cast<size_t>(dimension); ++d) {
        v[d] = static_cast<float>(i * 10 + d);
      }
      vectors.emplace_back(std::move(v));
      ids.push_back(core::MakeVectorId(i + 1));
    }
    auto add = seg->AddVectors(vectors, ids);
    REQUIRE(add.ok());
    return *sid_or;
  }

  BackupManagerOptions MakeBackupOptions() {
    BackupManagerOptions opts;
    opts.default_object_store = object_store.get();
    opts.s3_bucket = "test-bucket";
    opts.flushed_segments_root = flushed_root;
    opts.tmp_dir = tmp_root + "/backup";
    opts.gvdb_version = "test";
    opts.node_id = 1;
    opts.max_concurrent_jobs = 1;
    return opts;
  }

  RestoreManagerOptions MakeRestoreOptions() {
    RestoreManagerOptions opts;
    opts.default_object_store = object_store.get();
    opts.s3_bucket = "test-bucket";
    opts.staging_dir = tmp_root + "/restore";
    opts.max_concurrent_jobs = 1;
    return opts;
  }

  BackupTarget MakeS3Target(const std::string& prefix = "bk") {
    return BackupTarget{S3BackupTarget{"test-bucket", prefix}};
  }

  absl::Status BackUpShard(BackupManager& backups, const std::string& backup_id) {
    return backups
        .RunShardBackup(backup_id, collection_id, core::MakeShardId(0), /*primary_term=*/0,
                        MakeS3Target(), store)
        .status();
  }

  // The number of vectors that a restore of the backup gives.
  size_t VectorsInBackup(const std::string& backup_id) {
    auto restored =
        std::make_shared<SegmentManager>(test_dir + "/restored_" + backup_id, factory.get());
    RestoreManager restores(MakeRestoreOptions());
    REQUIRE(restores
                .RunShardRestore(MakeS3Target(), backup_id, collection_id, core::MakeShardId(0),
                                 restored)
                .ok());
    size_t vectors = 0;
    for (const auto& segment : restored->ListSegments()) vectors += segment.vectors;
    return vectors;
  }
};

TEST_SUITE("BackupManager") {
  TEST_CASE_FIXTURE(BackupFixture, "single-shard backup writes manifests") {
    SeedGrowingSegment(3);

    BackupManager mgr(MakeBackupOptions());
    auto id_or = mgr.StartBackupLocal("products", collection_id, dimension, metric, index_type,
                                      /*num_shards=*/1, MakeS3Target("bk"), store, "bk-fixed");
    REQUIRE(id_or.ok());
    CHECK_EQ(*id_or, "bk-fixed");

    auto final_state = WaitForBackup(mgr, *id_or);
    REQUIRE_EQ(final_state, BackupState::COMPLETED);

    // The two manifest objects must exist at their canonical keys.
    auto top_key = "bk/" + BackupManifest::TopManifestKey("bk-fixed");
    auto shard_key = "bk/" + BackupManifest::ShardManifestKey("bk-fixed", 0);
    auto exists_top = object_store->ObjectExists(top_key);
    REQUIRE(exists_top.ok());
    CHECK(*exists_top);
    auto exists_shard = object_store->ObjectExists(shard_key);
    REQUIRE(exists_shard.ok());
    CHECK(*exists_shard);

    // The top manifest must report a single shard pointing at the shard manifest.
    auto top_json = object_store->GetObject(top_key);
    REQUIRE(top_json.ok());
    auto parsed = BackupManifest::DeserializeTop(*top_json);
    REQUIRE(parsed.ok());
    CHECK_EQ(parsed->backup_id, "bk-fixed");
    CHECK_EQ(parsed->collection.collection_name, "products");
    CHECK_EQ(parsed->collection.dimension, 4);
    REQUIRE_EQ(parsed->shards.size(), 1u);
    CHECK_EQ(parsed->shards[0].shard_id, 0u);
    CHECK_EQ(parsed->shards[0].manifest_key, shard_key);
  }

  // The worker thread sets the manifest URI while GetStatus reads it. The
  // test reads the status while the backup runs, so the two happen at the
  // same time, and the reads return the URI once the backup completes.
  TEST_CASE_FIXTURE(BackupFixture, "GetStatus can read a backup while it completes") {
    // Enough vectors that the backup runs while the test reads its status.
    SeedGrowingSegment(20000);
    BackupManager mgr(MakeBackupOptions());
    auto id_or = mgr.StartBackupLocal("products", collection_id, dimension, metric, index_type,
                                      /*num_shards=*/1, MakeS3Target("bk"), store, "bk-polled");
    REQUIRE(id_or.ok());

    std::string manifest_uri;
    REQUIRE(gvdb::test::WaitFor(
        [&] {
          auto status = mgr.GetStatus(*id_or);
          if (!status.ok() || status->state != BackupState::COMPLETED) return false;
          manifest_uri = status->manifest_uri;
          return true;
        },
        std::chrono::seconds(30), std::chrono::milliseconds(0)));
    CHECK_EQ(manifest_uri, "s3://test-bucket/bk/" + BackupManifest::TopManifestKey("bk-polled"));
  }

  TEST_CASE_FIXTURE(BackupFixture, "requested_backup_id is idempotent") {
    SeedGrowingSegment(2);

    BackupManager mgr(MakeBackupOptions());
    auto first = mgr.StartBackupLocal("c", collection_id, dimension, metric, index_type, 1,
                                      MakeS3Target(), store, "bk-same");
    REQUIRE(first.ok());
    REQUIRE_EQ(WaitForBackup(mgr, *first), BackupState::COMPLETED);

    // Second call with the same requested id must not start a fresh run.
    auto second = mgr.StartBackupLocal("c", collection_id, dimension, metric, index_type, 1,
                                       MakeS3Target(), store, "bk-same");
    REQUIRE(second.ok());
    CHECK_EQ(*first, *second);
    // Same status reported (no FAILED transition from re-queue).
    auto status = mgr.GetStatus(*second);
    REQUIRE(status.ok());
    CHECK_EQ(status->state, BackupState::COMPLETED);
  }

  TEST_CASE_FIXTURE(BackupFixture, "rejects unset target") {
    SeedGrowingSegment(1);
    BackupManager mgr(MakeBackupOptions());
    BackupTarget unset;
    auto r =
        mgr.StartBackupLocal("c", collection_id, dimension, metric, index_type, 1, unset, store);
    CHECK_FALSE(r.ok());
  }

  TEST_CASE_FIXTURE(BackupFixture, "rejects S3 bucket mismatch") {
    SeedGrowingSegment(1);
    BackupManager mgr(MakeBackupOptions());
    BackupTarget wrong{S3BackupTarget{"other-bucket", "p"}};
    auto r =
        mgr.StartBackupLocal("c", collection_id, dimension, metric, index_type, 1, wrong, store);
    CHECK_FALSE(r.ok());
  }

  TEST_CASE_FIXTURE(BackupFixture, "GetStatus surfaces NotFound for unknown id") {
    BackupManager mgr(MakeBackupOptions());
    auto r = mgr.GetStatus("never-allocated");
    CHECK_FALSE(r.ok());
  }

  TEST_CASE_FIXTURE(BackupFixture, "LocalBackupTarget rejects paths outside the allowlist") {
    SeedGrowingSegment(1);
    auto opts = MakeBackupOptions();
    opts.local_root_allowlist = test_dir + "/allowed";
    fs::create_directories(opts.local_root_allowlist);
    BackupManager mgr(std::move(opts));
    BackupTarget escape{LocalBackupTarget{"/tmp/somewhere/else"}};
    auto r =
        mgr.StartBackupLocal("c", collection_id, dimension, metric, index_type, 1, escape, store);
    CHECK_FALSE(r.ok());
  }

  TEST_CASE_FIXTURE(BackupFixture, "A backup does not start while a write to the shard runs") {
    SeedGrowingSegment(3);
    auto options = MakeBackupOptions();
    options.running_write_limit = std::chrono::milliseconds(10);
    BackupManager backups(options);
    auto write = backups.WriteGate().BeginWrite(0);
    absl::Status status;
    std::thread([&] { status = BackUpShard(backups, "bk-early"); }).join();
    CHECK(absl::IsUnavailable(status));
    write.unlock();
    CHECK(BackUpShard(backups, "bk-late").ok());
    CHECK_EQ(VectorsInBackup("bk-late"), 3);
  }

  TEST_CASE_FIXTURE(BackupFixture, "A backup has no write that came during its uploads") {
    const auto sealed = SeedGrowingSegment(3);
    core::IndexConfig flat;
    flat.index_type = index_type;
    flat.dimension = dimension;
    REQUIRE(store->SealSegment(sealed, flat).ok());
    REQUIRE(store->FlushSegment(sealed).ok());
    SUBCASE("the sealed segment is on this node") {}
    SUBCASE("the sealed segment is in object storage") { store->only_remote = sealed; }
    const auto sealed_segment = store->GetSegment(sealed).value();
    REQUIRE(sealed_segment->DeleteVectors({core::MakeVectorId(1)}).ok());
    const std::vector growing{store->CreateSegment(collection_id, dimension, metric).value(),
                              store->CreateSegment(collection_id, dimension, metric).value()};
    WriteIds(growing[0], 100, 5);
    WriteIds(growing[1], 200, 7);

    BackupManager backups(MakeBackupOptions());
    uint64_t next_id = 1000;
    object_store->on_upload = [&](const std::string&) {
      // The writes do not wait for the uploads.
      CHECK(gvdb::test::CanPauseWrites(backups.WriteGate(), 0));
      for (const auto segment : growing) WriteIds(segment, next_id++, 1);
      return absl::OkStatus();
    };
    // The load of a segment from object storage can take long. The writes do
    // not wait for it, but they wait for the copies of the other segments.
    store->on_get = [&](core::SegmentId id) {
      const bool writes_run = gvdb::test::CanPauseWrites(backups.WriteGate(), 0);
      if (id == sealed && !store->only_remote) {
        // This delete comes after the copy of the changes.
        if (writes_run) CHECK(sealed_segment->DeleteVectors({core::MakeVectorId(2)}).ok());
        return;
      }
      CHECK_EQ(writes_run, id == sealed);
    };
    REQUIRE(BackUpShard(backups, "bk").ok());
    store->on_get = nullptr;
    CHECK_GT(next_id, 1000);
    CHECK_EQ(VectorsInBackup("bk"), 14);
  }

  TEST_CASE_FIXTURE(BackupFixture, "A backup and a rebuild of a segment can run together") {
    const auto id = SeedGrowingSegment(6);
    core::IndexConfig flat;
    flat.index_type = index_type;
    flat.dimension = dimension;
    REQUIRE(store->SealSegment(id, flat).ok());
    REQUIRE(store->FlushSegment(id).ok());
    REQUIRE(store->GetSegment(id).value()->DeleteVectors(gvdb::test::SequentialIds(2)).ok());
    BackupManager backups(MakeBackupOptions());

    size_t other_vectors = 0;
    SUBCASE("the rebuild comes during the uploads") {
      // The backup copies this segment after the other one.
      const auto last = core::MakeSegmentId(std::numeric_limits<uint64_t>::max());
      REQUIRE(store->CreateSegmentWithId(last, collection_id, dimension, metric, index_type).ok());
      WriteIds(last, 100, 1);
      other_vectors = 1;
      std::vector<absl::StatusCode> rebuilds;
      object_store->on_upload = [&](const std::string&) {
        rebuilds.push_back(store->RebuildSegment(id).code());
        return absl::OkStatus();
      };
      REQUIRE(BackUpShard(backups, "bk").ok());
      object_store->on_upload = nullptr;
      REQUIRE_GT(rebuilds.size(), 1);
      CHECK_EQ(rebuilds.front(), absl::StatusCode::kUnavailable);
      // The backup keeps the files only until their upload.
      CHECK(std::ranges::contains(rebuilds, absl::StatusCode::kOk));
    }
    SUBCASE("the backup comes while the rebuild writes the files") {
      auto owned = std::make_unique<gvdb::test::WaitingIndex>(
          dimension, metric, gvdb::test::WaitingIndex::Step::kWrite);
      auto* index = owned.get();
      factory->next = std::move(owned);
      auto rebuild = std::async(std::launch::async, [&] { return store->RebuildSegment(id); });
      index->started.wait();
      const auto files = store->GetSegment(id).value()->KeepFiles(test_dir + "/changes_copy.log");
      const auto status = BackUpShard(backups, "bk");
      index->go_on.count_down();
      CHECK(absl::IsNotFound(files.status()));
      CHECK(status.ok());
      CHECK(rebuild.get().ok());
    }
    CHECK_EQ(VectorsInBackup("bk"), 4 + other_vectors);
    CHECK_EQ(store->GetSegment(id).value()->GetIndexedCount(), 4);
  }

  TEST_CASE_FIXTURE(BackupFixture, "A backup sees that a segment was loaded again") {
    const auto id = SeedGrowingSegment(6);
    core::IndexConfig flat;
    flat.index_type = index_type;
    flat.dimension = dimension;
    REQUIRE(store->SealSegment(id, flat).ok());
    REQUIRE(store->FlushSegment(id).ok());
    REQUIRE(store->GetSegment(id).value()->DeleteVectors(gvdb::test::SequentialIds(2)).ok());
    bool rebuild = false;
    SUBCASE("with the same files") {}
    SUBCASE("with other files") { rebuild = true; }

    BackupManager backups(MakeBackupOptions());
    bool loaded = false;
    // The writes run again after the backup has the changes of the segment.
    store->on_get = [&](core::SegmentId) {
      if (loaded || !gvdb::test::CanPauseWrites(backups.WriteGate(), 0)) return;
      loaded = true;
      REQUIRE(store->DropSegment(id, /*delete_files=*/false).ok());
      REQUIRE(store->LoadAllSegments().ok());
      if (rebuild) REQUIRE(store->RebuildSegment(id).ok());
      // This delete comes after the start of the backup.
      REQUIRE(store->GetSegment(id).value()->DeleteVectors({core::MakeVectorId(3)}).ok());
    };
    const auto status = BackUpShard(backups, "bk");
    store->on_get = nullptr;
    REQUIRE(loaded);
    if (rebuild) {
      CHECK(absl::IsUnavailable(status));
    } else {
      REQUIRE(status.ok());
      CHECK_EQ(VectorsInBackup("bk"), 4);
    }
  }

  TEST_CASE_FIXTURE(BackupFixture, "Two backups can copy one shard at the same time") {
    SeedGrowingSegment(3);
    BackupManager backups(MakeBackupOptions());
    object_store->on_upload = [&](const std::string&) {
      object_store->on_upload = nullptr;
      return BackUpShard(backups, "bk-second");
    };
    REQUIRE(BackUpShard(backups, "bk-first").ok());
    CHECK_EQ(VectorsInBackup("bk-first"), 3);
    CHECK_EQ(VectorsInBackup("bk-second"), 3);
  }

  TEST_CASE_FIXTURE(BackupFixture, "A backup leaves no temporary files") {
    SeedGrowingSegment(3);
    const auto options = MakeBackupOptions();
    // A process that ended during a backup left these.
    fs::create_directories(options.tmp_dir + "/old/segment_1");
    BackupManager backups(options);
    CHECK_FALSE(fs::exists(options.tmp_dir + "/old"));

    REQUIRE(BackUpShard(backups, "bk-good").ok());
    CHECK(fs::is_empty(options.tmp_dir));
    object_store->on_upload = [](const std::string&) { return absl::UnavailableError("down"); };
    CHECK(absl::IsUnavailable(BackUpShard(backups, "bk-bad")));
    CHECK(fs::is_empty(options.tmp_dir));
  }

}  // TEST_SUITE("BackupManager")

TEST_SUITE("RestoreManager") {
  TEST_CASE_FIXTURE(BackupFixture, "round-trip: backup, restore into fresh store, vectors match") {
    // 1. Build a collection on `store` and back it up.
    const auto src_seg_id = SeedGrowingSegment(5);

    BackupManager bmgr(MakeBackupOptions());
    auto bid = bmgr.StartBackupLocal("c", collection_id, dimension, metric, index_type, 1,
                                     MakeS3Target("p"), store, "bk-rt");
    REQUIRE(bid.ok());
    REQUIRE_EQ(WaitForBackup(bmgr, *bid), BackupState::COMPLETED);

    // 2. Construct a *separate* SegmentManager rooted at a different
    //    flushed dir to play the role of the restore target. We share the
    //    InMemoryObjectStore so the restore can fetch what the backup
    //    wrote, same instance, different consumers.
    auto restore_factory = std::make_unique<index::IndexFactory>();
    auto restore_dir = test_dir + "/restored";
    fs::create_directories(restore_dir);
    auto restore_store = std::make_shared<SegmentManager>(restore_dir, restore_factory.get());

    // Sanity: target store starts empty.
    CHECK_EQ(restore_store->GetCollectionSegments(collection_id).size(), 0u);

    // 3. Restore.
    RestoreManager rmgr(MakeRestoreOptions());
    auto rid = rmgr.StartRestoreLocal(MakeS3Target("p"), "bk-rt", collection_id, "restored",
                                      {core::MakeShardId(0)}, restore_store);
    REQUIRE(rid.ok());
    REQUIRE_EQ(WaitForRestore(rmgr, *rid), BackupState::COMPLETED);

    // 4. The restored store should now have a segment with our 5 vectors.
    auto segs = restore_store->GetCollectionSegments(collection_id);
    REQUIRE_EQ(segs.size(), 1u);
    auto restored = restore_store->GetSegment(segs[0]).value_or(nullptr);
    REQUIRE(restored != nullptr);
    CHECK_EQ(restored->GetVectorCount(), 5u);
    CHECK_EQ(restored->GetDimension(), dimension);
    // A failover before the restore cannot have lost this data.
    CHECK_GT(restored->GetFirstVersion(), store->GetSegment(src_seg_id).value()->GetVersion());
    CHECK_EQ(restored->GetVersion(), restored->GetFirstVersion());
  }

  TEST_CASE_FIXTURE(BackupFixture, "A backup fails when a segment does not load") {
    const auto segment = SeedGrowingSegment(3);
    store->unloadable = {segment};
    BackupManager backups(MakeBackupOptions());
    const auto backup =
        backups.StartBackupLocal("c", collection_id, dimension, metric, index_type,
                                 /*num_shards=*/1, MakeS3Target("p"), store, "bk-outage");
    REQUIRE(backup.ok());
    CHECK_EQ(WaitForBackup(backups, *backup), BackupState::FAILED);
  }

  // The index build of a full segment runs, or the flush after it.
  TEST_CASE_FIXTURE(BackupFixture, "A backup has a sealed segment that is not on the disk yet") {
    const auto segment = SeedGrowingSegment(3);
    core::IndexConfig flat;
    flat.index_type = index_type;
    flat.dimension = dimension;
    REQUIRE(store->SealSegment(segment, flat).ok());
    BackupManager backups(MakeBackupOptions());
    const auto backup =
        backups.StartBackupLocal("c", collection_id, dimension, metric, index_type,
                                 /*num_shards=*/1, MakeS3Target("p"), store, "bk-sealed");
    REQUIRE(backup.ok());
    REQUIRE_EQ(WaitForBackup(backups, *backup), BackupState::COMPLETED);

    const auto target = core::MakeCollectionId(5);
    auto restored = std::make_shared<SegmentManager>(test_dir + "/restored", factory.get());
    RestoreManager restores(MakeRestoreOptions());
    REQUIRE(
        restores
            .RunShardRestore(MakeS3Target("p"), "bk-sealed", target, core::MakeShardId(0), restored)
            .ok());
    const auto found = restored->SearchCollection(target,
                                                  store->GetSegment(segment)
                                                      .value()
                                                      ->GetVectors({core::MakeVectorId(2)}, false)
                                                      .found_vectors.front(),
                                                  /*k=*/10);
    REQUIRE(found.ok());
    REQUIRE_EQ(found->entries.size(), 3);
    CHECK_EQ(core::ToUInt64(found->entries.front().id), 2);

    // A restart keeps the version of the restored segment.
    const auto id = restored->GetCollectionSegments(target).at(0);
    const auto version = restored->GetSegment(id).value()->GetVersion();
    restored = std::make_shared<SegmentManager>(test_dir + "/restored", factory.get());
    REQUIRE(restored->LoadAllSegments().ok());
    CHECK_EQ(restored->GetSegment(id).value()->GetVersion(), version);
  }

  TEST_CASE_FIXTURE(BackupFixture, "A backup has the changes of a sealed segment") {
    const auto id =
        *store->CreateSegment(collection_id, gvdb::test::kChangesDimension, core::MetricType::L2);
    REQUIRE(gvdb::test::AddSixVectors(**store->GetSegment(id)).ok());
    core::IndexConfig flat;
    flat.index_type = core::IndexType::FLAT;
    flat.dimension = gvdb::test::kChangesDimension;
    REQUIRE(store->SealSegment(id, flat).ok());
    SUBCASE("the segment is not on the disk yet") {}
    SUBCASE("the segment is on the disk") { REQUIRE(store->FlushSegment(id).ok()); }
    REQUIRE(store->ChangeSegment(id, gvdb::test::ChangeFourVectors).ok());
    BackupManager backups(MakeBackupOptions());
    REQUIRE(BackUpShard(backups, "bk").ok());

    const auto target = core::MakeCollectionId(5);
    const std::string folder = test_dir + "/restored";
    auto restored = std::make_shared<SegmentManager>(folder, factory.get());
    RestoreManager restores(MakeRestoreOptions());
    REQUIRE(restores.RunShardRestore(MakeS3Target(), "bk", target, core::MakeShardId(0), restored)
                .ok());
    // The second pass reads the segment after a restart.
    for (int pass = 0; pass < 2; ++pass) {
      const auto ids = restored->GetCollectionSegments(target);
      REQUIRE_EQ(ids.size(), 1);
      gvdb::test::CheckFourChanges(**restored->GetSegment(ids[0]));
      restored = std::make_shared<SegmentManager>(folder, factory.get());
      REQUIRE(restored->LoadAllSegments().ok());
    }
  }

  TEST_CASE_FIXTURE(BackupFixture, "A restore keeps a segment of the target that does not load") {
    SeedGrowingSegment(3);
    BackupManager backups(MakeBackupOptions());
    const auto backup =
        backups.StartBackupLocal("c", collection_id, dimension, metric, index_type,
                                 /*num_shards=*/1, MakeS3Target("p"), store, "bk-target");
    REQUIRE(backup.ok());
    REQUIRE_EQ(WaitForBackup(backups, *backup), BackupState::COMPLETED);

    const core::CollectionId target{2};
    const auto target_segment = core::ShardSegmentId(target, 0);
    REQUIRE(store->CreateSegmentWithId(target_segment, target, dimension, metric, index_type).ok());
    WriteIds(target_segment, 101, 5);
    store->unloadable = {target_segment};
    RestoreManager restores(MakeRestoreOptions());
    const auto restore = restores.StartRestoreLocal(MakeS3Target("p"), "bk-target", target, "t",
                                                    {core::MakeShardId(0)}, store);
    REQUIRE(restore.ok());
    CHECK_EQ(WaitForRestore(restores, *restore), BackupState::FAILED);
    store->unloadable.clear();
    const auto kept = store->GetSegment(target_segment);
    REQUIRE(kept.ok());
    CHECK_EQ((*kept)->GetVectorCount(), 5);
  }

  TEST_CASE_FIXTURE(BackupFixture, "A restore works on a node that cannot build the index") {
    const auto segment = core::ShardSegmentId(collection_id, 0);
    REQUIRE(store->CreateSegmentWithId(segment, collection_id, dimension, metric, index_type).ok());
    WriteIds(segment, 1, 10);
    core::IndexConfig flat;
    flat.index_type = index_type;
    flat.dimension = dimension;
    REQUIRE(store->SealSegment(segment, flat).ok());
    REQUIRE(store->FlushSegment(segment).ok());
    // The backup has no index either.
    fs::remove(fs::path(store->GetBasePath()) / absl::StrCat("segment_", core::ToUInt64(segment)) /
               "index.faiss");
    BackupManager backups(MakeBackupOptions());
    const auto backup =
        backups.StartBackupLocal("c", collection_id, dimension, metric, index_type,
                                 /*num_shards=*/1, MakeS3Target("p"), store, "bk-index");
    REQUIRE(backup.ok());
    REQUIRE_EQ(WaitForBackup(backups, *backup), BackupState::COMPLETED);

    const auto target = core::MakeCollectionId(5);
    gvdb::test::FailingIndexFactory failing(/*create=*/true);
    auto restored = std::make_shared<SegmentManager>(test_dir + "/restored", &failing);
    RestoreManager restores(MakeRestoreOptions());
    const auto restore = restores.StartRestoreLocal(MakeS3Target("p"), "bk-index", target, "t",
                                                    {core::MakeShardId(0)}, restored);
    REQUIRE(restore.ok());
    CHECK_EQ(WaitForRestore(restores, *restore), BackupState::COMPLETED);

    index::IndexFactory factory;
    SegmentManager restarted(test_dir + "/restored", &factory);
    REQUIRE(restarted.LoadAllSegments().ok());
    for (SegmentManager* node : {restored.get(), &restarted}) {
      const auto found = node->SearchCollection(
          target, gvdb::test::RandomVectors(10, dimension, 1).front(), /*k=*/10);
      REQUIRE(found.ok());
      REQUIRE_EQ(found->entries.size(), 10);
      CHECK_EQ(core::ToUInt64(found->entries.front().id), 1);
    }
  }

  TEST_CASE_FIXTURE(BackupFixture, "A restore of two shards gives each vector back once") {
    // One node holds both shards. Shard 0 has a second segment, because its
    // first one is sealed.
    const auto shard0 = core::ShardSegmentId(collection_id, 0);
    const auto shard1 = core::ShardSegmentId(collection_id, 1);
    for (const auto id : {shard0, shard1}) {
      REQUIRE(store->CreateSegmentWithId(id, collection_id, dimension, metric, index_type).ok());
    }
    WriteIds(shard0, 1, 10);
    WriteIds(shard1, 11, 10);
    core::IndexConfig flat;
    flat.index_type = index_type;
    flat.dimension = dimension;
    REQUIRE(store->SealSegment(shard0, flat).ok());
    REQUIRE(store->FlushSegment(shard0).ok());
    const auto second = store->GetWritableSegment(collection_id, 0, 0);
    REQUIRE(second != nullptr);
    WriteIds(second->GetId(), 21, 10);

    BackupManager backups(MakeBackupOptions());
    const auto backup =
        backups.StartBackupLocal("c", collection_id, dimension, metric, index_type,
                                 /*num_shards=*/2, MakeS3Target("p"), store, "bk-two");
    REQUIRE(backup.ok());
    REQUIRE_EQ(WaitForBackup(backups, *backup), BackupState::COMPLETED);

    // The target is another collection on one node, with an empty segment for
    // each shard.
    const auto target = core::MakeCollectionId(5);
    auto factory2 = std::make_unique<index::IndexFactory>();
    auto restored = std::make_shared<SegmentManager>(test_dir + "/restored", factory2.get());
    for (uint16_t i = 0; i < 2; ++i) {
      REQUIRE(restored
                  ->CreateSegmentWithId(core::ShardSegmentId(target, i), target, dimension, metric,
                                        index_type)
                  .ok());
    }
    RestoreManager restores(MakeRestoreOptions());
    auto id = restores.StartRestoreLocal(MakeS3Target("p"), "bk-two", target, "restored",
                                         {core::MakeShardId(0), core::MakeShardId(1)}, restored);
    REQUIRE(id.ok());
    REQUIRE_EQ(WaitForRestore(restores, *id), BackupState::COMPLETED);

    const auto ids_of_shard = [&](uint32_t shard) {
      std::vector<uint64_t> ids;
      for (const auto segment : restored->GetShardSegments(target, shard)) {
        for (const auto vector_id : restored->GetSegment(segment).value()->GetAllVectorIds()) {
          ids.push_back(core::ToUInt64(vector_id));
        }
      }
      std::ranges::sort(ids);
      return ids;
    };
    auto expected = std::views::iota(uint64_t{1}, uint64_t{11}) | std::ranges::to<std::vector>();
    std::ranges::copy(std::views::iota(uint64_t{21}, uint64_t{31}), std::back_inserter(expected));
    CHECK_EQ(ids_of_shard(0), expected);
    CHECK_EQ(ids_of_shard(1),
             std::views::iota(uint64_t{11}, uint64_t{21}) | std::ranges::to<std::vector>());

    const auto found = restored->SearchCollection(
        target, gvdb::test::RandomVectors(10, dimension, 1).front(), /*k=*/30);
    REQUIRE(found.ok());
    CHECK_EQ(found->entries.size(), 30);
    CHECK_EQ(core::ToUInt64(found->entries.front().id), 1);
  }

  TEST_CASE_FIXTURE(BackupFixture, "A shard without vectors restores to an empty segment") {
    for (uint32_t i = 0; i < 2; ++i) {
      REQUIRE(store
                  ->CreateSegmentWithId(core::ShardSegmentId(collection_id, i), collection_id,
                                        dimension, metric, index_type)
                  .ok());
    }
    WriteIds(core::ShardSegmentId(collection_id, 0), 2, 1);
    BackupManager backups(MakeBackupOptions());
    const auto backup =
        backups.StartBackupLocal("c", collection_id, dimension, metric, index_type,
                                 /*num_shards=*/2, MakeS3Target("p"), store, "bk-empty");
    REQUIRE(backup.ok());
    REQUIRE_EQ(WaitForBackup(backups, *backup), BackupState::COMPLETED);

    const auto target = core::MakeCollectionId(5);
    const auto target_shard1 = core::ShardSegmentId(target, 1);
    auto factory2 = std::make_unique<index::IndexFactory>();
    auto restored = std::make_shared<SegmentManager>(test_dir + "/restored", factory2.get());
    REQUIRE(
        restored->CreateSegmentWithId(target_shard1, target, dimension, metric, index_type).ok());
    RestoreManager restores(MakeRestoreOptions());
    REQUIRE(
        restores
            .RunShardRestore(MakeS3Target("p"), "bk-empty", target, core::MakeShardId(1), restored)
            .ok());
    REQUIRE_EQ(restored->GetCollectionSegments(target).size(), 1);
    CHECK_EQ(restored->GetSegment(target_shard1).value()->GetVectorCount(), 0);
  }

  TEST_CASE_FIXTURE(BackupFixture, "ReadManifest returns the parsed top manifest") {
    SeedGrowingSegment(1);
    BackupManager bmgr(MakeBackupOptions());
    auto bid = bmgr.StartBackupLocal("c", collection_id, dimension, metric, index_type, 1,
                                     MakeS3Target("p"), store, "bk-read");
    REQUIRE(bid.ok());
    REQUIRE_EQ(WaitForBackup(bmgr, *bid), BackupState::COMPLETED);

    RestoreManager rmgr(MakeRestoreOptions());
    auto m = rmgr.ReadManifest(MakeS3Target("p"), "bk-read");
    REQUIRE(m.ok());
    CHECK_EQ(m->backup_id, "bk-read");
    CHECK_EQ(m->collection.dimension, dimension);
    CHECK_EQ(m->collection.metric, static_cast<int32_t>(metric));
  }

}  // TEST_SUITE("RestoreManager")

}  // namespace
