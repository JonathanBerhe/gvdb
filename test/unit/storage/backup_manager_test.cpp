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
#include <cstdint>
#include <filesystem>
#include <memory>
#include <ranges>
#include <string>
#include <vector>

#include "core/config.h"
#include "core/types.h"
#include "core/vector.h"
#include "index/index_factory.h"
#include "storage/backup/backup_manager.h"
#include "storage/backup/backup_manifest.h"
#include "storage/backup/restore_manager.h"
#include "storage/objstore/object_store.h"
#include "storage/segment/segment_manager.h"
#include "support/temp_dir.h"
#include "support/vectors.h"
#include "support/wait.h"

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

struct BackupFixture {
  // Declared first, so the folder is removed after everything that uses it.
  gvdb::test::ScopedTempDir scoped_dir{"gvdb_backup_test"};
  std::string test_dir = scoped_dir.str();
  std::string flushed_root;
  std::string tmp_root;
  std::unique_ptr<index::IndexFactory> factory;
  std::shared_ptr<SegmentManager> store;
  std::unique_ptr<InMemoryObjectStore> object_store;
  core::CollectionId collection_id{1};
  core::Dimension dimension = 4;
  core::MetricType metric = core::MetricType::L2;
  core::IndexType index_type = core::IndexType::FLAT;

  BackupFixture() {
    flushed_root = test_dir + "/segments";
    tmp_root = test_dir + "/tmp";
    fs::create_directories(flushed_root);
    fs::create_directories(tmp_root);
    factory = std::make_unique<index::IndexFactory>();
    store = std::make_shared<SegmentManager>(flushed_root, factory.get());
    object_store = std::make_unique<InMemoryObjectStore>();
  }

  // Adds the vectors with the ids `first` to `first + n - 1` to a segment.
  void WriteIds(core::SegmentId segment, uint64_t first, size_t n) {
    REQUIRE(store
                ->WriteVectors(segment, gvdb::test::RandomVectors(n, dimension, first),
                               gvdb::test::SequentialIds(n, first))
                .ok());
  }

  // Backs up every shard of a collection whose shards are all on `store`.
  void BackUpShards(BackupManager& manager, uint32_t num_shards, const std::string& backup_id) {
    std::vector<core::ShardId> shards;
    shards.reserve(num_shards);
    for (uint32_t i = 0; i < num_shards; ++i) {
      shards.push_back(core::MakeShardId(static_cast<uint16_t>(i)));
    }
    auto id = manager.StartBackupDistributed(
        "c", collection_id, dimension, metric, index_type, 1, shards,
        std::vector<uint64_t>(num_shards, 1), MakeS3Target("p"),
        [&](const std::string& backup, core::ShardId shard, uint64_t term,
            const BackupTarget& target) {
          return manager.RunShardBackup(backup, collection_id, shard, term, target, store);
        },
        backup_id);
    REQUIRE(id.ok());
    REQUIRE_EQ(WaitForBackup(manager, *id), BackupState::COMPLETED);
  }

  // Seed a growing segment with `n` deterministic vectors.
  core::SegmentId SeedGrowingSegment(size_t n) {
    auto sid_or = store->CreateSegment(collection_id, dimension, metric);
    REQUIRE(sid_or.ok());
    auto seg = store->GetSegment(*sid_or);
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
};

TEST_SUITE("BackupManager") {
  TEST_CASE_FIXTURE(BackupFixture, "single-shard backup writes manifests") {
    SeedGrowingSegment(3);

    BackupManager mgr(MakeBackupOptions());
    auto id_or =
        mgr.StartBackupSingleShard("products", collection_id, dimension, metric, index_type,
                                   /*num_shards=*/1, /*replication_factor=*/1, core::MakeShardId(0),
                                   /*primary_term=*/1, MakeS3Target("bk"), store, "bk-fixed");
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
    auto id_or =
        mgr.StartBackupSingleShard("products", collection_id, dimension, metric, index_type,
                                   /*num_shards=*/1, /*replication_factor=*/1, core::MakeShardId(0),
                                   /*primary_term=*/1, MakeS3Target("bk"), store, "bk-polled");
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
    auto first =
        mgr.StartBackupSingleShard("c", collection_id, dimension, metric, index_type, 1, 1,
                                   core::MakeShardId(0), 1, MakeS3Target(), store, "bk-same");
    REQUIRE(first.ok());
    REQUIRE_EQ(WaitForBackup(mgr, *first), BackupState::COMPLETED);

    // Second call with the same requested id must not start a fresh run.
    auto second =
        mgr.StartBackupSingleShard("c", collection_id, dimension, metric, index_type, 1, 1,
                                   core::MakeShardId(0), 1, MakeS3Target(), store, "bk-same");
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
    auto r = mgr.StartBackupSingleShard("c", collection_id, dimension, metric, index_type, 1, 1,
                                        core::MakeShardId(0), 1, unset, store);
    CHECK_FALSE(r.ok());
  }

  TEST_CASE_FIXTURE(BackupFixture, "rejects S3 bucket mismatch") {
    SeedGrowingSegment(1);
    BackupManager mgr(MakeBackupOptions());
    BackupTarget wrong{S3BackupTarget{"other-bucket", "p"}};
    auto r = mgr.StartBackupSingleShard("c", collection_id, dimension, metric, index_type, 1, 1,
                                        core::MakeShardId(0), 1, wrong, store);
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
    auto r = mgr.StartBackupSingleShard("c", collection_id, dimension, metric, index_type, 1, 1,
                                        core::MakeShardId(0), 1, escape, store);
    CHECK_FALSE(r.ok());
  }

}  // TEST_SUITE("BackupManager")

TEST_SUITE("RestoreManager") {
  TEST_CASE_FIXTURE(BackupFixture, "round-trip: backup, restore into fresh store, vectors match") {
    // 1. Build a collection on `store` and back it up.
    auto src_seg_id = SeedGrowingSegment(5);
    (void)src_seg_id;

    BackupManager bmgr(MakeBackupOptions());
    auto bid =
        bmgr.StartBackupSingleShard("c", collection_id, dimension, metric, index_type, 1, 1,
                                    core::MakeShardId(0), 1, MakeS3Target("p"), store, "bk-rt");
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
    auto* restored = restore_store->GetSegment(segs[0]);
    REQUIRE(restored != nullptr);
    CHECK_EQ(restored->GetVectorCount(), 5u);
    CHECK_EQ(restored->GetDimension(), dimension);
  }

  TEST_CASE_FIXTURE(BackupFixture, "A restore of two shards gives each vector back once") {
    // One node holds both shards. Each segment has vectors of both, because a
    // node writes to any segment of the collection that has room.
    const auto shard0 = core::ShardSegmentId(collection_id, 0);
    const auto shard1 = core::ShardSegmentId(collection_id, 1);
    for (const auto id : {shard0, shard1}) {
      REQUIRE(store->CreateSegmentWithId(id, collection_id, dimension, metric, index_type).ok());
    }
    const auto rotated = store->CreateSegment(collection_id, dimension, metric);
    REQUIRE(rotated.ok());
    WriteIds(shard0, 1, 10);
    WriteIds(shard1, 11, 10);
    WriteIds(*rotated, 21, 10);
    core::IndexConfig flat;
    flat.index_type = index_type;
    flat.dimension = dimension;
    REQUIRE(store->SealSegment(shard0, flat).ok());
    REQUIRE(store->FlushSegment(shard0).ok());

    BackupManager backups(MakeBackupOptions());
    BackUpShards(backups, 2, "bk-two");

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

    std::vector<uint64_t> ids;
    for (const auto segment : restored->GetCollectionSegments(target)) {
      for (const auto vector_id : restored->GetSegment(segment)->GetAllVectorIds()) {
        ids.push_back(core::ToUInt64(vector_id));
      }
    }
    std::ranges::sort(ids);
    CHECK_EQ(ids, std::views::iota(uint64_t{1}, uint64_t{31}) | std::ranges::to<std::vector>());

    // The index of the sealed segment has only the vectors that it kept.
    const auto found = restored->SearchCollection(
        target, gvdb::test::RandomVectors(10, dimension, 1).front(), /*k=*/30);
    REQUIRE(found.ok());
    CHECK_EQ(found->entries.size(), 30);
    CHECK_EQ(core::ToUInt64(found->entries.front().id), 1);
  }

  TEST_CASE_FIXTURE(BackupFixture, "A shard without vectors restores to an empty segment") {
    const auto shard0 = core::ShardSegmentId(collection_id, 0);
    REQUIRE(store->CreateSegmentWithId(shard0, collection_id, dimension, metric, index_type).ok());
    REQUIRE(store
                ->WriteVectors(shard0, gvdb::test::RandomVectors(1, dimension, 1),
                               {core::MakeVectorId(2)})
                .ok());
    BackupManager backups(MakeBackupOptions());
    BackUpShards(backups, 2, "bk-empty");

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
    CHECK_EQ(restored->GetSegment(target_shard1)->GetVectorCount(), 0);
  }

  TEST_CASE_FIXTURE(BackupFixture, "ReadManifest returns the parsed top manifest") {
    SeedGrowingSegment(1);
    BackupManager bmgr(MakeBackupOptions());
    auto bid =
        bmgr.StartBackupSingleShard("c", collection_id, dimension, metric, index_type, 1, 1,
                                    core::MakeShardId(0), 1, MakeS3Target("p"), store, "bk-read");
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
