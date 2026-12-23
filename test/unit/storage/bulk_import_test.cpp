// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include <doctest/doctest.h>

#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <optional>
#include <set>
#include <string>

#include "core/config.h"
#include "core/types.h"
#include "core/vector.h"
#include "index/index_factory.h"
#include "storage/import/bulk_importer.h"
#include "storage/import/import_id.h"
#include "storage/import/npy_reader.h"
#include "storage/objstore/object_store.h"
#include "storage/segment/segment_manager.h"
#include "support/npy.h"
#include "support/temp_dir.h"
#include "support/wait.h"

namespace {

namespace fs = std::filesystem;
using gvdb::test::ScopedTempDir;

// Helper: write a valid .npy float32 file with shape (num_vectors, dimension),
// with sequential values for easy verification.
std::string WriteTestNpy(const std::string& dir, size_t num_vectors, size_t dimension,
                         const std::string& name = "test.npy") {
  fs::create_directories(dir);
  std::string path = dir + "/" + name;
  std::ofstream file(path, std::ios::binary);
  file << gvdb::test::BuildNpy(num_vectors, dimension, [dimension](size_t row, size_t column) {
    return static_cast<float>(row * dimension + column) * 0.001f;
  });
  return path;
}

// Helper: write an invalid file (not .npy)
std::string WriteGarbageFile(const std::string& dir) {
  fs::create_directories(dir);
  std::string path = dir + "/garbage.bin";
  std::ofstream file(path, std::ios::binary);
  file << "this is not a numpy file";
  file.close();
  return path;
}

constexpr const char* kTempDirPrefix = "gvdb_bulk_import_test";

bool IsTerminal(gvdb::storage::ImportState state) {
  return state == gvdb::storage::ImportState::COMPLETED ||
         state == gvdb::storage::ImportState::FAILED ||
         state == gvdb::storage::ImportState::CANCELLED;
}

// Waits until the job is COMPLETED, FAILED or CANCELLED. Returns false when
// the job is unknown or still not done when the wait times out.
bool WaitForTerminalState(const gvdb::storage::BulkImporter& importer,
                          const std::string& import_id) {
  return gvdb::test::WaitFor([&] {
    auto status = importer.GetStatus(import_id);
    return status.ok() && IsTerminal(status->state);
  });
}

// ============================================================================
// NpyReader Tests
// ============================================================================

TEST_SUITE("NpyReader") {
  TEST_CASE("ReadHeader parses valid .npy file") {
    ScopedTempDir temp(kTempDirPrefix);
    auto dir = temp.str();
    auto path = WriteTestNpy(dir, 100, 32);

    auto result = gvdb::storage::NpyReader::ReadHeader(path);
    REQUIRE(result.ok());
    CHECK(result->num_vectors == 100);
    CHECK(result->dimension == 32);
    CHECK(result->data_offset > 0);
  }

  TEST_CASE("ReadHeader rejects non-.npy file") {
    ScopedTempDir temp(kTempDirPrefix);
    auto dir = temp.str();
    auto path = WriteGarbageFile(dir);

    auto result = gvdb::storage::NpyReader::ReadHeader(path);
    CHECK(!result.ok());
    CHECK(result.status().code() == absl::StatusCode::kInvalidArgument);
  }

  TEST_CASE("ReadHeader rejects missing file") {
    auto result = gvdb::storage::NpyReader::ReadHeader("/tmp/nonexistent_npy_file.npy");
    CHECK(!result.ok());
    CHECK(result.status().code() == absl::StatusCode::kNotFound);
  }

  TEST_CASE("ReadChunk reads vectors correctly") {
    ScopedTempDir temp(kTempDirPrefix);
    auto dir = temp.str();
    size_t dim = 4;
    size_t count = 10;
    auto path = WriteTestNpy(dir, count, dim);

    auto header = gvdb::storage::NpyReader::ReadHeader(path);
    REQUIRE(header.ok());

    // Read first 5 vectors
    auto chunk = gvdb::storage::NpyReader::ReadChunk(path, *header, 0, 5, 1);
    REQUIRE(chunk.ok());
    CHECK(chunk->size() == 5);

    // Verify first vector ID
    CHECK(gvdb::core::ToUInt64(chunk->at(0).first) == 1);
    // Verify first vector values
    CHECK(chunk->at(0).second.dimension() == static_cast<int>(dim));
    CHECK(chunk->at(0).second[0] == doctest::Approx(0.0f));
    CHECK(chunk->at(0).second[1] == doctest::Approx(0.001f));

    // Verify last vector in chunk (vector index 4)
    CHECK(gvdb::core::ToUInt64(chunk->at(4).first) == 5);
  }

  TEST_CASE("ReadChunk clamps to available rows") {
    ScopedTempDir temp(kTempDirPrefix);
    auto dir = temp.str();
    auto path = WriteTestNpy(dir, 3, 4);

    auto header = gvdb::storage::NpyReader::ReadHeader(path);
    REQUIRE(header.ok());

    // Request more than available
    auto chunk = gvdb::storage::NpyReader::ReadChunk(path, *header, 0, 100, 1);
    REQUIRE(chunk.ok());
    CHECK(chunk->size() == 3);
  }

  TEST_CASE("ReadChunk returns empty for out-of-range start") {
    ScopedTempDir temp(kTempDirPrefix);
    auto dir = temp.str();
    auto path = WriteTestNpy(dir, 5, 4);

    auto header = gvdb::storage::NpyReader::ReadHeader(path);
    REQUIRE(header.ok());

    auto chunk = gvdb::storage::NpyReader::ReadChunk(path, *header, 100, 5, 1);
    REQUIRE(chunk.ok());
    CHECK(chunk->empty());
  }

  TEST_CASE("ReadHeader rejects 1D array") {
    ScopedTempDir temp(kTempDirPrefix);
    auto dir = temp.str();
    fs::create_directories(dir);
    std::string path = dir + "/1d.npy";

    // Write 1D header
    std::string header_dict = "{'descr': '<f4', 'fortran_order': False, 'shape': (10,), }";
    size_t padding = (64 - ((10 + header_dict.size() + 1) % 64)) % 64;
    header_dict += std::string(padding, ' ') + '\n';
    auto header_len = static_cast<uint16_t>(header_dict.size());

    std::ofstream file(path, std::ios::binary);
    uint8_t magic[] = {0x93, 'N', 'U', 'M', 'P', 'Y', 1, 0};
    file.write(reinterpret_cast<char*>(magic), 8);
    file.write(reinterpret_cast<char*>(&header_len), 2);
    file.write(header_dict.data(), static_cast<std::streamsize>(header_dict.size()));
    file.close();

    auto result = gvdb::storage::NpyReader::ReadHeader(path);
    CHECK(!result.ok());
  }
}

// ============================================================================
// BulkImporter Tests
// ============================================================================

TEST_SUITE("BulkImporter") {
  // Common test fixture setup
  struct BulkImportFixture {
    // Declared first, so the folder is removed after everything that uses it.
    ScopedTempDir scoped_dir{kTempDirPrefix};
    std::string test_dir = scoped_dir.str();
    std::string data_dir;
    std::string temp_dir;
    std::unique_ptr<gvdb::index::IndexFactory> index_factory;
    std::shared_ptr<gvdb::storage::SegmentManager> segment_store;
    std::unique_ptr<gvdb::storage::InMemoryObjectStore> object_store;

    BulkImportFixture() {
      data_dir = test_dir + "/data";
      temp_dir = test_dir + "/tmp";
      index_factory = std::make_unique<gvdb::index::IndexFactory>();
      segment_store = std::make_shared<gvdb::storage::SegmentManager>(data_dir + "/segments",
                                                                      index_factory.get());
      object_store = std::make_unique<gvdb::storage::InMemoryObjectStore>();
    }

    // Upload a .npy file to the in-memory object store
    void UploadNpy(const std::string& key, size_t num_vectors, size_t dimension) {
      auto npy_path = WriteTestNpy(test_dir + "/staging", num_vectors, dimension);
      auto status = object_store->PutObjectFromFile(key, npy_path);
      REQUIRE(status.ok());
    }

    // Create a collection segment so GetWritableSegment works
    gvdb::core::CollectionId SetupCollection(
        gvdb::core::Dimension dim, gvdb::core::MetricType metric = gvdb::core::MetricType::L2) {
      auto collection_id = gvdb::core::CollectionId(1);
      auto seg_result = segment_store->CreateSegment(collection_id, dim, metric);
      REQUIRE(seg_result.ok());

      // Seal a full segment inline, like the single node.
      auto* store = segment_store.get();
      segment_store->SetSealCallback(
          [store](gvdb::core::SegmentId sid, gvdb::core::IndexType idx_type) {
            auto seg = store->GetSegment(sid).value_or(nullptr);
            if (!seg) return;
            auto config = gvdb::core::ResolveAutoIndexConfig(idx_type, seg->GetVectorCount(),
                                                             seg->GetDimension(), seg->GetMetric());
            (void)store->SealSegment(sid, config);
          });

      return collection_id;
    }
  };

  TEST_CASE_FIXTURE(BulkImportFixture, "Import rejects invalid S3 URI") {
    auto cid = SetupCollection(4);

    gvdb::storage::BulkImporter importer(segment_store, object_store.get(), temp_dir, 2);

    auto result = importer.StartImport("test", cid, 4, 1, "http://not-s3/file.npy");
    CHECK(!result.ok());
    CHECK(result.status().code() == absl::StatusCode::kInvalidArgument);
  }

  // A refused request must not keep a concurrency slot: after more refused
  // requests than slots, a valid import still starts.
  TEST_CASE_FIXTURE(BulkImportFixture, "Refused imports leave every slot free") {
    auto cid = SetupCollection(4);
    UploadNpy("data/vectors.npy", 10, 4);

    gvdb::storage::BulkImporter importer(segment_store, object_store.get(), temp_dir, 2);
    for (int i = 0; i < 3; ++i) {
      auto refused = importer.StartImport("test", cid, 4, 1,
                                          "http://not-s3/file-" + std::to_string(i) + ".npy");
      CHECK_EQ(refused.status().code(), absl::StatusCode::kInvalidArgument);
    }

    auto started = importer.StartImport("test", cid, 4, 1, "s3://bucket/data/vectors.npy");
    INFO(started.status().message());
    REQUIRE(started.ok());
    REQUIRE(WaitForTerminalState(importer, *started));
  }

  TEST_CASE_FIXTURE(BulkImportFixture, "Import rejects empty source_uri") {
    auto cid = SetupCollection(4);

    gvdb::storage::BulkImporter importer(segment_store, object_store.get(), temp_dir, 2);

    auto result = importer.StartImport("test", cid, 4, 1, "");
    CHECK(!result.ok());
  }

  TEST_CASE_FIXTURE(BulkImportFixture, "Import fails on S3 download error") {
    auto cid = SetupCollection(4);
    // Don't upload: file doesn't exist in object store

    gvdb::storage::BulkImporter importer(segment_store, object_store.get(), temp_dir, 2);

    auto job_result = importer.StartImport("test", cid, 4, 1, "s3://bucket/nonexistent/file.npy");
    REQUIRE(job_result.ok());

    // Wait for failure
    REQUIRE(WaitForTerminalState(importer, *job_result));

    auto status = importer.GetStatus(*job_result);
    REQUIRE(status.ok());
    CHECK(status->state == gvdb::storage::ImportState::FAILED);
    CHECK(!status->error_message.empty());
  }

  TEST_CASE_FIXTURE(BulkImportFixture, "Import detects dimension mismatch") {
    auto cid = SetupCollection(8);           // Collection expects dim=8
    UploadNpy("test/wrong_dim.npy", 10, 4);  // File has dim=4

    gvdb::storage::BulkImporter importer(segment_store, object_store.get(), temp_dir, 2);

    auto job_result = importer.StartImport("test", cid, 8, 1, "s3://bucket/test/wrong_dim.npy");
    REQUIRE(job_result.ok());

    // Wait for failure
    REQUIRE(WaitForTerminalState(importer, *job_result));

    auto status = importer.GetStatus(*job_result);
    REQUIRE(status.ok());
    CHECK(status->state == gvdb::storage::ImportState::FAILED);
    CHECK(status->error_message.find("Dimension mismatch") != std::string::npos);
  }

  TEST_CASE_FIXTURE(BulkImportFixture, "Idempotent: same URI returns same job") {
    auto cid = SetupCollection(4);
    UploadNpy("test/idem.npy", 10, 4);

    gvdb::storage::BulkImporter importer(segment_store, object_store.get(), temp_dir, 2);

    auto job1 = importer.StartImport("test", cid, 4, 1, "s3://bucket/test/idem.npy");
    REQUIRE(job1.ok());

    // Second call with same URI + collection should return same job
    auto job2 = importer.StartImport("test", cid, 4, 1, "s3://bucket/test/idem.npy");
    REQUIRE(job2.ok());
    CHECK(*job1 == *job2);
  }

  TEST_CASE_FIXTURE(BulkImportFixture, "GetStatus returns NOT_FOUND for unknown job") {
    gvdb::storage::BulkImporter importer(segment_store, object_store.get(), temp_dir, 2);

    auto result = importer.GetStatus("nonexistent_job");
    CHECK(!result.ok());
    CHECK(result.status().code() == absl::StatusCode::kNotFound);
  }

  TEST_CASE_FIXTURE(BulkImportFixture, "CancelImport cancels a running job") {
    auto cid = SetupCollection(4);
    // Large dataset to give us time to cancel
    UploadNpy("test/big.npy", 100000, 4);

    gvdb::storage::BulkImporter importer(segment_store, object_store.get(), temp_dir, 2);

    auto job_result = importer.StartImport("test", cid, 4, 1, "s3://bucket/test/big.npy");
    REQUIRE(job_result.ok());

    // Wait until a worker has picked the job up
    REQUIRE(gvdb::test::WaitFor([&] {
      auto status = importer.GetStatus(*job_result);
      return status.ok() && status->state != gvdb::storage::ImportState::PENDING;
    }));

    // Cancel
    auto cancel = importer.CancelImport(*job_result);
    CHECK(cancel.ok());

    // Wait for terminal state
    REQUIRE(WaitForTerminalState(importer, *job_result));

    // Should be cancelled (or completed if it was too fast)
    auto status = importer.GetStatus(*job_result);
    REQUIRE(status.ok());
    CHECK((status->state == gvdb::storage::ImportState::CANCELLED ||
           status->state == gvdb::storage::ImportState::COMPLETED));
  }

  TEST_CASE_FIXTURE(BulkImportFixture, "CancelImport is idempotent on terminal state") {
    gvdb::storage::BulkImporter importer(segment_store, object_store.get(), temp_dir, 2);

    // Cancel nonexistent job → NOT_FOUND
    auto result = importer.CancelImport("nonexistent");
    CHECK(!result.ok());
  }

  TEST_CASE_FIXTURE(BulkImportFixture, "Concurrency limit enforced") {
    auto cid = SetupCollection(4);
    UploadNpy("test/a.npy", 100000, 4);
    UploadNpy("test/b.npy", 100000, 4);
    UploadNpy("test/c.npy", 100000, 4);

    // max_concurrent = 2
    gvdb::storage::BulkImporter importer(segment_store, object_store.get(), temp_dir, 2);

    auto job1 = importer.StartImport("test", cid, 4, 1, "s3://bucket/test/a.npy");
    REQUIRE(job1.ok());

    auto job2 = importer.StartImport("test2", cid, 4, 1, "s3://bucket/test/b.npy");
    REQUIRE(job2.ok());

    // Third should fail with RESOURCE_EXHAUSTED. StartImport reserves the
    // concurrency slot before it returns, so no wait is needed here.
    auto job3 = importer.StartImport("test3", cid, 4, 1, "s3://bucket/test/c.npy");
    // May succeed if first two completed fast, or fail with RESOURCE_EXHAUSTED
    if (!job3.ok()) {
      CHECK(job3.status().code() == absl::StatusCode::kResourceExhausted);
    }
  }

  TEST_CASE("BulkImporter requires object store") {
    ScopedTempDir temp(kTempDirPrefix);
    auto dir = temp.str();
    auto index_factory = std::make_unique<gvdb::index::IndexFactory>();
    auto segment_store =
        std::make_shared<gvdb::storage::SegmentManager>(dir + "/segments", index_factory.get());

    gvdb::storage::BulkImporter importer(segment_store, nullptr, dir + "/tmp");

    auto result =
        importer.StartImport("test", gvdb::core::CollectionId(1), 4, 1, "s3://bucket/test.npy");
    CHECK(!result.ok());
    CHECK(result.status().code() == absl::StatusCode::kFailedPrecondition);
  }

  TEST_CASE_FIXTURE(BulkImportFixture, "Import progress tracking") {
    auto cid = SetupCollection(4);
    UploadNpy("test/progress.npy", 100, 4);

    gvdb::storage::BulkImporter importer(segment_store, object_store.get(), temp_dir, 2);

    auto job_result = importer.StartImport("test", cid, 4, 1, "s3://bucket/test/progress.npy");
    REQUIRE(job_result.ok());

    // Wait for completion and check progress fields
    REQUIRE(WaitForTerminalState(importer, *job_result));

    auto status = importer.GetStatus(*job_result);
    REQUIRE(status.ok());
    INFO("Import error: " << status->error_message);
    REQUIRE(status->state == gvdb::storage::ImportState::COMPLETED);
    CHECK(status->imported_vectors == 100);
    CHECK(status->total_vectors == 100);
    CHECK(status->progress_percent == doctest::Approx(100.0f));
    CHECK(status->elapsed_seconds > 0.0f);
    CHECK(status->segments_created >= 1);
    CHECK(status->error_message.empty());
  }

  TEST_CASE_FIXTURE(BulkImportFixture, "An import writes each vector to its shard") {
    namespace core = gvdb::core;
    constexpr uint32_t kShards = 3;
    const auto collection = core::MakeCollectionId(1);
    for (uint32_t shard = 0; shard < kShards; ++shard) {
      REQUIRE(segment_store
                  ->CreateSegmentWithId(core::ShardSegmentId(collection, shard), collection, 4,
                                        core::MetricType::L2, core::IndexType::FLAT)
                  .ok());
    }
    UploadNpy("test/shards.npy", 100, 4);

    gvdb::storage::BulkImporter importer(segment_store, object_store.get(), temp_dir, 2);
    const auto job =
        importer.StartImport("test", collection, 4, kShards, "s3://bucket/test/shards.npy");
    REQUIRE(job.ok());
    REQUIRE(WaitForTerminalState(importer, *job));

    size_t total = 0;
    for (uint32_t shard = 0; shard < kShards; ++shard) {
      for (const auto segment_id : segment_store->GetShardSegments(collection, shard)) {
        const auto ids = segment_store->GetSegment(segment_id).value()->GetAllVectorIds();
        total += ids.size();
        CHECK(std::ranges::all_of(ids, [&](core::VectorId id) {
          return core::ShardIndexForVector(core::ToUInt64(id), kShards) == shard;
        }));
      }
    }
    CHECK_EQ(total, 100);
  }

  TEST_CASE_FIXTURE(BulkImportFixture, "An import fills more than one segment") {
    // 1000 vectors of 16 bytes fit into a segment.
    segment_store = std::make_shared<gvdb::storage::SegmentManager>(data_dir + "/segments",
                                                                    index_factory.get(), 16000);
    const auto cid = SetupCollection(4);
    UploadNpy("test/large.npy", 25500, 4);
    gvdb::storage::BulkImporter importer(segment_store, object_store.get(), temp_dir, 2);
    const auto job = importer.StartImport("test", cid, 4, 1, "s3://bucket/test/large.npy");
    REQUIRE(job.ok());
    REQUIRE(WaitForTerminalState(importer, *job));
    const auto status = importer.GetStatus(*job);
    REQUIRE(status.ok());
    INFO(status->error_message);
    REQUIRE_EQ(status->state, gvdb::storage::ImportState::COMPLETED);

    // The first segment is the empty one of the new collection.
    const auto segments = segment_store->GetCollectionSegments(cid);
    REQUIRE_EQ(segments.size(), status->segments_created + 1);
    CHECK_GE(status->segments_created, 26);
    std::set<uint64_t> ids;
    for (size_t i = 1; i < segments.size(); ++i) {
      const auto segment = segment_store->GetSegment(segments[i]).value();
      for (const auto id : segment->GetAllVectorIds()) ids.insert(gvdb::core::ToUInt64(id));
      // Only the last one takes more vectors.
      CHECK_EQ(segment->HasIndex(), i + 1 < segments.size());
    }
    CHECK_EQ(ids.size(), 25500);
  }
}

// The proxy sees only the import id in GetImportStatus and CancelImport, and
// routes the call by the collection at the end of the id.
TEST_CASE("An import id names its collection") {
  CHECK_EQ(gvdb::storage::FormatImportId(1733290000000, 42, "docs"), "imp_1733290000000_42_docs");

  struct Row {
    const char* id;
    std::optional<std::string> collection;
  };
  const Row rows[] = {
      {"imp_1733290000000_42_docs", "docs"},
      // A collection name can hold "_" and digits.
      {"imp_1_2_my_collection_3", "my_collection_3"},
      {"imp_1_2_3_4", "3_4"},
      {"imp_1_2_", std::nullopt},
      {"imp_1_2", std::nullopt},
      {"imp_1__docs", std::nullopt},
      {"imp__2_docs", std::nullopt},
      {"imp_x_2_docs", std::nullopt},
      {"job_1_2_docs", std::nullopt},
      {"", std::nullopt},
  };
  for (const auto& row : rows) {
    CAPTURE(row.id);
    CHECK_EQ(gvdb::storage::ImportIdCollection(row.id), row.collection);
  }
  CHECK_EQ(gvdb::storage::ImportIdCollection(gvdb::storage::FormatImportId(7, 8, "a_b")),
           std::optional<std::string>("a_b"));
}

}  // namespace
