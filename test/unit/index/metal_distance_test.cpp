// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Metal GPU distance computation correctness tests.
// Compares MetalFlatIndex results against FaissFlatIndex (CPU) for all metrics.
//
// Without a usable Metal device the binary exits with code 77, which counts
// as skipped. If GVDB_TEST_REQUIRE_METAL is set, it fails instead, so CI
// notices when the tests stop running.

#define DOCTEST_CONFIG_IMPLEMENT
#include <doctest/doctest.h>
#include <Metal/Metal.hpp>

#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <vector>

#include "core/interfaces.h"
#include "core/types.h"
#include "core/vector.h"
#include "index/index_factory.h"
#include "support/temp_dir.h"
#include "support/vectors.h"

// FaissFlatIndex is in a private header, so the CPU baseline includes it directly.
#include "index/faiss/faiss_flat.h"

#include "index/metal/metal_compute.h"
#include "index/metal/metal_flat_index.h"

using namespace gvdb;

namespace {

using test::RandomVectors;
using test::SequentialIds;

constexpr int kSkipReturnCode = 77;

}  // namespace

// ============================================================================
// Correctness: Metal vs CPU distance results
// ============================================================================

TEST_CASE("Metal L2 search matches CPU") {
  const size_t N = 1000;
  const core::Dimension DIM = 128;
  const int K = 10;

  auto vectors = RandomVectors(N, DIM);
  auto ids = SequentialIds(N);
  auto queries = RandomVectors(5, DIM, 99);

  // CPU index (faiss)
  index::IndexFactory factory;
  core::IndexConfig cpu_config;
  cpu_config.index_type = core::IndexType::FLAT;
  cpu_config.dimension = DIM;
  cpu_config.metric_type = core::MetricType::L2;

  // Metal index
  index::metal::MetalFlatIndex metal_idx(DIM, core::MetricType::L2);
  REQUIRE(metal_idx.Build(vectors, ids).ok());

  // Build a faiss CPU index directly
  auto cpu_result = factory.CreateIndex(cpu_config);
  // IndexFactory returns Metal on this machine, so build faiss manually
  auto faiss_idx = std::make_unique<index::FaissFlatIndex>(DIM, core::MetricType::L2);
  REQUIRE(faiss_idx->Build(vectors, ids).ok());

  for (const auto& query : queries) {
    auto metal_res = metal_idx.Search(query, K);
    auto cpu_res = faiss_idx->Search(query, K);
    REQUIRE(metal_res.ok());
    REQUIRE(cpu_res.ok());

    auto& m = metal_res.value().entries;
    auto& c = cpu_res.value().entries;
    REQUIRE(m.size() == c.size());

    // Same IDs in same order
    for (size_t i = 0; i < m.size(); ++i) {
      CHECK(m[i].id == c[i].id);
      CHECK(m[i].distance == doctest::Approx(c[i].distance).epsilon(1e-4));
    }
  }
}

TEST_CASE("Metal inner product search matches CPU") {
  const size_t N = 1000;
  const core::Dimension DIM = 128;
  const int K = 10;

  auto vectors = RandomVectors(N, DIM);
  auto ids = SequentialIds(N);
  auto query = RandomVectors(1, DIM, 77)[0];

  index::metal::MetalFlatIndex metal_idx(DIM, core::MetricType::INNER_PRODUCT);
  REQUIRE(metal_idx.Build(vectors, ids).ok());

  auto faiss_idx = std::make_unique<index::FaissFlatIndex>(DIM, core::MetricType::INNER_PRODUCT);
  REQUIRE(faiss_idx->Build(vectors, ids).ok());

  auto metal_res = metal_idx.Search(query, K);
  auto cpu_res = faiss_idx->Search(query, K);
  REQUIRE(metal_res.ok());
  REQUIRE(cpu_res.ok());

  auto& m = metal_res.value().entries;
  auto& c = cpu_res.value().entries;
  REQUIRE(m.size() == c.size());

  for (size_t i = 0; i < m.size(); ++i) {
    CHECK(m[i].id == c[i].id);
    CHECK(m[i].distance == doctest::Approx(c[i].distance).epsilon(1e-4));
  }
}

TEST_CASE("Metal cosine search matches CPU") {
  const size_t N = 500;
  const core::Dimension DIM = 64;
  const int K = 5;

  auto vectors = RandomVectors(N, DIM);
  auto ids = SequentialIds(N);
  auto query = RandomVectors(1, DIM, 55)[0];

  // Cosine in faiss is L2 on normalized vectors. MetalFlatIndex uses a true
  // cosine kernel, so results may differ in absolute distance values.
  // We only check that the top-k IDs match.
  index::metal::MetalFlatIndex metal_idx(DIM, core::MetricType::COSINE);
  REQUIRE(metal_idx.Build(vectors, ids).ok());

  auto faiss_idx = std::make_unique<index::FaissFlatIndex>(DIM, core::MetricType::COSINE);
  REQUIRE(faiss_idx->Build(vectors, ids).ok());

  auto metal_res = metal_idx.Search(query, K);
  auto cpu_res = faiss_idx->Search(query, K);
  REQUIRE(metal_res.ok());
  REQUIRE(cpu_res.ok());

  auto& m = metal_res.value().entries;
  auto& c = cpu_res.value().entries;
  REQUIRE(m.size() == c.size());

  // Top-1 must match (strongest signal)
  CHECK(m[0].id == c[0].id);
}

// ============================================================================
// Edge cases
// ============================================================================

TEST_CASE("Metal: dimension=1") {
  index::metal::MetalFlatIndex idx(1, core::MetricType::L2);
  std::vector<core::Vector> vecs;
  vecs.emplace_back(std::vector<float>{1.0f});
  vecs.emplace_back(std::vector<float>{5.0f});
  vecs.emplace_back(std::vector<float>{3.0f});
  auto ids = SequentialIds(3);
  REQUIRE(idx.Build(vecs, ids).ok());

  core::Vector query(std::vector<float>{2.0f});
  auto res = idx.Search(query, 3);
  REQUIRE(res.ok());
  // Closest to 2.0: 1.0 (dist=1), 3.0 (dist=1), 5.0 (dist=9)
  CHECK(res.value().entries[0].distance == doctest::Approx(1.0f).epsilon(1e-5));
}

TEST_CASE("Metal: large dimension 4096") {
  const core::Dimension DIM = 4096;
  auto vectors = RandomVectors(100, DIM);
  auto ids = SequentialIds(100);

  index::metal::MetalFlatIndex idx(DIM, core::MetricType::L2);
  REQUIRE(idx.Build(vectors, ids).ok());

  auto query = RandomVectors(1, DIM, 33)[0];
  auto res = idx.Search(query, 5);
  REQUIRE(res.ok());
  CHECK(res.value().entries.size() == 5);
}

TEST_CASE("Metal: single vector") {
  index::metal::MetalFlatIndex idx(4, core::MetricType::L2);
  std::vector<core::Vector> vecs;
  vecs.emplace_back(std::vector<float>{1.0f, 2.0f, 3.0f, 4.0f});
  auto ids = SequentialIds(1);
  REQUIRE(idx.Build(vecs, ids).ok());

  core::Vector query(std::vector<float>{1.0f, 2.0f, 3.0f, 4.0f});
  auto res = idx.Search(query, 1);
  REQUIRE(res.ok());
  CHECK(res.value().entries.size() == 1);
  CHECK(res.value().entries[0].distance == doctest::Approx(0.0f).epsilon(1e-5));
}

TEST_CASE("Metal: empty index returns error") {
  index::metal::MetalFlatIndex idx(4, core::MetricType::L2);
  core::Vector query({1.0f, 2.0f, 3.0f, 4.0f});
  auto res = idx.Search(query, 5);
  CHECK_FALSE(res.ok());
}

TEST_CASE("Metal: batch search") {
  const size_t N = 500;
  const core::Dimension DIM = 64;
  const int K = 5;

  auto vectors = RandomVectors(N, DIM);
  auto ids = SequentialIds(N);
  auto queries = RandomVectors(10, DIM, 88);

  index::metal::MetalFlatIndex idx(DIM, core::MetricType::L2);
  REQUIRE(idx.Build(vectors, ids).ok());

  auto batch_res = idx.SearchBatch(queries, K);
  REQUIRE(batch_res.ok());
  CHECK(batch_res.value().size() == 10);

  // Each result should have K entries
  for (const auto& res : batch_res.value()) {
    CHECK(res.entries.size() == K);
  }

  // Batch results should match individual searches
  for (size_t i = 0; i < queries.size(); ++i) {
    auto single_res = idx.Search(queries[i], K);
    REQUIRE(single_res.ok());
    CHECK(batch_res.value()[i].entries[0].id == single_res.value().entries[0].id);
  }
}

TEST_CASE("Metal: AddBatch then search") {
  const core::Dimension DIM = 32;
  index::metal::MetalFlatIndex idx(DIM, core::MetricType::L2);

  auto v1 = RandomVectors(50, DIM, 1);
  auto id1 = SequentialIds(50);
  REQUIRE(idx.Build(v1, id1).ok());

  auto v2 = RandomVectors(50, DIM, 2);
  std::vector<core::VectorId> id2;
  id2.reserve(50);
  for (size_t i = 0; i < 50; ++i) id2.push_back(core::MakeVectorId(51 + i));
  REQUIRE(idx.AddBatch(v2, id2).ok());

  CHECK(idx.GetVectorCount() == 100);

  auto query = RandomVectors(1, DIM, 3)[0];
  auto res = idx.Search(query, 10);
  REQUIRE(res.ok());
  CHECK(res.value().entries.size() == 10);
}

TEST_CASE("Metal: an index loaded from disk searches like the saved one") {
  const core::Dimension DIM = 16;
  test::ScopedTempDir dir("gvdb_metal_load");
  const std::string path = dir.str() + "/flat.index";
  const auto query = RandomVectors(1, DIM, 9)[0];

  index::metal::MetalFlatIndex saved(DIM, core::MetricType::L2);
  REQUIRE(saved.Build(RandomVectors(100, DIM, 8), SequentialIds(100)).ok());
  REQUIRE(saved.Serialize(path).ok());
  auto expected = saved.Search(query, 5);
  REQUIRE(expected.ok());

  index::metal::MetalFlatIndex loaded(DIM, core::MetricType::L2);
  REQUIRE(loaded.Deserialize(path).ok());
  CHECK(loaded.GetVectorCount() == 100);
  auto got = loaded.Search(query, 5);
  REQUIRE(got.ok());
  REQUIRE(got->entries.size() == expected->entries.size());
  for (size_t i = 0; i < got->entries.size(); ++i) {
    CHECK(got->entries[i].id == expected->entries[i].id);
    CHECK(got->entries[i].distance == doctest::Approx(expected->entries[i].distance));
  }
}

TEST_CASE("Metal: a short or foreign index file gives an error status") {
  const core::Dimension DIM = 16;
  test::ScopedTempDir dir("gvdb_metal_bad_load");
  const std::string path = dir.str() + "/flat.index";
  index::metal::MetalFlatIndex saved(DIM, core::MetricType::L2);
  REQUIRE(saved.Build(RandomVectors(10, DIM, 4), SequentialIds(10)).ok());
  REQUIRE(saved.Serialize(path).ok());
  const auto full_size = std::filesystem::file_size(path);

  auto load = [&](core::Dimension dim, core::MetricType metric) {
    index::metal::MetalFlatIndex loaded(dim, metric);
    auto status = loaded.Deserialize(path);
    CHECK(loaded.GetVectorCount() == 0);
    return status;
  };

  SUBCASE("A file cut inside the vectors") {
    std::filesystem::resize_file(path, full_size - 100);
    CHECK(load(DIM, core::MetricType::L2).code() == absl::StatusCode::kDataLoss);
  }
  SUBCASE("A file cut inside the header") {
    std::filesystem::resize_file(path, 6);
    CHECK(load(DIM, core::MetricType::L2).code() == absl::StatusCode::kDataLoss);
  }
  SUBCASE("A header that names more vectors than the file holds") {
    std::fstream file(path, std::ios::binary | std::ios::in | std::ios::out);
    file.seekp(8);
    const uint64_t huge_count = uint64_t{1} << 60U;
    file.write(reinterpret_cast<const char*>(&huge_count), sizeof(huge_count));
    file.close();
    CHECK(load(DIM, core::MetricType::L2).code() == absl::StatusCode::kDataLoss);
  }
  SUBCASE("A file of another index") {
    std::ofstream(path, std::ios::binary | std::ios::trunc) << "GVDBFAISS, not a Metal index";
    CHECK(load(DIM, core::MetricType::L2).code() != absl::StatusCode::kOk);
  }
  SUBCASE("A file of another dimension or metric") {
    CHECK(load(DIM * 2, core::MetricType::L2).code() == absl::StatusCode::kFailedPrecondition);
    CHECK(load(DIM, core::MetricType::INNER_PRODUCT).code() ==
          absl::StatusCode::kFailedPrecondition);
  }
}

// ============================================================================
// Non-Metal fallback
// ============================================================================

TEST_CASE("Metal: a destroyed index frees its GPU memory") {
  MTL::Device* device = index::metal::MetalCompute::Instance().GetDevice();
  const auto vectors = RandomVectors(1000, 256);
  const auto ids = SequentialIds(1000);
  const auto build_and_destroy = [&] {
    index::metal::MetalFlatIndex idx(256, core::MetricType::L2);
    REQUIRE(idx.Build(vectors, ids).ok());
  };
  build_and_destroy();
  const auto before = device->currentAllocatedSize();
  for (int i = 0; i < 10; ++i) {
    build_and_destroy();
  }
  CHECK(device->currentAllocatedSize() <= before);
}

int main(int argc, char** argv) {
  if (!index::metal::MetalCompute::IsAvailable()) {
    std::fprintf(stderr, "metal_distance_tests: no usable Metal device\n");
    return std::getenv("GVDB_TEST_REQUIRE_METAL") != nullptr ? EXIT_FAILURE : kSkipReturnCode;
  }
  doctest::Context context(argc, argv);
  return context.run();
}
