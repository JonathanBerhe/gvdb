// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "index/faiss/faiss_base.h"

#include "core/distance.h"

#include <algorithm>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>

#include <faiss/impl/AuxIndexStructures.h>
#include <faiss/impl/io.h>
#include <faiss/index_io.h>

#ifdef GVDB_HAS_CUDA
#include <faiss/gpu/GpuCloner.h>
#include <faiss/gpu/StandardGpuResources.h>
#include "index/cuda/cuda_compute.h"
#endif

#include "absl/strings/str_cat.h"

namespace gvdb::index {

namespace {

// The first bytes of an index file that FaissIndexBase::Serialize writes.
constexpr std::string_view kIndexFileMagic = "GVDBFAI1";

// FAISS reads and writes an index through these, so no copy of the whole
// file is in memory.
struct StreamWriter : faiss::IOWriter {
  explicit StreamWriter(std::ostream& stream) : out(stream) {}
  size_t operator()(const void* data, size_t size, size_t items) override {
    out.write(static_cast<const char*>(data), static_cast<std::streamsize>(size * items));
    return out ? items : 0;
  }
  std::ostream& out;
};

struct StreamReader : faiss::IOReader {
  explicit StreamReader(std::istream& stream) : in(stream) {}
  size_t operator()(void* data, size_t size, size_t items) override {
    in.read(static_cast<char*>(data), static_cast<std::streamsize>(size * items));
    return size == 0 ? 0 : static_cast<size_t>(in.gcount()) / size;
  }
  std::istream& in;
};

}  // namespace

// faiss-gpu's StandardGpuResources is not safe under concurrent search,
// each search uses the shared scratch state. On CUDA builds we therefore
// serialize all read paths; CPU-only builds keep multi-reader concurrency.
#ifdef GVDB_HAS_CUDA
using SearchLock = std::unique_lock<std::shared_mutex>;
#else
using SearchLock = std::shared_lock<std::shared_mutex>;
#endif

FaissIndexBase::FaissIndexBase(std::unique_ptr<faiss::Index> index, core::MetricType metric)
    : index_(std::move(index)), metric_type_(metric) {
  // Check if index is already trained (FLAT doesn't need training)
  is_trained_ = index_->is_trained;
}

FaissIndexBase::~FaissIndexBase() = default;

faiss::MetricType FaissIndexBase::ToFaissMetric(core::MetricType metric) {
  return metric == core::MetricType::L2 ? faiss::METRIC_L2 : faiss::METRIC_INNER_PRODUCT;
}

float FaissIndexBase::ToCanonical(float faiss_value) const {
  return metric_type_ == core::MetricType::L2 ? core::CanonicalFromSquaredL2(faiss_value)
                                              : core::CanonicalFromDot(metric_type_, faiss_value);
}

float FaissIndexBase::ToFaissRadius(float radius) const {
  return metric_type_ == core::MetricType::L2 ? core::SquaredL2Radius(radius)
                                              : core::DotThreshold(metric_type_, radius);
}

absl::Status FaissIndexBase::Build(const std::vector<core::Vector>& vectors,
                                   const std::vector<core::VectorId>& ids) {
  if (vectors.empty()) {
    return absl::InvalidArgumentError("Cannot build index with empty vectors");
  }

  if (vectors.size() != ids.size()) {
    return absl::InvalidArgumentError(
        absl::StrCat("Vector and ID count mismatch: ", vectors.size(), " vs ", ids.size()));
  }

  std::unique_lock lock(mutex_);

  // Train if needed
  if (!index_->is_trained) {
    auto training_data = VectorsToFloatArray(vectors);
    auto train_status = ExecuteFaissOperation(
        [&]() { index_->train(vectors.size(), training_data.data()); }, "Train");
    if (!train_status.ok()) {
      return train_status;
    }
  }

  auto add_status = AddRowsUnlocked(VectorsToFloatArray(vectors), vectors.size(), ids, "Build");
  if (!add_status.ok()) {
    return add_status;
  }

  MaybeCloneToGpu();
  return absl::OkStatus();
}

absl::Status FaissIndexBase::Add(const core::Vector& vector, core::VectorId id) {
  std::unique_lock lock(mutex_);

  if (!index_->is_trained) {
    return absl::FailedPreconditionError("Index must be trained before adding vectors");
  }

  return AddRowsUnlocked(VectorToFloatArray(vector), 1, {id}, "Add");
}

absl::Status FaissIndexBase::AddBatch(const std::vector<core::Vector>& vectors,
                                      const std::vector<core::VectorId>& ids) {
  if (vectors.empty()) {
    return absl::OkStatus();
  }

  if (vectors.size() != ids.size()) {
    return absl::InvalidArgumentError("Vector and ID count mismatch");
  }

  std::unique_lock lock(mutex_);

  if (!index_->is_trained) {
    return absl::FailedPreconditionError("Index must be trained before adding vectors");
  }

  return AddRowsUnlocked(VectorsToFloatArray(vectors), vectors.size(), ids, "AddBatch");
}

absl::StatusOr<core::SearchResult> FaissIndexBase::Search(const core::Vector& query, int k) {
  if (k <= 0) {
    return absl::InvalidArgumentError(absl::StrCat("k must be positive, got ", k));
  }

  SearchLock lock(mutex_);

  if (index_->ntotal == 0) {
    return absl::FailedPreconditionError("Cannot search empty index");
  }

  // Clamp k to available vectors
  k = std::min(k, static_cast<int>(index_->ntotal));

  auto float_query = VectorToFloatArray(query);
  std::vector<float> distances(k);
  std::vector<faiss::idx_t> labels(k);

  return ExecuteFaissOperationWithReturn<core::SearchResult>(
      [&]() {
        index_->search(1, float_query.data(), k, distances.data(), labels.data());

        core::SearchResult result(k);
        for (int i = 0; i < k; ++i) {
          if (auto id = RowToId(labels[i])) {
            result.AddEntry(*id, ToCanonical(distances[i]));
          }
        }
        return result;
      },
      "Search");
}

absl::StatusOr<core::SearchResult> FaissIndexBase::SearchRange(const core::Vector& query,
                                                               float radius) {
  SearchLock lock(mutex_);

  if (index_->ntotal == 0) {
    return absl::FailedPreconditionError("Cannot search empty index");
  }

  // Faiss range_search API
  auto float_query = VectorToFloatArray(query);
  faiss::RangeSearchResult range_result(1);

  return ExecuteFaissOperationWithReturn<core::SearchResult>(
      [&]() {
        index_->range_search(1, float_query.data(), ToFaissRadius(radius), &range_result);

        core::SearchResult result;
        for (size_t i = range_result.lims[0]; i < range_result.lims[1]; ++i) {
          if (auto id = RowToId(range_result.labels[i])) {
            result.AddEntry(*id, ToCanonical(range_result.distances[i]));
          }
        }
        std::ranges::sort(result.entries,
                          [](const auto& a, const auto& b) { return a.distance < b.distance; });
        return result;
      },
      "SearchRange");
}

absl::StatusOr<std::vector<core::SearchResult>> FaissIndexBase::SearchBatch(
    const std::vector<core::Vector>& queries, int k) {
  if (queries.empty()) {
    return std::vector<core::SearchResult>();
  }

  if (k <= 0) {
    return absl::InvalidArgumentError("k must be positive");
  }

  SearchLock lock(mutex_);

  if (index_->ntotal == 0) {
    return absl::FailedPreconditionError("Cannot search empty index");
  }

  k = std::min(k, static_cast<int>(index_->ntotal));

  auto float_queries = VectorsToFloatArray(queries);
  size_t nq = queries.size();
  std::vector<float> distances(nq * k);
  std::vector<faiss::idx_t> labels(nq * k);

  return ExecuteFaissOperationWithReturn<std::vector<core::SearchResult>>(
      [&]() {
        index_->search(nq, float_queries.data(), k, distances.data(), labels.data());

        std::vector<core::SearchResult> results(nq);
        for (size_t i = 0; i < nq; ++i) {
          results[i] = core::SearchResult(k);
          for (int j = 0; j < k; ++j) {
            size_t idx = i * k + j;
            if (auto id = RowToId(labels[idx])) {
              results[i].AddEntry(*id, ToCanonical(distances[idx]));
            }
          }
        }
        return results;
      },
      "SearchBatch");
}

size_t FaissIndexBase::GetMemoryUsage() const {
  std::shared_lock lock(mutex_);
  // Rough estimation based on index type
  return (index_->ntotal * index_->d * sizeof(float)) + (row_ids_.size() * sizeof(core::VectorId));
}

size_t FaissIndexBase::GetVectorCount() const {
  std::shared_lock lock(mutex_);
  return index_->ntotal;
}

core::Dimension FaissIndexBase::GetDimension() const {
  std::shared_lock lock(mutex_);
  return static_cast<core::Dimension>(index_->d);
}

core::MetricType FaissIndexBase::GetMetricType() const { return metric_type_; }

absl::Status FaissIndexBase::Train(const std::vector<core::Vector>& training_data) {
  if (training_data.empty()) {
    return absl::InvalidArgumentError("Training data cannot be empty");
  }

  std::unique_lock lock(mutex_);

  if (index_->is_trained) {
    return absl::OkStatus();  // Already trained
  }

  auto float_data = VectorsToFloatArray(training_data);
  return ExecuteFaissOperation([&]() { index_->train(training_data.size(), float_data.data()); },
                               "Train");
}

bool FaissIndexBase::IsTrained() const {
  std::shared_lock lock(mutex_);
  return index_->is_trained;
}

absl::Status FaissIndexBase::Serialize(const std::string& path) const {
  // SearchLock because index_gpu_to_cpu reads the GPU index's scratch state.
  SearchLock lock(mutex_);

  // File layout: magic, row count, the GVDB id of each row, FAISS bytes.
  std::ofstream out(path, std::ios::binary | std::ios::trunc);
  const uint64_t rows = row_ids_.size();
  out.write(kIndexFileMagic.data(), static_cast<std::streamsize>(kIndexFileMagic.size()));
  out.write(reinterpret_cast<const char*>(&rows), sizeof(rows));
  out.write(reinterpret_cast<const char*>(row_ids_.data()),
            static_cast<std::streamsize>(rows * sizeof(core::VectorId)));

  StreamWriter writer(out);
  auto status = ExecuteFaissOperation(
      [&]() {
#ifdef GVDB_HAS_CUDA
        // FAISS cannot write a GPU index, so a CPU copy of it goes to the file.
        if (gpu_resident_) {
          std::unique_ptr<faiss::Index> cpu(faiss::gpu::index_gpu_to_cpu(index_.get()));
          faiss::write_index(cpu.get(), &writer);
          return;
        }
#endif
        faiss::write_index(index_.get(), &writer);
      },
      "Serialize");
  out.flush();
  if (!out) {
    return absl::InternalError(absl::StrCat("Serialize: cannot write ", path));
  }
  return status;
}

absl::Status FaissIndexBase::Deserialize(const std::string& path) {
  std::unique_lock lock(mutex_);

  std::error_code ec;
  const uint64_t file_size = std::filesystem::file_size(path, ec);
  std::ifstream in(path, std::ios::binary);
  if (ec || !in) {
    return absl::InternalError(absl::StrCat("Deserialize: cannot read ", path));
  }

  // Older builds wrote the FAISS bytes alone, with the GVDB ids as FAISS
  // labels. That cannot hold ids of 2^63 and above, so those files need a
  // rebuild.
  std::string magic(kIndexFileMagic.size(), '\0');
  uint64_t rows = 0;
  in.read(magic.data(), static_cast<std::streamsize>(magic.size()));
  in.read(reinterpret_cast<char*>(&rows), sizeof(rows));
  if (!in || magic != kIndexFileMagic) {
    return absl::FailedPreconditionError(
        absl::StrCat("Index at ", path, " is not a GVDB FAISS index file; rebuild it"));
  }
  if (rows > file_size / sizeof(core::VectorId)) {
    return absl::DataLossError(absl::StrCat("Index at ", path, " is truncated"));
  }
  std::vector<core::VectorId> row_ids(rows);
  in.read(reinterpret_cast<char*>(row_ids.data()),
          static_cast<std::streamsize>(rows * sizeof(core::VectorId)));
  if (!in) {
    return absl::DataLossError(absl::StrCat("Index at ", path, " is truncated"));
  }

  StreamReader reader(in);
  std::unique_ptr<faiss::Index> loaded;
  auto status =
      ExecuteFaissOperation([&]() { loaded.reset(faiss::read_index(&reader)); }, "Deserialize");
  if (!status.ok()) {
    return status;
  }
  if (std::cmp_not_equal(loaded->ntotal, rows)) {
    return absl::DataLossError(
        absl::StrCat("Index at ", path, " has ", loaded->ntotal, " vectors but ", rows, " ids"));
  }
  // Older builds stored COSINE indexes with METRIC_L2 on raw vectors. Their
  // distances cannot become canonical, so they need a rebuild.
  if (loaded->metric_type != ToFaissMetric(metric_type_)) {
    return absl::FailedPreconditionError(absl::StrCat(
        "Index at ", path, " uses a different FAISS metric than the collection; rebuild it"));
  }

  index_ = std::move(loaded);
  row_ids_ = std::move(row_ids);
  is_trained_ = index_->is_trained;
  MaybeCloneToGpu();
  return absl::OkStatus();
}

void FaissIndexBase::MaybeCloneToGpu() {
#ifdef GVDB_HAS_CUDA
  if (gpu_resident_ || !SupportsGpu() || !cuda::IsAvailable()) {
    return;
  }
  gpu_res_ = std::make_unique<faiss::gpu::StandardGpuResources>();
  faiss::Index* gpu_idx = faiss::gpu::index_cpu_to_gpu(gpu_res_.get(), 0, index_.get());
  index_.reset(gpu_idx);
  gpu_resident_ = true;
#endif
}

// Helper implementations

std::vector<float> FaissIndexBase::VectorToFloatArray(const core::Vector& vec) const {
  std::vector<float> result(vec.dimension());
  std::memcpy(result.data(), vec.data(), vec.dimension() * sizeof(float));
  if (metric_type_ == core::MetricType::COSINE) {
    core::NormalizeInPlace(result.data(), result.size());
  }
  return result;
}

std::vector<float> FaissIndexBase::VectorsToFloatArray(
    const std::vector<core::Vector>& vectors) const {
  if (vectors.empty()) {
    return {};
  }

  size_t dim = vectors[0].dimension();
  std::vector<float> result(vectors.size() * dim);

  for (size_t i = 0; i < vectors.size(); ++i) {
    std::memcpy(result.data() + i * dim, vectors[i].data(), dim * sizeof(float));
    if (metric_type_ == core::MetricType::COSINE) {
      core::NormalizeInPlace(result.data() + i * dim, dim);
    }
  }

  return result;
}

absl::Status FaissIndexBase::AddRowsUnlocked(const std::vector<float>& float_data, size_t count,
                                             const std::vector<core::VectorId>& ids,
                                             const char* operation) {
  // FAISS gives the new vectors the labels ntotal, ntotal + 1, ... in order.
  if (std::cmp_not_equal(index_->ntotal, row_ids_.size())) {
    return absl::InternalError(absl::StrCat(operation, ": the index has ", index_->ntotal,
                                            " rows but ", row_ids_.size(), " ids"));
  }
  auto status = ExecuteFaissOperation(
      [&]() { index_->add(static_cast<faiss::idx_t>(count), float_data.data()); }, operation);
  if (!status.ok()) return status;
  row_ids_.insert(row_ids_.end(), ids.begin(), ids.end());
  return absl::OkStatus();
}

std::optional<core::VectorId> FaissIndexBase::RowToId(faiss::idx_t row) const {
  if (row < 0 || std::cmp_greater_equal(row, row_ids_.size())) return std::nullopt;
  return row_ids_[static_cast<size_t>(row)];
}

}  // namespace gvdb::index
