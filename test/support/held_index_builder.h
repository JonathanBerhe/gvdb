// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <doctest/doctest.h>

#include <atomic>
#include <cstddef>
#include <latch>
#include <memory>
#include <thread>

#include "core/config.h"
#include "core/types.h"
#include "index/index_factory.h"
#include "storage/segment/index_builder.h"
#include "storage/segment/segment_manager.h"
#include "support/temp_dir.h"
#include "support/vectors.h"

namespace gvdb::test {

// A write of this size needs a turn of WritePace::kLongestWait.
inline constexpr size_t kHugeWrite = size_t{1'000'000'000'000};

// An index builder that builds the first of `segments` segments of a
// collection in its own store. The build does not end before `Release`.
class HeldIndexBuilder {
 public:
  explicit HeldIndexBuilder(core::CollectionId collection,
                            size_t segments = storage::IndexBuilder::kSlowWritesFrom) {
    constexpr core::Dimension kDimension = 4;
    for (size_t i = 0; i < segments; ++i) {
      const auto id = store_->CreateSegment(collection, kDimension, core::MetricType::L2);
      REQUIRE(id.ok());
      REQUIRE(store_->WriteVectors(*id, RandomVectors(10, kDimension), SequentialIds(10)).ok());
      builder_->Schedule(*id, core::IndexType::FLAT);
    }
    thread_ = std::thread([this] { builder_->Run(stop_); });
    store_->started.wait();
  }

  ~HeldIndexBuilder() {
    stop_ = true;
    Release();
    thread_.join();
  }

  HeldIndexBuilder(const HeldIndexBuilder&) = delete;
  HeldIndexBuilder& operator=(const HeldIndexBuilder&) = delete;

  [[nodiscard]] const std::shared_ptr<storage::IndexBuilder>& Get() const { return builder_; }

  // The first build ends.
  void Release() {
    if (!released_.exchange(true)) store_->go_on.count_down();
  }

  // The first build ends, and the builder stops before the next one.
  void Stop() {
    stop_ = true;
    Release();
  }

 private:
  class Store : public storage::SegmentManager {
   public:
    using SegmentManager::SegmentManager;

    absl::Status SealSegment(core::SegmentId id, const core::IndexConfig& config) override {
      if (!started.try_wait()) {
        started.count_down();
        go_on.wait();
      }
      return SegmentManager::SealSegment(id, config);
    }

    std::latch started{1};
    std::latch go_on{1};
  };

  // Declared first, so the folder is removed after every other member is gone.
  ScopedTempDir dir_{"gvdb_held_index_builder"};
  index::IndexFactory index_factory_;
  std::shared_ptr<Store> store_ = std::make_shared<Store>(dir_.str(), &index_factory_);
  std::shared_ptr<storage::IndexBuilder> builder_ = storage::IndexBuilder::Create(store_);
  std::atomic<bool> stop_{false};
  std::atomic<bool> released_{false};
  std::thread thread_;
};

}  // namespace gvdb::test
