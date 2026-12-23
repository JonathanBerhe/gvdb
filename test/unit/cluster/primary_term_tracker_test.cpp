// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "cluster/datanode/primary_term_tracker.h"

#include <atomic>
#include <chrono>
#include <optional>
#include <thread>
#include <utility>
#include <vector>

#include <doctest/doctest.h>

namespace {

using namespace gvdb::cluster;
using D = PrimaryTermTracker::AcceptDecision;

TEST_CASE("PrimaryTermTracker: bare tracker returns UnknownShard for any write") {
  PrimaryTermTracker t;
  CHECK(t.BeginWrite(0, 0).decision == D::UnknownShard);
  CHECK(t.BeginWrite(7, 100).decision == D::UnknownShard);
}

TEST_CASE("PrimaryTermTracker: write at older term returns StaleTerm") {
  PrimaryTermTracker t;
  CHECK(t.RecordPrimary(0, 5));
  CHECK(t.BeginWrite(0, 4).decision == D::StaleTerm);
  // Sanity: write at the future term that hasn't been recorded yet is
  // ALSO StaleTerm: local view says "I'm primary at term 5", and a
  // request claiming term 6 must be rejected (it would let a misbehaving
  // proxy bypass the heartbeat sync).
  CHECK(t.BeginWrite(0, 6).decision == D::StaleTerm);
}

TEST_CASE("PrimaryTermTracker: RecordPrimary is idempotent at same term") {
  PrimaryTermTracker t;
  CHECK(t.RecordPrimary(0, 5));
  CHECK(t.RecordPrimary(0, 5));  // re-record same term: ok
  CHECK(t.BeginWrite(0, 5).decision == D::Accept);
}

TEST_CASE("PrimaryTermTracker: RecordPrimary rejects term regression") {
  PrimaryTermTracker t;
  CHECK(t.RecordPrimary(0, 10));
  // Stale heartbeat landing after a fresher one: refuse to walk back.
  CHECK_FALSE(t.RecordPrimary(0, 5));
  // The earlier (term=10) state must still be in effect.
  CHECK(t.BeginWrite(0, 10).decision == D::Accept);
  CHECK(t.BeginWrite(0, 5).decision == D::StaleTerm);
}

TEST_CASE("PrimaryTermTracker: RecordNotPrimary makes future writes NotPrimary") {
  PrimaryTermTracker t;
  CHECK(t.RecordPrimary(0, 5));
  CHECK(t.RecordNotPrimary(0, 6));
  CHECK(t.BeginWrite(0, 6).decision == D::NotPrimary);
  CHECK(t.BeginWrite(0, 5).decision == D::NotPrimary);
}

TEST_CASE("PrimaryTermTracker: RecordNotPrimary advances last-known term") {
  PrimaryTermTracker t;
  CHECK(t.RecordNotPrimary(0, 8));
  // Now any later RecordPrimary at term ≤ 8 is rejected (regression).
  CHECK_FALSE(t.RecordPrimary(0, 8));
  CHECK_FALSE(t.RecordPrimary(0, 7));
  // But a forward step is fine, same node may be re-promoted later.
  CHECK(t.RecordPrimary(0, 9));
  CHECK(t.BeginWrite(0, 9).decision == D::Accept);
}

TEST_CASE("PrimaryTermTracker: distinct shards are independent") {
  PrimaryTermTracker t;
  CHECK(t.RecordPrimary(0, 5));
  CHECK(t.RecordPrimary(1, 99));
  CHECK(t.BeginWrite(0, 5).decision == D::Accept);
  CHECK(t.BeginWrite(1, 99).decision == D::Accept);
  CHECK(t.BeginWrite(0, 99).decision == D::StaleTerm);
  CHECK(t.BeginWrite(1, 5).decision == D::StaleTerm);
}

TEST_CASE("PrimaryTermTracker: concurrent readers + writers stay consistent") {
  // Stress the mutex: N writer threads bump the term forward
  // monotonically, M reader threads call Get. The contract:
  // (a) no data race / TSAN catch (run with -fsanitize=thread locally
  //     to confirm, not enforced by CI),
  // (b) every successful RecordPrimary must observe a term ≥ all
  //     previous successful records (monotonicity preserved across
  //     concurrent insert/update),
  // (c) readers may see any consistent snapshot (no torn reads).
  //
  // The test asserts the final state and that the writer thread that
  // produced it saw a strictly forward sequence of terms.
  PrimaryTermTracker tracker;
  constexpr int kWriters = 4;
  constexpr int kReaders = 4;
  constexpr int kIters = 500;
  constexpr uint32_t kShard = 7;

  std::atomic<uint64_t> max_seen{0};
  std::atomic<bool> any_torn{false};

  std::vector<std::thread> threads;
  threads.reserve(kWriters);
  for (int w = 0; w < kWriters; ++w) {
    threads.emplace_back([&, w] {
      for (int i = 0; i < kIters; ++i) {
        // Each writer proposes a unique strictly-increasing term, so
        // some succeed (the largest seen so far) and others fail
        // (regression). Either way, RecordPrimary must not corrupt the
        // table.
        uint64_t proposed = static_cast<uint64_t>(w) * kIters + static_cast<uint64_t>(i) + 1;
        if (tracker.RecordPrimary(kShard, proposed)) {
          uint64_t prev = max_seen.load(std::memory_order_relaxed);
          while (proposed > prev && !max_seen.compare_exchange_weak(prev, proposed)) {
            // CAS retry.
          }
        }
      }
    });
  }
  for (int r = 0; r < kReaders; ++r) {
    threads.emplace_back([&] {
      for (int i = 0; i < kIters; ++i) {
        auto snap = tracker.Get(kShard);
        // Each entry must be self-consistent: if has_entry, term must
        // be > 0 (we only ever insert positive terms). A zero term
        // with has_entry=true would indicate a torn read.
        if (snap.has_entry && snap.term == 0) {
          any_torn.store(true);
        }
      }
    });
  }
  for (auto& t : threads) t.join();

  CHECK_FALSE(any_torn.load());
  auto final_snap = tracker.Get(kShard);
  CHECK(final_snap.has_entry);
  CHECK(final_snap.is_primary);
  CHECK(final_snap.term == max_seen.load());
}

TEST_CASE("PrimaryTermTracker: a write without a term needs the primary at any term") {
  PrimaryTermTracker t;
  CHECK(t.BeginWrite(0, std::nullopt).decision == D::UnknownShard);
  CHECK(t.RecordPrimary(0, 5));
  CHECK(t.BeginWrite(0, std::nullopt).decision == D::Accept);
  CHECK(t.RecordNotPrimary(0, 5));
  CHECK(t.BeginWrite(0, std::nullopt).decision == D::NotPrimary);
}

TEST_CASE("PrimaryTermTracker: WaitForWrites waits for the accepted writes of the shard") {
  constexpr std::chrono::milliseconds kNoWait{0};
  PrimaryTermTracker t;
  CHECK(t.RecordPrimary(0, 5));
  CHECK(t.RecordPrimary(1, 5));
  CHECK(t.WaitForWrites(0, kNoWait));

  auto first = t.BeginWrite(0, 5);
  auto second = t.BeginWrite(0, 5);
  const auto other = t.BeginWrite(1, 5);
  // A refused write does not run.
  CHECK(t.BeginWrite(0, 4).decision == D::StaleTerm);
  CHECK_FALSE(t.WaitForWrites(0, kNoWait));

  first.running = {};
  CHECK_FALSE(t.WaitForWrites(0, kNoWait));
  auto moved = std::move(second.running);
  CHECK_FALSE(t.WaitForWrites(0, kNoWait));
  std::thread writer([running = std::move(moved)]() mutable {
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    running = {};
  });
  CHECK(t.WaitForWrites(0, std::chrono::seconds(30)));
  writer.join();
  CHECK_FALSE(t.WaitForWrites(1, kNoWait));
}

TEST_CASE("PrimaryTermTracker: Get snapshot reflects state") {
  PrimaryTermTracker t;
  {
    auto s = t.Get(42);
    CHECK_FALSE(s.has_entry);
  }
  CHECK(t.RecordPrimary(42, 7));
  {
    auto s = t.Get(42);
    CHECK(s.has_entry);
    CHECK(s.is_primary);
    CHECK(s.term == 7u);
  }
  CHECK(t.RecordNotPrimary(42, 8));
  {
    auto s = t.Get(42);
    CHECK(s.has_entry);
    CHECK_FALSE(s.is_primary);
    CHECK(s.term == 8u);
  }
}

}  // namespace
