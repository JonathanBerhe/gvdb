// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include <doctest/doctest.h>

#include <chrono>
#include <cstdint>

#include "cluster/datanode/shard_write_gate.h"

namespace {

using namespace gvdb;
using namespace gvdb::cluster;

// A lease longer than the ctest timeout of this binary, so a freeze that a
// case expects to be live cannot expire during the case, however slow the
// machine is. It is the longest lease the gate accepts.
constexpr int64_t kLongLeaseMs = 60'000;

// A clock that moves only when a test moves it.
struct FakeClock {
  std::chrono::steady_clock::time_point now{std::chrono::hours(1)};

  ShardWriteGate::Clock Reader() {
    return [this] { return now; };
  }
};

TEST_CASE("ShardWriteGate: a second token cannot steal a live freeze") {
  ShardWriteGate gate;
  auto s = core::MakeShardId(1);

  CHECK(gate.Freeze(s, "tok-A", kLongLeaseMs));
  CHECK_FALSE(gate.Freeze(s, "tok-B", kLongLeaseMs));
  // The original freeze is still in place.
  CHECK(gate.IsFrozen(s));
  // The B token cannot unfreeze either.
  CHECK_FALSE(gate.Unfreeze(s, "tok-B"));
  CHECK(gate.IsFrozen(s));
  CHECK(gate.Unfreeze(s, "tok-A"));
}

TEST_CASE("ShardWriteGate: same-token Freeze refreshes the lease") {
  FakeClock clock;
  ShardWriteGate gate(clock.Reader());
  auto s = core::MakeShardId(2);

  CHECK(gate.Freeze(s, "tok", /*lease_ms=*/30));
  clock.now += std::chrono::milliseconds(20);
  // The new lease starts now and ends at 50 ms.
  CHECK(gate.Freeze(s, "tok", /*lease_ms=*/30));
  clock.now += std::chrono::milliseconds(29);
  CHECK(gate.IsFrozen(s));
  clock.now += std::chrono::milliseconds(1);
  CHECK_FALSE(gate.IsFrozen(s));
}

TEST_CASE("ShardWriteGate: expired freeze auto-evicts on next access") {
  FakeClock clock;
  ShardWriteGate gate(clock.Reader());
  auto s = core::MakeShardId(3);

  CHECK(gate.Freeze(s, "tok", /*lease_ms=*/10));
  clock.now += std::chrono::milliseconds(9);
  CHECK(gate.IsFrozen(s));
  clock.now += std::chrono::milliseconds(1);
  // IsFrozen lazily evicts the expired entry.
  CHECK_FALSE(gate.IsFrozen(s));
  // A new freeze under a different token must succeed because the
  // previous freeze has expired.
  CHECK(gate.Freeze(s, "tok-2", kLongLeaseMs));
  CHECK(gate.IsFrozen(s));
}

TEST_CASE("ShardWriteGate: a lease has a limit of 60 seconds") {
  FakeClock clock;
  ShardWriteGate gate(clock.Reader());
  auto s = core::MakeShardId(5);

  CHECK(gate.Freeze(s, "tok", /*lease_ms=*/int64_t{10} * kLongLeaseMs));
  clock.now += std::chrono::milliseconds(kLongLeaseMs - 1);
  CHECK(gate.IsFrozen(s));
  clock.now += std::chrono::milliseconds(1);
  CHECK_FALSE(gate.IsFrozen(s));
}

TEST_CASE("ShardWriteGate: rejects empty token") {
  ShardWriteGate gate;
  auto s = core::MakeShardId(4);

  CHECK_FALSE(gate.Freeze(s, "", kLongLeaseMs));
  CHECK_FALSE(gate.IsFrozen(s));
  CHECK(gate.Freeze(s, "real", kLongLeaseMs));
  CHECK_FALSE(gate.Unfreeze(s, ""));
  CHECK(gate.IsFrozen(s));
  CHECK(gate.Unfreeze(s, "real"));
}

TEST_CASE("ShardWriteGate: per-shard isolation") {
  ShardWriteGate gate;
  auto a = core::MakeShardId(10);
  auto b = core::MakeShardId(11);

  CHECK(gate.Freeze(a, "tok-a", kLongLeaseMs));
  CHECK_FALSE(gate.IsFrozen(b));
  // Different shard can be frozen under a different token without
  // affecting shard a.
  CHECK(gate.Freeze(b, "tok-b", kLongLeaseMs));
  CHECK(gate.IsFrozen(a));
  CHECK(gate.IsFrozen(b));
  CHECK(gate.Unfreeze(a, "tok-a"));
  CHECK_FALSE(gate.IsFrozen(a));
  CHECK(gate.IsFrozen(b));
}

}  // namespace
