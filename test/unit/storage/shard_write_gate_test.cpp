// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include <doctest/doctest.h>

#include <chrono>
#include <future>

#include "absl/status/status.h"
#include "storage/backup/shard_write_gate.h"
#include "support/write_gate.h"

namespace {

using namespace gvdb;
using namespace gvdb::storage;
using std::chrono::milliseconds;
using test::CanPauseWrites;

TEST_CASE("ShardWriteGate: a pause gives up while a write to the shard runs") {
  ShardWriteGate gate;
  auto first = gate.BeginWrite(1);
  auto second = gate.BeginWrite(1);
  CHECK_FALSE(CanPauseWrites(gate, 1));
  CHECK(CanPauseWrites(gate, 2));
  first.unlock();
  CHECK_FALSE(CanPauseWrites(gate, 1));
  second.unlock();
  CHECK(CanPauseWrites(gate, 1));
}

TEST_CASE("ShardWriteGate: a pause waits for the running write") {
  ShardWriteGate gate;
  auto write = gate.BeginWrite(1);
  auto pause = std::async(std::launch::async,
                          [&] { return gate.PauseWrites(1, std::chrono::seconds(30)).ok(); });
  CHECK_EQ(pause.wait_for(milliseconds(50)), std::future_status::timeout);
  write.unlock();
  CHECK(pause.get());
}

TEST_CASE("ShardWriteGate: a write waits for the end of a pause of its shard") {
  ShardWriteGate gate;
  auto pause = gate.PauseWrites(1, milliseconds(0));
  REQUIRE(pause.ok());
  auto write = std::async(std::launch::async, [&] { return gate.BeginWrite(1).owns_lock(); });
  auto other = std::async(std::launch::async, [&] { return gate.BeginWrite(2).owns_lock(); });
  CHECK(other.get());
  CHECK_EQ(write.wait_for(milliseconds(50)), std::future_status::timeout);
  pause->unlock();
  CHECK(write.get());
}

}  // namespace
