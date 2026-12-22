// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "storage/segment/write_pace.h"

#include <doctest/doctest.h>

#include <chrono>
#include <cstddef>

namespace {

using namespace std::chrono_literals;
using gvdb::storage::WritePace;

constexpr size_t kMegabyte = 1'000'000;

struct WritePaceTest {
  // The wait of a write, in milliseconds.
  int64_t Wait(size_t bytes) {
    return std::chrono::round<std::chrono::milliseconds>(pace.TakeTurn(bytes, now)).count();
  }

  void Build(size_t bytes, std::chrono::milliseconds time, bool succeeded = true) {
    pace.BuildStarts(bytes, now);
    now += time;
    pace.BuildEnds(succeeded, now);
  }

  WritePace pace;
  WritePace::Clock::time_point now = WritePace::Clock::now();
};

TEST_CASE_FIXTURE(WritePaceTest, "Writes do not wait before the first build") {
  CHECK_EQ(Wait(100 * kMegabyte), 0);
  CHECK_EQ(Wait(100 * kMegabyte), 0);
}

TEST_CASE_FIXTURE(WritePaceTest, "All writes together are as fast as the last build") {
  Build(10 * kMegabyte, 1s);
  // Each write waits for the turns before it: 100 ms for each megabyte.
  CHECK_EQ(Wait(kMegabyte), 0);
  CHECK_EQ(Wait(2 * kMegabyte), 100);
  CHECK_EQ(Wait(kMegabyte), 300);
  now += 350ms;
  CHECK_EQ(Wait(kMegabyte), 50);
  // Nobody saves turns for later.
  now += 1h;
  CHECK_EQ(Wait(kMegabyte), 0);
  CHECK_EQ(Wait(kMegabyte), 100);
}

TEST_CASE_FIXTURE(WritePaceTest, "The pace follows the builds") {
  Build(kMegabyte, 1s);
  Build(10 * kMegabyte, 1s);
  CHECK_EQ(Wait(kMegabyte), 0);
  CHECK_EQ(Wait(0), 100);

  // A failed build can end at once.
  now += 1h;
  Build(10 * kMegabyte, 1ms, /*succeeded=*/false);
  CHECK_EQ(Wait(kMegabyte), 0);
  CHECK_EQ(Wait(0), 100);
}

TEST_CASE_FIXTURE(WritePaceTest, "The build that runs can be slower than the last one") {
  pace.BuildStarts(10 * kMegabyte, now);
  now += 10s;
  CHECK_EQ(Wait(kMegabyte), 0);
  CHECK_EQ(Wait(0), 1000);
  pace.BuildEnds(true, now);

  now += 1h;
  Build(10 * kMegabyte, 1s);
  pace.BuildStarts(10 * kMegabyte, now);
  // It just started, so only the last build tells the speed.
  CHECK_EQ(Wait(kMegabyte), 0);
  CHECK_EQ(Wait(0), 100);
  now += 20s;
  CHECK_EQ(Wait(kMegabyte), 0);
  CHECK_EQ(Wait(0), 2000);
}

TEST_CASE_FIXTURE(WritePaceTest, "No write waits longer than the limit") {
  Build(1, 1h);
  CHECK_EQ(Wait(1000 * kMegabyte), 0);
  CHECK_EQ(Wait(1000 * kMegabyte), 5000);
  CHECK_EQ(Wait(1000 * kMegabyte), 5000);
}

}  // namespace
