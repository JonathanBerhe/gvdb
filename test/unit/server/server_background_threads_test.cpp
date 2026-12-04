// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include <doctest/doctest.h>

#include <atomic>
#include <chrono>
#include <stdexcept>
#include <thread>

#include "server/background_threads.h"

namespace {

using namespace gvdb;

// A loop like the TTL sweep: it runs until the stop flag is set.
void RunUntil(const std::atomic<bool>& stop, std::atomic<int>& finished) {
  while (!stop) std::this_thread::sleep_for(std::chrono::milliseconds(1));
  ++finished;
}

// A destroyed std::thread that still runs calls std::terminate. The owner
// stops and joins its loops when an exception leaves the scope, so the
// exception reaches the caller.
TEST_CASE("BackgroundThreads ends its loops when an exception leaves the scope") {
  std::atomic<bool> stop{false};
  std::atomic<int> finished{0};
  try {
    server::BackgroundThreads background(stop);
    background.Start([&] { RunUntil(stop, finished); });
    background.Start([&] { RunUntil(stop, finished); });
    throw std::runtime_error("startup failed");
  } catch (const std::runtime_error& e) {
    CHECK_EQ(std::string(e.what()), "startup failed");
  }
  CHECK(stop);
  CHECK_EQ(finished, 2);
}

TEST_CASE("BackgroundThreads::StopAndJoin waits for the loops and can run twice") {
  std::atomic<bool> stop{false};
  std::atomic<int> finished{0};
  server::BackgroundThreads background(stop);
  background.Start([&] { RunUntil(stop, finished); });
  background.StopAndJoin();
  CHECK_EQ(finished, 1);
  background.StopAndJoin();
  CHECK_EQ(finished, 1);
}

}  // namespace
