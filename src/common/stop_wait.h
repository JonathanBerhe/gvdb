// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <thread>

namespace gvdb::common {

// The background loops of a server program end when the shutdown flag is
// true. A signal handler sets that flag, and a signal handler may only store
// to a lock-free atomic, so nothing can wake a condition variable at that
// moment. A loop that waits reads the flag at least this often instead.
inline constexpr std::chrono::milliseconds kStopCheckInterval{100};

// Sleeps for `duration`, in steps of kStopCheckInterval, and returns early
// when `stop` becomes true. Returns true when `stop` is true at the end.
inline bool SleepUnlessStopped(const std::atomic<bool>& stop, std::chrono::milliseconds duration) {
  const auto deadline = std::chrono::steady_clock::now() + duration;
  while (!stop.load()) {
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) return false;
    std::this_thread::sleep_for(
        std::min<std::chrono::steady_clock::duration>(kStopCheckInterval, deadline - now));
  }
  return true;
}

}  // namespace gvdb::common
