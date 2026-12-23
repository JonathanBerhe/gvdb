// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <chrono>
#include <cstddef>
#include <optional>

namespace gvdb::storage {

// Slows writes down to the speed of the index builds. Each write takes a turn
// that is as long as the build of its bytes, and the next write starts after
// it. Not thread-safe.
class WritePace {
 public:
  using Clock = std::chrono::steady_clock;

  // No write waits longer, because its client has a time limit.
  static constexpr std::chrono::seconds kLongestWait{5};

  // One build of `bytes` starts, and ends before the next one. The time of a
  // failed build says nothing about the speed.
  void BuildStarts(size_t bytes, Clock::time_point now);
  void BuildEnds(bool succeeded, Clock::time_point now);

  // The wait of a write that comes at `now`. Zero before the first build.
  Clock::duration TakeTurn(size_t bytes, Clock::time_point now);

 private:
  struct RunningBuild {
    size_t bytes = 0;
    Clock::time_point start;

    // The bytes per second, if the build ended at `now`.
    [[nodiscard]] double SpeedAt(Clock::time_point now) const;
  };

  std::optional<RunningBuild> running_;
  std::optional<double> last_speed_;
  Clock::time_point next_turn_;
};

}  // namespace gvdb::storage
