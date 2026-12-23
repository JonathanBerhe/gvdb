// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "storage/segment/write_pace.h"

#include <algorithm>

namespace gvdb::storage {

double WritePace::RunningBuild::SpeedAt(Clock::time_point now) const {
  const std::chrono::duration<double> elapsed = now - start;
  return static_cast<double>(bytes) / std::max(elapsed.count(), 0.001);
}

void WritePace::BuildStarts(size_t bytes, Clock::time_point now) {
  running_ = {.bytes = bytes, .start = now};
}

void WritePace::BuildEnds(bool succeeded, Clock::time_point now) {
  if (running_ && succeeded) last_speed_ = running_->SpeedAt(now);
  running_.reset();
}

WritePace::Clock::duration WritePace::TakeTurn(size_t bytes, Clock::time_point now) {
  auto speed = last_speed_;
  if (running_) {
    // A build can take minutes. It is not faster than its bytes in the time
    // until now, also when the last build was.
    const double running = running_->SpeedAt(now);
    speed = std::min(speed.value_or(running), running);
  }
  if (!speed) return Clock::duration::zero();

  const auto start = std::clamp(next_turn_, now, now + kLongestWait);
  // The limit also keeps the sum in the range of the clock.
  const std::chrono::duration<double> turn = std::min<std::chrono::duration<double>>(
      std::chrono::duration<double>(static_cast<double>(bytes) / *speed), kLongestWait);
  next_turn_ = start + std::chrono::duration_cast<Clock::duration>(turn);
  return start - now;
}

}  // namespace gvdb::storage
