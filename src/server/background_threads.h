// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <atomic>
#include <functional>
#include <thread>
#include <vector>

namespace gvdb::server {

// The background loops of a server program, such as the TTL sweep and the
// index build. Each loop runs until `stop` is true. StopAndJoin sets `stop`
// and joins the loops in the order that they started. The destructor calls
// it too, so an exception after a loop started ends the loops instead of
// destroying a thread that still runs (which calls std::terminate).
class BackgroundThreads {
 public:
  explicit BackgroundThreads(std::atomic<bool>& stop) : stop_(stop) {}
  ~BackgroundThreads() { StopAndJoin(); }

  BackgroundThreads(const BackgroundThreads&) = delete;
  BackgroundThreads& operator=(const BackgroundThreads&) = delete;

  // Starts `loop` on a new thread.
  void Start(std::function<void()> loop);

  // Sets `stop` and waits until every loop returned. A second call does
  // nothing.
  void StopAndJoin();

 private:
  std::atomic<bool>& stop_;
  std::vector<std::thread> threads_;
};

}  // namespace gvdb::server
