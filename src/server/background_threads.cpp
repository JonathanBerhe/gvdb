// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "server/background_threads.h"

#include <utility>

namespace gvdb::server {

void BackgroundThreads::Start(std::function<void()> loop) {
  threads_.emplace_back(std::move(loop));
}

void BackgroundThreads::StopAndJoin() {
  stop_.store(true);
  for (auto& thread : threads_) {
    if (thread.joinable()) thread.join();
  }
  threads_.clear();
}

}  // namespace gvdb::server
