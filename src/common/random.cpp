// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "common/random.h"

#include <random>

namespace gvdb::common {

uint64_t RandomNumber() {
  thread_local std::mt19937_64 random = [] {
    std::random_device device;
    std::seed_seq seed{device(), device(), device(), device()};
    return std::mt19937_64(seed);
  }();
  return std::uniform_int_distribution<uint64_t>(1)(random);
}

}  // namespace gvdb::common
