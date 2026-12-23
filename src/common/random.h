// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <cstdint>

namespace gvdb::common {

// A random number that is not 0. Different threads, programs and machines get
// different numbers, so a number can be a unique name. Only fork() copies the
// generator of its thread, and then both processes get the same numbers.
uint64_t RandomNumber();

}  // namespace gvdb::common
