// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <cstddef>
#include <string_view>

#include "absl/status/status.h"

namespace gvdb::core {

// The longest name that a collection can have.
inline constexpr size_t kMaxCollectionNameLength = 255;

// OK when `name` can name a collection: 1 to kMaxCollectionNameLength ASCII
// letters, digits, '_' or '-'. Otherwise InvalidArgument. Every path that
// creates a collection checks the name with it.
absl::Status CheckCollectionName(std::string_view name);

}  // namespace gvdb::core
