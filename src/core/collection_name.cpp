// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "core/collection_name.h"

#include <algorithm>

#include "absl/strings/ascii.h"
#include "absl/strings/str_cat.h"

namespace gvdb::core {

absl::Status CheckCollectionName(std::string_view name) {
  if (name.empty()) {
    return absl::InvalidArgumentError("Collection name is empty");
  }
  if (name.size() > kMaxCollectionNameLength) {
    return absl::InvalidArgumentError(
        absl::StrCat("Collection name is longer than ", kMaxCollectionNameLength, " characters"));
  }
  const bool allowed = std::ranges::all_of(name, [](char c) {
    return absl::ascii_isalnum(static_cast<unsigned char>(c)) || c == '_' || c == '-';
  });
  if (!allowed) {
    return absl::InvalidArgumentError(
        "Collection name can hold only ASCII letters, digits, '_' and '-'");
  }
  return absl::OkStatus();
}

}  // namespace gvdb::core
