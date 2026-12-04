// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "storage/import/import_id.h"

#include <algorithm>
#include <cctype>

#include "absl/strings/str_cat.h"

namespace gvdb::storage {

namespace {

constexpr std::string_view kPrefix = "imp_";

// Removes a non-empty run of decimal digits and the "_" after it from the
// front of `text`. Returns false when `text` does not start that way.
bool ConsumeNumber(std::string_view& text) {
  const auto digits =
      std::ranges::find_if_not(text, [](unsigned char c) { return std::isdigit(c) != 0; });
  const auto length = static_cast<size_t>(digits - text.begin());
  if (length == 0 || length == text.size() || text[length] != '_') return false;
  text.remove_prefix(length + 1);
  return true;
}

}  // namespace

std::string FormatImportId(int64_t epoch_millis, uint32_t nonce, std::string_view collection_name) {
  return absl::StrCat(kPrefix, epoch_millis, "_", nonce, "_", collection_name);
}

std::optional<std::string> ImportIdCollection(std::string_view import_id) {
  if (!import_id.starts_with(kPrefix)) return std::nullopt;
  import_id.remove_prefix(kPrefix.size());
  if (!ConsumeNumber(import_id) || !ConsumeNumber(import_id) || import_id.empty()) {
    return std::nullopt;
  }
  return std::string(import_id);
}

}  // namespace gvdb::storage
