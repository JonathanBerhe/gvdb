// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "rpc/tls_files.h"

#include <utility>

#include "absl/strings/str_cat.h"
#include "common/file_util.h"

namespace gvdb::rpc {

absl::StatusOr<std::string> ReadTlsFile(std::string_view setting, const std::string& path) {
  if (path.empty()) {
    return absl::InvalidArgumentError(absl::StrCat(setting, " is not set"));
  }
  auto text = common::ReadFileToString(path);
  if (!text.ok()) {
    return absl::InvalidArgumentError(
        absl::StrCat(setting, " (", path, "): ", text.status().message()));
  }
  if (text->empty()) {
    return absl::InvalidArgumentError(absl::StrCat(setting, " (", path, ") is empty"));
  }
  return std::move(*text);
}

}  // namespace gvdb::rpc
