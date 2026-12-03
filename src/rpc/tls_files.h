// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <string>
#include <string_view>

#include "absl/status/statusor.h"

namespace gvdb::rpc {

// Reads a PEM file that a TLS setting names. INVALID_ARGUMENT when the path
// is empty, when the file cannot be read, or when it is empty. The message
// starts with `setting`, for example "server.tls.cert_path is not set".
absl::StatusOr<std::string> ReadTlsFile(std::string_view setting, const std::string& path);

}  // namespace gvdb::rpc
