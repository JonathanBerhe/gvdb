// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <filesystem>
#include <string>

#include "absl/functional/function_ref.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"

namespace gvdb::common {

// The whole content of the file at `path`. NotFound when the file cannot be
// opened, Internal when the read fails.
absl::StatusOr<std::string> ReadFileToString(const std::string& path);

// Puts the content of a file on the disk. Without it, a file that a program
// wrote can be empty after a power loss.
absl::Status SyncFile(const std::filesystem::path& path);

// Puts the names in a directory on the disk. Without it, a file that a
// program created, renamed or deleted can have its old name after a power
// loss.
absl::Status SyncDirectory(const std::filesystem::path& path);

// Replaces the file at `path` in one step: `write` writes the new content to
// the temporary path that it gets, and then the temporary file takes the name
// `path`. After a crash or a power loss, `path` has the old content or the
// new content, never a part of it. When it returns an error, `path` still has
// the old content. To make sure that a power loss does not bring the old
// content back, call SyncDirectory next.
absl::Status ReplaceFile(const std::string& path,
                         absl::FunctionRef<absl::Status(const std::string& tmp_path)> write);

// ReplaceFile with `contents` as the new content, and then SyncDirectory.
absl::Status WriteFileAtomically(const std::string& path, const std::string& contents);

}  // namespace gvdb::common
