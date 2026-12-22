// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "common/file_util.h"

#include <filesystem>
#include <fstream>
#include <sstream>
#include <system_error>

#include "absl/strings/str_cat.h"
#include "core/status.h"

#ifdef _WIN32
#include <windows.h>
#else
#include <fcntl.h>
#include <unistd.h>
#endif

namespace gvdb::common {

absl::StatusOr<std::string> ReadFileToString(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  if (!in.is_open()) {
    return absl::NotFoundError(absl::StrCat("Cannot open: ", path));
  }
  std::ostringstream contents;
  contents << in.rdbuf();
  if (in.bad()) {
    return absl::InternalError(absl::StrCat("Read failed: ", path));
  }
  return contents.str();
}

absl::Status SyncFile(const std::filesystem::path& path) {
#ifdef _WIN32
  HANDLE h = CreateFileW(path.wstring().c_str(), GENERIC_WRITE, FILE_SHARE_READ | FILE_SHARE_WRITE,
                         nullptr, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, nullptr);
  if (h == INVALID_HANDLE_VALUE) {
    return absl::InternalError(absl::StrCat("Failed to open for sync: ", path.string()));
  }
  const BOOL ok = FlushFileBuffers(h);
  CloseHandle(h);
  if (!ok) return absl::InternalError(absl::StrCat("FlushFileBuffers failed: ", path.string()));
#else
  const int fd = ::open(path.c_str(), O_WRONLY);
  if (fd < 0) return absl::InternalError(absl::StrCat("Failed to open for sync: ", path.string()));
  const int rc = ::fsync(fd);
  ::close(fd);
  if (rc != 0) return absl::InternalError(absl::StrCat("fsync failed: ", path.string()));
#endif
  return absl::OkStatus();
}

absl::Status SyncDirectory(const std::filesystem::path& path) {
#ifdef _WIN32
  // NTFS records a rename in its own journal.
  (void)path;
#else
  const int fd = ::open(path.c_str(), O_RDONLY | O_DIRECTORY);
  if (fd < 0) {
    return absl::InternalError(absl::StrCat("Failed to open directory for sync: ", path.string()));
  }
  const int rc = ::fsync(fd);
  ::close(fd);
  if (rc != 0)
    return absl::InternalError(absl::StrCat("fsync of directory failed: ", path.string()));
#endif
  return absl::OkStatus();
}

absl::Status ReplaceFile(const std::string& path,
                         absl::FunctionRef<absl::Status(const std::string& tmp_path)> write) {
  const std::string tmp_path = path + ".tmp";
  RETURN_IF_ERROR(write(tmp_path));
  RETURN_IF_ERROR(SyncFile(tmp_path));
  std::error_code ec;
  std::filesystem::rename(tmp_path, path, ec);
  if (ec) {
    return absl::InternalError(absl::StrCat("Failed to replace ", path, ": ", ec.message()));
  }
  return absl::OkStatus();
}

absl::Status WriteFileAtomically(const std::string& path, const std::string& contents) {
  RETURN_IF_ERROR(ReplaceFile(path, [&](const std::string& tmp_path) -> absl::Status {
    std::ofstream out(tmp_path, std::ios::binary | std::ios::trunc);
    if (!out.is_open()) {
      return absl::InternalError(absl::StrCat("Failed to open temp file for write: ", tmp_path));
    }
    out << contents;
    out.close();
    if (!out) return absl::InternalError(absl::StrCat("Failed to write temp file: ", tmp_path));
    return absl::OkStatus();
  }));
  const auto parent = std::filesystem::path(path).parent_path();
  return SyncDirectory(parent.empty() ? "." : parent);
}

}  // namespace gvdb::common
