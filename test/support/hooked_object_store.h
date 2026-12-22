// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <functional>
#include <string>

#include "core/status.h"
#include "storage/objstore/object_store.h"

namespace gvdb::test {

// Calls `on_download` with the key before each download to a file. The download
// fails when the call returns an error. Set it only while nothing uses the
// store.
class HookedObjectStore : public storage::InMemoryObjectStore {
 public:
  std::function<absl::Status(const std::string& key)> on_download;

  absl::Status GetObjectToFile(const std::string& key,
                               const std::string& local_file_path) override {
    if (on_download) RETURN_IF_ERROR(on_download(key));
    return InMemoryObjectStore::GetObjectToFile(key, local_file_path);
  }
};

}  // namespace gvdb::test
