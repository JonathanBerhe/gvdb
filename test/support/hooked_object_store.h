// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <functional>
#include <string>

#include "core/status.h"
#include "storage/objstore/object_store.h"

namespace gvdb::test {

// Calls `on_download` before each download to a file. A test uses it to do
// something in the middle of a restore. Set it only while nothing uses the
// store.
class HookedObjectStore : public storage::InMemoryObjectStore {
 public:
  std::function<void()> on_download;

  absl::Status GetObjectToFile(const std::string& key,
                               const std::string& local_file_path) override {
    if (on_download) on_download();
    return InMemoryObjectStore::GetObjectToFile(key, local_file_path);
  }
};

}  // namespace gvdb::test
