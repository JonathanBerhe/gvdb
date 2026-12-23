// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <functional>
#include <string>

#include "core/status.h"
#include "storage/objstore/object_store.h"

namespace gvdb::test {

// Calls `on_download` with the key before each download to a file, and
// `on_upload` before each upload of a file. The download or the upload fails
// when the call returns an error. Set them only while nothing uses the store.
class HookedObjectStore : public storage::InMemoryObjectStore {
 public:
  std::function<absl::Status(const std::string& key)> on_download;
  std::function<absl::Status(const std::string& key)> on_upload;

  absl::Status GetObjectToFile(const std::string& key,
                               const std::string& local_file_path) override {
    if (on_download) RETURN_IF_ERROR(on_download(key));
    return InMemoryObjectStore::GetObjectToFile(key, local_file_path);
  }

  absl::Status PutObjectFromFile(const std::string& key,
                                 const std::string& local_file_path) override {
    if (on_upload) RETURN_IF_ERROR(on_upload(key));
    return InMemoryObjectStore::PutObjectFromFile(key, local_file_path);
  }
};

}  // namespace gvdb::test
