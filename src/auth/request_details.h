// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <cstdint>
#include <string>

namespace gvdb::auth {

// What a handler records about its request for the audit log and the metrics:
// the collection, and the number of items. The interceptors read it when the
// call ends. It is thread-local, because the sync server of gRPC runs a call
// on one thread, from its first interceptor to its status.
class RequestDetails {
 public:
  static void SetCollection(const std::string& name);
  static const std::string& GetCollection();
  static void SetItemCount(int64_t count);
  static int64_t GetItemCount();
  static void Clear();
};

}  // namespace gvdb::auth
