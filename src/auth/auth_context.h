// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <string>

namespace gvdb::auth {

// The result of the API key check of the current call, in thread-local
// storage: the key when the check passed, or the reason when it failed.
//
// The auth interceptor sets it when a call starts, and the handler of the
// call reads it through service::RequestGuard. The gRPC sync server runs the
// first interceptor hook of a call and its handler on the same thread, and
// the handler keeps that thread until it returns.
class AuthContext {
 public:
  // The check passed with `key`.
  static void SetCurrentKey(const std::string& key);

  // The check failed. `reason` becomes the message of the UNAUTHENTICATED
  // status that the handler returns.
  static void SetFailure(const std::string& reason);

  // The key of the current call, or empty.
  static const std::string& GetCurrentKey();

  // Why the check of the current call failed, or empty.
  static const std::string& GetFailure();

  static void Clear();
};

}  // namespace gvdb::auth
