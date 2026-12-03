// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "auth/auth_context.h"

namespace gvdb::auth {

namespace {
thread_local std::string g_current_key;
thread_local std::string g_failure;
}  // namespace

void AuthContext::SetCurrentKey(const std::string& key) {
  g_current_key = key;
  g_failure.clear();
}

void AuthContext::SetFailure(const std::string& reason) {
  g_current_key.clear();
  g_failure = reason;
}

const std::string& AuthContext::GetCurrentKey() { return g_current_key; }

const std::string& AuthContext::GetFailure() { return g_failure; }

void AuthContext::Clear() {
  g_current_key.clear();
  g_failure.clear();
}

}  // namespace gvdb::auth
