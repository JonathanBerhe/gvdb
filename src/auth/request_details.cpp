// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "auth/request_details.h"

namespace gvdb::auth {

namespace {
thread_local std::string g_collection;
thread_local int64_t g_item_count = 0;
}  // namespace

void RequestDetails::SetCollection(const std::string& name) { g_collection = name; }

const std::string& RequestDetails::GetCollection() { return g_collection; }

void RequestDetails::SetItemCount(int64_t count) { g_item_count = count; }

int64_t RequestDetails::GetItemCount() { return g_item_count; }

void RequestDetails::Clear() {
  g_collection.clear();
  g_item_count = 0;
}

}  // namespace gvdb::auth
