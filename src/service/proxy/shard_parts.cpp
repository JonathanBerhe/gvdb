// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "service/proxy/shard_parts.h"

#include <atomic>
#include <future>

#include "absl/strings/str_cat.h"

namespace gvdb::service {

void InParallel(size_t count, absl::FunctionRef<void(size_t index)> call) {
  std::atomic<size_t> next{0};
  const auto work = [&] {
    for (size_t index = next++; index < count; index = next++) call(index);
  };
  std::vector<std::future<void>> helpers;
  const size_t threads = std::min(count, kMaxParallelCalls);
  helpers.reserve(threads);
  for (size_t i = 1; i < threads; ++i) helpers.push_back(std::async(std::launch::async, work));
  work();
  for (auto& helper : helpers) helper.get();
}

grpc::Status WriteStatus(std::string_view operation_label, size_t parts, size_t failed,
                         uint32_t first_shard, const grpc::Status& first_error,
                         grpc::StatusCode partial_code) {
  if (failed == parts) return first_error;
  return grpc::Status(
      partial_code,
      absl::StrCat("The ", operation_label, " failed on ", failed, " of ", parts,
                   " shards, and the other shards wrote their part. The error of shard ",
                   first_shard, ": ", first_error.error_message()));
}

}  // namespace gvdb::service
