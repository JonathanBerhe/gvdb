// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "rpc/shard_index_header.h"

#include <string>
#include <string_view>

#include "absl/strings/numbers.h"
#include "absl/strings/str_cat.h"

namespace gvdb::rpc {

absl::StatusOr<std::optional<uint32_t>> ReadShardIndexHeader(grpc::ServerContext* context) {
  const auto& metadata = context->client_metadata();
  auto it = metadata.find(kShardIndexHeader);
  if (it == metadata.end()) return std::nullopt;
  const std::string_view value(it->second.data(), it->second.size());
  uint32_t shard_index = 0;
  if (!absl::SimpleAtoi(value, &shard_index)) {
    return absl::InvalidArgumentError(
        absl::StrCat("The ", kShardIndexHeader, " header is not a shard index: '", value, "'"));
  }
  return shard_index;
}

void StampShardIndexHeader(grpc::ClientContext* context, uint32_t shard_index) {
  context->AddMetadata(kShardIndexHeader, std::to_string(shard_index));
}

}  // namespace gvdb::rpc
