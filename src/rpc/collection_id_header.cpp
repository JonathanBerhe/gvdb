// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "rpc/collection_id_header.h"

#include <cstdint>
#include <string>
#include <string_view>

#include "absl/strings/numbers.h"
#include "absl/strings/str_cat.h"

namespace gvdb::rpc {

absl::StatusOr<std::optional<core::CollectionId>> ReadCollectionIdHeader(
    grpc::ServerContext* context) {
  const auto& metadata = context->client_metadata();
  auto it = metadata.find(kCollectionIdHeader);
  if (it == metadata.end()) return std::nullopt;
  const std::string_view value(it->second.data(), it->second.size());
  uint32_t id = 0;
  if (!absl::SimpleAtoi(value, &id)) {
    return absl::InvalidArgumentError(
        absl::StrCat("The ", kCollectionIdHeader, " header is not a collection id: '", value, "'"));
  }
  return core::MakeCollectionId(id);
}

void StampCollectionIdHeader(grpc::ClientContext* context, core::CollectionId collection_id) {
  context->AddMetadata(kCollectionIdHeader, std::to_string(core::ToUInt32(collection_id)));
}

}  // namespace gvdb::rpc
