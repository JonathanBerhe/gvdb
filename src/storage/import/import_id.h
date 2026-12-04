// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace gvdb::storage {

// The id of a server-side import job: "imp_<milliseconds>_<nonce>_<collection>".
// A node keeps its import jobs in memory. The collection at the end of the id
// lets the proxy, which sees only the id in GetImportStatus and CancelImport,
// check the access to the collection and send the call to the data node of
// the collection.
[[nodiscard]] std::string FormatImportId(int64_t epoch_millis, uint32_t nonce,
                                         std::string_view collection_name);

// The collection of an import id, or nullopt when the id does not have the
// form of FormatImportId.
[[nodiscard]] std::optional<std::string> ImportIdCollection(std::string_view import_id);

}  // namespace gvdb::storage
