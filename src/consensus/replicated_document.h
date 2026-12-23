// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <cstdint>
#include <optional>
#include <string>

#include "absl/status/status.h"
#include "absl/status/statusor.h"

namespace gvdb::consensus {

// One document that a Raft group keeps on all its nodes. Only the leader reads
// and writes it. Each leadership has its own term, so a node that lost the
// leadership and got it back sees that the document can be another one.
//
// Thread-safe.
class IReplicatedDocument {
 public:
  virtual ~IReplicatedDocument() = default;

  // The term of this node as the leader. Empty when it is not the leader.
  [[nodiscard]] virtual std::optional<uint64_t> LeaderTerm() const = 0;

  // The document after every write that came before this call. Empty before
  // the first write. Unavailable when this node is not the leader of `term`.
  virtual absl::StatusOr<std::string> Read(uint64_t term) = 0;

  // Replaces the document. Returns when most nodes of the group have it on
  // disk. Unavailable when this node is not the leader of `term`: nothing
  // changed. After DeadlineExceeded, the group can have the old document or
  // the new one, and Read gives the one that counts.
  virtual absl::Status Write(uint64_t term, const std::string& document) = 0;
};

}  // namespace gvdb::consensus
