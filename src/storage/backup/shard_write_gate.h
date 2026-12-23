// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <chrono>
#include <cstdint>
#include <mutex>
#include <shared_mutex>
#include <unordered_map>

#include "core/status.h"

namespace gvdb::storage {

// Keeps the writes to a shard apart from the copy of the shard for a backup,
// so that a backup has all of a write or nothing of it. A copy waits for the
// running writes, and a new write waits for the end of the copy.
//
// Thread-safe. The locks must end on the thread that made them.
class ShardWriteGate {
 public:
  // The write runs until the lock ends.
  using RunningWrite = std::shared_lock<std::shared_timed_mutex>;
  // No write to the shard runs until the lock ends.
  using WritePause = std::unique_lock<std::shared_timed_mutex>;

  // Waits while the shard has a pause. A write to several shards must begin
  // with the lowest one: two writes that take two shards in a different order
  // can block each other while two backups wait for them.
  [[nodiscard]] RunningWrite BeginWrite(uint32_t shard_id);

  // Waits for the running writes. The writes that come in the meantime wait
  // too, so there is a limit. Unavailable when a write still runs after it.
  [[nodiscard]] absl::StatusOr<WritePause> PauseWrites(uint32_t shard_id,
                                                       std::chrono::milliseconds limit);

 private:
  std::shared_timed_mutex& MutexOf(uint32_t shard_id);

  std::mutex shards_mutex_;
  // An entry stays, and its address too.
  std::unordered_map<uint32_t, std::shared_timed_mutex> shards_;
};

}  // namespace gvdb::storage
