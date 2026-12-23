// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "storage/backup/shard_write_gate.h"

#include "absl/strings/str_cat.h"

namespace gvdb::storage {

std::shared_timed_mutex& ShardWriteGate::MutexOf(uint32_t shard_id) {
  const std::scoped_lock lock(shards_mutex_);
  return shards_[shard_id];
}

ShardWriteGate::RunningWrite ShardWriteGate::BeginWrite(uint32_t shard_id) {
  return RunningWrite(MutexOf(shard_id));
}

absl::StatusOr<ShardWriteGate::WritePause> ShardWriteGate::PauseWrites(
    uint32_t shard_id, std::chrono::milliseconds limit) {
  WritePause pause(MutexOf(shard_id), limit);
  if (!pause.owns_lock()) {
    return absl::UnavailableError(absl::StrCat("a write to shard ", shard_id, " still runs"));
  }
  return pause;
}

}  // namespace gvdb::storage
