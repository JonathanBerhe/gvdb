// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <chrono>
#include <cstdint>
#include <thread>

#include "absl/status/status.h"
#include "storage/backup/shard_write_gate.h"

namespace gvdb::test {

// False while a write to the shard runs, or a backup that copies it. The
// calling thread can hold a lock of the gate, so another thread asks.
inline bool CanPauseWrites(storage::ShardWriteGate& gate, uint32_t shard_id) {
  absl::Status status;
  std::thread([&] {
    status = gate.PauseWrites(shard_id, std::chrono::milliseconds(0)).status();
  }).join();
  return status.ok();
}

}  // namespace gvdb::test
