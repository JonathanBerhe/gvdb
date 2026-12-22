// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "consensus/gvdb_log_store.h"

#include "common/logger.h"

#include <rocksdb/db.h>
#include <rocksdb/options.h>
#include <rocksdb/slice.h>

#include <rocksdb/status.h>
#include <cstring>

#include <cassert>
#include <filesystem>
#include <utility>

namespace gvdb::consensus {

using nuraft::buffer;
using nuraft::log_entry;
using nuraft::ptr;
using nuraft::ulong;

GvdbLogStore::GvdbLogStore(std::string db_path) : db_path_(std::move(db_path)) {}

absl::StatusOr<std::shared_ptr<GvdbLogStore>> GvdbLogStore::Create(const std::string& db_path) {
  std::shared_ptr<GvdbLogStore> store(new GvdbLogStore(db_path));
  if (!store->InitRocksDb()) {
    return absl::InternalError("Failed to initialize RocksDB at " + db_path);
  }
  common::Logger::Instance().Info("GvdbLogStore initialized (persistent mode, path={})", db_path);
  return store;
}

GvdbLogStore::~GvdbLogStore() { CloseRocksDb(); }

ulong GvdbLogStore::next_slot() const {
  std::scoped_lock lock(mutex_);
  return next_idx_.load(std::memory_order_acquire);
}

ulong GvdbLogStore::start_index() const { return start_idx_.load(std::memory_order_acquire); }

ptr<log_entry> GvdbLogStore::last_entry() const {
  std::scoped_lock lock(mutex_);

  ulong next = next_idx_.load(std::memory_order_acquire);
  ulong start = start_idx_.load(std::memory_order_acquire);
  if (next <= start) {
    // Empty log: return dummy entry with term 0
    return nuraft::cs_new<log_entry>(0, nuraft::buffer::alloc(0));
  }
  auto entry = ReadEntryFromDb(next - 1);
  if (!entry) {
    // DB claims this index exists (next > start) but read returned null.
    // Log an error so corruption isn't silently masked as "empty log".
    common::Logger::Instance().Error(
        "last_entry: ReadEntryFromDb({}) returned null (start={}, next={})", next - 1, start, next);
    return nuraft::cs_new<log_entry>(0, nuraft::buffer::alloc(0));
  }
  return entry;
}

ulong GvdbLogStore::append(ptr<log_entry>& entry) {
  std::scoped_lock lock(mutex_);

  // Use atomic counter for next index
  ulong index = next_idx_.fetch_add(1, std::memory_order_acq_rel);
  if (!WriteEntryToDb(index, entry)) {
    common::Logger::Instance().Error("Failed to persist log entry at index {}", index);
    // Rollback counter on failure
    next_idx_.fetch_sub(1, std::memory_order_acq_rel);
    throw std::runtime_error("Failed to write log entry to RocksDB");
  }

  return index;
}

void GvdbLogStore::write_at(ulong index, ptr<log_entry>& entry) {
  std::scoped_lock lock(mutex_);

  // Delete entries from index+1 to infinity (truncate)
  // RocksDB doesn't have "infinity", so we delete up to a large number
  ulong max_index = index + 100000;  // Reasonable upper bound
  DeleteRangeFromDb(index + 1, max_index);

  // Write the entry at index
  if (!WriteEntryToDb(index, entry)) {
    throw std::runtime_error("Failed to write log entry to RocksDB");
  }

  // Update next_idx to point after this entry
  next_idx_.store(index + 1, std::memory_order_release);
}

void GvdbLogStore::end_of_append_batch(ulong start, ulong cnt) {
  // Optional hook for batch write optimization; nothing to do
  (void)start;
  (void)cnt;
}

ptr<std::vector<ptr<log_entry>>> GvdbLogStore::log_entries(ulong start, ulong end) {
  std::scoped_lock lock(mutex_);

  auto result = nuraft::cs_new<std::vector<ptr<log_entry>>>();
  result->reserve(end - start);

  for (ulong i = start; i < end; ++i) {
    auto entry = GetEntryInternal(i);
    if (!entry) {
      // Entry not found - log has been compacted or doesn't exist
      common::Logger::Instance().Error("Log entry at index {} not found (start={}, end={})", i,
                                       start, end);
      return nullptr;  // Indicate error
    }
    result->push_back(entry);
  }

  return result;
}

ptr<log_entry> GvdbLogStore::entry_at(ulong index) {
  std::scoped_lock lock(mutex_);
  return GetEntryInternal(index);
}

ulong GvdbLogStore::term_at(ulong index) {
  std::scoped_lock lock(mutex_);

  ulong start = start_idx_.load(std::memory_order_acquire);
  if (index < start) {
    return 0;  // Compacted, return 0
  }

  auto entry = GetEntryInternal(index);
  if (!entry) {
    // Should not happen for valid index >= start_index
    common::Logger::Instance().Error("term_at: entry at index {} not found", index);
    return 0;
  }

  return entry->get_term();
}

ptr<buffer> GvdbLogStore::pack(ulong index, nuraft::int32 cnt) {
  std::scoped_lock lock(mutex_);

  // Calculate total size needed
  size_t total_size = 0;
  std::vector<ptr<buffer>> entry_buffers;
  entry_buffers.reserve(cnt);

  for (nuraft::int32 i = 0; i < cnt; ++i) {
    auto entry = GetEntryInternal(index + i);
    if (!entry) {
      common::Logger::Instance().Error("pack: entry at index {} not found", index + i);
      return nullptr;
    }

    auto buf = entry->serialize();
    total_size += buf->size();
    entry_buffers.push_back(buf);
  }

  // Pack all entries into single buffer
  // Format: [entry1_size][entry1_data][entry2_size][entry2_data]...
  auto packed = buffer::alloc(total_size + cnt * sizeof(nuraft::int32));

  for (const auto& entry_buf : entry_buffers) {
    auto size = static_cast<nuraft::int32>(entry_buf->size());
    packed->put(size);
    packed->put(*entry_buf);
  }

  packed->pos(0);  // Reset position for reading
  return packed;
}

void GvdbLogStore::apply_pack(ulong index, buffer& pack) {
  std::scoped_lock lock(mutex_);

  pack.pos(0);  // Reset position

  ulong current_index = index;
  while (pack.pos() < pack.size()) {
    // Read entry size
    nuraft::int32 entry_size = pack.get_int();

    // Read entry data
    ptr<buffer> entry_buf = buffer::alloc(entry_size);
    pack.get(entry_buf);

    // Deserialize and store
    ptr<log_entry> entry = log_entry::deserialize(*entry_buf);
    if (!WriteEntryToDb(current_index, entry)) {
      // Partial-state on failure: entries N..current_index-1 remain in
      // RocksDB with next_idx_ already advanced, matching append()'s
      // throw-on-IO-error contract. NuRaft's snapshot-install path is
      // expected to retry from scratch on restart.
      common::Logger::Instance().Error("apply_pack: failed to persist entry at index {}",
                                       current_index);
      throw std::runtime_error("Failed to persist entry during apply_pack");
    }
    // next_slot() must point one past the highest index we hold, so advance
    // next_idx_ to current_index + 1 whenever this entry extends the log.
    if (current_index + 1 > next_idx_.load(std::memory_order_acquire)) {
      next_idx_.store(current_index + 1, std::memory_order_release);
    }
    current_index++;
  }
}

bool GvdbLogStore::compact(ulong last_log_index) {
  std::scoped_lock lock(mutex_);

  // Delete entries from start_idx to last_log_index (inclusive)
  ulong start = start_idx_.load(std::memory_order_acquire);
  if (!DeleteRangeFromDb(start, last_log_index + 1)) {
    return false;
  }

  // Update and persist start_idx
  ulong new_start = last_log_index + 1;
  start_idx_.store(new_start, std::memory_order_release);
  // The log of a node that got a snapshot from the leader can end before the
  // index of the snapshot. The next entry comes after the snapshot.
  if (next_idx_.load(std::memory_order_acquire) < new_start) {
    next_idx_.store(new_start, std::memory_order_release);
  }

  // Write start_idx to DB metadata
  std::string start_idx_key = "start_idx";
  std::string start_idx_value(sizeof(ulong), '\0');
  std::memcpy(&start_idx_value[0], &new_start, sizeof(ulong));

  rocksdb::WriteOptions write_opts;
  write_opts.sync = true;
  rocksdb::Status status = db_->Put(write_opts, start_idx_key, start_idx_value);

  if (!status.ok()) {
    common::Logger::Instance().Error("Failed to persist start_idx: {}", status.ToString());
    return false;
  }

  common::Logger::Instance().Info("Compacted log up to index {} (new start index: {})",
                                  last_log_index, new_start);

  return true;
}

bool GvdbLogStore::flush() {
  // RocksDB WAL is fsynced on every write (write_opts.sync = true)
  // So flush is a no-op, but we could call FlushWAL() for extra safety
  rocksdb::FlushOptions flush_opts;
  flush_opts.wait = true;
  rocksdb::Status status = db_->Flush(flush_opts, log_cf_);
  return status.ok();
}

// Private helper
ptr<log_entry> GvdbLogStore::GetEntryInternal(ulong index) const {
  // Caller must hold mutex
  return ReadEntryFromDb(index);
}

// RocksDB initialization
bool GvdbLogStore::InitRocksDb() {
  namespace fs = std::filesystem;

  // Create directory if it doesn't exist
  fs::path db_dir(db_path_);
  if (!fs::exists(db_dir)) {
    std::error_code ec;
    if (!fs::create_directories(db_dir, ec)) {
      common::Logger::Instance().Error("Failed to create RocksDB directory: {} (error: {})",
                                       db_path_, ec.message());
      return false;
    }
  }

  // Configure RocksDB options
  rocksdb::Options options;
  options.create_if_missing = true;
  options.create_missing_column_families = true;
  options.wal_recovery_mode = rocksdb::WALRecoveryMode::kAbsoluteConsistency;
  options.max_open_files = 256;

  // Optimize for Raft log workload (sequential writes, range scans)
  options.OptimizeLevelStyleCompaction();
  options.IncreaseParallelism(2);

  // Column families: default and log_entries
  std::vector<rocksdb::ColumnFamilyDescriptor> cf_descriptors{
      {rocksdb::kDefaultColumnFamilyName, rocksdb::ColumnFamilyOptions()},
      {"log_entries", rocksdb::ColumnFamilyOptions()}};

  // Try to open existing DB first
  std::vector<rocksdb::ColumnFamilyHandle*> cf_handles;
  rocksdb::DB* db_ptr = nullptr;
  rocksdb::Status status =
      rocksdb::DB::Open(options, db_path_, cf_descriptors, &cf_handles, &db_ptr);

  if (!status.ok()) {
    // DB doesn't exist or column families missing, create new one
    common::Logger::Instance().Info("Creating new RocksDB instance at {}", db_path_);

    // Create DB with default CF only
    status = rocksdb::DB::Open(options, db_path_, &db_ptr);
    if (!status.ok()) {
      common::Logger::Instance().Error("Failed to create RocksDB: {}", status.ToString());
      return false;
    }

    // Create log_entries column family
    rocksdb::ColumnFamilyHandle* cf_handle;
    status = db_ptr->CreateColumnFamily(rocksdb::ColumnFamilyOptions(), "log_entries", &cf_handle);
    if (!status.ok()) {
      common::Logger::Instance().Error("Failed to create log_entries CF: {}", status.ToString());
      delete db_ptr;
      return false;
    }

    delete cf_handle;
    delete db_ptr;

    // Re-open with both column families
    status = rocksdb::DB::Open(options, db_path_, cf_descriptors, &cf_handles, &db_ptr);
    if (!status.ok()) {
      common::Logger::Instance().Error("Failed to re-open RocksDB: {}", status.ToString());
      return false;
    }
  }

  db_.reset(db_ptr);

  // cf_handles[0] is default CF, cf_handles[1] is log_entries CF
  if (cf_handles.size() >= 2) {
    delete cf_handles[0];  // Don't need default CF handle
    log_cf_ = cf_handles[1];
  } else {
    common::Logger::Instance().Error("Missing log_entries column family");
    return false;
  }

  // Read start_idx from metadata (stored in default CF)
  std::string start_idx_value;
  status = db_->Get(rocksdb::ReadOptions(), "start_idx", &start_idx_value);
  if (status.ok() && start_idx_value.size() == sizeof(ulong)) {
    ulong stored_start_idx;
    std::memcpy(&stored_start_idx, start_idx_value.data(), sizeof(ulong));
    start_idx_.store(stored_start_idx, std::memory_order_release);
    common::Logger::Instance().Info("Recovered start_idx: {}", stored_start_idx);
  } else {
    // First initialization, start_idx remains 1
    common::Logger::Instance().Info("New log store, start_idx: 1");
  }

  // Find the last log entry to initialize next_idx_
  // Use reverse iterator to find max key
  std::unique_ptr<rocksdb::Iterator> it(db_->NewIterator(rocksdb::ReadOptions(), log_cf_));
  it->SeekToLast();

  if (it->Valid()) {
    // Found last entry - extract index from key
    const ulong last_index = ParseLogKey(it->key().ToStringView());
    next_idx_.store(last_index + 1, std::memory_order_release);
    common::Logger::Instance().Info("Recovered next_idx: {} (last entry: {})", last_index + 1,
                                    last_index);
  } else {
    // No entries, use start_idx
    ulong start = start_idx_.load(std::memory_order_acquire);
    next_idx_.store(start, std::memory_order_release);
    common::Logger::Instance().Info("No existing entries, next_idx: {}", start);
  }

  return true;
}

void GvdbLogStore::CloseRocksDb() {
  if (log_cf_) {
    db_->DestroyColumnFamilyHandle(log_cf_);
    log_cf_ = nullptr;
  }
  db_.reset();
  common::Logger::Instance().Info("RocksDB closed");
}

std::string GvdbLogStore::MakeLogKey(ulong index) {
  // RocksDB compares keys byte by byte, so the index is stored big-endian,
  // most significant byte first. The byte order of the keys is then the
  // order of the indexes, which SeekToLast and DeleteRange depend on.
  std::string key(sizeof(ulong), '\0');
  for (size_t i = 0; i < sizeof(ulong); ++i) {
    key[i] = static_cast<char>((index >> (8 * (sizeof(ulong) - 1 - i))) & 0xFFU);
  }
  return key;
}

ulong GvdbLogStore::ParseLogKey(std::string_view key) {
  ulong index = 0;
  for (size_t i = 0; i < sizeof(ulong); ++i) {
    index = (index << 8U) | static_cast<ulong>(static_cast<unsigned char>(key[i]));
  }
  return index;
}

bool GvdbLogStore::WriteEntryToDb(ulong index, ptr<log_entry>& entry) {
  if (!db_ || !log_cf_) {
    return false;
  }

  // Serialize log entry
  auto serialized = entry->serialize();

  std::string key = MakeLogKey(index);
  rocksdb::Slice value(reinterpret_cast<const char*>(serialized->data_begin()), serialized->size());

  rocksdb::WriteOptions write_opts;
  write_opts.sync = true;  // fsync for durability

  rocksdb::Status status = db_->Put(write_opts, log_cf_, key, value);

  if (!status.ok()) {
    common::Logger::Instance().Error("Failed to write log entry {}: {}", index, status.ToString());
    return false;
  }

  return true;
}

ptr<log_entry> GvdbLogStore::ReadEntryFromDb(ulong index) const {
  if (!db_ || !log_cf_) {
    return nullptr;
  }

  std::string key = MakeLogKey(index);
  std::string value;

  rocksdb::Status status = db_->Get(rocksdb::ReadOptions(), log_cf_, key, &value);

  if (!status.ok()) {
    if (!status.IsNotFound()) {
      common::Logger::Instance().Error("Failed to read log entry {}: {}", index, status.ToString());
    }
    return nullptr;
  }

  // Deserialize log entry
  auto buffer_ptr = buffer::alloc(value.size());
  std::memcpy(buffer_ptr->data_begin(), value.data(), value.size());
  buffer_ptr->pos(0);

  return log_entry::deserialize(*buffer_ptr);
}

bool GvdbLogStore::DeleteRangeFromDb(ulong start_index, ulong end_index) {
  if (!db_ || !log_cf_) {
    return false;
  }

  std::string start_key = MakeLogKey(start_index);
  std::string end_key = MakeLogKey(end_index);

  rocksdb::WriteOptions write_opts;
  write_opts.sync = true;

  rocksdb::Status status = db_->DeleteRange(write_opts, log_cf_, start_key, end_key);

  if (!status.ok()) {
    common::Logger::Instance().Error("Failed to delete range [{}, {}): {}", start_index, end_index,
                                     status.ToString());
    return false;
  }

  return true;
}

}  // namespace gvdb::consensus
