// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "consensus/metadata_state_machine.h"

#include <exception>
#include <utility>

#include "absl/strings/str_cat.h"
#include "common/file_util.h"
#include "common/logger.h"
#include "core/status.h"

namespace gvdb::consensus {

namespace {

// NuRaft writes the length of a string or of bytes with 4 bytes.
constexpr size_t kLengthBytes = sizeof(uint32_t);

}  // namespace

MetadataStateMachine::MetadataStateMachine(std::string snapshot_path)
    : snapshot_path_(std::move(snapshot_path)) {}

absl::StatusOr<std::shared_ptr<MetadataStateMachine>> MetadataStateMachine::Create(
    std::string snapshot_path) {
  std::shared_ptr<MetadataStateMachine> machine(new MetadataStateMachine(std::move(snapshot_path)));
  RETURN_IF_ERROR(machine->LoadSnapshot());
  return machine;
}

nuraft::ptr<nuraft::buffer> MetadataStateMachine::MakeEntry(const std::string& document) {
  auto entry = nuraft::buffer::alloc(kLengthBytes + document.size());
  nuraft::buffer_serializer(entry).put_str(document);
  return entry;
}

std::string MetadataStateMachine::Document() const {
  const std::scoped_lock lock(mutex_);
  return document_;
}

nuraft::ptr<nuraft::buffer> MetadataStateMachine::commit(nuraft::ulong log_idx,
                                                         nuraft::buffer& data) {
  std::string document = nuraft::buffer_serializer(data).get_str();
  const std::scoped_lock lock(mutex_);
  if (!document.empty()) document_ = std::move(document);
  last_committed_idx_ = log_idx;
  return nullptr;
}

void MetadataStateMachine::commit_config(nuraft::ulong log_idx,
                                         nuraft::ptr<nuraft::cluster_config>& /*new_conf*/) {
  const std::scoped_lock lock(mutex_);
  last_committed_idx_ = log_idx;
}

nuraft::ulong MetadataStateMachine::last_commit_index() {
  const std::scoped_lock lock(mutex_);
  return last_committed_idx_;
}

void MetadataStateMachine::create_snapshot(nuraft::snapshot& snapshot,
                                           nuraft::async_result<bool>::handler_type& when_done) {
  // Raft calls this right after the commit of the last entry of the snapshot,
  // in the thread that commits.
  const absl::Status status = SaveSnapshot(snapshot, Document());
  if (!status.ok()) {
    common::Logger::Instance().Error("Raft snapshot at log index {} not saved: {}",
                                     snapshot.get_last_log_idx(), status.message());
  }
  bool saved = status.ok();
  nuraft::ptr<std::exception> no_exception;
  when_done(saved, no_exception);
}

nuraft::ptr<nuraft::snapshot> MetadataStateMachine::last_snapshot() {
  const std::scoped_lock lock(mutex_);
  return last_snapshot_;
}

int MetadataStateMachine::read_logical_snp_obj(nuraft::snapshot& snapshot, void*& /*user_snp_ctx*/,
                                               nuraft::ulong /*obj_id*/,
                                               nuraft::ptr<nuraft::buffer>& data_out,
                                               bool& is_last_obj) {
  const std::scoped_lock lock(mutex_);
  // A newer snapshot replaced this one. Raft then starts with the newer one.
  if (!last_snapshot_ || last_snapshot_->get_last_log_idx() != snapshot.get_last_log_idx()) {
    return -1;
  }
  data_out = MakeEntry(snapshot_document_);
  is_last_obj = true;
  return 0;
}

void MetadataStateMachine::save_logical_snp_obj(nuraft::snapshot& /*snapshot*/,
                                                nuraft::ulong& obj_id, nuraft::buffer& data,
                                                bool /*is_first_obj*/, bool /*is_last_obj*/) {
  std::string document = nuraft::buffer_serializer(data).get_str();
  const std::scoped_lock lock(mutex_);
  received_document_ = std::move(document);
  ++obj_id;
}

bool MetadataStateMachine::apply_snapshot(nuraft::snapshot& snapshot) {
  std::string document;
  {
    const std::scoped_lock lock(mutex_);
    document = std::exchange(received_document_, {});
  }
  if (const auto status = SaveSnapshot(snapshot, document); !status.ok()) {
    common::Logger::Instance().Error("Raft snapshot of the leader not saved: {}", status.message());
    return false;
  }
  const std::scoped_lock lock(mutex_);
  document_ = std::move(document);
  last_committed_idx_ = snapshot.get_last_log_idx();
  common::Logger::Instance().Info("Raft snapshot of the leader applied (log index {})",
                                  last_committed_idx_);
  return true;
}

absl::Status MetadataStateMachine::SaveSnapshot(nuraft::snapshot& snapshot,
                                                const std::string& document) {
  const auto header = snapshot.serialize();
  auto file = nuraft::buffer::alloc(kLengthBytes + header->size() + kLengthBytes + document.size());
  nuraft::buffer_serializer writer(file);
  writer.put_bytes(header->data_begin(), header->size());
  writer.put_str(document);
  RETURN_IF_ERROR(common::WriteFileAtomically(
      snapshot_path_,
      std::string(reinterpret_cast<const char*>(file->data_begin()), file->size())));

  const std::scoped_lock lock(mutex_);
  last_snapshot_ = nuraft::snapshot::deserialize(*header);
  snapshot_document_ = document;
  return absl::OkStatus();
}

absl::Status MetadataStateMachine::LoadSnapshot() {
  const auto read = common::ReadFileToString(snapshot_path_);
  if (absl::IsNotFound(read.status())) return absl::OkStatus();
  RETURN_IF_ERROR(read.status());

  auto file = nuraft::buffer::alloc(read->size());
  file->put_raw(reinterpret_cast<const nuraft::byte*>(read->data()), read->size());
  const std::scoped_lock lock(mutex_);
  // NuRaft throws when a buffer ends too early.
  try {
    nuraft::buffer_serializer reader(file);
    size_t header_size = 0;
    const void* header_bytes = reader.get_bytes(header_size);
    auto header = nuraft::buffer::alloc(header_size);
    header->put_raw(static_cast<const nuraft::byte*>(header_bytes), header_size);
    header->pos(0);
    last_snapshot_ = nuraft::snapshot::deserialize(*header);
    snapshot_document_ = reader.get_str();
  } catch (const std::exception& e) {
    return absl::DataLossError(
        absl::StrCat("The Raft snapshot ", snapshot_path_, " is damaged: ", e.what()));
  }
  document_ = snapshot_document_;
  last_committed_idx_ = last_snapshot_->get_last_log_idx();
  common::Logger::Instance().Info("Raft snapshot loaded from {} (log index {})", snapshot_path_,
                                  last_committed_idx_);
  return absl::OkStatus();
}

}  // namespace gvdb::consensus
