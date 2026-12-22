// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <libnuraft/nuraft.hxx>

#include <cstdint>
#include <memory>
#include <mutex>
#include <string>

#include "absl/status/status.h"
#include "absl/status/statusor.h"

namespace gvdb::consensus {

// The Raft state machine of the coordinators. Its state is one document: the
// log entry that commits last replaces it. A snapshot is a file with the
// document and the log index that it belongs to, so a node starts from the
// snapshot after Raft deleted the older log entries.
//
// Thread-safe.
class MetadataStateMachine : public nuraft::state_machine {
 public:
  // Reads the snapshot at `snapshot_path`. Without the file, the state is
  // empty. DataLoss when the file is not a snapshot.
  static absl::StatusOr<std::shared_ptr<MetadataStateMachine>> Create(std::string snapshot_path);

  // The log entry that replaces the document. An entry with an empty document
  // changes nothing.
  static nuraft::ptr<nuraft::buffer> MakeEntry(const std::string& document);

  // The document of the last committed entry. Empty before the first one.
  [[nodiscard]] std::string Document() const;

  // The nuraft::state_machine interface. Raft calls these functions.
  nuraft::ptr<nuraft::buffer> commit(nuraft::ulong log_idx, nuraft::buffer& data) override;
  void commit_config(nuraft::ulong log_idx, nuraft::ptr<nuraft::cluster_config>& new_conf) override;
  nuraft::ulong last_commit_index() override;

  void create_snapshot(nuraft::snapshot& snapshot,
                       nuraft::async_result<bool>::handler_type& when_done) override;
  nuraft::ptr<nuraft::snapshot> last_snapshot() override;

  // The transfer of a snapshot to another node: one object with the document.
  int read_logical_snp_obj(nuraft::snapshot& snapshot, void*& user_snp_ctx, nuraft::ulong obj_id,
                           nuraft::ptr<nuraft::buffer>& data_out, bool& is_last_obj) override;
  void save_logical_snp_obj(nuraft::snapshot& snapshot, nuraft::ulong& obj_id, nuraft::buffer& data,
                            bool is_first_obj, bool is_last_obj) override;
  bool apply_snapshot(nuraft::snapshot& snapshot) override;

 private:
  explicit MetadataStateMachine(std::string snapshot_path);

  // Reads snapshot_path_.
  absl::Status LoadSnapshot();
  // Writes the snapshot file, and then makes it the last snapshot.
  absl::Status SaveSnapshot(nuraft::snapshot& snapshot, const std::string& document);

  const std::string snapshot_path_;
  mutable std::mutex mutex_;
  std::string document_;
  nuraft::ulong last_committed_idx_ = 0;
  nuraft::ptr<nuraft::snapshot> last_snapshot_;
  // The document at the index of last_snapshot_.
  std::string snapshot_document_;
  // The document of a snapshot that comes from the leader.
  std::string received_document_;
};

}  // namespace gvdb::consensus
