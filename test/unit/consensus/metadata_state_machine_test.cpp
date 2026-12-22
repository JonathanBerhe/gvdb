// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "consensus/metadata_state_machine.h"

#include <doctest/doctest.h>

#include <libnuraft/nuraft.hxx>

#include <exception>
#include <fstream>
#include <memory>
#include <string>

#include "support/temp_dir.h"

namespace gvdb::consensus {
namespace {

using Machine = std::shared_ptr<MetadataStateMachine>;

Machine Open(const std::string& path) {
  auto machine = MetadataStateMachine::Create(path);
  REQUIRE(machine.ok());
  return *machine;
}

void Commit(const Machine& machine, nuraft::ulong index, const std::string& document) {
  const auto entry = MetadataStateMachine::MakeEntry(document);
  machine->commit(index, *entry);
}

nuraft::ptr<nuraft::snapshot> SnapshotAt(nuraft::ulong index) {
  return nuraft::cs_new<nuraft::snapshot>(index, /*last_log_term=*/3,
                                          nuraft::cs_new<nuraft::cluster_config>());
}

bool CreateSnapshot(const Machine& machine, nuraft::ulong index) {
  bool saved = false;
  nuraft::async_result<bool>::handler_type when_done =
      [&](bool& result, nuraft::ptr<std::exception>& /*error*/) { saved = result; };
  machine->create_snapshot(*SnapshotAt(index), when_done);
  return saved;
}

TEST_CASE("MetadataStateMachine keeps the last document") {
  const test::ScopedTempDir dir("gvdb_state_machine");
  const auto machine = Open((dir / "snapshot").string());
  CHECK_EQ(machine->Document(), "");
  CHECK_EQ(machine->last_commit_index(), 0);
  CHECK_EQ(machine->last_snapshot(), nullptr);

  Commit(machine, 1, "one");
  Commit(machine, 2, "two");
  // An entry without a document only marks a place in the log.
  Commit(machine, 3, "");
  CHECK_EQ(machine->Document(), "two");
  CHECK_EQ(machine->last_commit_index(), 3);

  auto group = nuraft::cs_new<nuraft::cluster_config>();
  machine->commit_config(4, group);
  CHECK_EQ(machine->Document(), "two");
  CHECK_EQ(machine->last_commit_index(), 4);
}

TEST_CASE("MetadataStateMachine starts from its snapshot") {
  const test::ScopedTempDir dir("gvdb_state_machine");
  const std::string path = (dir / "snapshot").string();
  // A document can have any bytes and any size.
  std::string document(size_t{300} * 1024, 'x');
  document[7] = '\0';
  {
    const auto machine = Open(path);
    Commit(machine, 41, document);
    CHECK(CreateSnapshot(machine, 41));
    // Raft has this entry in its log and commits it again after the start.
    Commit(machine, 42, "later");
  }
  const auto machine = Open(path);
  CHECK_EQ(machine->last_commit_index(), 41);
  CHECK(machine->Document() == document);
  REQUIRE_NE(machine->last_snapshot(), nullptr);
  CHECK_EQ(machine->last_snapshot()->get_last_log_idx(), 41);
  CHECK_EQ(machine->last_snapshot()->get_last_log_term(), 3);
}

TEST_CASE("MetadataStateMachine takes the snapshot of the leader") {
  const test::ScopedTempDir dir("gvdb_state_machine");
  const auto leader = Open((dir / "leader").string());
  Commit(leader, 100, "document");
  REQUIRE(CreateSnapshot(leader, 100));
  Commit(leader, 101, "later");

  // The transfer has the document of the snapshot and not the last one.
  void* context = nullptr;
  nuraft::ptr<nuraft::buffer> data;
  bool is_last = false;
  REQUIRE_EQ(leader->read_logical_snp_obj(*SnapshotAt(100), context, 0, data, is_last), 0);
  CHECK(is_last);
  // Another snapshot replaced the one that Raft asks for.
  nuraft::ptr<nuraft::buffer> none;
  CHECK_LT(leader->read_logical_snp_obj(*SnapshotAt(99), context, 0, none, is_last), 0);

  const std::string path = (dir / "follower").string();
  {
    const auto follower = Open(path);
    Commit(follower, 5, "old");
    nuraft::ulong object = 0;
    follower->save_logical_snp_obj(*SnapshotAt(100), object, *data, true, true);
    CHECK_EQ(object, 1);
    CHECK_EQ(follower->Document(), "old");
    CHECK(follower->apply_snapshot(*SnapshotAt(100)));
    CHECK_EQ(follower->Document(), "document");
    CHECK_EQ(follower->last_commit_index(), 100);
  }
  CHECK_EQ(Open(path)->Document(), "document");
}

TEST_CASE("MetadataStateMachine refuses a damaged snapshot") {
  const test::ScopedTempDir dir("gvdb_state_machine");
  const std::string path = (dir / "snapshot").string();
  std::string contents;
  SUBCASE("empty file") {}
  SUBCASE("other bytes") { contents = "not a snapshot"; }
  SUBCASE("half of a snapshot") {
    const auto machine = Open(path);
    Commit(machine, 1, "document");
    REQUIRE(CreateSnapshot(machine, 1));
    std::ifstream in(path, std::ios::binary);
    contents.assign(std::istreambuf_iterator<char>(in), {});
    contents.resize(contents.size() - 4);
  }
  std::ofstream(path, std::ios::binary | std::ios::trunc) << contents;
  CHECK_EQ(MetadataStateMachine::Create(path).status().code(), absl::StatusCode::kDataLoss);
}

}  // namespace
}  // namespace gvdb::consensus
