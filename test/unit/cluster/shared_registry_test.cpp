// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include <doctest/doctest.h>

#include <array>
#include <chrono>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "cluster/coordinator/coordinator.h"
#include "cluster/coordinator/node_registry.h"
#include "cluster/coordinator/registry.h"
#include "cluster/shard_manager.h"
#include "core/types.h"
#include "support/node_info.h"
#include "support/shared_document.h"

namespace {

using namespace gvdb;
using namespace gvdb::cluster;
using NextWrite = test::SharedDocument::NextWrite;

// Two coordinators that share a registry, and one data node.
class SharedRegistryTest {
 public:
  struct Node {
    std::shared_ptr<ShardManager> shards = std::make_shared<ShardManager>(16);
    std::shared_ptr<NodeRegistry> nodes = std::make_shared<NodeRegistry>(std::chrono::seconds(30));
    std::shared_ptr<test::SharedDocument::Member> document{};
    std::unique_ptr<Coordinator> coordinator{};
  };

  SharedRegistryTest() {
    for (auto& node : nodes_) {
      node.document = group_.AddMember();
      node.coordinator = std::make_unique<Coordinator>(
          node.shards, node.nodes, CoordinatorOptions{.document = node.document});
    }
    first_.nodes->UpdateNode(test::DataNodeInfo(7, "localhost:50051"));
  }

  static absl::StatusOr<core::CollectionId> Create(Node& node, const std::string& name,
                                                   size_t num_shards = 1) {
    return node.coordinator->CreateCollection(name, 128, core::MetricType::COSINE,
                                              core::IndexType::HNSW, 1, num_shards);
  }
  static bool Has(const Node& node, const std::string& name) {
    return node.coordinator->GetCollectionMetadata(name).ok();
  }

  test::SharedDocument group_;
  std::array<Node, 2> nodes_;
  Node& first_ = nodes_[0];
  Node& second_ = nodes_[1];
};

TEST_CASE_FIXTURE(SharedRegistryTest, "Only the leader changes the registry") {
  CHECK_EQ(first_.coordinator->CheckLeader().code(), absl::StatusCode::kUnavailable);
  CHECK_EQ(Create(first_, "docs").status().code(), absl::StatusCode::kUnavailable);

  group_.Elect(first_.document);
  CHECK(first_.coordinator->CheckLeader().ok());
  REQUIRE(Create(first_, "docs").ok());
  CHECK_EQ(second_.coordinator->CheckLeader().code(), absl::StatusCode::kUnavailable);
  CHECK_EQ(Create(second_, "other").status().code(), absl::StatusCode::kUnavailable);
  CHECK_EQ(second_.coordinator->DropCollection("docs").code(), absl::StatusCode::kUnavailable);
}

TEST_CASE_FIXTURE(SharedRegistryTest, "A new leader has the whole registry") {
  group_.Elect(first_.document);
  const auto id = Create(first_, "docs", 2);
  REQUIRE(id.ok());
  const auto dropped = Create(first_, "dropped");
  REQUIRE(dropped.ok());
  REQUIRE(first_.coordinator->DropCollection("dropped").ok());

  group_.Elect(second_.document);
  REQUIRE(second_.coordinator->CheckLeader().ok());
  const auto metadata = second_.coordinator->GetCollectionMetadata("docs");
  REQUIRE(metadata.ok());
  CHECK_EQ(metadata->collection_id, *id);
  CHECK_EQ(metadata->dimension, 128);
  CHECK_EQ(metadata->metric_type, core::MetricType::COSINE);
  CHECK_EQ(metadata->index_type, core::IndexType::HNSW);
  CHECK_EQ(metadata->num_shards, 2);
  CHECK_EQ(metadata->replication_factor, 1);
  CHECK_EQ(metadata->shard_ids,
           std::vector<core::ShardId>{core::MakeShardId(0), core::MakeShardId(1)});
  CHECK_FALSE(Has(second_, "dropped"));
  const auto expected = first_.shards->GetPrimaryNodeAndTerm(core::MakeShardId(0));
  const auto primary = second_.shards->GetPrimaryNodeAndTerm(core::MakeShardId(0));
  REQUIRE(expected.ok());
  REQUIRE(primary.ok());
  CHECK_EQ(primary->node_id, core::MakeNodeId(7));
  CHECK_EQ(primary->term, expected->term);
  // The data node sent no heartbeat to the second coordinator.
  CHECK_EQ(second_.nodes->AddressOf(7), "localhost:50051");
  CHECK(second_.nodes->GetAllNodes().empty());

  // The next collection gets a new ID.
  second_.nodes->UpdateNode(test::DataNodeInfo(7, "localhost:50051"));
  const auto next = Create(second_, "next");
  REQUIRE(next.ok());
  CHECK_GT(*next, *dropped);

  // The first coordinator forgets what it had.
  REQUIRE(second_.coordinator->DropCollection("docs").ok());
  group_.Elect(first_.document);
  REQUIRE(first_.coordinator->CheckLeader().ok());
  CHECK_FALSE(Has(first_, "docs"));
  CHECK(Has(first_, "next"));
}

TEST_CASE_FIXTURE(SharedRegistryTest, "A leader reads the registry once in a term") {
  group_.Elect(first_.document);
  for (int i = 0; i < 3; ++i) REQUIRE(first_.coordinator->CheckLeader().ok());
  REQUIRE(Create(first_, "docs").ok());
  CHECK_EQ(group_.reads(), 1);
}

TEST_CASE_FIXTURE(SharedRegistryTest, "A new leader knows the new address of a data node") {
  group_.Elect(first_.document);
  REQUIRE(Create(first_, "docs").ok());
  first_.nodes->UpdateNode(test::DataNodeInfo(7, "localhost:50099"));
  first_.coordinator->RunHealthCheckCycle();
  const std::string document = group_.document();
  first_.coordinator->RunHealthCheckCycle();
  CHECK_EQ(group_.document(), document);

  group_.Elect(second_.document);
  REQUIRE(second_.coordinator->CheckLeader().ok());
  CHECK_EQ(second_.nodes->AddressOf(7), "localhost:50099");
}

TEST_CASE_FIXTURE(SharedRegistryTest, "A new leader knows the nodes that drain") {
  const std::set<core::NodeId> nodes = {core::MakeNodeId(7), core::MakeNodeId(9)};
  CHECK_EQ(first_.coordinator->SetDrainingNodes(nodes).code(), absl::StatusCode::kUnavailable);
  group_.Elect(first_.document);
  REQUIRE(first_.coordinator->CheckLeader().ok());
  REQUIRE(first_.coordinator->SetDrainingNodes(nodes).ok());
  // The same set needs no change of the registry.
  group_.SetNextWrite(NextWrite::kRefused);
  CHECK(first_.coordinator->SetDrainingNodes(nodes).ok());
  CHECK_EQ(first_.coordinator->SetDrainingNodes({}).code(), absl::StatusCode::kUnavailable);
  CHECK_EQ(first_.nodes->DrainRequests(), nodes);

  group_.Elect(second_.document);
  REQUIRE(second_.coordinator->CheckLeader().ok());
  second_.nodes->UpdateNode(test::DataNodeInfo(7, "localhost:50051"));
  CHECK_FALSE(second_.nodes->IsNodeRoutable(7));
  REQUIRE(second_.coordinator->SetDrainingNodes({core::MakeNodeId(9)}).ok());
  CHECK(second_.nodes->IsNodeRoutable(7));

  // The first coordinator forgets what it had.
  group_.Elect(first_.document);
  REQUIRE(first_.coordinator->CheckLeader().ok());
  CHECK(first_.nodes->IsNodeRoutable(7));
  CHECK_EQ(first_.coordinator->GetShardHealth().draining_nodes,
           std::set<core::NodeId>{core::MakeNodeId(9)});
}

TEST_CASE_FIXTURE(SharedRegistryTest, "A change without an answer follows the group") {
  group_.Elect(first_.document);
  REQUIRE(Create(first_, "docs").ok());
  bool changed = false;
  absl::StatusCode code = absl::StatusCode::kDeadlineExceeded;
  SUBCASE("refused") {
    group_.SetNextWrite(NextWrite::kRefused);
    code = absl::StatusCode::kUnavailable;
  }
  SUBCASE("lost") { group_.SetNextWrite(NextWrite::kLost); }
  SUBCASE("unanswered") {
    group_.SetNextWrite(NextWrite::kUnanswered);
    changed = true;
  }
  CHECK_EQ(first_.coordinator->DropCollection("docs").code(), code);
  REQUIRE(first_.coordinator->CheckLeader().ok());
  CHECK_EQ(Has(first_, "docs"), !changed);
  CHECK_EQ(group_.reads(), 2);
}

TEST_CASE_FIXTURE(SharedRegistryTest, "A coordinator does not lead with a damaged registry") {
  group_.Elect(first_.document);
  REQUIRE(Create(first_, "docs").ok());
  const std::string document = group_.document();
  group_.set_document(document.substr(0, 10));
  group_.Elect(second_.document);
  CHECK_EQ(second_.coordinator->CheckLeader().code(), absl::StatusCode::kDataLoss);
  CHECK_EQ(Create(second_, "other").status().code(), absl::StatusCode::kDataLoss);
  CHECK_EQ(group_.document(), document.substr(0, 10));
}

TEST_CASE("A registry stays the same in its document") {
  Registry registry{.shards = ShardManager(4)};
  registry.next_collection_id = 9;
  meta::CollectionMetadata metadata(core::MakeCollectionId(3), "quote \" and \\ slash", 16,
                                    core::MetricType::INNER_PRODUCT, core::IndexType::IVF_FLAT);
  metadata.shard_ids = {core::MakeShardId(2)};
  metadata.replication_factor = 2;
  metadata.created_at = 11;
  metadata.updated_at = 12;
  registry.collections[metadata.collection_id] = metadata;
  registry.dropped_collections = {core::MakeCollectionId(1), core::MakeCollectionId(8)};
  const auto shard = core::MakeShardId(2);
  REQUIRE(registry.shards.SetPrimaryNode(shard, core::MakeNodeId(101)).ok());
  REQUIRE(registry.shards.AddReplica(shard, core::MakeNodeId(102)).ok());
  const auto term = registry.shards.ReserveTerm(shard);
  REQUIRE(term.ok());
  CHECK_EQ(*term, 2);
  REQUIRE(registry.shards.AddLostWrites(shard, {.first = 5, .end = 9}).ok());
  REQUIRE(registry.shards.AddLostWrites(shard, {.first = 20, .end = 30}).ok());
  registry.node_addresses = {{core::MakeNodeId(101), "data-1:50060"},
                             {core::MakeNodeId(102), "[::1]:50060"}};
  registry.draining_nodes = {core::MakeNodeId(102), core::MakeNodeId(103)};

  const std::string document = ToJson(registry);
  auto parsed = ParseRegistry(document, registry.shards);
  INFO(parsed.status().message());
  REQUIRE(parsed.ok());
  CHECK_EQ(ToJson(*parsed), document);
  CHECK_EQ(parsed->collections.at(metadata.collection_id).collection_name,
           metadata.collection_name);
  CHECK_EQ(parsed->node_addresses, registry.node_addresses);
  CHECK_EQ(parsed->draining_nodes, registry.draining_nodes);
  const auto lost = parsed->shards.GetShard(shard);
  REQUIRE(lost.ok());
  CHECK_EQ(lost->lost_writes.size(), 2);
  CHECK(lost->IsLost(29));

  // The swap at the reserved term did not end, so the primary gets another one.
  parsed->shards.EndUnfinishedSwaps();
  const auto primary = parsed->shards.GetPrimaryNodeAndTerm(shard);
  REQUIRE(primary.ok());
  CHECK_EQ(primary->node_id, core::MakeNodeId(101));
  CHECK_EQ(primary->term, 3);
}

TEST_CASE("A document with a bad part is no registry") {
  const ShardManager shards(4);
  const std::string empty = R"({"version":1,"next_collection_id":1,"collections":[],)"
                            R"("dropped_collections":[],"shards":[],"nodes":[]})";
  CHECK(ParseRegistry(empty, shards).ok());
  std::string document = empty;
  const auto replace = [&](const std::string& part, const std::string& with) {
    document.replace(document.find(part), part.size(), with);
  };
  SUBCASE("no next ID") { replace("next_collection_id", "next"); }
  SUBCASE("a collection") { replace(R"("collections":[)", R"("collections":[{"name":"docs"})"); }
  SUBCASE("a shard") { replace(R"("shards":[)", R"("shards":[{"shard_id":1})"); }
  SUBCASE("the lost writes of a shard") {
    replace(R"("shards":[)", R"("shards":[{"shard_id":1,"primary_node":1,"primary_term":1,)"
                             R"("max_term":1,"replicas":[],"lost_writes":[{"first":3}]})");
  }
  SUBCASE("a node") { replace(R"("nodes":[)", R"("nodes":[{"node_id":1})"); }
  SUBCASE("a shard that the cluster does not have") {
    replace(R"("shards":[)", R"("shards":[{"shard_id":4,"primary_node":1,"primary_term":1,)"
                             R"("max_term":1,"replicas":[]})");
  }
  CHECK_EQ(ParseRegistry(document, shards).status().code(), absl::StatusCode::kDataLoss);
}

}  // namespace
