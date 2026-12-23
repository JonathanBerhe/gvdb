// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "cluster/rebalance_plan.h"
#include <doctest/doctest.h>
#include <algorithm>
#include <cstdint>
#include <map>
#include <random>
#include <set>
#include <utility>
#include <vector>

namespace {

using namespace gvdb;
using namespace gvdb::cluster;

constexpr size_t kNoLimit = 1000;

// A shard map where each shard has a size. The node IDs start at 1.
struct TestCluster {
  std::vector<ShardInfo> shards;
  std::vector<core::NodeId> nodes;
  std::map<core::ShardId, uint64_t> sizes;

  explicit TestCluster(uint32_t node_count) {
    for (uint32_t id = 1; id <= node_count; ++id) nodes.push_back(core::MakeNodeId(id));
  }

  void Add(uint64_t size, uint32_t primary, const std::vector<uint32_t>& replicas = {}) {
    ShardInfo shard;
    shard.shard_id = core::MakeShardId(static_cast<uint16_t>(shards.size()));
    shard.primary_node = core::MakeNodeId(primary);
    for (const uint32_t id : replicas) shard.replica_nodes.push_back(core::MakeNodeId(id));
    sizes[shard.shard_id] = size;
    shards.push_back(shard);
  }

  std::vector<RebalanceMove> Plan(size_t max_moves = kNoLimit) const {
    return PlanRebalance(shards, nodes, sizes, max_moves);
  }

  void Apply(const RebalanceMove& move) {
    auto& shard = *std::ranges::find(shards, move.shard_id, &ShardInfo::shard_id);
    REQUIRE_NE(shard.primary_node, move.target_node);
    REQUIRE_FALSE(std::ranges::contains(shard.replica_nodes, move.target_node));
    if (move.is_primary) {
      REQUIRE_EQ(shard.primary_node, move.source_node);
      shard.primary_node = move.target_node;
    } else {
      REQUIRE_EQ(std::ranges::count(shard.replica_nodes, move.source_node), 1);
      std::ranges::replace(shard.replica_nodes, move.source_node, move.target_node);
    }
  }

  // A replica counts half.
  std::vector<double> Loads() const {
    std::vector<double> loads;
    for (const auto& node : nodes) {
      double load = 0;
      for (const auto& shard : shards) {
        const auto size = static_cast<double>(sizes.at(shard.shard_id));
        if (shard.primary_node == node) load += size;
        if (std::ranges::contains(shard.replica_nodes, node)) load += size / 2;
      }
      loads.push_back(load);
    }
    return loads;
  }
};

TEST_CASE("A new node gets shards from the nodes that have more") {
  TestCluster cluster(3);
  for (int i = 0; i < 12; ++i) cluster.Add(100, i % 2 == 0 ? 1 : 2);

  const auto moves = cluster.Plan();
  std::set<core::ShardId> moved;
  for (const auto& move : moves) {
    CHECK_EQ(move.target_node, core::MakeNodeId(3));
    CHECK(move.is_primary);
    moved.insert(move.shard_id);
    cluster.Apply(move);
  }
  CHECK_EQ(moved.size(), moves.size());
  CHECK_EQ(cluster.Loads(), std::vector<double>{400, 400, 400});
  CHECK(cluster.Plan().empty());
}

TEST_CASE("A plan has no more moves than its limit") {
  TestCluster cluster(2);
  for (int i = 0; i < 10; ++i) cluster.Add(100, 1);
  CHECK_EQ(cluster.Plan(3).size(), 3);
  CHECK(cluster.Plan(0).empty());
}

TEST_CASE("The shard that helps most moves first") {
  TestCluster cluster(2);
  cluster.Add(10, 1);
  cluster.Add(300, 1);
  cluster.Add(290, 1);
  const auto moves = cluster.Plan(1);
  REQUIRE_EQ(moves.size(), 1);
  CHECK_EQ(moves[0].shard_id, core::MakeShardId(1));
}

TEST_CASE("A node with too little load gets a shard, also when no node has too much") {
  // The average is 100. The nodes 1 to 4 are at 110 and node 5 is at 60.
  TestCluster cluster(5);
  for (uint32_t node = 1; node <= 4; ++node) {
    for (int i = 0; i < 11; ++i) cluster.Add(10, node);
  }
  for (int i = 0; i < 6; ++i) cluster.Add(10, 5);
  const auto moves = cluster.Plan();
  REQUIRE_FALSE(moves.empty());
  for (const auto& move : moves) CHECK_EQ(move.target_node, core::MakeNodeId(5));
}

TEST_CASE("No shard moves when that does not help") {
  SUBCASE("The loads are close to the average") {
    TestCluster cluster(2);
    for (int i = 0; i < 11; ++i) cluster.Add(100, 1);
    for (int i = 0; i < 9; ++i) cluster.Add(100, 2);
    CHECK(cluster.Plan().empty());
  }
  SUBCASE("The nodes would only change places") {
    TestCluster cluster(2);
    cluster.Add(100, 1);
    CHECK(cluster.Plan().empty());
    cluster.Add(100, 1);
    cluster.Add(98, 2);
    CHECK(cluster.Plan().empty());
  }
  SUBCASE("There is one node") {
    TestCluster cluster(1);
    cluster.Add(100, 1);
    CHECK(cluster.Plan().empty());
  }
  SUBCASE("There is no shard") { CHECK(TestCluster(3).Plan().empty()); }
  SUBCASE("There is no node") { CHECK(TestCluster(0).Plan().empty()); }
}

TEST_CASE("A copy of a shard goes only to a node without the shard") {
  TestCluster cluster(2);
  for (int i = 0; i < 6; ++i) cluster.Add(100, 1, {2});
  // Node 1 has 600 and node 2 has 300, but each node has every shard.
  CHECK(cluster.Plan().empty());

  cluster.nodes.push_back(core::MakeNodeId(3));
  const auto moves = cluster.Plan();
  REQUIRE_FALSE(moves.empty());
  for (const auto& move : moves) {
    CHECK_EQ(move.target_node, core::MakeNodeId(3));
    cluster.Apply(move);
  }
}

TEST_CASE("A drain gives each shard to the node with the least load") {
  // Node 1 drains. Node 2 has more data than node 3.
  TestCluster cluster(3);
  cluster.Add(40, 1);
  cluster.Add(10, 1);
  cluster.Add(20, 1);
  cluster.Add(50, 2);
  cluster.Add(25, 3);
  cluster.Add(30, 3, {1});
  cluster.nodes.erase(cluster.nodes.begin());
  const std::set<core::ShardId> leaving = {core::MakeShardId(0), core::MakeShardId(1),
                                           core::MakeShardId(2)};

  const auto moves = PlanDrain(cluster.shards, cluster.nodes, cluster.sizes, leaving);
  // The small shards first: 50 and 55, then 60 and 55, then 60 and 75.
  REQUIRE_EQ(moves.size(), 3);
  const std::vector<std::pair<uint16_t, uint32_t>> expected = {{1, 2}, {2, 3}, {0, 2}};
  for (size_t i = 0; i < moves.size(); ++i) {
    CAPTURE(i);
    CHECK_EQ(moves[i].shard_id, core::MakeShardId(expected[i].first));
    CHECK_EQ(moves[i].source_node, core::MakeNodeId(1));
    CHECK_EQ(moves[i].target_node, core::MakeNodeId(expected[i].second));
    CHECK(moves[i].is_primary);
    cluster.Apply(moves[i]);
  }

  // No node is left for the shards.
  CHECK(PlanDrain(cluster.shards, {}, cluster.sizes, leaving).empty());
}

TEST_CASE("A shard without a size does not count") {
  TestCluster cluster(2);
  for (int i = 0; i < 4; ++i) cluster.Add(100, 1);
  cluster.sizes.erase(core::MakeShardId(0));
  cluster.sizes.erase(core::MakeShardId(1));
  cluster.sizes.erase(core::MakeShardId(2));
  // Node 1 has one shard that counts, and node 2 has none.
  CHECK(cluster.Plan().empty());
}

TEST_CASE("Plans come to an end and never raise the highest load") {
  std::mt19937 random(7);  // NOLINT(bugprone-random-generator-seed): the same plans in each run
  const auto pick = [&](uint32_t from, uint32_t to) {
    return std::uniform_int_distribution<uint32_t>(from, to)(random);
  };
  for (int round = 0; round < 200; ++round) {
    const uint32_t node_count = pick(2, 7);
    TestCluster cluster(node_count);
    const uint32_t shard_count = pick(1, 32);
    for (uint32_t i = 0; i < shard_count; ++i) {
      const uint32_t primary = pick(1, node_count);
      const uint32_t replica = pick(1, node_count);
      const uint64_t size = pick(1, 1000);
      if (replica == primary) {
        cluster.Add(size, primary);
      } else {
        cluster.Add(size, primary, {replica});
      }
    }

    int plans = 0;
    for (auto moves = cluster.Plan(4); !moves.empty(); moves = cluster.Plan(4)) {
      REQUIRE_LT(++plans, 50);
      for (const auto& move : moves) {
        const double highest = std::ranges::max(cluster.Loads());
        cluster.Apply(move);
        CHECK_LE(std::ranges::max(cluster.Loads()), highest);
      }
    }
  }
}

}  // namespace
