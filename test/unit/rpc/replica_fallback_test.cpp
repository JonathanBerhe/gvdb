// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "rpc/replica_fallback.h"

#include <chrono>
#include <string>
#include <vector>

#include <doctest/doctest.h>

namespace {

using namespace gvdb::rpc;
using google::protobuf::RepeatedPtrField;
using gvdb::proto::internal::RouteQueryNodeOption;

// Build a 1-shard options list with the specified (node_id, address,
// is_primary) entries. First entry is treated as the primary by default
// unless the caller overrides via the third argument.
RepeatedPtrField<RouteQueryNodeOption> MakeOptions(
    std::vector<std::tuple<uint32_t, std::string, bool>> spec) {
  RepeatedPtrField<RouteQueryNodeOption> out;
  for (auto& [id, addr, is_primary] : spec) {
    auto* o = out.Add();
    o->set_node_id(id);
    o->set_node_address(addr);
    o->set_is_primary(is_primary);
  }
  return out;
}

// Returns a CallFn that produces a sequence of canned statuses, one per
// invocation. Caller drives it through the helper and the recorder
// captures the addresses the helper actually dialed.
struct StatusSequence {
  std::vector<grpc::Status> sequence;
  std::vector<std::string> dialed;
  size_t index = 0;

  grpc::Status operator()(grpc::ClientContext* /*ctx*/, const std::string& addr) {
    dialed.push_back(addr);
    if (index >= sequence.size()) {
      // Default: succeed so a too-short sequence doesn't loop forever.
      return grpc::Status::OK;
    }
    return sequence[index++];
  }
};

TEST_CASE("CallWithReplicaFallback succeeds on the first option when it returns OK") {
  auto options = MakeOptions({{101, "addr-101", true}, {102, "addr-102", false}});
  StatusSequence seq{{grpc::Status::OK}, {}, 0};

  auto result =
      CallWithReplicaFallback(options, std::chrono::milliseconds(500), "test_op", std::ref(seq));

  CHECK(result.final_status.ok());
  CHECK(result.attempts == 1);
  CHECK_FALSE(result.used_replica_fallback);
  REQUIRE(seq.dialed.size() == 1);
  CHECK(seq.dialed[0] == "addr-101");
}

TEST_CASE("CallWithReplicaFallback falls over to a replica on UNAVAILABLE") {
  auto options = MakeOptions({{101, "addr-101", true}, {102, "addr-102", false}});
  StatusSequence seq{
      {grpc::Status(grpc::StatusCode::UNAVAILABLE, "primary down"), grpc::Status::OK}, {}, 0};

  auto result =
      CallWithReplicaFallback(options, std::chrono::milliseconds(500), "test_op", std::ref(seq));

  CHECK(result.final_status.ok());
  CHECK(result.attempts == 2);
  CHECK(result.used_replica_fallback);
  REQUIRE(seq.dialed.size() == 2);
  CHECK(seq.dialed[0] == "addr-101");
  CHECK(seq.dialed[1] == "addr-102");
}

TEST_CASE("CallWithReplicaFallback walks past multiple unhealthy candidates") {
  auto options = MakeOptions({
      {101, "addr-101", true},
      {102, "addr-102", false},
      {103, "addr-103", false},
  });
  StatusSequence seq{
      {grpc::Status(grpc::StatusCode::UNAVAILABLE, "p down"),
       grpc::Status(grpc::StatusCode::DEADLINE_EXCEEDED, "r1 slow"), grpc::Status::OK},
      {},
      0};

  auto result =
      CallWithReplicaFallback(options, std::chrono::milliseconds(500), "test_op", std::ref(seq));

  CHECK(result.final_status.ok());
  CHECK(result.attempts == 3);
  CHECK(result.used_replica_fallback);
  REQUIRE(seq.dialed.size() == 3);
  CHECK(seq.dialed[0] == "addr-101");
  CHECK(seq.dialed[1] == "addr-102");
  CHECK(seq.dialed[2] == "addr-103");
}

TEST_CASE("CallWithReplicaFallback returns immediately on a non-transient error") {
  // INTERNAL is a server-side problem: every replica would return the same
  // error, so don't waste round-trips. The helper short-circuits.
  auto options = MakeOptions({
      {101, "addr-101", true},
      {102, "addr-102", false},
      {103, "addr-103", false},
  });
  StatusSequence seq{
      {grpc::Status(grpc::StatusCode::INTERNAL, "bad payload"), grpc::Status::OK}, {}, 0};

  auto result =
      CallWithReplicaFallback(options, std::chrono::milliseconds(500), "test_op", std::ref(seq));

  CHECK_FALSE(result.final_status.ok());
  CHECK(result.final_status.error_code() == grpc::StatusCode::INTERNAL);
  CHECK(result.attempts == 1);
  CHECK(seq.dialed.size() == 1);  // never dialed addr-102 / addr-103
}

TEST_CASE("CallWithReplicaFallback exhausts every option and surfaces last error") {
  auto options = MakeOptions({
      {101, "addr-101", true},
      {102, "addr-102", false},
  });
  StatusSequence seq{{grpc::Status(grpc::StatusCode::UNAVAILABLE, "p down"),
                      grpc::Status(grpc::StatusCode::UNAVAILABLE, "r down")},
                     {},
                     0};

  auto result =
      CallWithReplicaFallback(options, std::chrono::milliseconds(500), "test_op", std::ref(seq));

  CHECK_FALSE(result.final_status.ok());
  CHECK(result.final_status.error_code() == grpc::StatusCode::UNAVAILABLE);
  CHECK(result.attempts == 2);
}

TEST_CASE("CallWithReplicaFallback returns FAILED_PRECONDITION on empty options") {
  RepeatedPtrField<RouteQueryNodeOption> options;  // empty
  StatusSequence seq{{}, {}, 0};

  auto result =
      CallWithReplicaFallback(options, std::chrono::milliseconds(500), "test_op", std::ref(seq));

  CHECK_FALSE(result.final_status.ok());
  CHECK(result.final_status.error_code() == grpc::StatusCode::FAILED_PRECONDITION);
  CHECK(result.attempts == 0);
  CHECK(seq.dialed.empty());
}

// The time that each try gets when every candidate fails at once.
std::vector<std::chrono::duration<double>> TryTimes(int candidates,
                                                    std::chrono::milliseconds budget) {
  RepeatedPtrField<RouteQueryNodeOption> options;
  for (int i = 0; i < candidates; ++i) options.Add()->set_is_primary(i == 0);
  std::vector<std::chrono::duration<double>> times;
  CallWithReplicaFallback(
      options, budget, "test_op", [&](grpc::ClientContext* context, const std::string&) {
        times.emplace_back(context->deadline() - std::chrono::system_clock::now());
        return grpc::Status(grpc::StatusCode::UNAVAILABLE, "down");
      });
  return times;
}

TEST_CASE("CallWithReplicaFallback limits a try only while another candidate waits") {
  using std::chrono::seconds;
  const auto check = [](std::chrono::duration<double> time, double expected) {
    CHECK_LE(time.count(), expected);
    CHECK_GT(time.count(), expected - 0.5);
  };
  // No other node can answer, so a slow read gets the whole budget.
  const auto single = TryTimes(1, seconds(10));
  REQUIRE_EQ(single.size(), 1);
  check(single[0], 10);

  const auto three = TryTimes(3, seconds(10));
  REQUIRE_EQ(three.size(), 3);
  check(three[0], 2);
  check(three[1], 2);
  check(three[2], 10);

  // The candidates share a small budget.
  const auto small = TryTimes(4, seconds(4));
  REQUIRE_EQ(small.size(), 4);
  check(small[0], 1);
  check(small[3], 4);
}

TEST_CASE("IsTransientReplicaError flags only routing-relevant codes") {
  CHECK(IsTransientReplicaError(grpc::StatusCode::UNAVAILABLE));
  CHECK(IsTransientReplicaError(grpc::StatusCode::DEADLINE_EXCEEDED));
  // ABORTED is the data-node's signal "your write tagged a stale
  // primary term; re-route via a fresh RouteQuery". The proxy's
  // write-side helper retries on this; the helper must classify it as
  // transient so the inner loop continues to the next candidate /
  // re-routes via the outer wrapper.
  CHECK(IsTransientReplicaError(grpc::StatusCode::ABORTED));
  CHECK_FALSE(IsTransientReplicaError(grpc::StatusCode::OK));
  CHECK_FALSE(IsTransientReplicaError(grpc::StatusCode::INTERNAL));
  CHECK_FALSE(IsTransientReplicaError(grpc::StatusCode::NOT_FOUND));
  CHECK_FALSE(IsTransientReplicaError(grpc::StatusCode::INVALID_ARGUMENT));
  CHECK_FALSE(IsTransientReplicaError(grpc::StatusCode::PERMISSION_DENIED));
}

}  // namespace
