// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// Wire-level integration test for the write-path primary-swap protocol.
//
// Spins up:
//   - A coordinator that answers RouteQuery from a tunable stack of
//     (primary_address, primary_term) views, the test pre-loads a
//     "stale-view-then-fresh-view" sequence to deterministically simulate
//     a primary swap landing during a write.
//   - Two mock data-nodes (mock_a, mock_b). Each one knows its own
//     accepted_term; an Insert/Upsert with a different stamped term is
//     rejected with ABORTED, mirroring the real PrimaryTermTracker
//     write gate.
//   - A real ProxyService in front, dialing the mock coordinator + data-
//     nodes. The proxy's write-side fallback helper is the system under
//     test.
//
// Each test asserts the proxy's externally-observable behavior across a
// swap: an upstream client sees OK after a single retry hop, even though
// the data-node bounced the first attempt with ABORTED.

#include <doctest/doctest.h>
#include <grpcpp/grpcpp.h>

#include <atomic>
#include <deque>
#include <initializer_list>
#include <memory>
#include <mutex>
#include <string>

#include "core/status.h"
#include "internal.grpc.pb.h"
#include "rpc/primary_term_header.h"
#include "service/proxy/proxy_service.h"
#include "support/grpc_server.h"
#include "vectordb.grpc.pb.h"

namespace gvdb::test {

// Coordinator stand-in. Holds a queue of (address, term) views that
// RouteQuery returns in FIFO order; the last entry "sticks" once
// drained. This lets a test pre-load "stale-then-fresh" without any
// timing-based synchronization.
class PrimarySwapCoordinator : public proto::internal::InternalService::Service {
 public:
  std::atomic<int> route_query_calls{0};
  // The shards of the collection. All have the same primary.
  int num_shards = 1;

  void Push(std::string addr, uint64_t term) {
    std::scoped_lock lock(mu_);
    queue_.push_back({std::move(addr), term});
  }

  grpc::Status RouteQuery(grpc::ServerContext* /*context*/,
                          const proto::internal::RouteQueryRequest* /*request*/,
                          proto::internal::RouteQueryResponse* response) override {
    route_query_calls++;
    View v;
    {
      std::scoped_lock lock(mu_);
      if (queue_.empty()) {
        return grpc::Status(grpc::StatusCode::UNAVAILABLE, "test coordinator: no view queued");
      }
      v = queue_.front();
      // Pop until exactly one entry remains so the last view "sticks".
      if (queue_.size() > 1) queue_.pop_front();
    }
    response->set_collection_id(1);
    for (int shard = 0; shard < num_shards; ++shard) {
      response->add_target_shard_ids(shard);
      response->add_target_node_ids(101);
      response->add_target_node_addresses(v.address);
      auto* shard_opts = response->add_per_shard_options();
      shard_opts->set_shard_id(shard);
      auto* primary = shard_opts->add_options();
      primary->set_node_id(101);
      primary->set_node_address(v.address);
      primary->set_is_primary(true);
      primary->set_primary_term(v.term);
    }
    return grpc::Status::OK;
  }

 private:
  struct View {
    std::string address;
    uint64_t term = 0;
  };
  std::mutex mu_;
  std::deque<View> queue_;
};

// Mock data-node. Reads the gvdb-shard-term header on Upsert and bounces
// the call with ABORTED when the incoming term doesn't match
// accepted_term_. A header-absent call is accepted (matches the
// back-compat path on a real data-node when the proxy hasn't been
// upgraded). Upsert is the simplest write path that goes through
// WriteToShard, so we exercise it for the retry test.
class PrimarySwapDataNode : public proto::VectorDBService::Service {
 public:
  std::atomic<int> upsert_calls{0};
  std::atomic<int> aborted_calls{0};
  std::atomic<int> precondition_calls{0};
  std::string label;

  PrimarySwapDataNode(std::string l, uint64_t accepted_term)
      : label(std::move(l)), accepted_term_(accepted_term) {}

  void SetAcceptedTerm(uint64_t term) { accepted_term_.store(term); }

  // Simulate the UnknownShard branch of the real write gate: the node
  // has no primary record at all, so the next `n` writes bounce with
  // FAILED_PRECONDITION regardless of the stamped term, mirroring a
  // create -> insert race where the coordinator's record push (or the
  // heartbeat) hasn't landed yet.
  void FailWithPreconditionFor(int n) { fail_precondition_remaining_ = n; }

  grpc::Status Upsert(grpc::ServerContext* context, const proto::UpsertRequest* request,
                      proto::UpsertResponse* response) override {
    upsert_calls++;
    RETURN_IF_ERROR(CheckGate(context));
    response->set_upserted_count(request->vectors_size());
    return grpc::Status::OK;
  }

  grpc::Status Insert(grpc::ServerContext* context, const proto::InsertRequest* request,
                      proto::InsertResponse* response) override {
    RETURN_IF_ERROR(CheckGate(context));
    response->set_inserted_count(request->vectors_size());
    return grpc::Status::OK;
  }

 private:
  grpc::Status CheckGate(grpc::ServerContext* context) {
    // Unknown-shard check precedes term evaluation, as on a real node.
    int remaining = fail_precondition_remaining_.load();
    while (remaining > 0 &&
           !fail_precondition_remaining_.compare_exchange_weak(remaining, remaining - 1)) {
    }
    if (remaining > 0) {
      precondition_calls++;
      return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION,
                          "primary-swap test: " + label +
                              " has no primary record for shard 0; re-route via RouteQuery");
    }
    auto header = rpc::ReadPrimaryTermHeader(context);
    if (header.parse_error) {
      return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, "primary-swap test: bad term header");
    }
    if (header.has_term) {
      const uint64_t accepted = accepted_term_.load();
      if (header.term != accepted) {
        aborted_calls++;
        return grpc::Status(grpc::StatusCode::ABORTED,
                            "primary-swap test: " + label +
                                " accepted_term=" + std::to_string(accepted) +
                                " got_term=" + std::to_string(header.term));
      }
    }
    return grpc::Status::OK;
  }

  std::atomic<uint64_t> accepted_term_;
  std::atomic<int> fail_precondition_remaining_{0};
};

namespace {

// Starts a server on a free local port with the given services.
std::unique_ptr<TestGrpcServer> StartServer(std::initializer_list<grpc::Service*> services) {
  auto server = std::make_unique<TestGrpcServer>(services);
  REQUIRE(server->ok());
  return server;
}

}  // namespace

class PrimarySwapTest {
 public:
  PrimarySwapTest() {
    mock_a_ = std::make_unique<PrimarySwapDataNode>("mock_a", /*term=*/1);
    mock_b_ = std::make_unique<PrimarySwapDataNode>("mock_b", /*term=*/2);
    mock_a_server_ = StartServer({mock_a_.get()});
    mock_b_server_ = StartServer({mock_b_.get()});
    mock_a_address_ = mock_a_server_->address();
    mock_b_address_ = mock_b_server_->address();

    coord_ = std::make_unique<PrimarySwapCoordinator>();
    coord_server_ = StartServer({coord_.get()});

    proxy_ =
        std::make_unique<service::ProxyService>(std::vector<std::string>{coord_server_->address()},
                                                mock_a_address_, gvdb::test::ClusterTls());
    proxy_server_ = StartServer({proxy_.get()});

    client_ = proto::VectorDBService::NewStub(proxy_server_->NewChannel());
  }

  ~PrimarySwapTest() {
    // Close every client channel before the server that it dials. A
    // graceful server shutdown waits until each open client connection
    // answers the server's GOAWAY, and on macOS an idle in-process channel
    // answers only at gRPC's next client backup poll (every 5 s).
    client_.reset();
    proxy_server_.reset();
    proxy_.reset();  // Its channels dial the coordinator and both mocks.
    coord_server_.reset();
    mock_a_server_.reset();
    mock_b_server_.reset();
  }

  // Single-vector Upsert to exercise WriteToShard.
  grpc::Status IssueUpsert(uint64_t vector_id) {
    proto::UpsertRequest req;
    req.set_collection_name("primary_swap_test");
    auto* v = req.add_vectors();
    v->set_id(vector_id);
    proto::UpsertResponse resp;
    grpc::ClientContext ctx;
    return client_->Upsert(&ctx, req, &resp);
  }

  std::unique_ptr<PrimarySwapDataNode> mock_a_;
  std::unique_ptr<PrimarySwapDataNode> mock_b_;
  std::unique_ptr<TestGrpcServer> mock_a_server_, mock_b_server_;
  std::string mock_a_address_, mock_b_address_;

  std::unique_ptr<PrimarySwapCoordinator> coord_;
  std::unique_ptr<TestGrpcServer> coord_server_;

  std::unique_ptr<service::ProxyService> proxy_;
  std::unique_ptr<TestGrpcServer> proxy_server_;

  std::unique_ptr<proto::VectorDBService::Stub> client_;
};

// Happy path: coordinator and primary agree on (mock_a, term=1). One
// RouteQuery, one Upsert call, no retries.
TEST_CASE_FIXTURE(PrimarySwapTest, "UpsertSucceedsWithMatchingTerm") {
  coord_->Push(mock_a_address_, /*term=*/1);

  auto status = IssueUpsert(42);

  CHECK(status.ok());
  CHECK_EQ(coord_->route_query_calls.load(), 1);
  CHECK_EQ(mock_a_->upsert_calls.load(), 1);
  CHECK_EQ(mock_a_->aborted_calls.load(), 0);
  CHECK_EQ(mock_b_->upsert_calls.load(), 0);
}

// Retry across a real swap. Pre-load TWO views in the coordinator queue:
//   1. (mock_a, term=1): stale; the proxy's first RouteQuery picks
//      this. mock_a's accepted_term is 2 (it was paused), so the call
//      bounces with ABORTED.
//   2. (mock_b, term=2): fresh; the proxy's helper sees ABORTED,
//      re-issues RouteQuery, gets this, dispatches to mock_b which
//      accepts. The user-visible result is OK.
//
// This is the load-bearing invariant: a write that races a primary
// swap is invisible to the writer except for one extra RTT.
TEST_CASE_FIXTURE(PrimarySwapTest, "UpsertRetriesAcrossSwapMidFlight") {
  // Stale view first, fresh view second (and sticky thereafter).
  coord_->Push(mock_a_address_, /*term=*/1);
  coord_->Push(mock_b_address_, /*term=*/2);

  // mock_a was paused: it now rejects term-1 writes (its accepted
  // term advanced to 2 via PausePrimary's last_known_term).
  mock_a_->SetAcceptedTerm(2);
  // mock_b was promoted to primary at term 2.
  mock_b_->SetAcceptedTerm(2);

  auto status = IssueUpsert(123);

  CHECK(status.ok());
  // First RouteQuery + at least one re-route after ABORTED.
  CHECK(coord_->route_query_calls.load() >= 2);
  // mock_a saw the stale-term Upsert and rejected it.
  CHECK_EQ(mock_a_->aborted_calls.load(), 1);
  // mock_b accepted the retry.
  CHECK_EQ(mock_b_->upsert_calls.load(), 1);
  CHECK_EQ(mock_b_->aborted_calls.load(), 0);
}

// The old primary takes no writes while the new one gets its last data. The
// coordinator names the new primary only after that, so a proxy that asks at
// once gets the old one again.
TEST_CASE_FIXTURE(PrimarySwapTest, "A write waits for the end of a primary swap") {
  for (int i = 0; i < 3; ++i) coord_->Push(mock_a_address_, /*term=*/1);
  coord_->Push(mock_b_address_, /*term=*/2);
  mock_a_->SetAcceptedTerm(2);

  grpc::Status status;
  SUBCASE("an upsert") {
    status = IssueUpsert(123);
    CHECK_EQ(mock_b_->upsert_calls.load(), 1);
  }
  SUBCASE("an insert into several shards") {
    coord_->num_shards = 4;
    proto::InsertRequest request;
    request.set_collection_name("primary_swap_test");
    for (uint64_t id = 1; id <= 40; ++id) request.add_vectors()->set_id(id);
    proto::InsertResponse response;
    grpc::ClientContext context;
    status = client_->Insert(&context, request, &response);
    CHECK_EQ(response.inserted_count(), 40);
  }
  SUBCASE("a stream insert") {
    proto::InsertResponse response;
    grpc::ClientContext context;
    auto writer = client_->StreamInsert(&context, &response);
    for (uint64_t id = 1; id <= 2; ++id) {
      proto::InsertRequest message;
      message.set_collection_name("primary_swap_test");
      message.add_vectors()->set_id(id);
      REQUIRE(writer->Write(message));
    }
    writer->WritesDone();
    status = writer->Finish();
    CHECK_EQ(response.inserted_count(), 2);
    // The second message starts at the route that the first one ended with.
    CHECK_EQ(coord_->route_query_calls.load(), 4);
  }
  INFO(status.error_message());
  CHECK(status.ok());
  CHECK(mock_a_->aborted_calls.load() >= 2);
}

// Exhausted re-routes: coordinator never advances past the stale view,
// every attempt bounces ABORTED. The proxy must give up after
// kRouteWriteMaxReroutes and surface the ABORTED upstream.
TEST_CASE_FIXTURE(PrimarySwapTest, "UpsertSurfacesAbortedAfterExhaustingReroutes") {
  // Coordinator stays stuck on (mock_a, term=1) forever (single-entry
  // queue is sticky on the last view).
  coord_->Push(mock_a_address_, /*term=*/1);
  // mock_a expects a different term and bounces every attempt.
  mock_a_->SetAcceptedTerm(2);

  auto status = IssueUpsert(7);

  CHECK_FALSE(status.ok());
  CHECK_EQ(status.error_code(), grpc::StatusCode::ABORTED);
  // Three attempts: 1 first-try + kRouteWriteMaxReroutes (=2) re-routes.
  CHECK_EQ(mock_a_->aborted_calls.load(), 3);
}

// Create -> insert race: routing is correct from the first attempt
// (right node, right term) but the node itself has no primary record
// yet, i.e. the real gate's UnknownShard branch. The proxy must back
// off, re-route, and succeed once the record "lands" (simulated by the
// mock accepting from the second call on). The client sees plain OK.
TEST_CASE_FIXTURE(PrimarySwapTest, "UpsertRetriesWhenPrimaryRecordMissing") {
  coord_->Push(mock_a_address_, /*term=*/1);
  mock_a_->FailWithPreconditionFor(1);

  auto status = IssueUpsert(11);

  CHECK(status.ok());
  CHECK_EQ(mock_a_->upsert_calls.load(), 2);
  CHECK_EQ(mock_a_->precondition_calls.load(), 1);
  CHECK_EQ(mock_a_->aborted_calls.load(), 0);
}

// The record never lands within the bounded re-route budget: the proxy
// gives up and surfaces FAILED_PRECONDITION so the client can retry.
// It must not spin forever.
TEST_CASE_FIXTURE(PrimarySwapTest, "UpsertSurfacesPreconditionAfterExhaustingReroutes") {
  coord_->Push(mock_a_address_, /*term=*/1);
  mock_a_->FailWithPreconditionFor(1000);

  auto status = IssueUpsert(13);

  CHECK_FALSE(status.ok());
  CHECK_EQ(status.error_code(), grpc::StatusCode::FAILED_PRECONDITION);
  // Three attempts: 1 first-try + kRouteWriteMaxReroutes (=2) re-routes.
  CHECK_EQ(mock_a_->precondition_calls.load(), 3);
}

}  // namespace gvdb::test
