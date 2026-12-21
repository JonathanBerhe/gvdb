// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// The server and logging blocks of the configuration reach the gRPC server
// and the logger.

#include <doctest/doctest.h>
#include <grpcpp/grpcpp.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <filesystem>
#include <fstream>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "common/logger.h"
#include "config/config.h"
#include "server/bootstrap.h"
#include "support/temp_dir.h"
#include "support/wait.h"
#include "vectordb.grpc.pb.h"

namespace gvdb::server {
namespace {

constexpr size_t kMegabyte = 1024UL * 1024;

// HealthCheck answers with a text of `reply_bytes`. It counts the calls that
// run at the same time, and each call waits up to `hold` for `wanted_calls`.
class FakeService : public proto::VectorDBService::Service {
 public:
  grpc::Status HealthCheck(grpc::ServerContext* /*context*/,
                           const proto::HealthCheckRequest* /*request*/,
                           proto::HealthCheckResponse* response) override {
    const int now = ++running;
    for (int seen = most.load(); now > seen && !most.compare_exchange_weak(seen, now);) {
    }
    test::WaitFor([&] { return most >= wanted_calls; }, hold, std::chrono::milliseconds(5));
    response->set_message(std::string(reply_bytes, 'a'));
    --running;
    return grpc::Status::OK;
  }

  grpc::Status DropCollection(grpc::ServerContext* /*context*/,
                              const proto::DropCollectionRequest* /*request*/,
                              proto::DropCollectionResponse* /*response*/) override {
    return grpc::Status::OK;
  }

  size_t reply_bytes = 0;
  int wanted_calls = 1;
  std::chrono::seconds hold{0};
  std::atomic<int> running{0};
  std::atomic<int> most{0};
};

class GrpcServerTest {
 public:
  void Start(const config::ServerConfig& config) {
    const std::string address = "unix:" + (dir_ / "s").string();
    auto started = StartGrpcServer(address, config, {&service_}, grpc::InsecureServerCredentials());
    INFO(started.status().message());
    REQUIRE(started.ok());
    server_ = std::move(*started);
    grpc::ChannelArguments args;
    args.SetMaxReceiveMessageSize(-1);
    client_ = proto::VectorDBService::NewStub(
        grpc::CreateCustomChannel(address, grpc::InsecureChannelCredentials(), args));
  }

  // Sends a request of about `bytes`.
  grpc::StatusCode Send(size_t bytes) {
    grpc::ClientContext context;
    proto::DropCollectionRequest request;
    request.set_collection_name(std::string(bytes, 'a'));
    proto::DropCollectionResponse response;
    return client_->DropCollection(&context, request, &response).error_code();
  }

  grpc::StatusCode Receive() {
    grpc::ClientContext context;
    proto::HealthCheckResponse response;
    return client_->HealthCheck(&context, {}, &response).error_code();
  }

  test::ScopedTempDir dir_{"grpc"};
  FakeService service_;
  std::unique_ptr<grpc::Server> server_;
  std::unique_ptr<proto::VectorDBService::Stub> client_;
};

TEST_CASE_FIXTURE(GrpcServerTest, "server.max_message_size_mb limits requests and replies") {
  // 4 MB is the limit of gRPC for a request when a server sets none.
  Start({.max_message_size_mb = 6});
  CHECK_EQ(Send(5 * kMegabyte), grpc::StatusCode::OK);
  CHECK_EQ(Send(7 * kMegabyte), grpc::StatusCode::RESOURCE_EXHAUSTED);
  service_.reply_bytes = 5 * kMegabyte;
  CHECK_EQ(Receive(), grpc::StatusCode::OK);
  service_.reply_bytes = 7 * kMegabyte;
  CHECK_EQ(Receive(), grpc::StatusCode::RESOURCE_EXHAUSTED);
}

TEST_CASE_FIXTURE(GrpcServerTest,
                  "server.max_concurrent_streams limits the calls of a connection") {
  int limit = 0;
  int expected = 0;
  SUBCASE("one stream") {
    limit = 1;
    expected = 1;
  }
  SUBCASE("enough streams") {
    limit = 100;
    expected = 3;
    service_.wanted_calls = 3;
    service_.hold = std::chrono::seconds(20);
  }
  Start({.max_concurrent_streams = limit});
  // The first call makes the client learn the limit of the connection.
  service_.most = 3;
  REQUIRE_EQ(Receive(), grpc::StatusCode::OK);
  service_.most = 0;
  std::vector<std::thread> calls;
  calls.reserve(3);
  for (int i = 0; i < 3; ++i) {
    calls.emplace_back([&] { (void)Receive(); });
  }
  for (auto& call : calls) call.join();
  CHECK_EQ(service_.most, expected);
}

std::string ReadText(const std::filesystem::path& path) {
  std::ifstream file(path);
  std::stringstream text;
  text << file.rdbuf();
  return text.str();
}

TEST_CASE("The logging block sets the level and the file of the log") {
  test::ScopedTempDir dir("gvdb_server_logging");
  const auto data_dir = (dir / "data").string();
  config::LoggingConfig logging{.level = "warn", .console_enabled = false};
  std::filesystem::path expected = dir / "data" / "logs" / "program.log";
  SUBCASE("the default file") {}
  SUBCASE("a file from the configuration") {
    expected = dir / "other" / "gvdb.log";
    logging.file_path = expected.string();
  }
  SUBCASE("no file") {
    logging.file_enabled = false;
    logging.file_path = expected.string();
  }

  common::Logger::Shutdown();
  StartLogging(logging, data_dir, "program.log");
  common::Logger::Instance().Info("an info line");
  common::Logger::Instance().Warn("a warning line");
  common::Logger::Shutdown();

  const std::string text = ReadText(expected);
  CHECK_FALSE(text.contains("an info line"));
  CHECK_EQ(text.contains("a warning line"), logging.file_enabled);
  CHECK_EQ(std::filesystem::exists(expected), logging.file_enabled);
}

TEST_CASE("ParseLogLevel knows every level of the configuration") {
  CHECK(ParseLogLevel("trace") == common::LogLevel::TRACE);
  CHECK(ParseLogLevel("debug") == common::LogLevel::DEBUG);
  CHECK(ParseLogLevel("info") == common::LogLevel::INFO);
  CHECK(ParseLogLevel("warn") == common::LogLevel::WARN);
  CHECK(ParseLogLevel("error") == common::LogLevel::ERROR);
}

}  // namespace
}  // namespace gvdb::server
