// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// rpc::InternalTls: a cluster process starts only with all three files, it
// accepts only a peer with a certificate of the cluster CA, a client checks
// the host name of the server, and a renewed certificate applies without a
// restart.

#include "rpc/internal_tls.h"

#include <doctest/doctest.h>
#include <grpcpp/grpcpp.h>
#include <grpcpp/security/tls_certificate_provider.h>
#include <grpcpp/security/tls_credentials_options.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>

#include "support/cluster_tls.h"
#include "support/temp_dir.h"
#include "support/wait.h"
#include "vectordb.grpc.pb.h"

namespace gvdb::rpc {
namespace {

std::string ReadText(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}

void WriteText(const std::filesystem::path& path, const std::string& text) {
  std::ofstream out(path, std::ios::binary);
  out << text;
}

// Copies the three files into `dir`, so a test can change them.
InternalTlsFiles CopyFiles(const InternalTlsFiles& from, const test::ScopedTempDir& dir) {
  InternalTlsFiles to{.ca_cert_path = (dir / "ca.crt").string(),
                      .cert_path = (dir / "tls.crt").string(),
                      .key_path = (dir / "tls.key").string()};
  WriteText(to.ca_cert_path, ReadText(from.ca_cert_path));
  WriteText(to.cert_path, ReadText(from.cert_path));
  WriteText(to.key_path, ReadText(from.key_path));
  return to;
}

// A server with credentials and no implemented method. A call that gets
// through the handshake returns UNIMPLEMENTED. A failed handshake returns
// UNAVAILABLE.
class Server {
 public:
  explicit Server(const std::shared_ptr<grpc::ServerCredentials>& credentials) {
    grpc::ServerBuilder builder;
    builder.AddListeningPort("localhost:0", credentials, &port_);
    builder.RegisterService(&service_);
    server_ = builder.BuildAndStart();
    REQUIRE(server_ != nullptr);
    REQUIRE(port_ > 0);
  }
  ~Server() { server_->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(1)); }

  std::string Target(const std::string& host = "localhost") const {
    return host + ":" + std::to_string(port_);
  }

 private:
  proto::VectorDBService::Service service_;
  int port_ = 0;
  std::unique_ptr<grpc::Server> server_;
};

// Each channel opens its own connection, so every call makes a new
// handshake with the files of this moment.
grpc::ChannelArguments NewConnectionArgs() {
  grpc::ChannelArguments args;
  args.SetInt(GRPC_ARG_USE_LOCAL_SUBCHANNEL_POOL, 1);
  return args;
}

grpc::StatusCode Call(const std::shared_ptr<grpc::Channel>& channel) {
  auto stub = proto::VectorDBService::NewStub(channel);
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
  proto::HealthCheckRequest request;
  proto::HealthCheckResponse response;
  return stub->HealthCheck(&ctx, request, &response).error_code();
}

std::shared_ptr<const InternalTls> CreateOrFail(const InternalTlsFiles& files,
                                                std::chrono::seconds refresh =
                                                    InternalTls::kRefreshInterval) {
  auto tls = InternalTls::Create(files, refresh);
  REQUIRE_MESSAGE(tls.ok(), tls.status().ToString());
  return *tls;
}

TEST_CASE("InternalTls::Create refuses a file that is not set, cannot be read or is empty") {
  const InternalTlsFiles& good = test::ClusterTlsFiles();
  test::ScopedTempDir dir;
  const std::string empty = (dir / "empty.pem").string();
  WriteText(empty, "");
  const std::string missing = (dir / "missing.pem").string();

  struct Row {
    const char* name;
    InternalTlsFiles files;
    std::string message_start;
  };
  const Row rows[] = {
      {"no CA", {.cert_path = good.cert_path, .key_path = good.key_path}, "ca_cert_path is not set"},
      {"no certificate",
       {.ca_cert_path = good.ca_cert_path, .key_path = good.key_path},
       "cert_path is not set"},
      {"no key",
       {.ca_cert_path = good.ca_cert_path, .cert_path = good.cert_path},
       "key_path is not set"},
      {"missing certificate",
       {.ca_cert_path = good.ca_cert_path, .cert_path = missing, .key_path = good.key_path},
       "cert_path (" + missing + "): "},
      {"empty key",
       {.ca_cert_path = good.ca_cert_path, .cert_path = good.cert_path, .key_path = empty},
       "key_path (" + empty + ") is empty"},
  };
  for (const auto& row : rows) {
    CAPTURE(std::string(row.name));
    auto tls = InternalTls::Create(row.files);
    REQUIRE_FALSE(tls.ok());
    CHECK(tls.status().code() == absl::StatusCode::kInvalidArgument);
    CHECK(std::string(tls.status().message()).starts_with(row.message_start));
  }
  CHECK(InternalTls::Create(good).ok());
}

TEST_CASE("A cluster process accepts only a peer with a certificate of the cluster CA") {
  auto cluster = test::ClusterTls();
  Server server(cluster->ServerCredentials());

  // A process of the same cluster, by host name and by address.
  CHECK(Call(cluster->MakeChannel(server.Target())) == grpc::StatusCode::UNIMPLEMENTED);
  CHECK(Call(cluster->MakeChannel(server.Target("127.0.0.1"))) == grpc::StatusCode::UNIMPLEMENTED);

  SUBCASE("a plaintext client") {
    auto channel = grpc::CreateChannel(server.Target(), grpc::InsecureChannelCredentials());
    CHECK(Call(channel) == grpc::StatusCode::UNAVAILABLE);
  }
  SUBCASE("a TLS client without a client certificate") {
    grpc::SslCredentialsOptions options;
    options.pem_root_certs = ReadText(test::ClusterTlsFiles().ca_cert_path);
    auto channel = grpc::CreateChannel(server.Target(), grpc::SslCredentials(options));
    CHECK(Call(channel) == grpc::StatusCode::UNAVAILABLE);
  }
  SUBCASE("a client with the certificate of another CA") {
    // The client trusts the cluster CA, so only the server can refuse it.
    const auto& foreign = test::ForeignClusterTlsFiles();
    auto provider = std::make_shared<grpc::experimental::StaticDataCertificateProvider>(
        ReadText(test::ClusterTlsFiles().ca_cert_path),
        std::vector<grpc::experimental::IdentityKeyCertPair>{
            {ReadText(foreign.key_path), ReadText(foreign.cert_path)}});
    grpc::experimental::TlsChannelCredentialsOptions options;
    options.set_certificate_provider(provider);
    options.watch_root_certs();
    options.watch_identity_key_cert_pairs();
    auto channel =
        grpc::CreateChannel(server.Target(), grpc::experimental::TlsCredentials(options));
    CHECK(Call(channel) == grpc::StatusCode::UNAVAILABLE);
  }
}

TEST_CASE("A cluster process refuses a server of another CA or of another host name") {
  auto cluster = test::ClusterTls();

  SUBCASE("a server of another CA") {
    auto foreign = CreateOrFail(test::ForeignClusterTlsFiles());
    Server server(foreign->ServerCredentials());
    CHECK(Call(cluster->MakeChannel(server.Target())) == grpc::StatusCode::UNAVAILABLE);
  }
  SUBCASE("a certificate that is not valid for the host name of the target") {
    Server server(cluster->ServerCredentials());
    grpc::ChannelArguments args;
    args.SetSslTargetNameOverride("other.example");
    CHECK(Call(cluster->MakeChannel(server.Target(), args)) == grpc::StatusCode::UNAVAILABLE);
  }
}

TEST_CASE("A renewed certificate applies to new connections without a restart") {
  test::ScopedTempDir dir;
  const InternalTlsFiles server_files = CopyFiles(test::ClusterTlsFiles(), dir);
  Server server(CreateOrFail(server_files, std::chrono::seconds(1))->ServerCredentials());

  auto cluster = test::ClusterTls();
  auto foreign = CreateOrFail(test::ForeignClusterTlsFiles());
  const auto args = NewConnectionArgs();
  REQUIRE(Call(cluster->MakeChannel(server.Target(), args)) == grpc::StatusCode::UNIMPLEMENTED);
  REQUIRE(Call(foreign->MakeChannel(server.Target(), args)) == grpc::StatusCode::UNAVAILABLE);

  // The server now gets the files of the other CA, as after a CA rotation.
  CopyFiles(test::ForeignClusterTlsFiles(), dir);
  CHECK(test::WaitFor(
      [&] {
        return Call(foreign->MakeChannel(server.Target(), args)) ==
               grpc::StatusCode::UNIMPLEMENTED;
      },
      std::chrono::seconds(15)));
  CHECK(Call(cluster->MakeChannel(server.Target(), args)) == grpc::StatusCode::UNAVAILABLE);
}

}  // namespace
}  // namespace gvdb::rpc
