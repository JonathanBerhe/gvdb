// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// rpc::InternalTls: a cluster process starts only with all three files, it
// accepts only a peer with a certificate of the cluster CA, a gRPC client
// checks the host name of the server, and a renewed certificate applies
// without a restart. The same holds for the TLS contexts of Raft.

#include "rpc/internal_tls.h"

#include <doctest/doctest.h>
#include <grpcpp/grpcpp.h>
#include <grpcpp/security/tls_certificate_provider.h>
#include <grpcpp/security/tls_credentials_options.h>
#include <openssl/err.h>
#include <openssl/ssl.h>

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

std::shared_ptr<const InternalTls> CreateOrFail(
    const InternalTlsFiles& files, std::chrono::seconds refresh = InternalTls::kRefreshInterval) {
  auto tls = InternalTls::Create(files, refresh);
  REQUIRE_MESSAGE(tls.ok(), tls.status().ToString());
  return *tls;
}

TEST_CASE(
    "InternalTls::Create refuses a file that is not set, cannot be read, is empty or is wrong") {
  const InternalTlsFiles& good = test::ClusterTlsFiles();
  test::ScopedTempDir dir;
  const std::string empty = (dir / "empty.pem").string();
  WriteText(empty, "");
  const std::string missing = (dir / "missing.pem").string();
  const std::string not_pem = (dir / "not_pem.pem").string();
  WriteText(not_pem, "not a PEM file");
  const std::string& foreign_key = test::ForeignClusterTlsFiles().key_path;

  struct Row {
    const char* name;
    InternalTlsFiles files;
    std::string message_start;
  };
  const Row rows[] = {
      {"no CA",
       {.cert_path = good.cert_path, .key_path = good.key_path},
       "ca_cert_path is not set"},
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
      {"CA without a certificate",
       {.ca_cert_path = not_pem, .cert_path = good.cert_path, .key_path = good.key_path},
       "ca_cert_path (" + not_pem + ") holds no PEM certificate"},
      {"certificate without a certificate",
       {.ca_cert_path = good.ca_cert_path, .cert_path = not_pem, .key_path = good.key_path},
       "cert_path (" + not_pem + ") holds no PEM certificate"},
      {"key without a key",
       {.ca_cert_path = good.ca_cert_path, .cert_path = good.cert_path, .key_path = not_pem},
       "key_path (" + not_pem + ") holds no PEM private key"},
      {"key of another certificate",
       {.ca_cert_path = good.ca_cert_path, .cert_path = good.cert_path, .key_path = foreign_key},
       "key_path (" + foreign_key + ") does not belong to the certificate in cert_path"},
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
        return Call(foreign->MakeChannel(server.Target(), args)) == grpc::StatusCode::UNIMPLEMENTED;
      },
      std::chrono::seconds(15)));
  CHECK(Call(cluster->MakeChannel(server.Target(), args)) == grpc::StatusCode::UNAVAILABLE);
}

// ---------------------------------------------------------------------------
// The TLS contexts for connections without gRPC (Raft)
// ---------------------------------------------------------------------------

struct SslContextFree {
  void operator()(SSL_CTX* context) const { SSL_CTX_free(context); }
};
struct SslFree {
  void operator()(SSL* ssl) const { SSL_free(ssl); }
};
using SslContextPtr = std::unique_ptr<SSL_CTX, SslContextFree>;
using SslPtr = std::unique_ptr<SSL, SslFree>;

// One handshake step of `ssl`. False when the handshake failed.
bool HandshakeStep(SSL* ssl, bool* done) {
  const int result = SSL_do_handshake(ssl);
  if (result == 1) {
    *done = true;
    return true;
  }
  return SSL_get_error(ssl, result) == SSL_ERROR_WANT_READ;
}

// Runs a TLS handshake between a client and a server context in memory, as
// NuRaft does over TCP. True when both sides finish it.
bool Handshake(SSL_CTX* client_context, SSL_CTX* server_context) {
  ERR_clear_error();
  SslPtr client(SSL_new(client_context));
  SslPtr server(SSL_new(server_context));
  REQUIRE(client != nullptr);
  REQUIRE(server != nullptr);
  BIO* client_bio = nullptr;
  BIO* server_bio = nullptr;
  REQUIRE(BIO_new_bio_pair(&client_bio, 0, &server_bio, 0) == 1);
  SSL_set_bio(client.get(), client_bio, client_bio);
  SSL_set_bio(server.get(), server_bio, server_bio);
  SSL_set_connect_state(client.get());
  SSL_set_accept_state(server.get());

  // Each round sends one flight of messages each way.
  bool client_done = false;
  bool server_done = false;
  for (int round = 0; round < 10 && !(client_done && server_done); ++round) {
    if (!client_done && !HandshakeStep(client.get(), &client_done)) break;
    if (!server_done && !HandshakeStep(server.get(), &server_done)) break;
  }
  ERR_clear_error();
  return client_done && server_done;
}

// A context that shows the certificate in `files` and checks nothing of the
// peer, so a test sees the checks of the other side only.
SslContextPtr UncheckedContext(const InternalTlsFiles& files) {
  SslContextPtr context(SSL_CTX_new(TLS_method()));
  REQUIRE(context != nullptr);
  REQUIRE(SSL_CTX_use_certificate_chain_file(context.get(), files.cert_path.c_str()) == 1);
  REQUIRE(SSL_CTX_use_PrivateKey_file(context.get(), files.key_path.c_str(), SSL_FILETYPE_PEM) ==
          1);
  SSL_CTX_set_verify(context.get(), SSL_VERIFY_NONE, nullptr);
  return context;
}

TEST_CASE("A Raft TLS context accepts only a peer with a certificate of the cluster CA") {
  auto cluster = test::ClusterTls();
  SslContextPtr server(cluster->NewServerSslContext());
  SslContextPtr client(cluster->NewClientSslContext());
  REQUIRE(server != nullptr);
  REQUIRE(client != nullptr);

  CHECK(Handshake(client.get(), server.get()));

  SUBCASE("the server refuses a client without a certificate") {
    SslContextPtr anonymous(SSL_CTX_new(TLS_method()));
    SSL_CTX_set_verify(anonymous.get(), SSL_VERIFY_NONE, nullptr);
    CHECK_FALSE(Handshake(anonymous.get(), server.get()));
  }
  SUBCASE("the server refuses a client with the certificate of another CA") {
    auto foreign = UncheckedContext(test::ForeignClusterTlsFiles());
    CHECK_FALSE(Handshake(foreign.get(), server.get()));
  }
  SUBCASE("the client refuses a server with the certificate of another CA") {
    auto foreign = UncheckedContext(test::ForeignClusterTlsFiles());
    CHECK_FALSE(Handshake(client.get(), foreign.get()));
  }
}

// NuRaft creates its contexts once, when Raft starts, so a context made
// before the renewal must show the new certificate and trust the new CA.
TEST_CASE("A renewed certificate applies to Raft TLS contexts without a restart") {
  test::ScopedTempDir dir;
  const InternalTlsFiles files = CopyFiles(test::ClusterTlsFiles(), dir);
  auto renewed = CreateOrFail(files, std::chrono::seconds(1));
  SslContextPtr server(renewed->NewServerSslContext());

  auto cluster = test::ClusterTls();
  auto foreign = CreateOrFail(test::ForeignClusterTlsFiles());
  SslContextPtr cluster_client(cluster->NewClientSslContext());
  SslContextPtr foreign_client(foreign->NewClientSslContext());
  REQUIRE(Handshake(cluster_client.get(), server.get()));
  REQUIRE_FALSE(Handshake(foreign_client.get(), server.get()));

  // The server now gets the files of the other CA, as after a CA rotation.
  CopyFiles(test::ForeignClusterTlsFiles(), dir);
  CHECK(test::WaitFor([&] { return Handshake(foreign_client.get(), server.get()); },
                      std::chrono::seconds(15)));
  CHECK_FALSE(Handshake(cluster_client.get(), server.get()));
}

}  // namespace
}  // namespace gvdb::rpc
