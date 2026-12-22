// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <grpcpp/grpcpp.h>

#include <chrono>
#include <memory>
#include <string>

#include "absl/status/statusor.h"

namespace grpc::experimental {
class CertificateProviderInterface;
}  // namespace grpc::experimental

// The TLS context type of the OpenSSL API, as OpenSSL, BoringSSL and NuRaft
// declare it.
using SSL_CTX = struct ssl_ctx_st;

namespace gvdb::rpc {

class SslCredentialSource;

// The files of the cluster certificate, in PEM: the CA that signs the
// certificates of all cluster processes, the certificate of this process and
// its private key.
//
// Every member has a default member initializer, so a designated initializer
// can leave members out.
struct InternalTlsFiles {
  std::string ca_cert_path{};
  std::string cert_path{};
  std::string key_path{};
};

// Mutual TLS between GVDB processes: the coordinators, the data nodes, the
// query nodes and the proxy. Each side of a connection shows the certificate
// of its process and accepts only a peer certificate that the cluster CA
// signed. A gRPC client also makes sure that the server certificate is valid
// for the host name of its target.
//
// Every internal listener and every internal connection gets its credentials
// here, also the Raft traffic between the coordinators, which does not use
// gRPC. tools/check_layers.py fails when other code creates gRPC credentials,
// a channel or a TLS context. src/server/bootstrap.cpp creates the
// credentials of the listeners that clients connect to.
//
// The files are read again after each refresh interval. When cert-manager
// renews the certificate, new connections use the new files without a
// restart.
class InternalTls {
 public:
  // How often the files are read again.
  static constexpr std::chrono::seconds kRefreshInterval{60};

  // INVALID_ARGUMENT when a path is not set, or names a file that cannot be
  // read, is empty or holds no PEM data of its kind, or when the key does not
  // belong to the certificate. The message starts with the name of the
  // member, for example "cert_path is not set". Tests pass a shorter
  // `refresh`.
  static absl::StatusOr<std::shared_ptr<const InternalTls>> Create(
      const InternalTlsFiles& files, std::chrono::seconds refresh = kRefreshInterval);

  ~InternalTls();

  // Server credentials that require a client certificate signed by the CA.
  [[nodiscard]] std::shared_ptr<grpc::ServerCredentials> ServerCredentials() const;

  // The channel to another GVDB process at `target`. It accepts replies of up
  // to kMaxMessageBytes.
  [[nodiscard]] std::shared_ptr<grpc::Channel> MakeChannel(const std::string& target) const;

  // Like MakeChannel(target), with channel arguments, for example the DNS
  // arguments of BuildDnsChannelArgs().
  [[nodiscard]] std::shared_ptr<grpc::Channel> MakeChannel(
      const std::string& target, const grpc::ChannelArguments& args) const;

  // A TLS context for a listener that does not use gRPC, such as the Raft
  // listener of NuRaft. It requires a client certificate that the CA signed.
  // The caller owns the context and frees it with SSL_CTX_free. The context
  // uses the certificate of this object, so this object must outlive it.
  [[nodiscard]] SSL_CTX* NewServerSslContext() const;

  // A TLS context for connections that do not use gRPC, such as the Raft
  // connections to the other coordinators. It accepts only a server
  // certificate that the CA signed. Ownership and lifetime are as for
  // NewServerSslContext().
  //
  // It does not check the host name of the server: NuRaft uses one context
  // for all peers, so the context cannot know the target. Every cluster
  // process has a certificate of the cluster CA for the names of all cluster
  // services, so a host name check would refuse no cluster process.
  [[nodiscard]] SSL_CTX* NewClientSslContext() const;

 private:
  InternalTls(std::shared_ptr<grpc::experimental::CertificateProviderInterface> provider,
              std::shared_ptr<SslCredentialSource> ssl_source);

  std::shared_ptr<grpc::experimental::CertificateProviderInterface> provider_;
  std::shared_ptr<grpc::ChannelCredentials> channel_credentials_;
  std::shared_ptr<grpc::ServerCredentials> server_credentials_;
  std::shared_ptr<SslCredentialSource> ssl_source_;
};

}  // namespace gvdb::rpc
