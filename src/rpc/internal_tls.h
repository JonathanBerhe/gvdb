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

namespace gvdb::rpc {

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
// signed. A client also makes sure that the server certificate is valid for
// the host name of its target.
//
// Every internal listener and every internal channel gets its credentials
// here. tools/check_layers.py fails when other code creates gRPC credentials
// or a channel. src/server/bootstrap.cpp creates the credentials of the
// listeners that clients connect to.
//
// One certificate provider watches the three files. When cert-manager renews
// the certificate, new connections use the new files without a restart.
class InternalTls {
 public:
  // How often the provider reads the files again.
  static constexpr std::chrono::seconds kRefreshInterval{60};

  // INVALID_ARGUMENT when a path is not set, or names a file that cannot be
  // read or is empty. The message starts with the name of the member, for
  // example "cert_path is not set". Tests pass a shorter `refresh`.
  static absl::StatusOr<std::shared_ptr<const InternalTls>> Create(
      const InternalTlsFiles& files, std::chrono::seconds refresh = kRefreshInterval);

  // Server credentials that require a client certificate signed by the CA.
  [[nodiscard]] std::shared_ptr<grpc::ServerCredentials> ServerCredentials() const;

  // The channel to another GVDB process at `target`.
  [[nodiscard]] std::shared_ptr<grpc::Channel> MakeChannel(const std::string& target) const;

  // Like MakeChannel(target), with channel arguments, for example the DNS
  // arguments of BuildDnsChannelArgs().
  [[nodiscard]] std::shared_ptr<grpc::Channel> MakeChannel(
      const std::string& target, const grpc::ChannelArguments& args) const;

 private:
  explicit InternalTls(std::shared_ptr<grpc::experimental::CertificateProviderInterface> provider);

  std::shared_ptr<grpc::experimental::CertificateProviderInterface> provider_;
  std::shared_ptr<grpc::ChannelCredentials> channel_credentials_;
  std::shared_ptr<grpc::ServerCredentials> server_credentials_;
};

}  // namespace gvdb::rpc
