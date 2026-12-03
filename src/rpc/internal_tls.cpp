// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "rpc/internal_tls.h"

#include <grpcpp/security/tls_certificate_provider.h>
#include <grpcpp/security/tls_credentials_options.h>

#include <algorithm>
#include <utility>

#include "core/status.h"
#include "rpc/tls_files.h"

namespace gvdb::rpc {

absl::StatusOr<std::shared_ptr<const InternalTls>> InternalTls::Create(
    const InternalTlsFiles& files, std::chrono::seconds refresh) {
  // The provider reads the files on its own thread and only logs a file it
  // cannot read. So read each one here first: a process with a missing or
  // empty file stops at start-up instead of failing every handshake.
  RETURN_IF_ERROR(ReadTlsFile("ca_cert_path", files.ca_cert_path).status());
  RETURN_IF_ERROR(ReadTlsFile("cert_path", files.cert_path).status());
  RETURN_IF_ERROR(ReadTlsFile("key_path", files.key_path).status());

  auto provider = std::make_shared<grpc::experimental::FileWatcherCertificateProvider>(
      files.key_path, files.cert_path, files.ca_cert_path,
      static_cast<unsigned int>(std::max<std::chrono::seconds::rep>(1, refresh.count())));
  return std::shared_ptr<const InternalTls>(new InternalTls(std::move(provider)));
}

InternalTls::InternalTls(std::shared_ptr<grpc::experimental::CertificateProviderInterface> provider)
    : provider_(std::move(provider)) {
  // Without a certificate verifier, the client credentials use the host name
  // verifier of gRPC: the server certificate must be valid for the target.
  grpc::experimental::TlsChannelCredentialsOptions channel_options;
  channel_options.set_certificate_provider(provider_);
  channel_options.watch_root_certs();
  channel_options.watch_identity_key_cert_pairs();
  channel_credentials_ = grpc::experimental::TlsCredentials(channel_options);

  grpc::experimental::TlsServerCredentialsOptions server_options(provider_);
  server_options.watch_root_certs();
  server_options.watch_identity_key_cert_pairs();
  server_options.set_cert_request_type(GRPC_SSL_REQUEST_AND_REQUIRE_CLIENT_CERTIFICATE_AND_VERIFY);
  server_credentials_ = grpc::experimental::TlsServerCredentials(server_options);
}

std::shared_ptr<grpc::ServerCredentials> InternalTls::ServerCredentials() const {
  return server_credentials_;
}

std::shared_ptr<grpc::Channel> InternalTls::MakeChannel(const std::string& target) const {
  return grpc::CreateChannel(target, channel_credentials_);
}

std::shared_ptr<grpc::Channel> InternalTls::MakeChannel(const std::string& target,
                                                        const grpc::ChannelArguments& args) const {
  return grpc::CreateCustomChannel(target, channel_credentials_, args);
}

}  // namespace gvdb::rpc
