// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "rpc/internal_tls.h"

#include <grpcpp/security/tls_certificate_provider.h>
#include <grpcpp/security/tls_credentials_options.h>
#include <openssl/bio.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>

#include <algorithm>
#include <mutex>
#include <string_view>
#include <utility>

#include "absl/strings/str_cat.h"
#include "common/logger.h"
#include "core/status.h"
#include "rpc/message_limits.h"
#include "rpc/tls_files.h"

namespace gvdb::rpc {

namespace {

struct BioFree {
  void operator()(BIO* bio) const { BIO_free(bio); }
};
struct X509Free {
  void operator()(X509* cert) const { X509_free(cert); }
};
struct X509StackFree {
  void operator()(STACK_OF(X509) * certs) const { sk_X509_pop_free(certs, X509_free); }
};
struct KeyFree {
  void operator()(EVP_PKEY* key) const { EVP_PKEY_free(key); }
};
using BioPtr = std::unique_ptr<BIO, BioFree>;
using X509Ptr = std::unique_ptr<X509, X509Free>;
using X509StackPtr = std::unique_ptr<STACK_OF(X509), X509StackFree>;
using KeyPtr = std::unique_ptr<EVP_PKEY, KeyFree>;

BioPtr ReadOnlyBio(const std::string& pem) {
  return BioPtr(BIO_new_mem_buf(pem.data(), static_cast<int>(pem.size())));
}

// Every certificate in `pem`, in file order.
absl::StatusOr<X509StackPtr> ParseCertificates(std::string_view setting, const std::string& path,
                                               const std::string& pem) {
  auto bio = ReadOnlyBio(pem);
  X509StackPtr certs(sk_X509_new_null());
  if (!bio || !certs) return absl::ResourceExhaustedError("Out of memory for a certificate");
  while (X509* cert = PEM_read_bio_X509(bio.get(), nullptr, nullptr, nullptr)) {
    if (sk_X509_push(certs.get(), cert) == 0) {
      X509_free(cert);
      return absl::ResourceExhaustedError("Out of memory for a certificate");
    }
  }
  // The loop ends when no PEM block is left, which leaves an error.
  ERR_clear_error();
  if (sk_X509_num(certs.get()) == 0) {
    return absl::InvalidArgumentError(
        absl::StrCat(setting, " (", path, ") holds no PEM certificate"));
  }
  return certs;
}

absl::StatusOr<KeyPtr> ParseKey(const std::string& path, const std::string& pem) {
  auto bio = ReadOnlyBio(pem);
  if (!bio) return absl::ResourceExhaustedError("Out of memory for a private key");
  KeyPtr key(PEM_read_bio_PrivateKey(bio.get(), nullptr, nullptr, nullptr));
  ERR_clear_error();
  if (!key) {
    return absl::InvalidArgumentError(
        absl::StrCat("key_path (", path, ") holds no PEM private key"));
  }
  return key;
}

// The three files, parsed for the OpenSSL API.
struct SslCredentials {
  X509StackPtr roots;    // The certificates of ca_cert_path.
  X509Ptr certificate;   // The first certificate of cert_path: this process.
  X509StackPtr issuers;  // The other certificates of cert_path.
  KeyPtr key;
};

absl::StatusOr<std::shared_ptr<const SslCredentials>> LoadSslCredentials(
    const InternalTlsFiles& files) {
  ASSIGN_OR_RETURN(const std::string roots_pem, ReadTlsFile("ca_cert_path", files.ca_cert_path));
  ASSIGN_OR_RETURN(const std::string chain_pem, ReadTlsFile("cert_path", files.cert_path));
  ASSIGN_OR_RETURN(const std::string key_pem, ReadTlsFile("key_path", files.key_path));
  auto credentials = std::make_shared<SslCredentials>();
  ASSIGN_OR_RETURN(credentials->roots,
                   ParseCertificates("ca_cert_path", files.ca_cert_path, roots_pem));
  ASSIGN_OR_RETURN(credentials->issuers,
                   ParseCertificates("cert_path", files.cert_path, chain_pem));
  credentials->certificate.reset(sk_X509_shift(credentials->issuers.get()));
  ASSIGN_OR_RETURN(credentials->key, ParseKey(files.key_path, key_pem));
  if (X509_check_private_key(credentials->certificate.get(), credentials->key.get()) != 1) {
    ERR_clear_error();
    return absl::InvalidArgumentError(absl::StrCat("key_path (", files.key_path,
                                                   ") does not belong to the certificate in ",
                                                   "cert_path (", files.cert_path, ")"));
  }
  return std::shared_ptr<const SslCredentials>(std::move(credentials));
}

}  // namespace

// The current SslCredentials. It reads the files again when a TLS handshake
// asks for them after the refresh interval. When the files cannot be read or
// parsed, it keeps the previous credentials and logs the error.
class SslCredentialSource {
 public:
  SslCredentialSource(InternalTlsFiles files, std::chrono::seconds refresh,
                      std::shared_ptr<const SslCredentials> credentials)
      : files_(std::move(files)),
        refresh_(refresh),
        credentials_(std::move(credentials)),
        loaded_at_(std::chrono::steady_clock::now()) {}

  std::shared_ptr<const SslCredentials> Current() {
    std::scoped_lock lock(mutex_);
    const auto now = std::chrono::steady_clock::now();
    if (now - loaded_at_ >= refresh_) {
      loaded_at_ = now;
      auto loaded = LoadSslCredentials(files_);
      if (loaded.ok()) {
        credentials_ = std::move(*loaded);
      } else {
        common::Logger::Instance().Error(
            "Internal TLS keeps the previous certificate for connections without gRPC: {}",
            loaded.status().message());
      }
    }
    return credentials_;
  }

 private:
  const InternalTlsFiles files_;
  const std::chrono::seconds refresh_;
  std::mutex mutex_;
  std::shared_ptr<const SslCredentials> credentials_;
  std::chrono::steady_clock::time_point loaded_at_;
};

namespace {

// SSL_CTX_set_cert_cb: each handshake shows the current certificate of this
// process. 1 on success, 0 on an error.
int UseCurrentCertificate(SSL* ssl, void* source) {
  const auto credentials = static_cast<SslCredentialSource*>(source)->Current();
  return SSL_use_certificate(ssl, credentials->certificate.get()) == 1 &&
                 SSL_use_PrivateKey(ssl, credentials->key.get()) == 1 &&
                 SSL_set1_chain(ssl, credentials->issuers.get()) == 1
             ? 1
             : 0;
}

// SSL_CTX_set_cert_verify_callback: verifies the certificate chain of the
// peer against the current CA, in place of the trust store of the context.
// 1 when the chain is valid.
int VerifyWithCurrentCa(X509_STORE_CTX* store_ctx, void* source) {
  // `credentials` keeps the CA alive until the verification ends.
  const auto credentials = static_cast<SslCredentialSource*>(source)->Current();
  X509_STORE_CTX_set0_trusted_stack(store_ctx, credentials->roots.get());
  return X509_verify_cert(store_ctx);
}

SSL_CTX* NewSslContext(SslCredentialSource* source, int verify_mode) {
  SSL_CTX* context = SSL_CTX_new(TLS_method());
  if (context == nullptr) return nullptr;
  SSL_CTX_set_min_proto_version(context, TLS1_2_VERSION);
  SSL_CTX_set_verify(context, verify_mode, nullptr);
  SSL_CTX_set_cert_cb(context, &UseCurrentCertificate, source);
  SSL_CTX_set_cert_verify_callback(context, &VerifyWithCurrentCa, source);
  return context;
}

}  // namespace

absl::StatusOr<std::shared_ptr<const InternalTls>> InternalTls::Create(
    const InternalTlsFiles& files, std::chrono::seconds refresh) {
  // The gRPC provider reads the files on its own thread and only logs a file
  // that it cannot read. So read and parse them here first: a process with a
  // missing, empty or wrong file stops at start-up instead of failing every
  // handshake.
  ASSIGN_OR_RETURN(auto credentials, LoadSslCredentials(files));
  auto ssl_source = std::make_shared<SslCredentialSource>(files, refresh, std::move(credentials));

  auto provider = std::make_shared<grpc::experimental::FileWatcherCertificateProvider>(
      files.key_path, files.cert_path, files.ca_cert_path,
      static_cast<unsigned int>(std::max<std::chrono::seconds::rep>(1, refresh.count())));
  return std::shared_ptr<const InternalTls>(
      new InternalTls(std::move(provider), std::move(ssl_source)));
}

InternalTls::InternalTls(std::shared_ptr<grpc::experimental::CertificateProviderInterface> provider,
                         std::shared_ptr<SslCredentialSource> ssl_source)
    : provider_(std::move(provider)), ssl_source_(std::move(ssl_source)) {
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

InternalTls::~InternalTls() = default;

std::shared_ptr<grpc::ServerCredentials> InternalTls::ServerCredentials() const {
  return server_credentials_;
}

std::shared_ptr<grpc::Channel> InternalTls::MakeChannel(const std::string& target) const {
  return MakeChannel(target, grpc::ChannelArguments());
}

std::shared_ptr<grpc::Channel> InternalTls::MakeChannel(const std::string& target,
                                                        const grpc::ChannelArguments& args) const {
  grpc::ChannelArguments channel_args(args);
  channel_args.SetMaxReceiveMessageSize(kMaxMessageBytes);
  return grpc::CreateCustomChannel(target, channel_credentials_, channel_args);
}

SSL_CTX* InternalTls::NewServerSslContext() const {
  return NewSslContext(ssl_source_.get(), SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT);
}

SSL_CTX* InternalTls::NewClientSslContext() const {
  return NewSslContext(ssl_source_.get(), SSL_VERIFY_PEER);
}

}  // namespace gvdb::rpc
