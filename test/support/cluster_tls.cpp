// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "support/cluster_tls.h"

#include <openssl/bio.h>
#include <openssl/evp.h>
#include <openssl/obj_mac.h>
#include <openssl/pem.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>

#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <string>

#include "support/temp_dir.h"

namespace gvdb::test {

namespace {

struct KeyDeleter {
  void operator()(EVP_PKEY* key) const { EVP_PKEY_free(key); }
};
using Key = std::unique_ptr<EVP_PKEY, KeyDeleter>;

struct CertDeleter {
  void operator()(X509* cert) const { X509_free(cert); }
};
using Cert = std::unique_ptr<X509, CertDeleter>;

struct BioDeleter {
  void operator()(BIO* bio) const { BIO_free(bio); }
};
using Bio = std::unique_ptr<BIO, BioDeleter>;

void Require(bool ok, const std::string& step) {
  if (!ok) throw std::runtime_error("test certificate: " + step + " failed");
}

// A new P-256 key.
Key NewKey() {
  std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> ctx(
      EVP_PKEY_CTX_new_id(EVP_PKEY_EC, nullptr), &EVP_PKEY_CTX_free);
  Require(ctx != nullptr, "key context");
  Require(EVP_PKEY_keygen_init(ctx.get()) == 1, "key init");
  Require(EVP_PKEY_CTX_set_ec_paramgen_curve_nid(ctx.get(), NID_X9_62_prime256v1) == 1, "curve");
  EVP_PKEY* key = nullptr;
  Require(EVP_PKEY_keygen(ctx.get(), &key) == 1, "key generation");
  return Key(key);
}

void AddExtension(X509* cert, X509* issuer, int nid, const std::string& value) {
  X509V3_CTX ctx;
  X509V3_set_ctx(&ctx, issuer, cert, nullptr, nullptr, 0);
  X509_EXTENSION* extension = X509V3_EXT_nconf_nid(nullptr, &ctx, nid, value.c_str());
  Require(extension != nullptr, "extension " + value);
  const bool added = X509_add_ext(cert, extension, -1) == 1;
  X509_EXTENSION_free(extension);
  Require(added, "adding extension " + value);
}

// A certificate for `key`. A null `issuer` makes a self-signed CA. Otherwise
// `issuer` and `issuer_key` sign a certificate for the test hosts.
Cert NewCert(EVP_PKEY* key, const std::string& common_name, X509* issuer, EVP_PKEY* issuer_key,
             long serial) {
  Cert cert(X509_new());
  X509* x = cert.get();
  Require(x != nullptr, "certificate");
  Require(X509_set_version(x, X509_VERSION_3) == 1, "version");
  Require(ASN1_INTEGER_set(X509_get_serialNumber(x), serial) == 1, "serial");
  Require(X509_gmtime_adj(X509_getm_notBefore(x), -3600) != nullptr, "not before");
  Require(X509_gmtime_adj(X509_getm_notAfter(x), 7L * 24 * 3600) != nullptr, "not after");
  Require(X509_set_pubkey(x, key) == 1, "public key");
  X509_NAME* name = X509_get_subject_name(x);
  Require(X509_NAME_add_entry_by_txt(name, "CN", MBSTRING_ASC,
                                     reinterpret_cast<const unsigned char*>(common_name.c_str()),
                                     -1, -1, 0) == 1,
          "subject");

  const bool is_ca = issuer == nullptr;
  X509* signer = is_ca ? x : issuer;
  Require(X509_set_issuer_name(x, X509_get_subject_name(signer)) == 1, "issuer");
  if (is_ca) {
    AddExtension(x, signer, NID_basic_constraints, "critical,CA:TRUE");
    AddExtension(x, signer, NID_key_usage, "critical,keyCertSign,cRLSign");
  } else {
    AddExtension(x, signer, NID_basic_constraints, "critical,CA:FALSE");
    AddExtension(x, signer, NID_key_usage, "critical,digitalSignature,keyEncipherment");
    AddExtension(x, signer, NID_ext_key_usage, "serverAuth,clientAuth");
    AddExtension(x, signer, NID_subject_alt_name, "DNS:localhost,IP:127.0.0.1,IP:::1");
  }
  AddExtension(x, signer, NID_subject_key_identifier, "hash");
  if (!is_ca) AddExtension(x, signer, NID_authority_key_identifier, "keyid:always");
  Require(X509_sign(x, is_ca ? key : issuer_key, EVP_sha256()) > 0, "signature");
  return cert;
}

std::string ReadBio(BIO* bio) {
  char* data = nullptr;
  const long length = BIO_get_mem_data(bio, &data);
  Require(length > 0 && data != nullptr, "PEM buffer");
  return {data, static_cast<size_t>(length)};
}

std::string CertPem(X509* cert) {
  Bio bio(BIO_new(BIO_s_mem()));
  Require(bio && PEM_write_bio_X509(bio.get(), cert) == 1, "certificate PEM");
  return ReadBio(bio.get());
}

std::string KeyPem(EVP_PKEY* key) {
  Bio bio(BIO_new(BIO_s_mem()));
  Require(
      bio && PEM_write_bio_PrivateKey(bio.get(), key, nullptr, nullptr, 0, nullptr, nullptr) == 1,
      "key PEM");
  return ReadBio(bio.get());
}

void WriteFile(const std::filesystem::path& path, const std::string& text) {
  std::ofstream out(path, std::ios::binary);
  out << text;
  Require(out.good(), "writing " + path.string());
}

// Generates a CA and a certificate that it signs, into a new folder.
rpc::InternalTlsFiles GenerateCluster(const std::string& name, const ScopedTempDir& dir) {
  Key ca_key = NewKey();
  Cert ca = NewCert(ca_key.get(), name + " test CA", nullptr, nullptr, 1);
  Key key = NewKey();
  Cert cert = NewCert(key.get(), name + " test process", ca.get(), ca_key.get(), 2);

  rpc::InternalTlsFiles files{.ca_cert_path = (dir / (name + "-ca.crt")).string(),
                              .cert_path = (dir / (name + "-tls.crt")).string(),
                              .key_path = (dir / (name + "-tls.key")).string()};
  WriteFile(files.ca_cert_path, CertPem(ca.get()));
  WriteFile(files.cert_path, CertPem(cert.get()));
  WriteFile(files.key_path, KeyPem(key.get()));
  return files;
}

// The folder of both clusters. A function-local static object, so its
// destructor removes the folder when the process exits.
const ScopedTempDir& CertificateDir() {
  static const ScopedTempDir dir("gvdb_test_tls");
  return dir;
}

}  // namespace

const rpc::InternalTlsFiles& ClusterTlsFiles() {
  static const rpc::InternalTlsFiles files = GenerateCluster("cluster", CertificateDir());
  return files;
}

std::shared_ptr<const rpc::InternalTls> ClusterTls() {
  static const std::shared_ptr<const rpc::InternalTls> tls = [] {
    auto created = rpc::InternalTls::Create(ClusterTlsFiles());
    Require(created.ok(), "loading the test cluster certificate");
    return *created;
  }();
  return tls;
}

const rpc::InternalTlsFiles& ForeignClusterTlsFiles() {
  static const rpc::InternalTlsFiles files = GenerateCluster("foreign", CertificateDir());
  return files;
}

}  // namespace gvdb::test
