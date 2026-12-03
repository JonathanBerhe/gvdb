// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// MakeServerCredentials: TLS turns on only with every file it needs, and
// never falls back to plaintext.

#include <doctest/doctest.h>

#include <fstream>
#include <string>

#include "config/config.h"
#include "server/bootstrap.h"
#include "support/temp_dir.h"

namespace gvdb::server {
namespace {

TEST_CASE("MakeServerCredentials refuses a TLS setting with a missing file") {
  gvdb::test::ScopedTempDir dir("gvdb_server_tls");
  const auto write = [&](const std::string& name, const std::string& text) {
    const auto path = (dir.path() / name).string();
    std::ofstream(path) << text;
    return path;
  };
  // gRPC parses the PEM text only when a connection starts, so any text
  // stands for a certificate here.
  const std::string cert = write("server.crt", "certificate");
  const std::string key = write("server.key", "key");
  const std::string ca = write("ca.crt", "ca");
  const std::string empty = write("empty.crt", "");
  const std::string missing = (dir.path() / "missing.crt").string();

  struct Row {
    const char* name;
    config::TlsConfig tls;
    bool ok;
  };
  const Row rows[] = {
      {"TLS off", {.enabled = false}, true},
      {"TLS on with a certificate and a key",
       {.enabled = true, .cert_path = cert, .key_path = key},
       true},
      {"mutual TLS with a CA",
       {.enabled = true,
        .cert_path = cert,
        .key_path = key,
        .ca_cert_path = ca,
        .mutual_tls = true},
       true},
      {"TLS on without paths", {.enabled = true}, false},
      {"a certificate file that does not exist",
       {.enabled = true, .cert_path = missing, .key_path = key},
       false},
      {"an empty key file", {.enabled = true, .cert_path = cert, .key_path = empty}, false},
      {"mutual TLS without a CA",
       {.enabled = true, .cert_path = cert, .key_path = key, .mutual_tls = true},
       false},
      {"mutual TLS with a CA file that does not exist",
       {.enabled = true,
        .cert_path = cert,
        .key_path = key,
        .ca_cert_path = missing,
        .mutual_tls = true},
       false},
  };
  for (const Row& row : rows) {
    const std::string name = row.name;
    CAPTURE(name);
    auto credentials = MakeServerCredentials(row.tls);
    CHECK_EQ(credentials.ok(), row.ok);
    if (row.ok) {
      CHECK(*credentials != nullptr);
    } else {
      CHECK_EQ(credentials.status().code(), absl::StatusCode::kInvalidArgument);
    }
  }
}

}  // namespace
}  // namespace gvdb::server
