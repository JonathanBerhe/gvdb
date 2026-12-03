// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0
//
// The cluster certificate of a test process. The tests run the cluster
// processes with mutual TLS, like a real cluster, so each test process
// generates a CA and a certificate at the first use. The certificate is
// valid for localhost, 127.0.0.1 and ::1, for server auth and client auth.
// Nothing is checked in, and nothing expires during a test run.

#pragma once

#include <grpcpp/grpcpp.h>

#include <memory>

#include "rpc/internal_tls.h"

namespace gvdb::test {

// The files of the test cluster certificate. They live in a temporary
// folder that the process removes when it exits.
const rpc::InternalTlsFiles& ClusterTlsFiles();

// The mutual TLS of the test cluster, over ClusterTlsFiles().
std::shared_ptr<const rpc::InternalTls> ClusterTls();

// The files of another cluster, with its own CA and a certificate for the
// same host names. The test cluster refuses this certificate.
const rpc::InternalTlsFiles& ForeignClusterTlsFiles();

}  // namespace gvdb::test
