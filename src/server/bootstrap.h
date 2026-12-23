// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#pragma once

#include <grpcpp/grpcpp.h>
#include <grpcpp/support/server_interceptor.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "common/logger.h"
#include "config/config.h"
#include "rpc/internal_tls.h"

// The startup and shutdown steps that every server program shares: signal
// handlers, logger, metrics endpoint, gRPC server and the exit code.

namespace gvdb::server {

using InterceptorFactories =
    std::vector<std::unique_ptr<grpc::experimental::ServerInterceptorFactoryInterface>>;

// The flag that SIGINT and SIGTERM set. Background loops stop when it is true.
std::atomic<bool>& ShutdownFlag();

// Makes SIGINT and SIGTERM set ShutdownFlag(). The handler sets only the flag,
// because a signal handler may only do async-signal-safe work.
void InstallSignalHandlers();

// The log level for a level name that Config::Validate accepts. Any other
// name gives INFO.
common::LogLevel ParseLogLevel(const std::string& name);

// Starts the logger with the logging block of the configuration. Without a
// logging.file_path, the log file is <data_dir>/logs/<file_name>. When the
// logger does not start, the function prints a warning to stderr and the
// program continues.
void StartLogging(const config::LoggingConfig& logging, const std::string& data_dir,
                  const std::string& file_name);

// Starts the Prometheus endpoint on all interfaces. When the port is in
// use, the error goes to the log and the program continues.
void StartMetricsServer(int port);

// Insecure credentials when the configuration turns TLS off. TLS credentials
// when it turns TLS on, with client certificates when mutual_tls is true.
// InvalidArgument when TLS is on and the certificate, the key or (for
// mutual_tls) the CA file is not set, cannot be read or is empty.
absl::StatusOr<std::shared_ptr<grpc::ServerCredentials>> MakeServerCredentials(
    const config::TlsConfig& tls);

// The mutual TLS of a cluster process (coordinator, data node, query node or
// proxy) from cluster.internal_tls. A cluster process calls it right after it
// loads the configuration, and stops on an error. INVALID_ARGUMENT with
// "Invalid internal TLS configuration: cluster.internal_tls.<member> ..."
// when a file is not set, cannot be read or is empty.
absl::StatusOr<std::shared_ptr<const rpc::InternalTls>> LoadInternalTls(
    const rpc::InternalTlsFiles& files);

// Starts a gRPC server with the message size and the number of concurrent
// streams in `config`. It listens on `address`, not on the address in
// `config`, because only the single node takes its address from there. The
// server counts each call of the client API in the metrics, after
// `interceptors`.
absl::StatusOr<std::unique_ptr<grpc::Server>> StartGrpcServer(
    const std::string& address, const config::ServerConfig& config,
    const std::vector<grpc::Service*>& services,
    std::shared_ptr<grpc::ServerCredentials> credentials, InterceptorFactories interceptors = {});

// Prints the startup banner to stdout.
void PrintBanner(const std::string& node_name, const std::vector<std::string>& info_lines);

// Blocks until ShutdownFlag() is set. `every_second`, when set, runs once a
// second while the program waits. Prints the shutdown notice at the end.
void WaitForShutdown(const std::function<void()>& every_second = {});

// How long the gRPC server waits for the calls in flight when it stops.
inline constexpr std::chrono::milliseconds kServerShutdownGrace = std::chrono::seconds(10);

// Stops the gRPC server, then the metrics endpoint. The server stops taking
// calls at once, and cancels the calls that still run after `grace`, so a
// client that keeps its call or its connection open cannot block the stop.
void StopServing(grpc::Server& server, std::chrono::milliseconds grace = kServerShutdownGrace);

// The same status with `prefix` before its message.
absl::Status WithPrefix(std::string_view prefix, const absl::Status& status);

// Runs the body of a server program and returns the exit code. When `body`
// returns OK, the function prints the goodbye line and returns 0. When
// `body` returns an error or throws, the function prints the error to
// stderr and returns 1.
int RunMain(const std::function<absl::Status()>& body);

}  // namespace gvdb::server
