// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "server/bootstrap.h"

#include <csignal>

#include <chrono>
#include <exception>
#include <iostream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

#include "absl/strings/str_cat.h"
#include "common/file_util.h"
#include "common/metrics.h"
#include "core/status.h"
#include "rpc/interceptors/metrics_interceptor.h"
#include "rpc/tls_files.h"

namespace gvdb::server {

namespace {

// A signal handler may only do async-signal-safe work. A store to a
// lock-free atomic is safe, a write to std::cout is not.
std::atomic<bool> g_shutdown{false};
static_assert(std::atomic<bool>::is_always_lock_free);

void SignalHandler(int signal) {
  if (signal == SIGINT || signal == SIGTERM) {
    g_shutdown.store(true);
  }
}

// The PEM text of the TLS file that `field` of the configuration names. A
// field that is not set, a file that cannot be read and an empty file are
// errors.
absl::StatusOr<std::string> ReadTlsFile(std::string_view field, const std::string& path) {
  return rpc::ReadTlsFile(absl::StrCat("server.tls.", field), path);
}

}  // namespace

std::atomic<bool>& ShutdownFlag() { return g_shutdown; }

void InstallSignalHandlers() {
  signal(SIGINT, SignalHandler);
  signal(SIGTERM, SignalHandler);
}

common::LogLevel ParseLogLevel(const std::string& name) {
  if (name == "trace") return common::LogLevel::TRACE;
  if (name == "debug") return common::LogLevel::DEBUG;
  if (name == "warn") return common::LogLevel::WARN;
  if (name == "error") return common::LogLevel::ERROR;
  return common::LogLevel::INFO;
}

void StartLogging(const config::LoggingConfig& logging, const std::string& data_dir,
                  const std::string& file_name) {
  common::LogConfig log_config;
  log_config.level = ParseLogLevel(logging.level);
  log_config.console_enabled = logging.console_enabled;
  log_config.file_enabled = logging.file_enabled;
  log_config.file_path =
      logging.file_path.empty() ? data_dir + "/logs/" + file_name : logging.file_path;
  log_config.max_file_size = logging.max_file_size_mb * 1024 * 1024;
  log_config.max_files = logging.max_files;

  auto status = common::Logger::Initialize(log_config);
  if (!status.ok()) {
    std::cerr << "Warning: Failed to initialize logger: " << status.message() << std::endl;
  }
}

void StartMetricsServer(int port) { common::MetricsRegistry::Instance().StartMetricsServer(port); }

absl::StatusOr<std::shared_ptr<grpc::ServerCredentials>> MakeServerCredentials(
    const config::TlsConfig& tls) {
  if (!tls.enabled) return grpc::InsecureServerCredentials();

  ASSIGN_OR_RETURN(std::string cert, ReadTlsFile("cert_path", tls.cert_path));
  ASSIGN_OR_RETURN(std::string key, ReadTlsFile("key_path", tls.key_path));
  grpc::SslServerCredentialsOptions ssl_opts;
  ssl_opts.pem_key_cert_pairs.push_back({std::move(key), std::move(cert)});

  if (tls.mutual_tls) {
    ASSIGN_OR_RETURN(ssl_opts.pem_root_certs, ReadTlsFile("ca_cert_path", tls.ca_cert_path));
    ssl_opts.client_certificate_request =
        GRPC_SSL_REQUEST_AND_REQUIRE_CLIENT_CERTIFICATE_AND_VERIFY;
  }

  common::Logger::Instance().Info("gRPC server using TLS (mutual_tls={})", tls.mutual_tls);
  return grpc::SslServerCredentials(ssl_opts);
}

absl::StatusOr<std::shared_ptr<const rpc::InternalTls>> LoadInternalTls(
    const rpc::InternalTlsFiles& files) {
  auto tls = rpc::InternalTls::Create(files);
  if (!tls.ok()) {
    return WithPrefix("Invalid internal TLS configuration: cluster.internal_tls.", tls.status());
  }
  common::Logger::Instance().Info("Internal traffic uses mutual TLS (CA {}, certificate {})",
                                  files.ca_cert_path, files.cert_path);
  return tls;
}

absl::StatusOr<std::unique_ptr<grpc::Server>> StartGrpcServer(
    const std::string& address, const config::ServerConfig& config,
    const std::vector<grpc::Service*>& services,
    std::shared_ptr<grpc::ServerCredentials> credentials, InterceptorFactories interceptors) {
  grpc::ServerBuilder builder;
  builder.AddListeningPort(address, std::move(credentials));
  for (auto* service : services) {
    builder.RegisterService(service);
  }
  const int max_message_bytes = config.max_message_size_mb * 1024 * 1024;
  builder.SetMaxReceiveMessageSize(max_message_bytes);
  builder.SetMaxSendMessageSize(max_message_bytes);
  builder.AddChannelArgument(GRPC_ARG_MAX_CONCURRENT_STREAMS, config.max_concurrent_streams);
  interceptors.push_back(std::make_unique<rpc::MetricsInterceptorFactory>());
  builder.experimental().SetInterceptorCreators(std::move(interceptors));

  auto server = builder.BuildAndStart();
  if (!server) {
    return absl::UnavailableError(absl::StrCat("Failed to start gRPC server on ", address));
  }
  return server;
}

void PrintBanner(const std::string& node_name, const std::vector<std::string>& info_lines) {
  std::cout << "\n========================================" << std::endl;
  std::cout << node_name << " Started" << std::endl;
  std::cout << "========================================" << std::endl;
  for (const auto& line : info_lines) {
    std::cout << line << std::endl;
  }
  std::cout << "\nPress Ctrl+C to shutdown..." << std::endl;
  std::cout << "========================================\n" << std::endl;
}

void WaitForShutdown(const std::function<void()>& every_second) {
  while (!g_shutdown.load()) {
    std::this_thread::sleep_for(std::chrono::seconds(1));
    if (every_second) every_second();
  }
  std::cout << "\nReceived a shutdown signal. Shutting down gracefully..." << std::endl;
}

void StopServing(grpc::Server& server, std::chrono::milliseconds grace) {
  server.Shutdown(std::chrono::system_clock::now() + grace);
  common::MetricsRegistry::Instance().StopMetricsServer();
}

absl::Status WithPrefix(std::string_view prefix, const absl::Status& status) {
  return absl::Status(status.code(), absl::StrCat(prefix, status.message()));
}

int RunMain(const std::function<absl::Status()>& body) {
  try {
    auto status = body();
    if (!status.ok()) {
      std::cerr << status.message() << std::endl;
      return 1;
    }
    std::cout << "Shutdown complete. Goodbye!" << std::endl;
    return 0;
  } catch (const std::exception& e) {
    std::cerr << "Fatal error: " << e.what() << std::endl;
    return 1;
  }
}

}  // namespace gvdb::server
