// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include "common/logger.h"

#include <cstdlib>
#include <memory>
#include <mutex>

#include "spdlog/async.h"
#include "spdlog/sinks/basic_file_sink.h"
#include "spdlog/sinks/rotating_file_sink.h"
#include "spdlog/sinks/stdout_color_sinks.h"
#include "spdlog/spdlog.h"

namespace gvdb::common {

// ============================================================================
// Static members
// ============================================================================
std::unique_ptr<Logger> Logger::instance_ = nullptr;

// ============================================================================
// Helper: Convert LogLevel to spdlog::level
// ============================================================================
static spdlog::level::level_enum ToSpdlogLevel(LogLevel level) {
  switch (level) {
    case LogLevel::TRACE:
      return spdlog::level::trace;
    case LogLevel::DEBUG:
      return spdlog::level::debug;
    case LogLevel::INFO:
      return spdlog::level::info;
    case LogLevel::WARN:
      return spdlog::level::warn;
    case LogLevel::ERROR:
      return spdlog::level::err;
    case LogLevel::CRITICAL:
      return spdlog::level::critical;
  }
  return spdlog::level::info;
}

// ============================================================================
// Logger implementation
// ============================================================================

Logger::Logger() : logger_(nullptr) {}

Logger::~Logger() {
  if (logger_) {
    logger_->flush();
  }
}

absl::Status Logger::Initialize(const LogConfig& config) {
  static std::mutex init_mutex;
  std::scoped_lock lock(init_mutex);

  if (instance_ != nullptr) {
    return absl::AlreadyExistsError("Logger already initialized");
  }

  if (!config.IsValid()) {
    return absl::InvalidArgumentError("Invalid logger configuration");
  }

  instance_ = std::unique_ptr<Logger>(new Logger());

  try {
    std::vector<spdlog::sink_ptr> sinks;

    // Console sink (if enabled)
    if (config.console_enabled) {
      auto console_sink = std::make_shared<spdlog::sinks::stdout_color_sink_mt>();
      console_sink->set_level(ToSpdlogLevel(config.level));
      console_sink->set_pattern(config.pattern);
      sinks.push_back(console_sink);
    }

    // File sink with rotation (if enabled)
    if (config.file_enabled) {
      auto file_sink = std::make_shared<spdlog::sinks::rotating_file_sink_mt>(
          config.file_path, config.max_file_size, config.max_files);
      file_sink->set_level(ToSpdlogLevel(config.level));
      file_sink->set_pattern(config.pattern);
      sinks.push_back(file_sink);
    }

    // Create logger (async or sync)
    if (config.async) {
      instance_->thread_pool_ =
          std::make_shared<spdlog::details::thread_pool>(config.async_queue_size, 1);
      instance_->logger_ = std::make_shared<spdlog::async_logger>(
          "gvdb", sinks.begin(), sinks.end(), instance_->thread_pool_,
          spdlog::async_overflow_policy::block);
    } else {
      instance_->logger_ = std::make_shared<spdlog::logger>("gvdb", sinks.begin(), sinks.end());
    }

    instance_->logger_->set_level(ToSpdlogLevel(config.level));
    instance_->logger_->flush_on(spdlog::level::err);

    // Register as default logger
    spdlog::set_default_logger(instance_->logger_);

  } catch (const spdlog::spdlog_ex& ex) {
    instance_.reset();
    return absl::InternalError(std::string("Failed to initialize logger: ") + ex.what());
  }

  // The sinks use static objects of spdlog, such as the console mutex, that
  // the program destroys at exit in an order that it does not control. A
  // function that std::atexit registers now runs before the destructors of
  // the static objects that exist already, so the last flush finds them.
  static std::once_flag shutdown_at_exit;
  std::call_once(shutdown_at_exit, [] { std::atexit(&Logger::Shutdown); });

  return absl::OkStatus();
}

Logger& Logger::Instance() {
  if (instance_ == nullptr) {
    // Auto-initialize with default config if not explicitly initialized
    LogConfig default_config;
    default_config.console_enabled = true;
    default_config.file_enabled = false;
    default_config.level = LogLevel::INFO;
    auto status = Initialize(default_config);
    (void)status;  // Ignore status for default initialization
  }
  return *instance_;
}

void Logger::Flush() {
  if (logger_) {
    logger_->flush();
  }
}

void Logger::Shutdown() {
  // The registry of spdlog holds the logger as its default logger. Clear
  // the registry first, while the thread pool of the logger is alive.
  spdlog::shutdown();
  if (instance_) {
    instance_->Flush();
    instance_.reset();
  }
}

// ============================================================================
// Template method implementations (header-only)
// ============================================================================
// Note: Template methods are implemented inline in the header file
// to avoid explicit instantiation issues

}  // namespace gvdb::common
