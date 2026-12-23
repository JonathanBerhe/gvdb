// Copyright 2026 jonathanberhe
// Licensed under the Apache License, Version 2.0

#include <doctest/doctest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "common/collection_gauges.h"
#include "common/file_util.h"
#include "common/logger.h"
#include "common/random.h"
#include "common/stop_wait.h"
#include "common/thread_pool.h"
#include "common/timer.h"
#include "support/temp_dir.h"
#include "support/wait.h"

namespace {

namespace fs = std::filesystem;

}  // namespace

namespace gvdb::common::test {
namespace {

// A loop that waits for its next round wakes up within one step after the
// shutdown flag is set, instead of after its whole interval.
TEST_CASE("SleepUnlessStopped returns soon after the flag is set") {
  std::atomic<bool> stop{false};
  std::thread setter([&stop] {
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    stop = true;
  });
  const auto start = std::chrono::steady_clock::now();
  CHECK(SleepUnlessStopped(stop, std::chrono::seconds(30)));
  const auto waited = std::chrono::steady_clock::now() - start;
  setter.join();
  CHECK(waited < std::chrono::seconds(2));
}

TEST_CASE("SleepUnlessStopped sleeps the whole duration when the flag stays false") {
  std::atomic<bool> stop{false};
  const auto start = std::chrono::steady_clock::now();
  CHECK_FALSE(SleepUnlessStopped(stop, std::chrono::milliseconds(250)));
  CHECK(std::chrono::steady_clock::now() - start >= std::chrono::milliseconds(250));
}

// ============================================================================
// Logger Tests
// ============================================================================

class LoggerTest {
 public:
  LoggerTest() {
    // Clean up any existing logger
    Logger::Shutdown();
  }

  ~LoggerTest() { Logger::Shutdown(); }

  // Log files go to a folder that no other test or test process uses. It is
  // removed after the destructor has shut the logger down.
  gvdb::test::ScopedTempDir log_dir_{"gvdb_test_logs"};
};

TEST_CASE_FIXTURE(LoggerTest, "InitializeWithFileLogging") {
  LogConfig config;
  config.console_enabled = false;
  config.file_enabled = true;
  config.file_path = (log_dir_ / "test.log").string();
  config.level = LogLevel::DEBUG;

  auto status = Logger::Initialize(config);
  CHECK_MESSAGE(status.ok(), status.message());

  Logger::Instance().Info("Test info message");
  Logger::Instance().Debug("Test debug message");

  Logger::Instance().Flush();

  // Verify log file was created
  CHECK(fs::exists(config.file_path));
}

TEST_CASE_FIXTURE(LoggerTest, "DoubleInitializeFails") {
  LogConfig config;
  config.console_enabled = true;
  config.file_enabled = false;

  auto status1 = Logger::Initialize(config);
  CHECK(status1.ok());

  auto status2 = Logger::Initialize(config);
  CHECK_FALSE(status2.ok());
  CHECK_EQ(status2.code(), absl::StatusCode::kAlreadyExists);
}

TEST_CASE_FIXTURE(LoggerTest, "InvalidConfigFails") {
  LogConfig config;
  config.max_file_size = 0;  // Invalid

  auto status = Logger::Initialize(config);
  CHECK_FALSE(status.ok());
  CHECK_EQ(status.code(), absl::StatusCode::kInvalidArgument);
}

TEST_CASE_FIXTURE(LoggerTest, "SetLogLevel") {
  LogConfig config;
  config.console_enabled = false;
  config.file_enabled = true;
  config.file_path = (log_dir_ / "level_test.log").string();
  config.level = LogLevel::WARN;

  auto status = Logger::Initialize(config);
  REQUIRE(status.ok());

  Logger::Instance().Debug("Should not appear");
  Logger::Instance().Info("Should not appear");
  Logger::Instance().Warn("Should appear");
  Logger::Instance().Error("Should appear");

  Logger::Instance().Flush();

  // Ensure logger is fully shut down and flushed before reading file
  Logger::Shutdown();

  // Read log file and verify only WARN and ERROR messages are present
  std::ifstream log_file(config.file_path);
  std::string content((std::istreambuf_iterator<char>(log_file)), std::istreambuf_iterator<char>());

  CHECK_EQ(content.find("Should not appear"), std::string::npos);
  CHECK_NE(content.find("Should appear"), std::string::npos);
}

TEST_CASE_FIXTURE(LoggerTest, "LogWithParameters") {
  LogConfig config;
  config.console_enabled = true;
  config.file_enabled = false;
  config.level = LogLevel::INFO;

  auto status = Logger::Initialize(config);
  REQUIRE(status.ok());

  Logger::Instance().Info("Test with int: {}", 42);
  Logger::Instance().Info("Test with string: {}", "hello");
  Logger::Instance().Info("Test with multiple: {} {} {}", 1, "two", 3.14);

  Logger::Instance().Flush();
}

// ============================================================================
// ThreadPool Tests
// ============================================================================

TEST_CASE("ThreadPoolTest - CreateWithDefaultThreads") {
  ThreadPool pool;
  CHECK_GT(pool.size(), 0);
}

TEST_CASE("ThreadPoolTest - EnqueueSimpleTask") {
  ThreadPool pool(2);

  std::atomic<int> counter{0};

  auto future = pool.Enqueue([&counter] {
    counter.fetch_add(1);
    return 42;
  });

  CHECK_EQ(future.get(), 42);
  CHECK_EQ(counter.load(), 1);
}

TEST_CASE("ThreadPoolTest - EnqueueMultipleTasks") {
  ThreadPool pool(4);

  std::atomic<int> counter{0};
  std::vector<std::future<int>> futures;

  futures.reserve(100);
  for (int i = 0; i < 100; ++i) {
    futures.push_back(pool.Enqueue([&counter, i] {
      counter.fetch_add(1);
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
      return i;
    }));
  }

  // Wait for all tasks and verify results
  for (int i = 0; i < 100; ++i) {
    CHECK_EQ(futures[i].get(), i);
  }

  CHECK_EQ(counter.load(), 100);
}

TEST_CASE("ThreadPoolTest - EnqueueWithParameters") {
  ThreadPool pool(2);

  auto add = [](int a, int b) { return a + b; };

  auto future = pool.Enqueue(add, 10, 32);
  CHECK_EQ(future.get(), 42);
}

TEST_CASE("ThreadPoolTest - ParallelExecution") {
  ThreadPool pool(4);

  std::atomic<int> concurrent_count{0};
  std::atomic<int> max_concurrent{0};

  std::vector<std::future<void>> futures;

  futures.reserve(8);
  for (int i = 0; i < 8; ++i) {
    futures.push_back(pool.Enqueue([&concurrent_count, &max_concurrent] {
      int current = concurrent_count.fetch_add(1) + 1;

      // Update max concurrent
      int expected = max_concurrent.load();
      while (expected < current && !max_concurrent.compare_exchange_weak(expected, current)) {
      }

      // Stay in the task until four tasks have run at the same time, so the
      // result does not depend on how the OS schedules the threads. If the
      // pool cannot run four tasks at once, the wait times out and the check
      // below fails.
      gvdb::test::WaitFor([&max_concurrent] { return max_concurrent.load() >= 4; });
      concurrent_count.fetch_sub(1);
    }));
  }

  for (auto& future : futures) {
    future.get();
  }

  // With 4 threads and 8 tasks, should have seen 4 concurrent executions
  CHECK_GE(max_concurrent.load(), 4);
}

TEST_CASE("ThreadPoolTest - DestructorWaitsForTasks") {
  std::atomic<int> counter{0};

  {
    ThreadPool pool(2);

    for (int i = 0; i < 10; ++i) {
      pool.Enqueue([&counter] {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        counter.fetch_add(1);
      });
    }

    // pool destructor should wait for all tasks
  }

  // All tasks should have completed
  CHECK_EQ(counter.load(), 10);
}

// ============================================================================
// Timer Tests
// ============================================================================

TEST_CASE("TimerTest - MeasureElapsedTime") {
  // A fake clock: time moves only when the test moves it, so the elapsed
  // time is exact.
  auto now = std::chrono::steady_clock::time_point{} + std::chrono::hours(1);
  Timer timer([&now] { return now; });

  now += std::chrono::milliseconds(100);

  int64_t elapsed_millis = timer.ElapsedMillis();
  CHECK_EQ(elapsed_millis, 100);
  CHECK_EQ(timer.ElapsedMicros(), 100000);
}

// ============================================================================
// Integration Tests
// ============================================================================

TEST_CASE("UtilsIntegrationTest - ThreadPoolWithTimerAndLogger") {
  // Initialize logger
  LogConfig config;
  config.console_enabled = true;
  config.file_enabled = false;
  config.level = LogLevel::INFO;
  auto status = Logger::Initialize(config);
  REQUIRE(status.ok());

  ThreadPool pool(4);

  std::atomic<int> completed{0};
  std::vector<std::future<void>> futures;

  Timer overall_timer;

  futures.reserve(10);
  for (int i = 0; i < 10; ++i) {
    futures.push_back(pool.Enqueue([i, &completed] {
      Timer task_timer;

      // Simulate work
      std::this_thread::sleep_for(std::chrono::milliseconds(10));

      int64_t elapsed = task_timer.ElapsedMicros();
      Logger::Instance().Info("Task {} completed in {} us", i, elapsed);

      completed.fetch_add(1);
    }));
  }

  // Wait for all tasks
  for (auto& future : futures) {
    future.get();
  }

  int64_t total_elapsed = overall_timer.ElapsedMillis();
  Logger::Instance().Info("All {} tasks completed in {} ms", completed.load(), total_elapsed);

  CHECK_EQ(completed.load(), 10);

  Logger::Instance().Flush();
  Logger::Shutdown();
}

TEST_CASE("CollectionGauges reads its source at each scrape") {
  CollectionGauges gauges;
  CHECK(gauges.Collect().empty());

  std::optional<std::vector<CollectionGauges::Collection>> collections;
  gauges.SetSource([&] { return collections; });
  CHECK(gauges.Collect().empty());  // no valid counts, so no metric

  collections = {{.name = "docs", .vectors = 7}, {.name = "images", .vectors = 0}};
  auto families = gauges.Collect();
  REQUIRE_EQ(families.size(), 2);
  CHECK_EQ(families[0].name, "gvdb_collection_count");
  REQUIRE_EQ(families[0].metric.size(), 1);
  CHECK_EQ(families[0].metric[0].gauge.value, 2);
  CHECK_EQ(families[1].name, "gvdb_vector_count");
  REQUIRE_EQ(families[1].metric.size(), 2);
  REQUIRE_EQ(families[1].metric[0].label.size(), 1);
  CHECK_EQ(families[1].metric[0].label[0].name, "collection");
  CHECK_EQ(families[1].metric[0].label[0].value, "docs");
  CHECK_EQ(families[1].metric[0].gauge.value, 7);

  // A dropped collection leaves the next scrape.
  collections->pop_back();
  families = gauges.Collect();
  CHECK_EQ(families[0].metric[0].gauge.value, 1);
  CHECK_EQ(families[1].metric.size(), 1);

  gauges.SetSource(nullptr);
  CHECK(gauges.Collect().empty());
}

TEST_CASE("ReadFileToString returns the whole file, and NotFound for a missing file") {
  gvdb::test::ScopedTempDir dir("gvdb_file_util");
  const std::string path = (dir / "data.bin").string();
  const std::string contents("line 1\nline 2\0binary", 20);
  std::ofstream(path, std::ios::binary) << contents;

  auto read = ReadFileToString(path);
  REQUIRE(read.ok());
  CHECK_EQ(*read, contents);
  CHECK(absl::IsNotFound(ReadFileToString((dir / "missing").string()).status()));
}

TEST_CASE("RandomNumber gives each thread different numbers") {
  constexpr size_t kThreads = 4;
  constexpr size_t kNumbers = 1000;
  std::vector<std::vector<uint64_t>> numbers(kThreads);
  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (auto& own : numbers) {
    threads.emplace_back([&own] {
      own.reserve(kNumbers);
      for (size_t i = 0; i < kNumbers; ++i) own.push_back(RandomNumber());
    });
  }
  for (auto& thread : threads) thread.join();

  std::set<uint64_t> all;
  for (const auto& own : numbers) all.insert(own.begin(), own.end());
  CHECK_EQ(all.size(), kThreads * kNumbers);
  CHECK_FALSE(all.contains(0));
}

TEST_CASE("WriteFileAtomically replaces the file and leaves no temp file") {
  gvdb::test::ScopedTempDir dir("gvdb_file_util");
  const std::string path = (dir / "registry.json").string();

  REQUIRE(WriteFileAtomically(path, "first").ok());
  REQUIRE(WriteFileAtomically(path, "second").ok());
  CHECK_EQ(*ReadFileToString(path), "second");
  CHECK_FALSE(fs::exists(path + ".tmp"));
}

TEST_CASE("WriteFileAtomically fails when the folder does not exist") {
  gvdb::test::ScopedTempDir dir("gvdb_file_util");
  const std::string path = (dir / "no_such_folder" / "registry.json").string();

  auto status = WriteFileAtomically(path, "data");
  CHECK_FALSE(status.ok());
  CHECK_FALSE(fs::exists(path));
}

}  // namespace
}  // namespace gvdb::common::test
