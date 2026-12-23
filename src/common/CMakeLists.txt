# Common module: logging, metrics, timers, the thread pool, random numbers,
# JSON helpers and file helpers.
gvdb_add_library(common
  SOURCES
    collection_gauges.cpp
    logger.cpp
    metrics.cpp
    thread_pool.cpp
    json_util.cpp
    file_util.cpp
    random.cpp
  PUBLIC_DEPS
    gvdb::core
    spdlog::spdlog
    prometheus-cpp::core
    prometheus-cpp::pull
    absl::function_ref
    absl::status
    absl::statusor
    absl::strings
)
