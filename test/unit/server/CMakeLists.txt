# Unit tests of the server module (src/server). One doctest binary.
# CTest runs each test case as its own test.
gvdb_add_test(server_tests DISCOVER
  SOURCES
    server_background_threads_test.cpp
    server_builders_test.cpp
    server_config_test.cpp
    server_drain_test.cpp
    server_flags_test.cpp
    server_request_metrics_test.cpp
    server_shutdown_test.cpp
    server_signal_test.cpp
    server_tls_test.cpp
  DEPS gvdb::server gvdb::service gvdb::test_cluster_tls
  TIMEOUT 30 LABELS unit)
