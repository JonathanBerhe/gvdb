# Header-only helpers that the tests share (test/support): unique temp
# folders, bounded waits, gRPC servers on free ports and test vectors.
add_library(gvdb_test_support INTERFACE)
add_library(gvdb::test_support ALIAS gvdb_test_support)
target_include_directories(gvdb_test_support INTERFACE ${CMAKE_CURRENT_SOURCE_DIR})

# The cluster certificate of a test process (support/cluster_tls.h). Tests
# that run cluster processes, or their clients, list gvdb::test_cluster_tls
# in DEPS. It generates the certificates with the BoringSSL that gRPC builds,
# or with OpenSSL when gRPC uses the system OpenSSL.
add_library(gvdb_test_cluster_tls STATIC support/cluster_tls.cpp)
add_library(gvdb::test_cluster_tls ALIAS gvdb_test_cluster_tls)
target_link_libraries(gvdb_test_cluster_tls PUBLIC gvdb::rpc gvdb::test_support)
if(TARGET crypto)
  target_link_libraries(gvdb_test_cluster_tls PRIVATE crypto)
else()
  find_package(OpenSSL REQUIRED)
  target_link_libraries(gvdb_test_cluster_tls PRIVATE OpenSSL::Crypto)
endif()
_gvdb_configure_target(gvdb_test_cluster_tls)

# doctest_discover_tests, for gvdb_add_test(... DISCOVER). The script comes
# with the fetched doctest sources, or with the CMake package of a system
# doctest.
FetchContent_GetProperties(doctest)
if(doctest_SOURCE_DIR)
  include("${doctest_SOURCE_DIR}/scripts/cmake/doctest.cmake")
else()
  include(doctest)
endif()

add_subdirectory(unit)
add_subdirectory(integration)
add_subdirectory(bench)
