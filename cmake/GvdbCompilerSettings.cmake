# Language standard, warnings and instrumentation.
#
# GVDB_CXX_STANDARD is the only place that names the C++ standard.
# CMAKE_CXX_STANDARD makes the fetched dependencies build at the same
# standard as GVDB, which abseil requires for a consistent ABI.

set(GVDB_CXX_STANDARD 23)

set(CMAKE_CXX_STANDARD ${GVDB_CXX_STANDARD})
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Without this check, an older GCC fails only after it compiled most of the
# dependencies.
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU" AND CMAKE_CXX_COMPILER_VERSION VERSION_LESS 14)
  message(FATAL_ERROR
    "GVDB needs GCC 14 or later, because its C++23 code uses <print> and "
    "std::ranges::to. This is GCC ${CMAKE_CXX_COMPILER_VERSION}. On Ubuntu 24.04, "
    "install g++-14 and set CC=gcc-14 and CXX=g++-14.")
endif()

# Sanitizers must instrument the dependencies too (gRPC and RocksDB run
# their own threads), so these flags apply to every target configured
# after this point.
if(GVDB_SANITIZERS)
  add_compile_options(-fsanitize=${GVDB_SANITIZERS} -fno-omit-frame-pointer)
  add_link_options(-fsanitize=${GVDB_SANITIZERS})
endif()

# Settings for GVDB-owned targets only. The helpers in GvdbHelpers.cmake
# link this target PRIVATE into every library, executable and test.
add_library(gvdb_project_options INTERFACE)

target_compile_features(gvdb_project_options INTERFACE cxx_std_${GVDB_CXX_STANDARD})

target_compile_options(gvdb_project_options INTERFACE
  $<$<COMPILE_LANG_AND_ID:CXX,GNU,Clang,AppleClang>:-Wall -Wextra -Wpedantic>
  $<$<COMPILE_LANG_AND_ID:OBJCXX,Clang,AppleClang>:-Wall -Wextra -Wpedantic>
  # GCC 13 reports false positives inside inlined spdlog and fmt code.
  $<$<COMPILE_LANG_AND_ID:CXX,GNU>:-Wno-array-bounds -Wno-stringop-overflow>
)

if(GVDB_COVERAGE)
  if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    message(FATAL_ERROR "GVDB_COVERAGE needs Clang or AppleClang (source-based coverage)")
  endif()
  target_compile_options(gvdb_project_options INTERFACE -fprofile-instr-generate -fcoverage-mapping)
  target_link_options(gvdb_project_options INTERFACE -fprofile-instr-generate)
endif()
