cmake_minimum_required(VERSION 3.16)
project(lsmkv CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()
add_compile_options(-Wall -Wextra)

option(LSMKV_SANITIZE "Build with AddressSanitizer + UBSan" OFF)
if(LSMKV_SANITIZE)
  add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer)
  add_link_options(-fsanitize=address,undefined)
endif()

add_library(lsmkv
  src/crc32.cc
  src/bloom.cc
  src/wal.cc
  src/sstable.cc
  src/db.cc)
target_include_directories(lsmkv PUBLIC include PRIVATE src)

# Plain-C shared library for FFI (Python ctypes in ../kvstore).
add_library(lsmkv_c SHARED src/c_api.cc)
target_link_libraries(lsmkv_c PRIVATE lsmkv)
set_target_properties(lsmkv_c PROPERTIES POSITION_INDEPENDENT_CODE ON)
set_target_properties(lsmkv PROPERTIES POSITION_INDEPENDENT_CODE ON)

add_executable(db_bench bench/db_bench.cc)
target_link_libraries(db_bench lsmkv)
target_include_directories(db_bench PRIVATE src)

enable_testing()
find_package(GTest QUIET)
if(NOT GTest_FOUND)
  include(FetchContent)
  if(POLICY CMP0135)
    cmake_policy(SET CMP0135 NEW)
  endif()
  FetchContent_Declare(googletest
    URL https://github.com/google/googletest/archive/refs/tags/v1.14.0.tar.gz)
  set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
  FetchContent_MakeAvailable(googletest)
endif()
find_package(Threads REQUIRED)

add_executable(lsmkv_tests
  tests/test_skiplist.cc
  tests/test_bloom.cc
  tests/test_wal.cc
  tests/test_sstable.cc
  tests/test_db.cc
  tests/test_recovery.cc
  tests/test_compaction.cc
  tests/test_c_api.cc
  src/c_api.cc)
target_include_directories(lsmkv_tests PRIVATE src)
target_link_libraries(lsmkv_tests lsmkv GTest::gtest_main Threads::Threads)
include(GoogleTest)
gtest_discover_tests(lsmkv_tests)
