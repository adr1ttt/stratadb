cmake_minimum_required(VERSION 3.22)
project(stratadb VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE RelWithDebInfo CACHE STRING "" FORCE)
endif()

option(STRATA_BUILD_TESTS "Build the test suite" ON)
option(STRATA_BUILD_BENCH "Build the RocksDB comparison (needs a RocksDB 11 install)" OFF)
set(STRATA_SANITIZE "" CACHE STRING "Sanitizers to enable, e.g. address,undefined or thread")

add_compile_options(-Wall -Wextra -Wpedantic -Wshadow -Wno-missing-field-initializers)
if(STRATA_SANITIZE)
  add_compile_options(-fsanitize=${STRATA_SANITIZE} -fno-omit-frame-pointer)
  add_link_options(-fsanitize=${STRATA_SANITIZE})
endif()

find_package(Threads REQUIRED)

add_library(strata_storage STATIC
  src/common/crc32c.cc
  src/storage/block.cc
  src/storage/bloom.cc
  src/storage/cache.cc
  src/storage/db.cc
  src/storage/env.cc
  src/storage/iterator.cc
  src/storage/log.cc
  src/storage/memtable.cc
  src/storage/table.cc
  src/storage/version.cc
  src/storage/write_batch.cc)
target_include_directories(strata_storage PUBLIC src)
target_link_libraries(strata_storage PUBLIC Threads::Threads)

add_library(strata_raft STATIC
  src/raft/log_store.cc
  src/raft/raft.cc
  src/raft/types.cc)
target_link_libraries(strata_raft PUBLIC strata_storage)

add_library(strata_net STATIC
  src/client/client.cc
  src/common/json.cc
  src/net/http.cc
  src/net/socket.cc)
target_include_directories(strata_net PUBLIC src)
target_link_libraries(strata_net PUBLIC Threads::Threads)

add_library(strata_server STATIC
  src/server/api.cc
  src/server/node.cc
  src/server/store.cc
  src/server/transport.cc)
target_link_libraries(strata_server PUBLIC strata_raft strata_net)

add_executable(stratad src/server/main.cc)
target_link_libraries(stratad PRIVATE strata_server)

add_executable(strata src/tools/cli.cc)
target_link_libraries(strata PRIVATE strata_net)

# The dashboard is compiled into the binary, so there are no files to ship next to it.
foreach(asset IN ITEMS index.html style.css app.js)
  set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS dashboard/${asset})
endforeach()
file(READ dashboard/index.html STRATA_INDEX_HTML)
file(READ dashboard/style.css STRATA_STYLE_CSS)
file(READ dashboard/app.js STRATA_APP_JS)
configure_file(src/control/assets.h.in generated/control/assets.h @ONLY)

add_library(strata_control STATIC
  src/control/cluster.cc
  src/control/dashboard.cc
  src/control/workload.cc)
target_include_directories(strata_control PRIVATE ${CMAKE_CURRENT_BINARY_DIR}/generated)
target_link_libraries(strata_control PUBLIC strata_net)

add_library(strata_verify STATIC src/verify/linearizability.cc)
target_include_directories(strata_verify PUBLIC src)

add_executable(strata-demo src/control/main.cc)
target_link_libraries(strata-demo PRIVATE strata_control)
add_dependencies(strata-demo stratad)

add_executable(strata-chaos src/tools/chaos.cc)
target_link_libraries(strata-chaos PRIVATE strata_control strata_verify)
add_dependencies(strata-chaos stratad)

add_executable(strata-cluster-bench src/tools/cluster_bench.cc)
target_link_libraries(strata-cluster-bench PRIVATE strata_control)
add_dependencies(strata-cluster-bench stratad)

if(STRATA_BUILD_TESTS)
  enable_testing()
  add_subdirectory(tests)
endif()

if(STRATA_BUILD_BENCH)
  add_subdirectory(bench)
endif()
