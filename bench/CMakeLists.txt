find_library(ROCKSDB_LIBRARY rocksdb REQUIRED)
add_executable(storage_bench storage_bench.cc engine_strata.cc engine_rocks.cc)
target_link_libraries(storage_bench PRIVATE strata_storage ${ROCKSDB_LIBRARY})
