# Point CMAKE_PREFIX_PATH at a RocksDB install to choose which build to compare against.
find_package(RocksDB CONFIG REQUIRED)
add_executable(storage_bench storage_bench.cc engine_strata.cc engine_rocks.cc)
target_link_libraries(storage_bench PRIVATE strata_storage RocksDB::rocksdb)
