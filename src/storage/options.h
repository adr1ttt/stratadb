#pragma once

#include <cstddef>
#include <cstdint>

#include "storage/env.h"

namespace strata {

struct Options {
  Env* env = nullptr;  // nullptr means Env::Default()

  size_t memtable_size = 64 << 20;
  // Full memtables waiting to be flushed before writers block.
  int max_immutable_memtables = 2;

  size_t block_size = 4096;
  size_t block_cache_size = 64 << 20;
  int bloom_bits_per_key = 10;

  uint64_t target_file_size = 64 << 20;
  uint64_t level1_size = 256 << 20;
  int level_size_multiplier = 10;
  int l0_compaction_trigger = 4;
  int l0_slowdown_trigger = 20;
  int l0_stop_trigger = 36;
};

struct WriteOptions {
  // Wait for the write to reach stable storage. Without it a process crash loses nothing, but a
  // power failure may lose the most recent writes.
  bool sync = false;
};

class Snapshot;

struct ReadOptions {
  const Snapshot* snapshot = nullptr;
};

}  // namespace strata
