#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "common/status.h"

namespace strata {

// Append-only file. Append may buffer in user space; Flush hands bytes to the OS (they survive a
// process crash) and Sync forces them to stable storage (they survive power loss).
class WritableFile {
 public:
  virtual ~WritableFile() = default;
  virtual Status Append(std::string_view data) = 0;
  virtual Status Flush() = 0;
  virtual Status Sync() = 0;
  virtual Status Close() = 0;
};

class RandomAccessFile {
 public:
  virtual ~RandomAccessFile() = default;
  // Reads exactly n bytes into scratch, or fails.
  virtual Status Read(uint64_t offset, size_t n, char* scratch) const = 0;
};

class FileLock {
 public:
  virtual ~FileLock() = default;
};

// Everything the engine asks of the operating system. Tests swap in an implementation that
// models what a disk is allowed to lose when power fails.
class Env {
 public:
  virtual ~Env() = default;

  static Env* Default();

  virtual Status NewWritableFile(const std::string& path, std::unique_ptr<WritableFile>* out) = 0;
  virtual Status NewRandomAccessFile(const std::string& path,
                                     std::unique_ptr<RandomAccessFile>* out) = 0;
  virtual Status ReadFile(const std::string& path, std::string* out) = 0;
  virtual Status FileSize(const std::string& path, uint64_t* out) = 0;
  virtual bool FileExists(const std::string& path) = 0;
  virtual Status List(const std::string& dir, std::vector<std::string>* names) = 0;
  virtual Status Remove(const std::string& path) = 0;
  virtual Status Rename(const std::string& from, const std::string& to) = 0;
  virtual Status CreateDir(const std::string& dir) = 0;
  virtual Status SyncDir(const std::string& dir) = 0;
  virtual Status Lock(const std::string& path, std::unique_ptr<FileLock>* out) = 0;
};

// Replaces path with contents so that a crash leaves either the old file or the new one.
Status WriteFileAtomic(Env* env, const std::string& dir, const std::string& name,
                       std::string_view contents);

}  // namespace strata
