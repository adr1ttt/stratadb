#pragma once

#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <set>
#include <string>
#include <vector>

#include "storage/env.h"

namespace strata {

// An in-memory file system that forgets what a real disk is allowed to forget.
//
// Bytes that were appended but not synced, and directory changes that were not followed by
// SyncDir, are only "pending". Crash() ends the current life of the machine; Reboot() decides
// which pending changes happened to reach the disk, at random and independently of each other,
// and sometimes leaves garbage in the unsynced tail of a file.
class CrashEnv final : public Env {
 public:
  explicit CrashEnv(uint64_t seed) : rng_(seed) {}

  // The operation that brings the count to zero is cut short, and everything after it fails.
  void CrashAfter(int64_t operations) {
    std::lock_guard lock(mu_);
    countdown_ = operations;
  }
  void Crash() {
    std::lock_guard lock(mu_);
    crashed_ = true;
  }
  bool crashed() const {
    std::lock_guard lock(mu_);
    return crashed_;
  }
  int64_t operations() const {
    std::lock_guard lock(mu_);
    return operations_;
  }
  // Models a disk (or an engine) that reports success without persisting anything.
  void IgnoreSyncs(bool ignore) {
    std::lock_guard lock(mu_);
    ignore_syncs_ = ignore;
  }

  void Reboot() {
    std::lock_guard lock(mu_);
    for (const DirOp& op : pending_) {
      if (rng_() % 2 == 0) Apply(op, &durable_);
    }
    pending_.clear();
    live_ = durable_;
    for (auto& [path, inode] : live_) {
      const size_t unsynced = inode->data.size() - inode->synced;
      if (unsynced > 0) {
        const size_t kept = rng_() % (unsynced + 1);
        inode->data.resize(inode->synced + kept);
        if (kept > 0 && rng_() % 4 == 0) {
          const size_t from = inode->synced + rng_() % kept;
          for (size_t i = from; i < inode->data.size(); i++) {
            inode->data[i] = static_cast<char>(rng_());
          }
        }
      }
      inode->synced = inode->data.size();
    }
    crashed_ = false;
    countdown_ = -1;
    operations_ = 0;
  }

  Status NewWritableFile(const std::string& path, std::unique_ptr<WritableFile>* out) override {
    std::lock_guard lock(mu_);
    if (!Step()) return Dead();
    auto inode = std::make_shared<Inode>();
    Record({DirOp::kLink, path, "", inode});
    *out = std::make_unique<File>(this, inode);
    return Status::OK();
  }

  Status NewRandomAccessFile(const std::string& path,
                             std::unique_ptr<RandomAccessFile>* out) override {
    std::lock_guard lock(mu_);
    if (crashed_) return Dead();
    auto it = live_.find(path);
    if (it == live_.end()) return Status::NotFound(path);
    *out = std::make_unique<Reader>(this, it->second);
    return Status::OK();
  }

  Status ReadFile(const std::string& path, std::string* out) override {
    std::lock_guard lock(mu_);
    if (crashed_) return Dead();
    auto it = live_.find(path);
    if (it == live_.end()) return Status::NotFound(path);
    *out = it->second->data;
    return Status::OK();
  }

  Status FileSize(const std::string& path, uint64_t* out) override {
    std::string data;
    STRATA_RETURN_IF_ERROR(ReadFile(path, &data));
    *out = data.size();
    return Status::OK();
  }

  bool FileExists(const std::string& path) override {
    std::lock_guard lock(mu_);
    return live_.contains(path) || dirs_.contains(path);
  }

  Status List(const std::string& dir, std::vector<std::string>* names) override {
    std::lock_guard lock(mu_);
    if (crashed_) return Dead();
    std::set<std::string> children;
    for (const auto& [path, inode] : live_) {
      if (!path.starts_with(dir + "/")) continue;
      const std::string rest = path.substr(dir.size() + 1);
      children.insert(rest.substr(0, rest.find('/')));
    }
    names->assign(children.begin(), children.end());
    return Status::OK();
  }

  Status Remove(const std::string& path) override {
    std::lock_guard lock(mu_);
    if (!Step()) return Dead();
    if (dirs_.erase(path) > 0) return Status::OK();
    if (!live_.contains(path)) return Status::NotFound(path);
    Record({DirOp::kUnlink, path, "", nullptr});
    return Status::OK();
  }

  Status Rename(const std::string& from, const std::string& to) override {
    std::lock_guard lock(mu_);
    if (!Step()) return Dead();
    auto it = live_.find(from);
    if (it == live_.end()) return Status::NotFound(from);
    Record({DirOp::kRename, from, to, it->second});
    return Status::OK();
  }

  Status CreateDir(const std::string& dir) override {
    std::lock_guard lock(mu_);
    dirs_[dir] = true;
    return Status::OK();
  }

  Status SyncDir(const std::string& dir) override {
    std::lock_guard lock(mu_);
    if (!Step()) return Dead();
    if (ignore_syncs_) return Status::OK();
    std::erase_if(pending_, [&](const DirOp& op) {
      if (op.path.substr(0, op.path.rfind('/')) != dir) return false;
      Apply(op, &durable_);
      return true;
    });
    return Status::OK();
  }

  Status Lock(const std::string&, std::unique_ptr<FileLock>* out) override {
    *out = std::make_unique<FileLock>();
    return Status::OK();
  }

 private:
  struct Inode {
    std::string data;
    size_t synced = 0;
  };
  using Files = std::map<std::string, std::shared_ptr<Inode>>;

  struct DirOp {
    enum Kind { kLink, kUnlink, kRename } kind;
    std::string path;
    std::string target;
    std::shared_ptr<Inode> inode;
  };

  class File final : public WritableFile {
   public:
    File(CrashEnv* env, std::shared_ptr<Inode> inode) : env_(env), inode_(std::move(inode)) {}

    Status Append(std::string_view data) override {
      std::lock_guard lock(env_->mu_);
      if (env_->crashed_) return Dead();
      if (!env_->Step()) {
        inode_->data.append(data.substr(0, env_->rng_() % (data.size() + 1)));
        return Dead();
      }
      inode_->data.append(data);
      return Status::OK();
    }
    Status Flush() override {
      std::lock_guard lock(env_->mu_);
      return env_->crashed_ ? Dead() : Status::OK();
    }
    Status Sync() override {
      std::lock_guard lock(env_->mu_);
      if (!env_->Step()) return Dead();
      if (!env_->ignore_syncs_) inode_->synced = inode_->data.size();
      return Status::OK();
    }
    Status Close() override { return Flush(); }

   private:
    CrashEnv* env_;
    std::shared_ptr<Inode> inode_;
  };

  class Reader final : public RandomAccessFile {
   public:
    Reader(CrashEnv* env, std::shared_ptr<Inode> inode) : env_(env), inode_(std::move(inode)) {}
    Status Read(uint64_t offset, size_t n, char* scratch) const override {
      std::lock_guard lock(env_->mu_);
      if (env_->crashed_) return Dead();
      if (offset + n > inode_->data.size()) return Status::Corruption("read past end of file");
      inode_->data.copy(scratch, n, offset);
      return Status::OK();
    }

   private:
    CrashEnv* env_;
    std::shared_ptr<Inode> inode_;
  };

  static Status Dead() { return Status::IOError("machine has crashed"); }

  bool Step() {
    if (crashed_) return false;
    operations_++;
    if (countdown_ > 0 && --countdown_ == 0) crashed_ = true;
    return !crashed_;
  }

  static void Apply(const DirOp& op, Files* files) {
    switch (op.kind) {
      case DirOp::kLink:
        (*files)[op.path] = op.inode;
        break;
      case DirOp::kUnlink:
        files->erase(op.path);
        break;
      case DirOp::kRename:
        files->erase(op.path);
        (*files)[op.target] = op.inode;
        break;
    }
  }

  void Record(DirOp op) {
    Apply(op, &live_);
    pending_.push_back(std::move(op));
  }

  mutable std::mutex mu_;
  std::mt19937_64 rng_;
  Files live_;
  Files durable_;
  std::map<std::string, bool> dirs_;
  std::vector<DirOp> pending_;
  bool crashed_ = false;
  bool ignore_syncs_ = false;
  int64_t countdown_ = -1;
  int64_t operations_ = 0;
};

}  // namespace strata
