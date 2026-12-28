#pragma once

#include <string>
#include <string_view>
#include <utility>

namespace strata {

class [[nodiscard]] Status {
 public:
  enum class Code { kOk, kNotFound, kCorruption, kIOError, kInvalidArgument, kUnavailable };

  Status() = default;

  static Status OK() { return {}; }
  static Status NotFound(std::string_view msg = "") { return {Code::kNotFound, msg}; }
  static Status Corruption(std::string_view msg) { return {Code::kCorruption, msg}; }
  static Status IOError(std::string_view msg) { return {Code::kIOError, msg}; }
  static Status InvalidArgument(std::string_view msg) { return {Code::kInvalidArgument, msg}; }
  static Status Unavailable(std::string_view msg) { return {Code::kUnavailable, msg}; }

  bool ok() const { return code_ == Code::kOk; }
  bool IsNotFound() const { return code_ == Code::kNotFound; }
  bool IsCorruption() const { return code_ == Code::kCorruption; }
  bool IsIOError() const { return code_ == Code::kIOError; }
  Code code() const { return code_; }

  std::string ToString() const {
    static constexpr const char* kNames[] = {"OK",       "NotFound",        "Corruption",
                                             "IOError",  "InvalidArgument", "Unavailable"};
    std::string out = kNames[static_cast<int>(code_)];
    if (!msg_.empty()) out += ": " + msg_;
    return out;
  }

 private:
  Status(Code code, std::string_view msg) : code_(code), msg_(msg) {}

  Code code_ = Code::kOk;
  std::string msg_;
};

#define STRATA_RETURN_IF_ERROR(expr)       \
  do {                                     \
    ::strata::Status _s = (expr);          \
    if (!_s.ok()) return _s;               \
  } while (0)

}  // namespace strata
