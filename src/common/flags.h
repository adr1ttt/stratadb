#pragma once

#include <cstdio>
#include <cstdlib>
#include <map>
#include <string>
#include <string_view>

namespace strata {

// Parses "--name value" and "--name=value"; a flag without a value reads as "1".
class Flags {
 public:
  Flags(int argc, char** argv, const char* usage) : usage_(usage) {
    for (int i = 1; i < argc; i++) {
      std::string_view arg = argv[i];
      if (!arg.starts_with("--")) Usage();
      arg.remove_prefix(2);
      if (const size_t eq = arg.find('='); eq != std::string_view::npos) {
        values_[std::string(arg.substr(0, eq))] = arg.substr(eq + 1);
      } else if (i + 1 < argc && !std::string_view(argv[i + 1]).starts_with("--")) {
        values_[std::string(arg)] = argv[++i];
      } else {
        values_[std::string(arg)] = "1";
      }
    }
    if (values_.contains("help")) Usage();
  }

  std::string Str(const std::string& name, const std::string& fallback) {
    auto it = values_.find(name);
    if (it == values_.end()) return fallback;
    std::string value = it->second;
    values_.erase(it);
    return value;
  }
  int64_t Int(const std::string& name, int64_t fallback) {
    const std::string s = Str(name, "");
    if (s.empty()) return fallback;
    char* end;
    const long long v = std::strtoll(s.c_str(), &end, 10);
    if (*end != '\0') Usage();
    return v;
  }
  bool Bool(const std::string& name) { return Int(name, 0) != 0; }

  // Call after reading every flag; anything left over is a typo.
  void Finish() {
    if (values_.empty()) return;
    std::fprintf(stderr, "unknown flag --%s\n", values_.begin()->first.c_str());
    Usage();
  }

  [[noreturn]] void Usage() const {
    std::fprintf(stderr, "%s", usage_);
    std::exit(2);
  }

 private:
  const char* usage_;
  std::map<std::string, std::string> values_;
};

}  // namespace strata
