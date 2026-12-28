#include "common/json.h"

#include <cstdio>
#include <cstdlib>

namespace strata {
namespace {

// Length of the valid UTF-8 sequence at the front of s, or 0.
size_t Utf8Length(std::string_view s) {
  const auto c = static_cast<unsigned char>(s[0]);
  if (c < 0x80) return 1;
  const size_t n = c >= 0xc2 && c < 0xe0 ? 2 : c >= 0xe0 && c < 0xf0 ? 3 : c >= 0xf0 && c < 0xf5 ? 4 : 0;
  if (n == 0 || s.size() < n) return 0;
  for (size_t i = 1; i < n; i++) {
    if ((static_cast<unsigned char>(s[i]) & 0xc0) != 0x80) return 0;
  }
  const auto second = static_cast<unsigned char>(s[1]);
  if ((c == 0xe0 && second < 0xa0) || (c == 0xed && second > 0x9f) ||
      (c == 0xf0 && second < 0x90) || (c == 0xf4 && second > 0x8f)) {
    return 0;
  }
  return n;
}

void AppendUtf8(std::string* out, uint32_t cp) {
  if (cp < 0x80) {
    out->push_back(static_cast<char>(cp));
  } else if (cp < 0x800) {
    out->push_back(static_cast<char>(0xc0 | (cp >> 6)));
    out->push_back(static_cast<char>(0x80 | (cp & 0x3f)));
  } else {
    out->push_back(static_cast<char>(0xe0 | (cp >> 12)));
    out->push_back(static_cast<char>(0x80 | ((cp >> 6) & 0x3f)));
    out->push_back(static_cast<char>(0x80 | (cp & 0x3f)));
  }
}

class Parser {
 public:
  explicit Parser(std::string_view in) : in_(in) {}

  bool Document(JsonValue* out) {
    if (!Value(out, 0)) return false;
    Space();
    return in_.empty();
  }

 private:
  static constexpr int kMaxDepth = 32;

  void Space() {
    while (!in_.empty() && (in_[0] == ' ' || in_[0] == '\n' || in_[0] == '\t' || in_[0] == '\r')) {
      in_.remove_prefix(1);
    }
  }
  bool Take(char c) {
    Space();
    if (in_.empty() || in_[0] != c) return false;
    in_.remove_prefix(1);
    return true;
  }
  bool Word(std::string_view w) {
    if (!in_.starts_with(w)) return false;
    in_.remove_prefix(w.size());
    return true;
  }

  bool Value(JsonValue* out, int depth) {
    Space();
    if (in_.empty() || depth > kMaxDepth) return false;
    using Type = JsonValue::Type;
    switch (in_[0]) {
      case '{':
        out->type = Type::kObject;
        in_.remove_prefix(1);
        if (Take('}')) return true;
        do {
          std::string key;
          Space();
          if (!String(&key) || !Take(':') || !Value(&out->object[key], depth + 1)) return false;
        } while (Take(','));
        return Take('}');
      case '[':
        out->type = Type::kArray;
        in_.remove_prefix(1);
        if (Take(']')) return true;
        do {
          if (!Value(&out->array.emplace_back(), depth + 1)) return false;
        } while (Take(','));
        return Take(']');
      case '"':
        out->type = Type::kString;
        return String(&out->string);
      case 't':
        out->type = Type::kBool;
        out->boolean = true;
        return Word("true");
      case 'f':
        out->type = Type::kBool;
        return Word("false");
      case 'n':
        return Word("null");
      default:
        return Number(out);
    }
  }

  bool Number(JsonValue* out) {
    size_t n = 0;
    while (n < in_.size() && std::string_view("+-0123456789.eE").find(in_[n]) != std::string_view::npos) n++;
    if (n == 0) return false;
    const std::string text(in_.substr(0, n));
    char* end;
    out->type = JsonValue::Type::kNumber;
    out->number = std::strtod(text.c_str(), &end);
    in_.remove_prefix(n);
    return *end == '\0';
  }

  bool String(std::string* out) {
    if (in_.empty() || in_[0] != '"') return false;
    in_.remove_prefix(1);
    while (!in_.empty()) {
      const char c = in_[0];
      in_.remove_prefix(1);
      if (c == '"') return true;
      if (c != '\\') {
        out->push_back(c);
        continue;
      }
      if (in_.empty()) return false;
      const char e = in_[0];
      in_.remove_prefix(1);
      switch (e) {
        case 'n': out->push_back('\n'); break;
        case 't': out->push_back('\t'); break;
        case 'r': out->push_back('\r'); break;
        case 'b': out->push_back('\b'); break;
        case 'f': out->push_back('\f'); break;
        case 'u': {
          if (in_.size() < 4) return false;
          const std::string hex(in_.substr(0, 4));
          char* end;
          const auto cp = static_cast<uint32_t>(std::strtoul(hex.c_str(), &end, 16));
          if (*end != '\0') return false;
          AppendUtf8(out, cp);
          in_.remove_prefix(4);
          break;
        }
        default: out->push_back(e);
      }
    }
    return false;
  }

  std::string_view in_;
};

}  // namespace

std::string JsonQuote(std::string_view s) {
  std::string out = "\"";
  while (!s.empty()) {
    const char c = s[0];
    size_t n = 1;
    if (c == '"' || c == '\\') {
      out.push_back('\\');
      out.push_back(c);
    } else if (static_cast<unsigned char>(c) < 0x20) {
      char buf[8];
      std::snprintf(buf, sizeof(buf), "\\u%04x", c);
      out += buf;
    } else if ((n = Utf8Length(s)) > 0) {
      out.append(s.substr(0, n));
    } else {
      out += "\xef\xbf\xbd";
      n = 1;
    }
    s.remove_prefix(n);
  }
  out.push_back('"');
  return out;
}

JsonWriter& JsonWriter::Open(char c) {
  if (need_comma_) out_.push_back(',');
  out_.push_back(c);
  need_comma_ = false;
  return *this;
}

JsonWriter& JsonWriter::Close(char c) {
  out_.push_back(c);
  need_comma_ = true;
  return *this;
}

JsonWriter& JsonWriter::Key(std::string_view key) {
  if (need_comma_) out_.push_back(',');
  out_ += JsonQuote(key);
  out_.push_back(':');
  need_comma_ = false;
  return *this;
}

JsonWriter& JsonWriter::Double(double v) {
  char buf[32];
  std::snprintf(buf, sizeof(buf), "%.3f", v);
  return Raw(buf);
}

JsonWriter& JsonWriter::Raw(std::string_view json) {
  if (need_comma_) out_.push_back(',');
  out_.append(json);
  need_comma_ = true;
  return *this;
}

const JsonValue& JsonValue::operator[](std::string_view key) const {
  static const JsonValue null;
  auto it = object.find(key);
  return it == object.end() ? null : it->second;
}

bool ParseJson(std::string_view text, JsonValue* out) {
  *out = JsonValue();
  return Parser(text).Document(out);
}

}  // namespace strata
