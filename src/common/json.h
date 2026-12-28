#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <string_view>
#include <vector>

namespace strata {

// Quotes and escapes. Bytes that are not valid UTF-8 become U+FFFD.
std::string JsonQuote(std::string_view s);

// Builds one object or array without intermediate allocations for every value.
class JsonWriter {
 public:
  JsonWriter& BeginObject() { return Open('{'); }
  JsonWriter& EndObject() { return Close('}'); }
  JsonWriter& BeginArray() { return Open('['); }
  JsonWriter& EndArray() { return Close(']'); }
  JsonWriter& Key(std::string_view key);
  JsonWriter& String(std::string_view s) { return Raw(JsonQuote(s)); }
  JsonWriter& Int(uint64_t v) { return Raw(std::to_string(v)); }
  JsonWriter& Double(double v);
  JsonWriter& Bool(bool v) { return Raw(v ? "true" : "false"); }
  JsonWriter& Raw(std::string_view json);  // must already be valid JSON

  const std::string& str() const { return out_; }

 private:
  JsonWriter& Open(char c);
  JsonWriter& Close(char c);
  std::string out_;
  bool need_comma_ = false;
};

struct JsonValue {
  enum class Type { kNull, kBool, kNumber, kString, kArray, kObject };
  Type type = Type::kNull;
  bool boolean = false;
  double number = 0;
  std::string string;
  std::vector<JsonValue> array;
  std::map<std::string, JsonValue, std::less<>> object;

  // Missing members read as null, so lookups can be chained.
  const JsonValue& operator[](std::string_view key) const;
  uint64_t AsInt() const { return number > 0 ? static_cast<uint64_t>(number) : 0; }
};

bool ParseJson(std::string_view text, JsonValue* out);

}  // namespace strata
