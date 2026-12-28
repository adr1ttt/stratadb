#pragma once

#include <memory>
#include <string_view>
#include <vector>

#include "common/status.h"

namespace strata {

// Forward-only cursor. key() and value() are valid until the next positioning call.
class Iterator {
 public:
  virtual ~Iterator() = default;
  virtual bool Valid() const = 0;
  virtual void SeekToFirst() = 0;
  virtual void Seek(std::string_view target) = 0;
  virtual void Next() = 0;
  virtual std::string_view key() const = 0;
  virtual std::string_view value() const = 0;
  virtual Status status() const = 0;
};

// Merges children that each yield internal keys in order.
std::unique_ptr<Iterator> NewMergingIterator(std::vector<std::unique_ptr<Iterator>> children);

}  // namespace strata
