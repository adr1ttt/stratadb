#include "storage/iterator.h"

#include "storage/keys.h"

namespace strata {
namespace {

class MergingIterator final : public Iterator {
 public:
  explicit MergingIterator(std::vector<std::unique_ptr<Iterator>> children)
      : children_(std::move(children)) {
    heap_.reserve(children_.size());
  }

  bool Valid() const override { return !heap_.empty() && status_.ok(); }

  void SeekToFirst() override {
    for (auto& c : children_) c->SeekToFirst();
    Rebuild();
  }

  void Seek(std::string_view target) override {
    for (auto& c : children_) c->Seek(target);
    Rebuild();
  }

  void Next() override {
    Iterator* top = heap_[0].iter;
    top->Next();
    if (top->Valid()) {
      heap_[0].key = top->key();
    } else {
      if (!top->status().ok()) {
        status_ = top->status();
        return;
      }
      heap_[0] = heap_.back();
      heap_.pop_back();
    }
    if (!heap_.empty()) SiftDown(0);
  }

  std::string_view key() const override { return heap_[0].key; }
  std::string_view value() const override { return heap_[0].iter->value(); }
  Status status() const override { return status_; }

 private:
  struct Item {
    std::string_view key;
    Iterator* iter;
  };

  void Rebuild() {
    heap_.clear();
    status_ = Status::OK();
    for (auto& c : children_) {
      if (c->Valid()) {
        heap_.push_back({c->key(), c.get()});
      } else if (!c->status().ok()) {
        status_ = c->status();
      }
    }
    for (size_t i = heap_.size() / 2; i-- > 0;) SiftDown(i);
  }

  void SiftDown(size_t i) {
    const size_t n = heap_.size();
    Item item = heap_[i];
    while (true) {
      size_t child = 2 * i + 1;
      if (child >= n) break;
      if (child + 1 < n && CompareInternal(heap_[child + 1].key, heap_[child].key) < 0) child++;
      if (CompareInternal(item.key, heap_[child].key) <= 0) break;
      heap_[i] = heap_[child];
      i = child;
    }
    heap_[i] = item;
  }

  std::vector<std::unique_ptr<Iterator>> children_;
  std::vector<Item> heap_;
  Status status_;
};

}  // namespace

std::unique_ptr<Iterator> NewMergingIterator(std::vector<std::unique_ptr<Iterator>> children) {
  if (children.size() == 1) return std::move(children[0]);
  return std::make_unique<MergingIterator>(std::move(children));
}

}  // namespace strata
