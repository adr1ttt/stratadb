#include "storage/memtable.h"

#include <cstring>
#include <new>

namespace strata {

char* Arena::Allocate(size_t bytes) {
  bytes = (bytes + 7) & ~size_t{7};
  if (bytes > left_) {
    // Large requests get their own block so the current one is not wasted.
    const size_t size = bytes > block_size_ / 4 ? bytes : block_size_;
    blocks_.push_back(std::make_unique_for_overwrite<char[]>(size));
    usage_.fetch_add(size, std::memory_order_relaxed);
    if (size == bytes) return blocks_.back().get();
    ptr_ = blocks_.back().get();
    left_ = size;
  }
  char* out = ptr_;
  ptr_ += bytes;
  left_ -= bytes;
  return out;
}

MemTable::MemTable(size_t arena_block_size)
    : arena_(arena_block_size), head_(NewNode(kMaxHeight, 0)) {
  for (int i = 0; i < kMaxHeight; i++) head_->next[i].store(nullptr, std::memory_order_relaxed);
}

uint64_t MemTable::Prefix(std::string_view user_key) {
  uint64_t v = 0;
  user_key.copy(reinterpret_cast<char*>(&v), 8);
  return __builtin_bswap64(v);
}

MemTable::Node* MemTable::NewNode(int height, size_t payload) {
  const size_t header = sizeof(Node) + sizeof(std::atomic<Node*>) * (height - 1);
  char* mem = arena_.Allocate(header + payload);
  Node* node = new (mem) Node;
  for (int i = 1; i < height; i++) new (&node->next[i]) std::atomic<Node*>;
  node->data = mem + header;
  return node;
}

bool MemTable::Before(const Node* n, uint64_t prefix, std::string_view ikey) const {
  if (n->prefix != prefix) return n->prefix < prefix;
  return CompareInternal(n->key(), ikey) < 0;
}

MemTable::Node* MemTable::FindGreaterOrEqual(std::string_view ikey, Node** prev) const {
  const uint64_t prefix = Prefix(UserKey(ikey));
  Node* x = head_;
  Node* bound = nullptr;
  for (int level = max_height_.load(std::memory_order_relaxed) - 1;; level--) {
    Node* next = x->next[level].load(std::memory_order_acquire);
    // `bound` was already found to be >= ikey one level up, so skip comparing it again.
    while (next != nullptr && next != bound && Before(next, prefix, ikey)) {
      x = next;
      next = x->next[level].load(std::memory_order_acquire);
    }
    bound = next;
    if (prev != nullptr) prev[level] = x;
    if (level == 0) return next;
  }
}

int MemTable::RandomHeight() {
  rng_ ^= rng_ << 13;
  rng_ ^= rng_ >> 7;
  rng_ ^= rng_ << 17;
  int height = 1;
  for (uint64_t r = rng_ >> 32; height < kMaxHeight && (r & 3) == 0; r >>= 2) height++;
  return height;
}

void MemTable::Add(SequenceNumber seq, ValueType type, std::string_view key,
                   std::string_view value) {
  const int height = RandomHeight();
  Node* node = NewNode(height, key.size() + 8 + value.size());
  char* data = const_cast<char*>(node->data);
  key.copy(data, key.size());
  EncodeFixed64(data + key.size(), PackTag(seq, type));
  value.copy(data + key.size() + 8, value.size());
  node->prefix = Prefix(key);
  node->key_size = static_cast<uint32_t>(key.size() + 8);
  node->value_size = static_cast<uint32_t>(value.size());

  Node* prev[kMaxHeight];
  const int old_height = max_height_.load(std::memory_order_relaxed);
  FindGreaterOrEqual(node->key(), prev);
  if (height > old_height) {
    for (int i = old_height; i < height; i++) prev[i] = head_;
    max_height_.store(height, std::memory_order_relaxed);
  }
  for (int i = 0; i < height; i++) {
    node->next[i].store(prev[i]->next[i].load(std::memory_order_relaxed),
                        std::memory_order_relaxed);
    prev[i]->next[i].store(node, std::memory_order_release);
  }
  entries_.fetch_add(1, std::memory_order_relaxed);
  last_sequence_.store(seq, std::memory_order_relaxed);
}

LookupResult MemTable::Get(const LookupKey& key, std::string* value) const {
  const Node* n = FindGreaterOrEqual(key.internal_key(), nullptr);
  if (n == nullptr || UserKey(n->key()) != key.user_key()) return LookupResult::kMissing;
  if (TagType(Tag(n->key())) == ValueType::kDelete) return LookupResult::kDeleted;
  value->assign(n->value());
  return LookupResult::kFound;
}

class MemTableIterator final : public Iterator {
 public:
  explicit MemTableIterator(std::shared_ptr<const MemTable> mem) : mem_(std::move(mem)) {}

  bool Valid() const override { return node_ != nullptr; }
  void SeekToFirst() override { node_ = mem_->head_->next[0].load(std::memory_order_acquire); }
  void Seek(std::string_view target) override {
    node_ = mem_->FindGreaterOrEqual(target, nullptr);
  }
  void Next() override { node_ = node_->next[0].load(std::memory_order_acquire); }
  std::string_view key() const override { return node_->key(); }
  std::string_view value() const override { return node_->value(); }
  Status status() const override { return Status::OK(); }

 private:
  std::shared_ptr<const MemTable> mem_;
  const MemTable::Node* node_ = nullptr;
};

std::unique_ptr<Iterator> MemTable::NewIterator(std::shared_ptr<const MemTable> mem) {
  return std::make_unique<MemTableIterator>(std::move(mem));
}

}  // namespace strata
