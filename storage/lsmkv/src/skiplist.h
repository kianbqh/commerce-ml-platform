#pragma once
#include <cstdint>
#include <random>
#include <string>
#include <string_view>

namespace lsmkv {

enum class ValueType : uint8_t { kValue = 1, kDeletion = 2 };

// Single-writer ordered skiplist used as the memtable. Each key appears at most
// once; a later Put/Delete overwrites the entry in place (the memtable only
// needs the newest version of a key).
class SkipList {
 public:
  static constexpr int kMaxHeight = 12;

  struct Node {
    std::string key;
    std::string value;
    ValueType type;
    int height;
    Node* next[1];  // flexible array; allocated with `height` slots
  };

  SkipList() : rng_(0xdeadbeef) { head_ = NewNode("", "", ValueType::kValue, kMaxHeight); }
  ~SkipList() {
    Node* n = head_;
    while (n) {
      Node* nx = n->next[0];
      FreeNode(n);
      n = nx;
    }
  }
  SkipList(const SkipList&) = delete;
  SkipList& operator=(const SkipList&) = delete;

  // Returns the change in stored payload bytes (for memtable size accounting).
  long Insert(std::string_view key, std::string_view value, ValueType type) {
    Node* prev[kMaxHeight];
    Node* x = FindGreaterOrEqual(key, prev);
    if (x && x->key == key) {
      long delta = static_cast<long>(value.size()) - static_cast<long>(x->value.size());
      x->value.assign(value.data(), value.size());
      x->type = type;
      return delta;
    }
    int h = RandomHeight();
    if (h > height_) {
      for (int i = height_; i < h; ++i) prev[i] = head_;
      height_ = h;
    }
    Node* n = NewNode(key, value, type, h);
    for (int i = 0; i < h; ++i) {
      n->next[i] = prev[i]->next[i];
      prev[i]->next[i] = n;
    }
    ++count_;
    return static_cast<long>(key.size() + value.size() + sizeof(Node) + h * sizeof(Node*));
  }

  // Returns node with key == `key` or nullptr.
  const Node* Find(std::string_view key) const {
    Node* x = FindGreaterOrEqual(key, nullptr);
    return (x && x->key == key) ? x : nullptr;
  }

  size_t Count() const { return count_; }

  class Iterator {
   public:
    explicit Iterator(const SkipList* list) : list_(list), node_(nullptr) {}
    bool Valid() const { return node_ != nullptr; }
    void SeekToFirst() { node_ = list_->head_->next[0]; }
    void Seek(std::string_view target) { node_ = list_->FindGreaterOrEqual(target, nullptr); }
    void Next() { node_ = node_->next[0]; }
    const std::string& key() const { return node_->key; }
    const std::string& value() const { return node_->value; }
    ValueType type() const { return node_->type; }

   private:
    const SkipList* list_;
    const Node* node_;
  };

 private:
  static Node* NewNode(std::string_view key, std::string_view value, ValueType type, int height) {
    void* mem = ::operator new(sizeof(Node) + sizeof(Node*) * (height - 1));
    Node* n = static_cast<Node*>(mem);
    new (&n->key) std::string(key);
    new (&n->value) std::string(value);
    n->type = type;
    n->height = height;
    for (int i = 0; i < height; ++i) n->next[i] = nullptr;
    return n;
  }
  static void FreeNode(Node* n) {
    n->key.~basic_string();
    n->value.~basic_string();
    ::operator delete(n);
  }
  int RandomHeight() {
    int h = 1;
    while (h < kMaxHeight && (rng_() & 3) == 0) ++h;  // p = 1/4
    return h;
  }
  Node* FindGreaterOrEqual(std::string_view key, Node** prev) const {
    Node* x = head_;
    int level = height_ - 1;
    while (true) {
      Node* nx = x->next[level];
      if (nx && std::string_view(nx->key) < key) {
        x = nx;
      } else {
        if (prev) prev[level] = x;
        if (level == 0) return nx;
        --level;
      }
    }
  }

  Node* head_;
  int height_ = 1;
  size_t count_ = 0;
  std::minstd_rand rng_;
};

}  // namespace lsmkv
