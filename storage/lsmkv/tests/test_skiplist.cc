#include <gtest/gtest.h>

#include <map>
#include <random>

#include "skiplist.h"

using namespace lsmkv;

TEST(SkipList, InsertFindOverwrite) {
  SkipList s;
  s.Insert("b", "2", ValueType::kValue);
  s.Insert("a", "1", ValueType::kValue);
  s.Insert("c", "3", ValueType::kValue);
  s.Insert("b", "22", ValueType::kValue);
  ASSERT_EQ(s.Count(), 3u);
  ASSERT_NE(s.Find("b"), nullptr);
  EXPECT_EQ(s.Find("b")->value, "22");
  EXPECT_EQ(s.Find("zz"), nullptr);
  s.Insert("a", "", ValueType::kDeletion);
  EXPECT_EQ(s.Find("a")->type, ValueType::kDeletion);
}

TEST(SkipList, IteratesInOrderAgainstStdMap) {
  SkipList s;
  std::map<std::string, std::string> ref;
  std::mt19937 rng(7);
  for (int i = 0; i < 20000; ++i) {
    std::string k = std::to_string(rng() % 5000);
    std::string v = std::to_string(i);
    s.Insert(k, v, ValueType::kValue);
    ref[k] = v;
  }
  SkipList::Iterator it(&s);
  it.SeekToFirst();
  for (auto& [k, v] : ref) {
    ASSERT_TRUE(it.Valid());
    EXPECT_EQ(it.key(), k);
    EXPECT_EQ(it.value(), v);
    it.Next();
  }
  EXPECT_FALSE(it.Valid());
  it.Seek("2");
  ASSERT_TRUE(it.Valid());
  EXPECT_EQ(it.key(), ref.lower_bound("2")->first);
}
