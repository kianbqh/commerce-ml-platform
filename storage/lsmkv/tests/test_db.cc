#include <gtest/gtest.h>

#include <map>
#include <random>

#include "lsmkv/db.h"
#include "test_util.h"

using namespace lsmkv;

static Options SmallOptions() {
  Options o;
  o.memtable_bytes = 64 << 10;  // force many flushes/compactions in tests
  o.level1_max_bytes = 256 << 10;
  o.target_file_bytes = 64 << 10;
  o.block_bytes = 1024;
  return o;
}

TEST(DB, BasicPutGetDelete) {
  auto db = DB::Open(TempDir("db_basic"));
  ASSERT_NE(db, nullptr);
  EXPECT_TRUE(db->Put("hello", "world"));
  EXPECT_EQ(db->Get("hello").value(), "world");
  EXPECT_TRUE(db->Put("hello", "there"));
  EXPECT_EQ(db->Get("hello").value(), "there");
  EXPECT_TRUE(db->Delete("hello"));
  EXPECT_FALSE(db->Get("hello").has_value());
  EXPECT_FALSE(db->Get("missing").has_value());
}

TEST(DB, RandomOpsMatchStdMapAcrossFlushesAndCompactions) {
  auto db = DB::Open(TempDir("db_model"), SmallOptions());
  ASSERT_NE(db, nullptr);
  std::map<std::string, std::string> ref;
  std::mt19937 rng(42);
  for (int i = 0; i < 60000; ++i) {
    std::string k = Key(rng() % 8000);
    if (rng() % 5 == 0) {
      db->Delete(k);
      ref.erase(k);
    } else {
      std::string v = "v" + std::to_string(i) + std::string(rng() % 64, 'z');
      db->Put(k, v);
      ref[k] = v;
    }
  }
  auto st = db->Stats();
  EXPECT_GT(st.flushes, 10u);
  EXPECT_GT(st.compactions, 0u);
  for (int i = 0; i < 8000; ++i) {
    auto got = db->Get(Key(i));
    auto it = ref.find(Key(i));
    if (it == ref.end())
      EXPECT_FALSE(got.has_value()) << Key(i);
    else
      EXPECT_EQ(got.value_or("<none>"), it->second) << Key(i);
  }
  auto all = db->Scan("", "");
  ASSERT_EQ(all.size(), ref.size());
  size_t j = 0;
  for (auto& [k, v] : ref) {
    EXPECT_EQ(all[j].first, k);
    EXPECT_EQ(all[j].second, v);
    ++j;
  }
}

TEST(DB, RangeScanWithBounds) {
  auto db = DB::Open(TempDir("db_scan"), SmallOptions());
  for (int i = 0; i < 5000; ++i) db->Put(Key(i), std::to_string(i));
  db->Flush();
  for (int i = 100; i < 200; ++i) db->Delete(Key(i));
  auto r = db->Scan(Key(50), Key(250));
  EXPECT_EQ(r.size(), 100u);  // 50..99 and 200..249
  EXPECT_EQ(r.front().first, Key(50));
  EXPECT_EQ(r.back().first, Key(249));
  auto lim = db->Scan(Key(0), "", 10);
  EXPECT_EQ(lim.size(), 10u);
}
