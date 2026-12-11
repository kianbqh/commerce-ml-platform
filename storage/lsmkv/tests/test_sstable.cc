#include <gtest/gtest.h>

#include "sstable.h"
#include "test_util.h"

using namespace lsmkv;

TEST(SSTable, WriteThenPointLookupAndIterate) {
  std::string dir = TempDir("sst");
  std::string path = dir + "/1.sst";
  {
    SSTableWriter w(path, 512, 10);
    ASSERT_TRUE(w.ok());
    for (int i = 0; i < 5000; i += 2) {
      if (i % 10 == 0)
        w.Add(Key(i), ValueType::kDeletion, "");
      else
        w.Add(Key(i), ValueType::kValue, "val" + std::to_string(i));
    }
    ASSERT_TRUE(w.Finish(false));
  }
  auto t = SSTableReader::Open(path);
  ASSERT_NE(t, nullptr);
  EXPECT_EQ(t->smallest(), Key(0));
  EXPECT_EQ(t->largest(), Key(4998));
  ReadStats st;
  std::string v;
  EXPECT_EQ(t->Get(Key(2), &v, &st), SSTableReader::GetResult::kFound);
  EXPECT_EQ(v, "val2");
  EXPECT_EQ(t->Get(Key(10), &v, &st), SSTableReader::GetResult::kDeleted);
  EXPECT_EQ(t->Get(Key(3), &v, &st), SSTableReader::GetResult::kNotFound);
  // Most odd-key misses should be filtered by the bloom filter.
  ReadStats miss;
  for (int i = 1; i < 5000; i += 2) t->Get(Key(i), &v, &miss);
  EXPECT_GT(miss.bloom_negatives, miss.bloom_checks * 9 / 10);

  SSTableReader::Iterator it(t);
  it.SeekToFirst();
  int n = 0;
  std::string prev;
  for (; it.Valid(); it.Next(), ++n) {
    EXPECT_LT(prev, std::string(it.key()));
    prev = std::string(it.key());
  }
  EXPECT_EQ(n, 2500);
  it.Seek(Key(1001));
  ASSERT_TRUE(it.Valid());
  EXPECT_EQ(it.key(), Key(1002));
}

TEST(SSTable, RejectsGarbageFile) {
  std::string dir = TempDir("sstbad");
  std::string path = dir + "/1.sst";
  FILE* f = std::fopen(path.c_str(), "wb");
  std::fputs("this is definitely not an sstable, but it is longer than the footer", f);
  std::fclose(f);
  EXPECT_EQ(SSTableReader::Open(path), nullptr);
}
