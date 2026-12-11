#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <vector>

#include "test_util.h"
#include "wal.h"

using namespace lsmkv;

static std::vector<std::pair<std::string, std::string>> ReadAll(const std::string& path, WalReplayResult* r) {
  std::vector<std::pair<std::string, std::string>> out;
  *r = ReplayWal(path, [&](ValueType, std::string_view k, std::string_view v) { out.emplace_back(k, v); });
  return out;
}

TEST(Wal, RoundTrip) {
  std::string dir = TempDir("wal");
  std::string path = dir + "/1.wal";
  {
    WalWriter w;
    ASSERT_TRUE(w.Open(path));
    for (int i = 0; i < 1000; ++i) ASSERT_TRUE(w.Append(ValueType::kValue, Key(i), "v" + std::to_string(i), false));
  }
  WalReplayResult r;
  auto recs = ReadAll(path, &r);
  ASSERT_EQ(recs.size(), 1000u);
  EXPECT_FALSE(r.tail_corrupted);
  EXPECT_EQ(recs[999].first, Key(999));
}

TEST(Wal, TornTailIsIgnored) {
  std::string dir = TempDir("waltorn");
  std::string path = dir + "/1.wal";
  {
    WalWriter w;
    ASSERT_TRUE(w.Open(path));
    for (int i = 0; i < 100; ++i) ASSERT_TRUE(w.Append(ValueType::kValue, Key(i), std::string(50, 'x'), false));
  }
  auto size = std::filesystem::file_size(path);
  std::filesystem::resize_file(path, size - 7);  // simulate crash mid-record
  WalReplayResult r;
  auto recs = ReadAll(path, &r);
  EXPECT_EQ(recs.size(), 99u);
  EXPECT_TRUE(r.tail_corrupted);
}

TEST(Wal, CorruptRecordStopsReplay) {
  std::string dir = TempDir("walcrc");
  std::string path = dir + "/1.wal";
  {
    WalWriter w;
    ASSERT_TRUE(w.Open(path));
    for (int i = 0; i < 10; ++i) ASSERT_TRUE(w.Append(ValueType::kValue, Key(i), "value", false));
  }
  {
    std::fstream f(path, std::ios::in | std::ios::out | std::ios::binary);
    f.seekp(100);  // flip a byte inside record ~4
    f.put('\x7f');
  }
  WalReplayResult r;
  auto recs = ReadAll(path, &r);
  EXPECT_LT(recs.size(), 10u);
  EXPECT_TRUE(r.tail_corrupted);
}
