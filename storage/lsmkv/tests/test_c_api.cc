#include <gtest/gtest.h>

#include <cstring>
#include <vector>

#include "lsmkv/c_api.h"
#include "test_util.h"

TEST(CApi, PutGetDeleteReopen) {
  auto dir = TempDir("capi");
  lsmkv_db* db = lsmkv_open(dir.c_str(), 64 * 1024, -1);
  ASSERT_NE(db, nullptr);
  const char k[] = "alpha", v[] = "beta-value";
  ASSERT_EQ(lsmkv_put(db, k, 5, v, sizeof v), 0);
  char out[4];
  size_t vlen = 0;
  ASSERT_EQ(lsmkv_get(db, k, 5, out, sizeof out, &vlen), 1);
  EXPECT_EQ(vlen, sizeof v);          // full length reported even when the buffer is short
  EXPECT_EQ(std::memcmp(out, v, 4), 0);
  ASSERT_EQ(lsmkv_delete(db, k, 5), 0);
  EXPECT_EQ(lsmkv_get(db, k, 5, out, sizeof out, &vlen), 0);
  ASSERT_EQ(lsmkv_put(db, "persist", 7, "yes", 3), 0);
  lsmkv_close(db);
  db = lsmkv_open(dir.c_str(), 0, -1);  // WAL replay
  ASSERT_NE(db, nullptr);
  char buf[8];
  ASSERT_EQ(lsmkv_get(db, "persist", 7, buf, sizeof buf, &vlen), 1);
  EXPECT_EQ(vlen, 3u);
  lsmkv_close(db);
}

TEST(CApi, FixedWidthBatchesAcrossFlushAndCompaction) {
  auto dir = TempDir("capi_batch");
  lsmkv_db* db = lsmkv_open(dir.c_str(), 32 * 1024, 10);
  ASSERT_NE(db, nullptr);
  const size_t n = 20000, kl = 8, vl = 12;
  std::vector<uint8_t> keys(n * kl), vals(n * vl);
  for (size_t i = 0; i < n; ++i) {
    uint64_t key = i * 2;  // even keys exist, odd keys are missing
    for (int b = 0; b < 8; ++b) keys[i * kl + b] = uint8_t(key >> (56 - 8 * b));
    for (size_t j = 0; j < vl; ++j) vals[i * vl + j] = uint8_t(i * 31 + j);
  }
  ASSERT_EQ(lsmkv_multiput_fixed(db, keys.data(), n, kl, vals.data(), vl), 0);
  ASSERT_EQ(lsmkv_flush(db), 0);
  lsmkv_compact_all(db);
  std::vector<uint8_t> q(2 * n * kl), out(2 * n * vl), found(2 * n);
  for (size_t i = 0; i < 2 * n; ++i)
    for (int b = 0; b < 8; ++b) q[i * kl + b] = uint8_t(uint64_t(i) >> (56 - 8 * b));
  int64_t hits = lsmkv_multiget_fixed(db, q.data(), 2 * n, kl, out.data(), vl, found.data());
  EXPECT_EQ(hits, int64_t(n));
  for (size_t i = 0; i < 2 * n; ++i) {
    ASSERT_EQ(found[i], i % 2 == 0 ? 1 : 0) << i;
    if (i % 2 == 0) {
      ASSERT_EQ(std::memcmp(&out[i * vl], &vals[(i / 2) * vl], vl), 0) << i;
    }
  }
  char json[1024];
  EXPECT_GT(lsmkv_stats_json(db, json, sizeof json), 10u);
  EXPECT_NE(std::strstr(json, "write_amplification"), nullptr);
  lsmkv_close(db);
}
