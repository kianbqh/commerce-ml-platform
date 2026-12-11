#include <gtest/gtest.h>

#include <filesystem>

#include "lsmkv/db.h"
#include "test_util.h"

using namespace lsmkv;

static Options Tiny() {
  Options o;
  o.memtable_bytes = 16 << 10;
  o.level1_max_bytes = 64 << 10;
  o.target_file_bytes = 16 << 10;
  o.block_bytes = 512;
  return o;
}

TEST(Compaction, WiderNextLevelTombstoneDoesNotResurrectDeeperValue) {
  Options o;
  o.num_levels = 4;
  o.l0_compaction_trigger = 1;
  o.level1_max_bytes = 1ull << 30;
  std::string dir = TempDir("cmp_wide_tomb");
  auto db = DB::Open(dir, o);
  ASSERT_TRUE(db->Put("z", "old"));
  ASSERT_TRUE(db->Flush());
  db->CompactAll();  // z now lives in the deepest level.
  ASSERT_TRUE(db->Put("a", "one"));
  ASSERT_TRUE(db->Delete("z"));
  ASSERT_TRUE(db->Flush());  // [a,z] table with a tombstone moves to L1.
  ASSERT_TRUE(db->Put("a", "two"));
  ASSERT_TRUE(db->Flush());  // narrow L0 [a,a] merges the entire L1 [a,z].
  EXPECT_EQ(db->Get("a").value_or("?"), "two");
  EXPECT_FALSE(db->Get("z").has_value());
  db.reset();
  db = DB::Open(dir, o);
  ASSERT_NE(db, nullptr);
  EXPECT_FALSE(db->Get("z").has_value());
}

TEST(Compaction, LevelsStayWithinBudgetAndDisjoint) {
  auto db = DB::Open(TempDir("cmp_shape"), Tiny());
  for (int i = 0; i < 40000; ++i) db->Put(Key((i * 7919) % 40000), std::string(30, 'v'));
  auto st = db->Stats();
  EXPECT_LT(st.files_per_level[0], Tiny().l0_compaction_trigger);
  uint64_t budget = Tiny().level1_max_bytes;
  for (size_t l = 1; l + 1 < st.bytes_per_level.size(); ++l, budget *= 10)
    EXPECT_LE(st.bytes_per_level[l], budget + Tiny().target_file_bytes * 2) << "level " << l;
  EXPECT_GT(st.compactions, 0u);
  EXPECT_GT(st.SSTWriteAmplification(), 1.0);
  // Data is still all there.
  for (int i = 0; i < 40000; i += 97) EXPECT_TRUE(db->Get(Key(i)).has_value());
}

TEST(Compaction, TombstonesAreDroppedAtBottom) {
  std::string dir = TempDir("cmp_tomb");
  auto db = DB::Open(dir, Tiny());
  for (int i = 0; i < 5000; ++i) db->Put(Key(i), std::string(40, 'x'));
  db->CompactAll();
  uint64_t before = 0;
  for (auto b : db->Stats().bytes_per_level) before += b;
  for (int i = 0; i < 5000; ++i) db->Delete(Key(i));
  db->CompactAll();
  uint64_t after = 0;
  for (auto b : db->Stats().bytes_per_level) after += b;
  EXPECT_LT(after, before / 10);
  EXPECT_TRUE(db->Scan("", "").empty());
}

TEST(Compaction, ObsoleteFilesAreDeleted) {
  std::string dir = TempDir("cmp_gc");
  auto db = DB::Open(dir, Tiny());
  for (int i = 0; i < 20000; ++i) db->Put(Key(i % 2000), std::to_string(i));
  db->CompactAll();
  int ssts = 0;
  for (auto& e : std::filesystem::directory_iterator(dir)) ssts += e.path().extension() == ".sst";
  int live = 0;
  for (int f : db->Stats().files_per_level) live += f;
  EXPECT_EQ(ssts, live);
}

TEST(Compaction, SequentialLoadUsesTrivialMoves) {
  auto db = DB::Open(TempDir("cmp_move"), Tiny());
  for (int i = 0; i < 30000; ++i) db->Put(Key(i), std::string(30, 's'));
  auto st = db->Stats();
  EXPECT_GT(st.trivial_moves, 0u);
  EXPECT_EQ(st.compactions, 0u);
  EXPECT_LT(st.SSTWriteAmplification(), 1.2);
  for (int i = 0; i < 30000; i += 101) EXPECT_TRUE(db->Get(Key(i)).has_value());
}
