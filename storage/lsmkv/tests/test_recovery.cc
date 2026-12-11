#include <gtest/gtest.h>

#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <filesystem>

#include "lsmkv/db.h"
#include "test_util.h"

using namespace lsmkv;

TEST(Recovery, UnflushedWritesComeBackFromWal) {
  std::string dir = TempDir("rec_wal");
  {
    auto db = DB::Open(dir);
    for (int i = 0; i < 1000; ++i) db->Put(Key(i), "v" + std::to_string(i));
    db->Delete(Key(5));
    // Destroyed without Flush(): data only lives in the WAL.
  }
  auto db = DB::Open(dir);
  ASSERT_NE(db, nullptr);
  EXPECT_EQ(db->Stats().wal_records_recovered, 1001u);
  EXPECT_EQ(db->Get(Key(999)).value(), "v999");
  EXPECT_FALSE(db->Get(Key(5)).has_value());
}

TEST(Recovery, SurvivesReopenAfterFlushesAndCompactions) {
  std::string dir = TempDir("rec_sst");
  Options o;
  o.memtable_bytes = 32 << 10;
  o.level1_max_bytes = 128 << 10;
  o.target_file_bytes = 32 << 10;
  {
    auto db = DB::Open(dir, o);
    for (int i = 0; i < 20000; ++i) db->Put(Key(i % 7000), "gen" + std::to_string(i));
  }
  auto db = DB::Open(dir, o);
  ASSERT_NE(db, nullptr);
  for (int k = 0; k < 7000; ++k) {
    int last = k;
    while (last + 7000 < 20000) last += 7000;
    ASSERT_EQ(db->Get(Key(k)).value_or("?"), "gen" + std::to_string(last)) << k;
  }
}

TEST(Recovery, TornWalTailAfterCrash) {
  std::string dir = TempDir("rec_torn");
  {
    auto db = DB::Open(dir);
    for (int i = 0; i < 100; ++i) db->Put(Key(i), std::string(40, 'a'));
  }
  // Chop the last bytes of the newest WAL, as if power failed mid-write.
  std::string wal;
  for (auto& e : std::filesystem::directory_iterator(dir))
    if (e.path().extension() == ".wal" && std::filesystem::file_size(e.path()) > 0) wal = e.path();
  ASSERT_FALSE(wal.empty());
  std::filesystem::resize_file(wal, std::filesystem::file_size(wal) - 5);
  auto db = DB::Open(dir);
  ASSERT_NE(db, nullptr);
  auto st = db->Stats();
  EXPECT_TRUE(st.wal_tail_corrupted);
  EXPECT_EQ(st.wal_records_recovered, 99u);
  EXPECT_TRUE(db->Get(Key(98)).has_value());
  EXPECT_FALSE(db->Get(Key(99)).has_value());
}

TEST(Recovery, KillMinusNineDuringWrites) {
  // A child process writes with sync_wal=true and is SIGKILLed mid-stream.
  // Every acknowledged write (reported through a pipe) must survive.
  std::string dir = TempDir("rec_kill");
  int fds[2];
  ASSERT_EQ(pipe(fds), 0);
  pid_t pid = fork();
  ASSERT_GE(pid, 0);
  if (pid == 0) {
    close(fds[0]);
    Options o;
    o.sync_wal = true;
    o.memtable_bytes = 16 << 10;
    auto db = DB::Open(dir, o);
    for (int i = 0;; ++i) {
      db->Put(Key(i), "durable" + std::to_string(i));
      if (write(fds[1], &i, sizeof(i)) != sizeof(i)) _exit(1);
    }
  }
  close(fds[1]);
  int acked = -1, x;
  while (acked < 2000 && read(fds[0], &x, sizeof(x)) == sizeof(x)) acked = x;
  kill(pid, SIGKILL);
  int status;
  waitpid(pid, &status, 0);
  while (read(fds[0], &x, sizeof(x)) == sizeof(x)) acked = x;
  close(fds[0]);
  ASSERT_GE(acked, 2000);
  auto db = DB::Open(dir);
  ASSERT_NE(db, nullptr);
  for (int i = 0; i <= acked; ++i) ASSERT_EQ(db->Get(Key(i)).value_or("?"), "durable" + std::to_string(i)) << i;
}
