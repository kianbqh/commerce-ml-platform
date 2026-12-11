#include "lsmkv/db.h"

#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cstdio>
#include <fstream>
#include <queue>
#include <set>
#include <sstream>

#include "skiplist.h"
#include "sstable.h"
#include "wal.h"

namespace lsmkv {

namespace {

struct FileMeta {
  uint64_t number = 0;
  uint64_t size = 0;
  std::string smallest, largest;
};

std::string Hex(std::string_view s) {
  static const char* d = "0123456789abcdef";
  std::string out;
  out.reserve(s.size() * 2 + 1);
  out.push_back('x');  // keeps empty strings parseable
  for (unsigned char c : s) {
    out.push_back(d[c >> 4]);
    out.push_back(d[c & 15]);
  }
  return out;
}
std::string Unhex(const std::string& h) {
  std::string out;
  auto v = [](char c) { return c <= '9' ? c - '0' : c - 'a' + 10; };
  for (size_t i = 1; i + 1 < h.size(); i += 2) out.push_back(static_cast<char>(v(h[i]) << 4 | v(h[i + 1])));
  return out;
}

bool FsyncDir(const std::string& dir) {
  int fd = ::open(dir.c_str(), O_RDONLY);
  if (fd < 0) return false;
  bool ok = ::fsync(fd) == 0;
  ::close(fd);
  return ok;
}

// ---- k-way merge over sorted sources; lower rank = newer data wins ----
struct Source {
  virtual ~Source() = default;
  virtual bool Valid() const = 0;
  virtual void Next() = 0;
  virtual std::string_view key() const = 0;
  virtual std::string_view value() const = 0;
  virtual ValueType type() const = 0;
};

struct MemSource : Source {
  SkipList::Iterator it;
  MemSource(const SkipList* l, std::string_view start) : it(l) {
    if (start.empty()) it.SeekToFirst(); else it.Seek(start);
  }
  bool Valid() const override { return it.Valid(); }
  void Next() override { it.Next(); }
  std::string_view key() const override { return it.key(); }
  std::string_view value() const override { return it.value(); }
  ValueType type() const override { return it.type(); }
};

struct TableSource : Source {
  SSTableReader::Iterator it;
  TableSource(std::shared_ptr<const SSTableReader> t, std::string_view start) : it(std::move(t)) {
    if (start.empty()) it.SeekToFirst(); else it.Seek(start);
  }
  bool Valid() const override { return it.Valid(); }
  void Next() override { it.Next(); }
  std::string_view key() const override { return it.key(); }
  std::string_view value() const override { return it.value(); }
  ValueType type() const override { return it.type(); }
};

// Concatenation of non-overlapping sorted tables (one level >= 1).
struct LevelSource : Source {
  std::vector<std::shared_ptr<const SSTableReader>> tables;
  size_t idx = 0;
  std::unique_ptr<SSTableReader::Iterator> it;
  LevelSource(std::vector<std::shared_ptr<const SSTableReader>> ts, std::string_view start) : tables(std::move(ts)) {
    while (idx < tables.size() && !start.empty() && std::string_view(tables[idx]->largest()) < start) ++idx;
    Open(start);
  }
  void Open(std::string_view start) {
    it.reset();
    while (idx < tables.size()) {
      it = std::make_unique<SSTableReader::Iterator>(tables[idx]);
      if (start.empty()) it->SeekToFirst(); else it->Seek(start);
      if (it->Valid()) return;
      ++idx;
      start = {};
    }
    it.reset();
  }
  bool Valid() const override { return it && it->Valid(); }
  void Next() override {
    it->Next();
    if (!it->Valid()) {
      ++idx;
      Open({});
    }
  }
  std::string_view key() const override { return it->key(); }
  std::string_view value() const override { return it->value(); }
  ValueType type() const override { return it->type(); }
};

class MergingIterator {
 public:
  explicit MergingIterator(std::vector<std::unique_ptr<Source>> srcs) : srcs_(std::move(srcs)) {
    for (size_t i = 0; i < srcs_.size(); ++i) Push(i);
    Advance();
  }
  bool Valid() const { return valid_; }
  const std::string& key() const { return key_; }
  const std::string& value() const { return value_; }
  ValueType type() const { return type_; }
  void Next() { Advance(); }

 private:
  struct Item {
    std::string key;
    size_t rank;
    bool operator>(const Item& o) const { return key != o.key ? key > o.key : rank > o.rank; }
  };
  void Push(size_t i) {
    if (srcs_[i]->Valid()) heap_.push(Item{std::string(srcs_[i]->key()), i});
  }
  // Pops the smallest key; the newest source (lowest rank) wins, older duplicates are skipped.
  void Advance() {
    if (heap_.empty()) {
      valid_ = false;
      return;
    }
    Item top = heap_.top();
    heap_.pop();
    Source* s = srcs_[top.rank].get();
    key_ = top.key;
    value_.assign(s->value());
    type_ = s->type();
    s->Next();
    Push(top.rank);
    while (!heap_.empty() && heap_.top().key == key_) {
      size_t r = heap_.top().rank;
      heap_.pop();
      srcs_[r]->Next();
      Push(r);
    }
    valid_ = true;
  }
  std::vector<std::unique_ptr<Source>> srcs_;
  std::priority_queue<Item, std::vector<Item>, std::greater<Item>> heap_;
  bool valid_ = false;
  std::string key_, value_;
  ValueType type_ = ValueType::kValue;
};

}  // namespace

struct DB::Impl {
  std::string dir;
  Options opts;
  std::mutex mu;
  std::unique_ptr<SkipList> mem;
  size_t mem_bytes = 0;
  WalWriter wal;
  uint64_t wal_number = 0;
  uint64_t next_file = 1;
  std::vector<std::vector<FileMeta>> levels;
  std::map<uint64_t, std::shared_ptr<SSTableReader>> tables;
  std::vector<std::string> compact_pointer;  // round-robin cursor per level
  DBStats stats;
  ReadStats rstats;

  std::string TablePath(uint64_t n) const { return dir + "/" + std::to_string(n) + ".sst"; }
  std::string WalPath(uint64_t n) const { return dir + "/" + std::to_string(n) + ".wal"; }

  uint64_t LevelBytes(int level) const {
    uint64_t s = 0;
    for (auto& f : levels[level]) s += f.size;
    return s;
  }
  uint64_t MaxBytesForLevel(int level) const {
    uint64_t b = opts.level1_max_bytes;
    for (int i = 1; i < level; ++i) b *= 10;
    return b;
  }

  bool WriteManifest() {
    std::string tmp = dir + "/MANIFEST.tmp";
    {
      std::ofstream out(tmp, std::ios::trunc);
      out << "next_file " << next_file << "\n";
      out << "wal " << wal_number << "\n";
      for (size_t l = 0; l < levels.size(); ++l)
        for (auto& f : levels[l])
          out << "file " << l << " " << f.number << " " << f.size << " " << Hex(f.smallest) << " " << Hex(f.largest)
              << "\n";
      out.flush();
      if (!out) return false;
    }
    int fd = ::open(tmp.c_str(), O_RDONLY);
    if (fd >= 0) {
      ::fsync(fd);
      ::close(fd);
    }
    if (std::rename(tmp.c_str(), (dir + "/MANIFEST").c_str()) != 0) return false;
    FsyncDir(dir);
    return true;
  }

  bool LoadManifest() {
    std::ifstream in(dir + "/MANIFEST");
    if (!in) return true;  // fresh DB
    std::string line;
    while (std::getline(in, line)) {
      std::istringstream ss(line);
      std::string tag;
      ss >> tag;
      if (tag == "next_file") {
        ss >> next_file;
      } else if (tag == "wal") {
        ss >> wal_number;
      } else if (tag == "file") {
        int l;
        FileMeta f;
        std::string s, g;
        ss >> l >> f.number >> f.size >> s >> g;
        f.smallest = Unhex(s);
        f.largest = Unhex(g);
        if (l < 0 || l >= opts.num_levels) return false;
        auto t = SSTableReader::Open(TablePath(f.number));
        if (!t) return false;
        tables[f.number] = t;
        levels[l].push_back(f);
      }
    }
    return true;
  }

  void RemoveObsoleteFiles() {
    std::set<uint64_t> live;
    for (auto& lv : levels)
      for (auto& f : lv) live.insert(f.number);
    DIR* d = ::opendir(dir.c_str());
    if (!d) return;
    std::vector<std::string> doomed;
    while (dirent* e = ::readdir(d)) {
      std::string name = e->d_name;
      unsigned long long n;
      char ext[8] = {0};
      if (std::sscanf(name.c_str(), "%llu.%7s", &n, ext) == 2) {
        std::string x = ext;
        if ((x == "sst" && !live.count(n)) || (x == "wal" && n < wal_number)) doomed.push_back(dir + "/" + name);
      }
    }
    ::closedir(d);
    for (auto& p : doomed) std::remove(p.c_str());
  }

  std::vector<uint64_t> ListWals() {
    std::vector<uint64_t> out;
    DIR* d = ::opendir(dir.c_str());
    if (!d) return out;
    while (dirent* e = ::readdir(d)) {
      unsigned long long n;
      char ext[8] = {0};
      if (std::sscanf(e->d_name, "%llu.%7s", &n, ext) == 2 && std::string(ext) == "wal" && n >= wal_number)
        out.push_back(n);
    }
    ::closedir(d);
    std::sort(out.begin(), out.end());
    return out;
  }

  void ApplyToMem(ValueType t, std::string_view k, std::string_view v) {
    long delta = mem->Insert(k, v, t);
    mem_bytes = static_cast<size_t>(static_cast<long>(mem_bytes) + delta);
  }

  // Writes sorted entries from `it` into one or more SSTables at `level`.
  template <typename Iter>
  bool WriteTables(Iter& it, bool drop_tombstones, bool split, std::vector<FileMeta>* out, uint64_t* bytes) {
    std::unique_ptr<SSTableWriter> w;
    uint64_t num = 0;
    auto finish = [&]() -> bool {
      if (!w) return true;
      if (w->NumEntries() == 0) {
        w.reset();
        std::remove(TablePath(num).c_str());
        return true;
      }
      FileMeta f{num, 0, w->smallest(), w->largest()};
      if (!w->Finish(true)) return false;
      f.size = w->FileSize();
      *bytes += f.size;
      auto t = SSTableReader::Open(TablePath(num));
      if (!t) return false;
      tables[num] = t;
      out->push_back(f);
      w.reset();
      return true;
    };
    for (; it.Valid(); it.Next()) {
      if (drop_tombstones && it.type() == ValueType::kDeletion) continue;
      if (!w) {
        num = next_file++;
        w = std::make_unique<SSTableWriter>(TablePath(num), opts.block_bytes, opts.bloom_bits_per_key);
        if (!w->ok()) return false;
      }
      w->Add(it.key(), it.type(), it.value());
      if (split && w->FileSize() >= opts.target_file_bytes && !finish()) return false;
    }
    return finish();
  }

  bool FlushMemtable() {
    if (mem->Count() == 0) return true;
    // 1. Start a new WAL so new writes never land in the one we are about to retire.
    uint64_t new_wal = next_file++;
    wal.Close();
    if (!wal.Open(WalPath(new_wal))) return false;
    // 2. Memtable -> one L0 table.
    SkipList::Iterator it(mem.get());
    it.SeekToFirst();
    std::vector<FileMeta> out;
    uint64_t bytes = 0;
    if (!WriteTables(it, /*drop_tombstones=*/false, /*split=*/false, &out, &bytes)) return false;
    for (auto& f : out) levels[0].push_back(f);
    stats.flush_bytes_written += bytes;
    ++stats.flushes;
    // 3. Commit: MANIFEST now points at the new WAL; old WALs become obsolete.
    uint64_t old_wal = wal_number;
    wal_number = new_wal;
    if (!WriteManifest()) return false;
    for (uint64_t n = old_wal; n < new_wal; ++n) std::remove(WalPath(n).c_str());
    mem = std::make_unique<SkipList>();
    mem_bytes = 0;
    MaybeCompact();
    return true;
  }

  static bool Overlaps(const FileMeta& f, const std::string& lo, const std::string& hi) {
    return !(f.largest < lo || f.smallest > hi);
  }

  std::vector<size_t> OverlappingFiles(int level, const std::string& lo, const std::string& hi) const {
    std::vector<size_t> idx;
    for (size_t i = 0; i < levels[level].size(); ++i)
      if (Overlaps(levels[level][i], lo, hi)) idx.push_back(i);
    return idx;
  }

  // Merges `inputs` (from `level`) with overlapping files of level+1 into level+1.
  bool DoCompaction(int level, std::vector<size_t> inputs) {
    const int out_level = level + 1;
    std::string lo, hi;
    bool first = true;
    for (size_t i : inputs) {
      auto& f = levels[level][i];
      if (first || f.smallest < lo) lo = f.smallest;
      if (first || f.largest > hi) hi = f.largest;
      first = false;
    }
    std::vector<size_t> next = OverlappingFiles(out_level, lo, hi);

    // Trivial move: nothing to merge with, so re-link the files one level down
    // without rewriting them (sequential loads then cost ~zero compaction I/O).
    bool disjoint = true;
    if (level == 0) {
      std::vector<const FileMeta*> fs;
      for (size_t i : inputs) fs.push_back(&levels[0][i]);
      std::sort(fs.begin(), fs.end(), [](auto* a, auto* b) { return a->smallest < b->smallest; });
      for (size_t i = 1; i < fs.size(); ++i)
        if (!(fs[i - 1]->largest < fs[i]->smallest)) disjoint = false;
    }
    if (next.empty() && disjoint && opts.allow_trivial_move) {
      std::vector<size_t> idx = inputs;
      std::sort(idx.rbegin(), idx.rend());
      for (size_t i : idx) {
        levels[out_level].push_back(levels[level][i]);
        levels[level].erase(levels[level].begin() + static_cast<long>(i));
      }
      std::sort(levels[out_level].begin(), levels[out_level].end(),
                [](const FileMeta& a, const FileMeta& b) { return a.smallest < b.smallest; });
      if (!WriteManifest()) return false;
      compact_pointer[level] = hi;
      ++stats.trivial_moves;
      return true;
    }

    // Sources ordered newest -> oldest. L0 files: higher file number is newer.
    std::vector<std::unique_ptr<Source>> srcs;
    std::vector<size_t> ordered = inputs;
    if (level == 0)
      std::sort(ordered.begin(), ordered.end(),
                [&](size_t a, size_t b) { return levels[0][a].number > levels[0][b].number; });
    uint64_t read_bytes = 0;
    for (size_t i : ordered) {
      srcs.push_back(std::make_unique<TableSource>(tables[levels[level][i].number], ""));
      read_bytes += levels[level][i].size;
    }
    std::vector<std::shared_ptr<const SSTableReader>> nt;
    for (size_t i : next) {
      nt.push_back(tables[levels[out_level][i].number]);
      read_bytes += levels[out_level][i].size;
    }
    if (!nt.empty()) srcs.push_back(std::make_unique<LevelSource>(nt, ""));

    // Tombstones can be dropped once no deeper level may still hold an older value.
    // A selected next-level table can extend beyond the input range. Its whole
    // contents are merged, so its tombstones need the same deeper-level check.
    for (size_t i : next) {
      lo = std::min(lo, levels[out_level][i].smallest);
      hi = std::max(hi, levels[out_level][i].largest);
    }
    bool bottom = true;
    for (int l = out_level + 1; l < opts.num_levels && bottom; ++l)
      if (!OverlappingFiles(l, lo, hi).empty()) bottom = false;

    MergingIterator mit(std::move(srcs));
    std::vector<FileMeta> out;
    uint64_t bytes = 0;
    if (!WriteTables(mit, bottom, /*split=*/true, &out, &bytes)) return false;

    std::vector<uint64_t> doomed;
    auto erase_idx = [&](int l, std::vector<size_t> idx) {
      std::sort(idx.rbegin(), idx.rend());
      for (size_t i : idx) {
        doomed.push_back(levels[l][i].number);
        levels[l].erase(levels[l].begin() + static_cast<long>(i));
      }
    };
    erase_idx(level, inputs);
    erase_idx(out_level, next);
    for (auto& f : out) levels[out_level].push_back(f);
    std::sort(levels[out_level].begin(), levels[out_level].end(),
              [](const FileMeta& a, const FileMeta& b) { return a.smallest < b.smallest; });
    if (!WriteManifest()) return false;
    for (uint64_t n : doomed) {
      tables.erase(n);
      std::remove(TablePath(n).c_str());
    }
    compact_pointer[level] = hi;
    stats.compaction_bytes_read += read_bytes;
    stats.compaction_bytes_written += bytes;
    ++stats.compactions;
    return true;
  }

  void MaybeCompact() {
    while (true) {
      if (static_cast<int>(levels[0].size()) >= opts.l0_compaction_trigger) {
        std::vector<size_t> all(levels[0].size());
        for (size_t i = 0; i < all.size(); ++i) all[i] = i;
        if (!DoCompaction(0, all)) return;
        continue;
      }
      int pick = -1;
      double best = 1.0;
      for (int l = 1; l + 1 < opts.num_levels; ++l) {
        double score = double(LevelBytes(l)) / double(MaxBytesForLevel(l));
        if (score > best) {
          best = score;
          pick = l;
        }
      }
      if (pick < 0) return;
      // Round-robin: first file whose largest key is beyond the last compacted key.
      size_t chosen = 0;
      for (size_t i = 0; i < levels[pick].size(); ++i)
        if (levels[pick][i].largest > compact_pointer[pick]) {
          chosen = i;
          break;
        }
      if (!DoCompaction(pick, {chosen})) return;
    }
  }

  void FillShape(DBStats* s) const {
    s->files_per_level.clear();
    s->bytes_per_level.clear();
    for (int l = 0; l < opts.num_levels; ++l) {
      s->files_per_level.push_back(static_cast<int>(levels[l].size()));
      s->bytes_per_level.push_back(LevelBytes(l));
    }
  }
};

DB::DB(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}
DB::~DB() {
  if (impl_) impl_->wal.Close();
}

std::unique_ptr<DB> DB::Open(const std::string& dir, const Options& opts) {
  ::mkdir(dir.c_str(), 0755);
  auto impl = std::make_unique<Impl>();
  impl->dir = dir;
  impl->opts = opts;
  impl->levels.resize(opts.num_levels);
  impl->compact_pointer.resize(opts.num_levels);
  impl->mem = std::make_unique<SkipList>();
  if (!impl->LoadManifest()) return nullptr;
  // Replay every WAL that is not yet covered by an SSTable, oldest first.
  for (uint64_t n : impl->ListWals()) {
    auto r = ReplayWal(impl->WalPath(n), [&](ValueType t, std::string_view k, std::string_view v) {
      impl->ApplyToMem(t, k, v);
    });
    impl->stats.wal_records_recovered += r.records;
    impl->stats.wal_tail_corrupted |= r.tail_corrupted;
    impl->next_file = std::max(impl->next_file, n + 1);
  }
  impl->RemoveObsoleteFiles();
  if (impl->mem->Count() > 0) {
    // Persist recovered data, then continue on a fresh WAL.
    if (!impl->FlushMemtable()) return nullptr;
  } else {
    impl->wal_number = impl->next_file++;
    if (!impl->wal.Open(impl->WalPath(impl->wal_number)) || !impl->WriteManifest()) return nullptr;
  }
  impl->RemoveObsoleteFiles();
  return std::unique_ptr<DB>(new DB(std::move(impl)));
}

bool DB::Put(std::string_view key, std::string_view value) {
  std::lock_guard<std::mutex> l(impl_->mu);
  auto& d = *impl_;
  uint64_t before = d.wal.bytes_written();
  if (!d.wal.Append(ValueType::kValue, key, value, d.opts.sync_wal)) return false;
  d.stats.wal_bytes_written += d.wal.bytes_written() - before;
  d.stats.user_bytes_written += key.size() + value.size();
  d.ApplyToMem(ValueType::kValue, key, value);
  if (d.mem_bytes >= d.opts.memtable_bytes) return d.FlushMemtable();
  return true;
}

bool DB::Delete(std::string_view key) {
  std::lock_guard<std::mutex> l(impl_->mu);
  auto& d = *impl_;
  uint64_t before = d.wal.bytes_written();
  if (!d.wal.Append(ValueType::kDeletion, key, "", d.opts.sync_wal)) return false;
  d.stats.wal_bytes_written += d.wal.bytes_written() - before;
  d.stats.user_bytes_written += key.size();
  d.ApplyToMem(ValueType::kDeletion, key, "");
  if (d.mem_bytes >= d.opts.memtable_bytes) return d.FlushMemtable();
  return true;
}

std::optional<std::string> DB::Get(std::string_view key) {
  std::lock_guard<std::mutex> l(impl_->mu);
  auto& d = *impl_;
  if (auto* n = d.mem->Find(key)) {
    if (n->type == ValueType::kDeletion) return std::nullopt;
    return n->value;
  }
  std::string v;
  // L0 files may overlap: newest first.
  for (auto it = d.levels[0].rbegin(); it != d.levels[0].rend(); ++it) {
    auto r = d.tables[it->number]->Get(key, &v, &d.rstats);
    if (r == SSTableReader::GetResult::kFound) return v;
    if (r == SSTableReader::GetResult::kDeleted) return std::nullopt;
  }
  // L1+: files are disjoint and sorted; binary search for the candidate.
  for (int lvl = 1; lvl < d.opts.num_levels; ++lvl) {
    auto& files = d.levels[lvl];
    auto it = std::lower_bound(files.begin(), files.end(), key,
                               [](const FileMeta& f, std::string_view k) { return std::string_view(f.largest) < k; });
    if (it == files.end() || std::string_view(it->smallest) > key) continue;
    auto r = d.tables[it->number]->Get(key, &v, &d.rstats);
    if (r == SSTableReader::GetResult::kFound) return v;
    if (r == SSTableReader::GetResult::kDeleted) return std::nullopt;
  }
  return std::nullopt;
}

std::vector<std::pair<std::string, std::string>> DB::Scan(std::string_view start, std::string_view end,
                                                          size_t limit) {
  std::lock_guard<std::mutex> l(impl_->mu);
  auto& d = *impl_;
  std::vector<std::unique_ptr<Source>> srcs;
  srcs.push_back(std::make_unique<MemSource>(d.mem.get(), start));
  for (auto it = d.levels[0].rbegin(); it != d.levels[0].rend(); ++it)
    srcs.push_back(std::make_unique<TableSource>(d.tables[it->number], start));
  for (int lvl = 1; lvl < d.opts.num_levels; ++lvl) {
    if (d.levels[lvl].empty()) continue;
    std::vector<std::shared_ptr<const SSTableReader>> ts;
    for (auto& f : d.levels[lvl]) ts.push_back(d.tables[f.number]);
    srcs.push_back(std::make_unique<LevelSource>(ts, start));
  }
  MergingIterator mit(std::move(srcs));
  std::vector<std::pair<std::string, std::string>> out;
  for (; mit.Valid() && out.size() < limit; mit.Next()) {
    if (!end.empty() && mit.key() >= end) break;
    if (mit.type() == ValueType::kDeletion) continue;
    out.emplace_back(mit.key(), mit.value());
  }
  return out;
}

bool DB::Flush() {
  std::lock_guard<std::mutex> l(impl_->mu);
  return impl_->FlushMemtable();
}

void DB::CompactAll() {
  std::lock_guard<std::mutex> l(impl_->mu);
  auto& d = *impl_;
  d.FlushMemtable();
  for (int lvl = 0; lvl + 1 < d.opts.num_levels; ++lvl) {
    if (d.levels[lvl].empty()) continue;
    std::vector<size_t> all(d.levels[lvl].size());
    for (size_t i = 0; i < all.size(); ++i) all[i] = i;
    d.DoCompaction(lvl, all);
  }
}

DBStats DB::Stats() {
  std::lock_guard<std::mutex> l(impl_->mu);
  DBStats s = impl_->stats;
  s.bloom_checks = impl_->rstats.bloom_checks;
  s.bloom_negatives = impl_->rstats.bloom_negatives;
  s.bloom_false_positives = impl_->rstats.bloom_false_positives;
  s.block_reads = impl_->rstats.block_reads;
  impl_->FillShape(&s);
  return s;
}

}  // namespace lsmkv
