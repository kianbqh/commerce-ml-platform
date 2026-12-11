#include "lsmkv/c_api.h"

#include <cstdio>
#include <cstring>
#include <string>

#include "lsmkv/db.h"

struct lsmkv_db {
  std::unique_ptr<lsmkv::DB> db;
};

extern "C" {

lsmkv_db* lsmkv_open(const char* dir, uint64_t memtable_bytes, int bloom_bits) {
  try {
    lsmkv::Options o;
    if (memtable_bytes) o.memtable_bytes = memtable_bytes;
    if (bloom_bits >= 0) o.bloom_bits_per_key = bloom_bits;
    auto db = lsmkv::DB::Open(dir, o);
    if (!db) return nullptr;
    return new lsmkv_db{std::move(db)};
  } catch (...) {
    return nullptr;
  }
}

void lsmkv_close(lsmkv_db* h) { delete h; }

int lsmkv_put(lsmkv_db* h, const void* k, size_t kl, const void* v, size_t vl) {
  return h->db->Put({static_cast<const char*>(k), kl}, {static_cast<const char*>(v), vl}) ? 0 : -1;
}
int lsmkv_delete(lsmkv_db* h, const void* k, size_t kl) {
  return h->db->Delete({static_cast<const char*>(k), kl}) ? 0 : -1;
}

int lsmkv_get(lsmkv_db* h, const void* k, size_t kl, void* out, size_t cap, size_t* vlen) {
  auto r = h->db->Get({static_cast<const char*>(k), kl});
  if (!r) return 0;
  if (vlen) *vlen = r->size();
  if (out && cap) std::memcpy(out, r->data(), r->size() < cap ? r->size() : cap);
  return 1;
}

int64_t lsmkv_multiget_fixed(lsmkv_db* h, const uint8_t* keys, size_t n, size_t kl, uint8_t* out, size_t vl,
                             uint8_t* found) {
  int64_t hits = 0;
  for (size_t i = 0; i < n; ++i) {
    auto r = h->db->Get({reinterpret_cast<const char*>(keys + i * kl), kl});
    if (r && r->size() == vl) {
      std::memcpy(out + i * vl, r->data(), vl);
      found[i] = 1;
      ++hits;
    } else {
      std::memset(out + i * vl, 0, vl);
      found[i] = 0;
    }
  }
  return hits;
}

int lsmkv_multiput_fixed(lsmkv_db* h, const uint8_t* keys, size_t n, size_t kl, const uint8_t* vals, size_t vl) {
  for (size_t i = 0; i < n; ++i)
    if (!h->db->Put({reinterpret_cast<const char*>(keys + i * kl), kl},
                    {reinterpret_cast<const char*>(vals + i * vl), vl}))
      return -1;
  return 0;
}

int lsmkv_flush(lsmkv_db* h) { return h->db->Flush() ? 0 : -1; }
void lsmkv_compact_all(lsmkv_db* h) { h->db->CompactAll(); }

size_t lsmkv_stats_json(lsmkv_db* h, char* buf, size_t cap) {
  auto s = h->db->Stats();
  std::string levels;
  for (size_t i = 0; i < s.files_per_level.size(); ++i)
    levels += (i ? "," : "") + std::to_string(s.files_per_level[i]);
  char tmp[1024];
  int n = std::snprintf(tmp, sizeof tmp,
                        "{\"write_amplification\":%.3f,\"sst_write_amplification\":%.3f,\"flushes\":%llu,"
                        "\"compactions\":%llu,\"trivial_moves\":%llu,\"bloom_checks\":%llu,\"bloom_negatives\":%llu,"
                        "\"bloom_false_positives\":%llu,\"block_reads\":%llu,\"files_per_level\":[%s]}",
                        s.WriteAmplification(), s.SSTWriteAmplification(), (unsigned long long)s.flushes,
                        (unsigned long long)s.compactions, (unsigned long long)s.trivial_moves,
                        (unsigned long long)s.bloom_checks, (unsigned long long)s.bloom_negatives,
                        (unsigned long long)s.bloom_false_positives, (unsigned long long)s.block_reads, levels.c_str());
  if (n < 0) return 0;
  if (buf && cap) std::snprintf(buf, cap, "%s", tmp);
  return (size_t)n + 1;
}

}  // extern "C"
