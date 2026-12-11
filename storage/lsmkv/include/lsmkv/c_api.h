/* Plain-C interface for FFI (Python ctypes in storage/kvstore). Thread-safe: DB serialises writers internally. */
#pragma once
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct lsmkv_db lsmkv_db;

/* memtable_bytes == 0 selects the default (4 MiB); bloom_bits < 0 selects the default (10). Returns NULL on failure. */
lsmkv_db* lsmkv_open(const char* dir, uint64_t memtable_bytes, int bloom_bits);
void lsmkv_close(lsmkv_db* db);
int lsmkv_put(lsmkv_db* db, const void* key, size_t klen, const void* val, size_t vlen);  /* 0 = ok */
int lsmkv_delete(lsmkv_db* db, const void* key, size_t klen);
/* Copies up to cap bytes of the value to out; *vlen receives the full length. Returns 1 found, 0 missing. */
int lsmkv_get(lsmkv_db* db, const void* key, size_t klen, void* out, size_t cap, size_t* vlen);
/* n fixed-width keys (klen bytes each) -> n fixed-width values (vlen bytes each); found[i] = 1/0 (missing values are
 * zero-filled). Returns the number of keys found. A stored value of a different length counts as missing. */
int64_t lsmkv_multiget_fixed(lsmkv_db* db, const uint8_t* keys, size_t n, size_t klen, uint8_t* out, size_t vlen,
                             uint8_t* found);
/* n fixed-width pairs written in order (later duplicates win). Returns 0 on success. */
int lsmkv_multiput_fixed(lsmkv_db* db, const uint8_t* keys, size_t n, size_t klen, const uint8_t* vals, size_t vlen);
int lsmkv_flush(lsmkv_db* db);
void lsmkv_compact_all(lsmkv_db* db);
/* JSON statistics (write amplification, bloom counters, files per level) into buf; returns bytes needed. */
size_t lsmkv_stats_json(lsmkv_db* db, char* buf, size_t cap);

#ifdef __cplusplus
}
#endif
