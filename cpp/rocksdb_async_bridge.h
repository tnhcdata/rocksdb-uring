#ifndef ROCKSDB_ASYNC_BRIDGE_H_
#define ROCKSDB_ASYNC_BRIDGE_H_

#include <stddef.h>
#include <stdint.h>

#include "rocksdb/c.h"

#ifdef __cplusplus
extern "C" {
#endif

// Result status tag delivered to Rust callbacks.
typedef enum RocksdbAsyncStatusTag {
  ROCKSDB_ASYNC_OK = 0,
  ROCKSDB_ASYNC_NOT_FOUND = 1,
  ROCKSDB_ASYNC_ERROR = 2,
} RocksdbAsyncStatusTag;

// Subset of rocksdb::ReadOptions relevant to async io_uring reads.
typedef struct RocksdbAsyncReadOpts {
  uint8_t async_io;
  uint8_t optimize_multiget_for_io;
  uint8_t verify_checksums;
  uint8_t fill_cache;
  uint64_t io_timeout_us;
} RocksdbAsyncReadOpts;

// One item in a MultiGetAsync completion batch.
// Borrowed only for the duration of the callback; Rust must copy any needed bytes.
typedef struct RocksdbAsyncResultItem {
  uint8_t tag;  // RocksdbAsyncStatusTag
  const char* ptr;
  size_t len;
} RocksdbAsyncResultItem;

// Called once when DB::GetAsync finishes (either inline in fallback mode, or on
// a RocksDBAsyncRead io_uring EventBase thread when built with coroutines+io_uring).
// `ptr`/`len` holds value bytes when tag == ROCKSDB_ASYNC_OK, error message when
// tag == ROCKSDB_ASYNC_ERROR, and NULL/0 when tag == ROCKSDB_ASYNC_NOT_FOUND.
typedef void (*RocksdbGetAsyncCallback)(void* user_data, uint8_t tag,
                                        const char* ptr, size_t len);

// Called once when DB::MultiGetAsync finishes.
typedef void (*RocksdbMultiGetAsyncCallback)(
    void* user_data, const RocksdbAsyncResultItem* items, size_t num_items);

// Releases the Rust Arc<DB> guard AFTER all PinnableSlices/Statuses are destroyed.
typedef void (*RocksdbReleaseDbGuardFn)(void* db_guard);

// Returns 1 if `db` has both a native CoroDB interface AND a live FileSystem
// read IOExecutor (i.e. RocksDB was built with `coroutines` + `io-uring` on
// Linux and opened with read_io_executor_threads > 0), 0 otherwise.
uint8_t rocksdb_bridge_has_async_executor(rocksdb_t* db);

// Issues rocksdb::DB::GetAsync on the default column family.
// Always invokes `cb` exactly once and then `release_db(db_guard)` exactly once,
// even if an exception occurs synchronously.
void rocksdb_bridge_get_async(rocksdb_t* db, const RocksdbAsyncReadOpts* opts,
                              const char* key_ptr, size_t key_len,
                              RocksdbGetAsyncCallback cb, void* user_data,
                              RocksdbReleaseDbGuardFn release_db,
                              void* db_guard);

// Issues rocksdb::DB::MultiGetAsync on the default column family.
// Always invokes `cb` exactly once and then `release_db(db_guard)` exactly once,
// even if an exception occurs synchronously.
void rocksdb_bridge_multi_get_async(rocksdb_t* db,
                                    const RocksdbAsyncReadOpts* opts,
                                    size_t num_keys, const char* const* key_ptrs,
                                    const size_t* key_lens,
                                    uint8_t sorted_input,
                                    RocksdbMultiGetAsyncCallback cb,
                                    void* user_data,
                                    RocksdbReleaseDbGuardFn release_db,
                                    void* db_guard);

#ifdef __cplusplus
}
#endif

#endif  // ROCKSDB_ASYNC_BRIDGE_H_
