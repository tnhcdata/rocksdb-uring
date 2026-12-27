#include "rocksdb_async_bridge.h"

#include <chrono>
#include <cstring>
#include <exception>
#include <memory>
#include <string>
#include <vector>

#include "rocksdb/db.h"
#include "rocksdb/file_system.h"
#include "rocksdb/options.h"
#include "rocksdb/slice.h"

namespace {

using ROCKSDB_NAMESPACE::ColumnFamilyHandle;
using ROCKSDB_NAMESPACE::DB;
using ROCKSDB_NAMESPACE::FileSystem;
using ROCKSDB_NAMESPACE::PinnableSlice;
using ROCKSDB_NAMESPACE::ReadOptions;
using ROCKSDB_NAMESPACE::Slice;
using ROCKSDB_NAMESPACE::Status;

// Matches `struct rocksdb_t { DB* rep; };` in RocksDB's db/c.cc (and
// rust-librocksdb-sys's own c_api_extensions.cc).
inline DB* UnwrapDb(rocksdb_t* db) { return *reinterpret_cast<DB**>(db); }

inline ReadOptions BuildReadOptions(const RocksdbAsyncReadOpts* opts) {
  ReadOptions ro;
  if (opts != nullptr) {
    ro.async_io = opts->async_io != 0;
    ro.optimize_multiget_for_io = opts->optimize_multiget_for_io != 0;
    ro.verify_checksums = opts->verify_checksums != 0;
    ro.fill_cache = opts->fill_cache != 0;
    if (opts->io_timeout_us > 0) {
      ro.io_timeout = std::chrono::microseconds(opts->io_timeout_us);
    }
  }
  return ro;
}

// Self-owning request state for DB::GetAsync.
//
// RocksDB's DB::GetAsync contract requires the DB, callback, key slice,
// PinnableSlice, and Status to stay alive until OnComplete() returns.
// Because a Rust Future (e.g. an Axum/Tonic/RESP request) can be cancelled or
// dropped at any time if a client disconnects, this heap object owns all inputs
// and outputs plus an opaque Rust Arc<DB> guard, and frees everything in strict
// order inside OnComplete():
//   1. Invoke Rust callback (copies value bytes / wakes tokio oneshot).
//   2. Destroy PinnableSlice & Status (unpins block cache handles while DB is alive).
//   3. Release Arc<DB> guard.
struct GetAsyncRequest final : public DB::AsyncCallback {
  ReadOptions read_opts;
  std::string key;
  PinnableSlice value;
  Status status;
  RocksdbGetAsyncCallback cb;
  void* user_data;
  RocksdbReleaseDbGuardFn release_db;
  void* db_guard;

  GetAsyncRequest(ReadOptions ro, const char* key_ptr, size_t key_len,
                  RocksdbGetAsyncCallback callback, void* ud,
                  RocksdbReleaseDbGuardFn release, void* guard)
      : read_opts(std::move(ro)),
        key(key_ptr != nullptr ? key_ptr : "", key_len),
        cb(callback),
        user_data(ud),
        release_db(release),
        db_guard(guard) {}

  void OnComplete() override {
    std::unique_ptr<GetAsyncRequest> self(this);
    RocksdbReleaseDbGuardFn release = self->release_db;
    void* guard = self->db_guard;

    if (self->status.ok()) {
      self->cb(self->user_data, ROCKSDB_ASYNC_OK, self->value.data(),
               self->value.size());
    } else if (self->status.IsNotFound()) {
      self->cb(self->user_data, ROCKSDB_ASYNC_NOT_FOUND, nullptr, 0);
    } else {
      std::string err = self->status.ToString();
      self->cb(self->user_data, ROCKSDB_ASYNC_ERROR, err.data(), err.size());
    }

    // Destroy PinnableSlice before dropping the Rust Arc<DB> guard.
    self.reset();
    if (release != nullptr && guard != nullptr) {
      release(guard);
    }
  }
};

// Self-owning request state for DB::MultiGetAsync.
struct MultiGetAsyncRequest final : public DB::AsyncCallback {
  ReadOptions read_opts;
  std::vector<std::string> key_storage;
  std::vector<Slice> key_slices;
  std::vector<ColumnFamilyHandle*> cfs;
  std::vector<PinnableSlice> values;
  std::vector<Status> statuses;
  RocksdbMultiGetAsyncCallback cb;
  void* user_data;
  RocksdbReleaseDbGuardFn release_db;
  void* db_guard;

  MultiGetAsyncRequest(ReadOptions ro, ColumnFamilyHandle* cf, size_t num_keys,
                       const char* const* key_ptrs, const size_t* key_lens,
                       RocksdbMultiGetAsyncCallback callback, void* ud,
                       RocksdbReleaseDbGuardFn release, void* guard)
      : read_opts(std::move(ro)),
        cfs(num_keys, cf),
        values(num_keys),
        statuses(num_keys),
        cb(callback),
        user_data(ud),
        release_db(release),
        db_guard(guard) {
    key_storage.reserve(num_keys);
    key_slices.reserve(num_keys);
    for (size_t i = 0; i < num_keys; ++i) {
      key_storage.emplace_back(key_ptrs[i] != nullptr ? key_ptrs[i] : "",
                               key_lens[i]);
      key_slices.emplace_back(key_storage.back());
    }
  }

  void OnComplete() override {
    std::unique_ptr<MultiGetAsyncRequest> self(this);
    RocksdbReleaseDbGuardFn release = self->release_db;
    void* guard = self->db_guard;

    const size_t n = self->statuses.size();
    std::vector<RocksdbAsyncResultItem> items(n);
    std::vector<std::string> error_strings;

    for (size_t i = 0; i < n; ++i) {
      const Status& s = self->statuses[i];
      if (s.ok()) {
        items[i] = RocksdbAsyncResultItem{ROCKSDB_ASYNC_OK,
                                          self->values[i].data(),
                                          self->values[i].size()};
      } else if (s.IsNotFound()) {
        items[i] = RocksdbAsyncResultItem{ROCKSDB_ASYNC_NOT_FOUND, nullptr, 0};
      } else {
        error_strings.push_back(s.ToString());
        // Store index temporarily; finalize pointers after vector stops growing.
        items[i] = RocksdbAsyncResultItem{
            ROCKSDB_ASYNC_ERROR, nullptr, error_strings.size() - 1};
      }
    }
    for (size_t i = 0; i < n; ++i) {
      if (items[i].tag == ROCKSDB_ASYNC_ERROR) {
        const std::string& msg = error_strings[items[i].len];
        items[i].ptr = msg.data();
        items[i].len = msg.size();
      }
    }

    self->cb(self->user_data, items.data(), n);

    // Destroy all PinnableSlices before releasing the Rust Arc<DB> guard.
    self.reset();
    if (release != nullptr && guard != nullptr) {
      release(guard);
    }
  }
};

}  // namespace

extern "C" uint8_t rocksdb_bridge_has_async_executor(rocksdb_t* db) {
  if (db == nullptr) {
    return 0;
  }
  DB* rep = UnwrapDb(db);
  if (rep == nullptr || rep->GetCoroDB() == nullptr) {
    return 0;
  }
  FileSystem* fs = rep->GetFileSystem();
  return (fs != nullptr && fs->GetReadExecutor() != nullptr) ? 1 : 0;
}

extern "C" void rocksdb_bridge_get_async(rocksdb_t* db,
                                         const RocksdbAsyncReadOpts* opts,
                                         const char* key_ptr, size_t key_len,
                                         RocksdbGetAsyncCallback cb,
                                         void* user_data,
                                         RocksdbReleaseDbGuardFn release_db,
                                         void* db_guard) {
  if (db == nullptr) {
    static const char kNullDb[] = "null rocksdb_t handle";
    cb(user_data, ROCKSDB_ASYNC_ERROR, kNullDb, sizeof(kNullDb) - 1);
    if (release_db != nullptr && db_guard != nullptr) {
      release_db(db_guard);
    }
    return;
  }

  DB* rep = UnwrapDb(db);
  GetAsyncRequest* raw = nullptr;
  try {
    auto req = std::make_unique<GetAsyncRequest>(
        BuildReadOptions(opts), key_ptr, key_len, cb, user_data, release_db,
        db_guard);
    raw = req.release();
    rep->GetAsync(raw->read_opts, rep->DefaultColumnFamily(), Slice(raw->key),
                  &raw->value, /*timestamp=*/nullptr, raw->status, *raw);
  } catch (const std::exception& ex) {
    std::unique_ptr<GetAsyncRequest> cleanup(raw);
    const char* msg = ex.what();
    cb(user_data, ROCKSDB_ASYNC_ERROR, msg, std::strlen(msg));
    cleanup.reset();
    if (release_db != nullptr && db_guard != nullptr) {
      release_db(db_guard);
    }
  } catch (...) {
    std::unique_ptr<GetAsyncRequest> cleanup(raw);
    static const char kUnknown[] = "unknown C++ exception in DB::GetAsync";
    cb(user_data, ROCKSDB_ASYNC_ERROR, kUnknown, sizeof(kUnknown) - 1);
    cleanup.reset();
    if (release_db != nullptr && db_guard != nullptr) {
      release_db(db_guard);
    }
  }
}

extern "C" void rocksdb_bridge_multi_get_async(
    rocksdb_t* db, const RocksdbAsyncReadOpts* opts, size_t num_keys,
    const char* const* key_ptrs, const size_t* key_lens, uint8_t sorted_input,
    RocksdbMultiGetAsyncCallback cb, void* user_data,
    RocksdbReleaseDbGuardFn release_db, void* db_guard) {
  if (num_keys == 0) {
    cb(user_data, nullptr, 0);
    if (release_db != nullptr && db_guard != nullptr) {
      release_db(db_guard);
    }
    return;
  }

  if (db == nullptr) {
    static const char kNullDb[] = "null rocksdb_t handle";
    std::vector<RocksdbAsyncResultItem> items(
        num_keys, RocksdbAsyncResultItem{ROCKSDB_ASYNC_ERROR, kNullDb,
                                         sizeof(kNullDb) - 1});
    cb(user_data, items.data(), num_keys);
    if (release_db != nullptr && db_guard != nullptr) {
      release_db(db_guard);
    }
    return;
  }

  DB* rep = UnwrapDb(db);
  MultiGetAsyncRequest* raw = nullptr;
  try {
    auto req = std::make_unique<MultiGetAsyncRequest>(
        BuildReadOptions(opts), rep->DefaultColumnFamily(), num_keys, key_ptrs,
        key_lens, cb, user_data, release_db, db_guard);
    raw = req.release();
    rep->MultiGetAsync(raw->read_opts, num_keys, raw->cfs.data(),
                       raw->key_slices.data(), raw->values.data(),
                       /*timestamps=*/nullptr, raw->statuses.data(),
                       sorted_input != 0, *raw);
  } catch (const std::exception& ex) {
    std::unique_ptr<MultiGetAsyncRequest> cleanup(raw);
    const char* msg = ex.what();
    std::vector<RocksdbAsyncResultItem> items(
        num_keys,
        RocksdbAsyncResultItem{ROCKSDB_ASYNC_ERROR, msg, std::strlen(msg)});
    cb(user_data, items.data(), num_keys);
    cleanup.reset();
    if (release_db != nullptr && db_guard != nullptr) {
      release_db(db_guard);
    }
  } catch (...) {
    std::unique_ptr<MultiGetAsyncRequest> cleanup(raw);
    static const char kUnknown[] = "unknown C++ exception in DB::MultiGetAsync";
    std::vector<RocksdbAsyncResultItem> items(
        num_keys, RocksdbAsyncResultItem{ROCKSDB_ASYNC_ERROR, kUnknown,
                                         sizeof(kUnknown) - 1});
    cb(user_data, items.data(), num_keys);
    cleanup.reset();
    if (release_db != nullptr && db_guard != nullptr) {
      release_db(db_guard);
    }
  }
}
