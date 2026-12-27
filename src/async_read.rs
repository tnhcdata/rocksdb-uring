//! Non-blocking FFI bridge to RocksDB 11.14 `DB::GetAsync` / `DB::MultiGetAsync`
//! backed by Folly C++20 coroutines and `folly::IoUringBackend`.
//!
//! Only compiled when `--features io-uring-coroutines` is enabled.

use std::ffi::c_void;
use std::slice;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};

use bytes::Bytes;
use libc::{c_char, size_t};
use rust_librocksdb_sys as ffi;
use rust_rocksdb::{AsRawPtr, DB};
use tokio::sync::oneshot;

use crate::store::{ReadOpts, StoreError};

const ROCKSDB_ASYNC_OK: u8 = 0;
const ROCKSDB_ASYNC_NOT_FOUND: u8 = 1;
const ROCKSDB_ASYNC_ERROR: u8 = 2;

/// Tracks in-flight C++ `DB::GetAsync` / `DB::MultiGetAsync` operations so
/// `KvStore::shutdown` can wait for all active callbacks to finish cleanly.
pub(crate) struct AsyncReadTracker {
    in_flight: AtomicUsize,
    lock: Mutex<()>,
    drained: Condvar,
}

impl AsyncReadTracker {
    pub(crate) fn new() -> Self {
        Self {
            in_flight: AtomicUsize::new(0),
            lock: Mutex::new(()),
            drained: Condvar::new(),
        }
    }

    /// Registers one in-flight async read if `closed` is not set.
    ///
    /// Uses `SeqCst` ordering paired with `closed.store(true, SeqCst)` before
    /// `wait_drained()` so `wait_drained()` cannot return while a new request
    /// is about to be dispatched to C++.
    fn try_enter(self: &Arc<Self>, closed: &AtomicBool, db: &Arc<DB>) -> Option<Box<DbGuard>> {
        self.in_flight.fetch_add(1, Ordering::SeqCst);
        if closed.load(Ordering::SeqCst) {
            self.exit();
            return None;
        }
        Some(Box::new(DbGuard {
            _db: Arc::clone(db),
            tracker: Arc::clone(self),
        }))
    }

    fn exit(&self) {
        if self.in_flight.fetch_sub(1, Ordering::SeqCst) == 1 {
            let _guard = self.lock.lock().unwrap();
            self.drained.notify_all();
        }
    }

    pub(crate) fn wait_drained(&self) {
        if self.in_flight.load(Ordering::SeqCst) == 0 {
            return;
        }
        let mut guard = self.lock.lock().unwrap();
        while self.in_flight.load(Ordering::SeqCst) > 0 {
            guard = self.drained.wait(guard).unwrap();
        }
    }
}

/// Owned by the C++ request until `OnComplete()` finishes.
///
/// Field declaration order matters: `_db` drops before `tracker` decrements
/// `in_flight`, and C++ destroys all `PinnableSlice`s before invoking
/// `release_db_guard`.
struct DbGuard {
    _db: Arc<DB>,
    tracker: Arc<AsyncReadTracker>,
}

impl Drop for DbGuard {
    fn drop(&mut self) {
        self.tracker.exit();
    }
}

#[repr(C)]
#[derive(Debug, Clone, Copy)]
struct RocksdbAsyncReadOpts {
    async_io: u8,
    optimize_multiget_for_io: u8,
    verify_checksums: u8,
    fill_cache: u8,
    io_timeout_us: u64,
}

impl From<ReadOpts> for RocksdbAsyncReadOpts {
    fn from(o: ReadOpts) -> Self {
        Self {
            async_io: 1,
            optimize_multiget_for_io: 1,
            verify_checksums: u8::from(o.verify_checksums),
            fill_cache: u8::from(o.fill_cache),
            io_timeout_us: 0,
        }
    }
}

#[repr(C)]
#[derive(Debug, Clone, Copy)]
struct RocksdbAsyncResultItem {
    tag: u8,
    ptr: *const c_char,
    len: size_t,
}

type GetAsyncCallback =
    unsafe extern "C" fn(user_data: *mut c_void, tag: u8, ptr: *const c_char, len: size_t);

type MultiGetAsyncCallback = unsafe extern "C" fn(
    user_data: *mut c_void,
    items: *const RocksdbAsyncResultItem,
    num_items: size_t,
);

type ReleaseDbGuardFn = unsafe extern "C" fn(db_guard: *mut c_void);

unsafe extern "C" {
    fn rocksdb_bridge_has_async_executor(db: *mut ffi::rocksdb_t) -> u8;

    fn rocksdb_bridge_get_async(
        db: *mut ffi::rocksdb_t,
        opts: *const RocksdbAsyncReadOpts,
        key_ptr: *const c_char,
        key_len: size_t,
        cb: GetAsyncCallback,
        user_data: *mut c_void,
        release_db: ReleaseDbGuardFn,
        db_guard: *mut c_void,
    );

    fn rocksdb_bridge_multi_get_async(
        db: *mut ffi::rocksdb_t,
        opts: *const RocksdbAsyncReadOpts,
        num_keys: size_t,
        key_ptrs: *const *const c_char,
        key_lens: *const size_t,
        sorted_input: u8,
        cb: MultiGetAsyncCallback,
        user_data: *mut c_void,
        release_db: ReleaseDbGuardFn,
        db_guard: *mut c_void,
    );
}

/// Returns `true` if `db` has both a C++ `CoroDB` interface and a live
/// `PosixFileSystem` `folly::IOExecutor` (`IoUringBackend`).
pub(crate) fn has_async_executor(db: &DB) -> bool {
    unsafe { rocksdb_bridge_has_async_executor(db.as_raw_ptr()) != 0 }
}

/// Dispatches a non-blocking single-key `DB::GetAsync` onto RocksDB's
/// `RocksDBAsyncRead` `io_uring` executor without blocking Tokio workers.
pub(crate) async fn get_async(
    db: &Arc<DB>,
    closed: &AtomicBool,
    tracker: &Arc<AsyncReadTracker>,
    key: &[u8],
    opts: ReadOpts,
) -> Result<Option<Bytes>, StoreError> {
    // Keep raw pointers scoped before `.await` so the returned Future is `Send`.
    let rx = {
        let Some(guard) = tracker.try_enter(closed, db) else {
            return Err(StoreError::Closed);
        };
        let (tx, rx) = oneshot::channel::<Result<Option<Bytes>, StoreError>>();
        let tx_ptr = Box::into_raw(Box::new(tx)).cast::<c_void>();
        let db_guard = Box::into_raw(guard).cast::<c_void>();
        let c_opts = RocksdbAsyncReadOpts::from(opts);

        unsafe {
            rocksdb_bridge_get_async(
                db.as_raw_ptr(),
                &c_opts,
                key.as_ptr().cast::<c_char>(),
                key.len(),
                get_async_trampoline,
                tx_ptr,
                release_db_guard,
                db_guard,
            );
        }
        rx
    };

    rx.await.map_err(|_| StoreError::Closed)?
}

/// Dispatches a non-blocking multi-key `DB::MultiGetAsync` onto RocksDB's
/// `RocksDBAsyncRead` `io_uring` executor (cross-SST parallel via C++20 coroutines).
pub(crate) async fn multi_get_async(
    db: &Arc<DB>,
    closed: &AtomicBool,
    tracker: &Arc<AsyncReadTracker>,
    keys: &[Bytes],
    sorted: bool,
    opts: ReadOpts,
) -> Result<Vec<Result<Option<Bytes>, StoreError>>, StoreError> {
    let rx = {
        let Some(guard) = tracker.try_enter(closed, db) else {
            return Err(StoreError::Closed);
        };
        if keys.is_empty() {
            drop(guard);
            return Ok(Vec::new());
        }
        let (tx, rx) = oneshot::channel::<Vec<Result<Option<Bytes>, StoreError>>>();
        let tx_ptr = Box::into_raw(Box::new(tx)).cast::<c_void>();
        let db_guard = Box::into_raw(guard).cast::<c_void>();
        let c_opts = RocksdbAsyncReadOpts::from(opts);

        let key_ptrs: Vec<*const c_char> =
            keys.iter().map(|k| k.as_ptr().cast::<c_char>()).collect();
        let key_lens: Vec<size_t> = keys.iter().map(|k| k.len()).collect();

        unsafe {
            rocksdb_bridge_multi_get_async(
                db.as_raw_ptr(),
                &c_opts,
                keys.len(),
                key_ptrs.as_ptr(),
                key_lens.as_ptr(),
                u8::from(sorted),
                multi_get_async_trampoline,
                tx_ptr,
                release_db_guard,
                db_guard,
            );
        }
        rx
    };

    rx.await.map_err(|_| StoreError::Closed)
}

unsafe extern "C" fn get_async_trampoline(
    user_data: *mut c_void,
    tag: u8,
    ptr: *const c_char,
    len: size_t,
) {
    let tx = unsafe {
        Box::from_raw(user_data.cast::<oneshot::Sender<Result<Option<Bytes>, StoreError>>>())
    };
    let res = decode_item(tag, ptr, len);
    let _ = tx.send(res);
}

unsafe extern "C" fn multi_get_async_trampoline(
    user_data: *mut c_void,
    items: *const RocksdbAsyncResultItem,
    num_items: size_t,
) {
    let tx = unsafe {
        Box::from_raw(
            user_data.cast::<oneshot::Sender<Vec<Result<Option<Bytes>, StoreError>>>>(),
        )
    };
    let mut out = Vec::with_capacity(num_items);
    if num_items > 0 && !items.is_null() {
        let slice_items = unsafe { slice::from_raw_parts(items, num_items) };
        for item in slice_items {
            out.push(decode_item(item.tag, item.ptr, item.len));
        }
    }
    let _ = tx.send(out);
}

fn decode_item(tag: u8, ptr: *const c_char, len: size_t) -> Result<Option<Bytes>, StoreError> {
    match tag {
        ROCKSDB_ASYNC_OK => {
            let bytes = if len == 0 || ptr.is_null() {
                Bytes::new()
            } else {
                let raw = unsafe { slice::from_raw_parts(ptr.cast::<u8>(), len) };
                Bytes::copy_from_slice(raw)
            };
            Ok(Some(bytes))
        }
        ROCKSDB_ASYNC_NOT_FOUND => Ok(None),
        ROCKSDB_ASYNC_ERROR => {
            let msg = if len == 0 || ptr.is_null() {
                "unknown RocksDB error".to_string()
            } else {
                let raw = unsafe { slice::from_raw_parts(ptr.cast::<u8>(), len) };
                String::from_utf8_lossy(raw).into_owned()
            };
            Err(StoreError::RocksDb(msg))
        }
        other => Err(StoreError::RocksDb(format!(
            "unexpected status tag from async bridge: {other}"
        ))),
    }
}

unsafe extern "C" fn release_db_guard(db_guard: *mut c_void) {
    if !db_guard.is_null() {
        drop(unsafe { Box::from_raw(db_guard.cast::<DbGuard>()) });
    }
}
