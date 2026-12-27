use std::fmt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::thread::JoinHandle;

use bytes::Bytes;
use clap::{ArgAction, Args};
use rust_rocksdb::{BlockBasedOptions, Cache, DB, Options, ReadOptions, WriteBatch, WriteOptions};
use tokio::sync::oneshot;

const SCAN_CHUNK_MAX_ITEMS: usize = 256;
const SCAN_CHUNK_MAX_BYTES: usize = 64 * 1024;
const SCAN_CHANNEL_CAPACITY: usize = 4;

const DEFAULT_READ_WORKERS: usize = 8;
const DEFAULT_WRITE_WORKERS: usize = 4;
const DEFAULT_SCAN_WORKERS: usize = 4;
const DEFAULT_QUEUE_CAPACITY: usize = 4096;
const DEFAULT_MAX_COALESCE_BATCH: usize = 32;
const DEFAULT_BLOCK_CACHE_MB: usize = 256;
const DEFAULT_DIRECT_READS: bool = true;
const DEFAULT_DIRECT_FLUSH_COMPACTION: bool = true;
const DEFAULT_FILL_CACHE: bool = true;
const DEFAULT_VERIFY_CHECKSUMS: bool = true;
const DEFAULT_SYNC_WRITES: bool = false;
const DEFAULT_DISABLE_WAL: bool = false;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Args)]
pub struct ReadOpts {
    /// Default ReadOptions::fill_cache (used by HTTP/RESP, overridable per gRPC request)
    #[arg(long, env = "KV_FILL_CACHE", value_name = "BOOL", action = ArgAction::Set, num_args = 0..=1, default_missing_value = "true", default_value_t = DEFAULT_FILL_CACHE, help_heading = "Default I/O Options")]
    pub fill_cache: bool,

    /// Default ReadOptions::verify_checksums (used by HTTP/RESP, overridable per gRPC request)
    #[arg(long, env = "KV_VERIFY_CHECKSUMS", value_name = "BOOL", action = ArgAction::Set, num_args = 0..=1, default_missing_value = "true", default_value_t = DEFAULT_VERIFY_CHECKSUMS, help_heading = "Default I/O Options")]
    pub verify_checksums: bool,
}

impl Default for ReadOpts {
    fn default() -> Self {
        Self {
            fill_cache: DEFAULT_FILL_CACHE,
            verify_checksums: DEFAULT_VERIFY_CHECKSUMS,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Args)]
pub struct WriteOpts {
    /// Default WriteOptions::sync (false = async WAL; used by HTTP/RESP, overridable per gRPC request)
    #[arg(long = "sync-writes", env = "KV_SYNC_WRITES", value_name = "BOOL", action = ArgAction::Set, num_args = 0..=1, default_missing_value = "true", default_value_t = DEFAULT_SYNC_WRITES, help_heading = "Default I/O Options")]
    pub sync: bool,

    /// Default WriteOptions::disable_wal (used by HTTP/RESP, overridable per gRPC request)
    #[arg(long, env = "KV_DISABLE_WAL", value_name = "BOOL", action = ArgAction::Set, num_args = 0..=1, default_missing_value = "true", default_value_t = DEFAULT_DISABLE_WAL, help_heading = "Default I/O Options")]
    pub disable_wal: bool,
}

impl Default for WriteOpts {
    fn default() -> Self {
        Self {
            sync: DEFAULT_SYNC_WRITES,
            disable_wal: DEFAULT_DISABLE_WAL,
        }
    }
}

#[derive(Debug, Clone, Copy, Args)]
pub struct StoreConfig {
    /// Dedicated read worker threads (or Folly IoUringBackend read executor threads under --features io-uring-coroutines)
    #[arg(long, env = "KV_READ_WORKERS", value_name = "N", default_value_t = DEFAULT_READ_WORKERS, help_heading = "Worker Pools")]
    pub read_workers: usize,

    /// Dedicated OS threads serving Put / Delete / WriteBatch operations
    #[arg(long, env = "KV_WRITE_WORKERS", value_name = "N", default_value_t = DEFAULT_WRITE_WORKERS, help_heading = "Worker Pools")]
    pub write_workers: usize,

    /// Dedicated OS threads serving streaming range/prefix Scans
    #[arg(long, env = "KV_SCAN_WORKERS", value_name = "N", default_value_t = DEFAULT_SCAN_WORKERS, help_heading = "Worker Pools")]
    pub scan_workers: usize,

    /// Bounded flume queue capacity per worker pool
    #[arg(long, env = "KV_QUEUE_CAPACITY", value_name = "N", default_value_t = DEFAULT_QUEUE_CAPACITY, help_heading = "Worker Pools")]
    pub queue_capacity: usize,

    /// Max single-key Gets coalesced into one RocksDB MultiGet
    #[arg(long, env = "KV_MAX_COALESCE_BATCH", value_name = "N", default_value_t = DEFAULT_MAX_COALESCE_BATCH, help_heading = "Worker Pools")]
    pub max_coalesce_batch: usize,

    /// RocksDB LRU block cache size in MiB
    #[arg(long, env = "KV_BLOCK_CACHE_MB", value_name = "MIB", default_value_t = DEFAULT_BLOCK_CACHE_MB, help_heading = "RocksDB Engine")]
    pub block_cache_mb: usize,

    /// Bypass OS page cache (O_DIRECT on Linux / F_NOCACHE on macOS) for user SST reads
    #[arg(long, env = "KV_DIRECT_READS", value_name = "BOOL", action = ArgAction::Set, num_args = 0..=1, default_missing_value = "true", default_value_t = DEFAULT_DIRECT_READS, help_heading = "RocksDB Engine")]
    pub direct_reads: bool,

    /// Bypass OS page cache for flushes and compactions.
    ///
    /// - Dedicated NVMe / latency-sensitive services / tight K8s cgroup limits:
    ///   keep `true` alongside `direct_reads = true` (RocksDB standard guidance)
    ///   to avoid dirty-page writeback bursts and reclaim jitter on p99 reads.
    /// - Write-heavy workloads on EBS / network storage with spare RAM:
    ///   setting `false` (while `direct_reads = true`) can save disk read
    ///   bandwidth by letting L0->L1 compaction hit freshly flushed L0 SSTs in
    ///   the OS page cache.
    #[arg(long, env = "KV_DIRECT_FLUSH_COMPACTION", value_name = "BOOL", action = ArgAction::Set, num_args = 0..=1, default_missing_value = "true", default_value_t = DEFAULT_DIRECT_FLUSH_COMPACTION, help_heading = "RocksDB Engine")]
    pub direct_flush_compaction: bool,

    #[command(flatten)]
    pub read_opts: ReadOpts,

    #[command(flatten)]
    pub write_opts: WriteOpts,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            read_workers: DEFAULT_READ_WORKERS,
            write_workers: DEFAULT_WRITE_WORKERS,
            scan_workers: DEFAULT_SCAN_WORKERS,
            queue_capacity: DEFAULT_QUEUE_CAPACITY,
            max_coalesce_batch: DEFAULT_MAX_COALESCE_BATCH,
            block_cache_mb: DEFAULT_BLOCK_CACHE_MB,
            direct_reads: DEFAULT_DIRECT_READS,
            direct_flush_compaction: DEFAULT_DIRECT_FLUSH_COMPACTION,
            read_opts: ReadOpts::default(),
            write_opts: WriteOpts::default(),
        }
    }
}

#[derive(Debug, Clone)]
pub enum WriteMutation {
    Put { key: Bytes, value: Bytes },
    Delete { key: Bytes },
    DeleteRange { start: Bytes, end: Bytes },
}

#[derive(Debug, Clone)]
pub struct ScanParams {
    pub start_key: Option<Bytes>,
    pub end_key: Option<Bytes>,
    pub prefix: Option<Bytes>,
    pub reverse: bool,
    pub limit: Option<usize>,
    pub keys_only: bool,
    pub read_opts: ReadOpts,
}

impl Default for ScanParams {
    fn default() -> Self {
        Self {
            start_key: None,
            end_key: None,
            prefix: None,
            reverse: false,
            limit: None,
            keys_only: false,
            read_opts: ReadOpts {
                fill_cache: false,
                verify_checksums: true,
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KvItem {
    pub key: Bytes,
    pub value: Bytes,
}

#[derive(Debug, Clone)]
pub enum StoreError {
    InvalidArgument(String),
    Closed,
    RocksDb(String),
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidArgument(msg) => write!(f, "invalid argument: {msg}"),
            Self::Closed => write!(f, "store has shut down"),
            Self::RocksDb(msg) => write!(f, "RocksDB error: {msg}"),
        }
    }
}

impl std::error::Error for StoreError {}

#[cfg(not(feature = "io-uring-coroutines"))]
type SingleReadReply = oneshot::Sender<Result<Option<Bytes>, StoreError>>;
#[cfg(not(feature = "io-uring-coroutines"))]
type MultiReadReply = oneshot::Sender<Result<Vec<Result<Option<Bytes>, StoreError>>, StoreError>>;
type WriteReply = oneshot::Sender<Result<(), StoreError>>;

#[cfg(not(feature = "io-uring-coroutines"))]
struct GetTask {
    key: Bytes,
    opts: ReadOpts,
    reply: SingleReadReply,
}

#[cfg(not(feature = "io-uring-coroutines"))]
enum ReadJob {
    Get(GetTask),
    MultiGet {
        keys: Vec<Bytes>,
        sorted: bool,
        opts: ReadOpts,
        reply: MultiReadReply,
    },
}

enum WriteJob {
    Put {
        key: Bytes,
        value: Bytes,
        opts: WriteOpts,
        reply: WriteReply,
    },
    Delete {
        key: Bytes,
        opts: WriteOpts,
        reply: WriteReply,
    },
    Batch {
        ops: Vec<WriteMutation>,
        opts: WriteOpts,
        reply: WriteReply,
    },
}

struct ScanJob {
    params: ScanParams,
    chunk_tx: flume::Sender<Result<Vec<KvItem>, StoreError>>,
}

struct WorkerPool<J> {
    tx: RwLock<Option<flume::Sender<J>>>,
    handles: Mutex<Vec<JoinHandle<()>>>,
}

impl<J: Send + 'static> WorkerPool<J> {
    fn spawn<F>(name_prefix: &str, workers: usize, queue_capacity: usize, worker_fn: F) -> Self
    where
        F: Fn(flume::Receiver<J>) + Send + Sync + 'static,
    {
        let workers = workers.max(1);
        let queue_capacity = queue_capacity.max(1);
        let (tx, rx) = flume::bounded::<J>(queue_capacity);
        let worker_fn = Arc::new(worker_fn);

        let mut handles = Vec::with_capacity(workers);
        for id in 0..workers {
            let rx = rx.clone();
            let f = Arc::clone(&worker_fn);
            let handle = std::thread::Builder::new()
                .name(format!("{name_prefix}-{id}"))
                .spawn(move || f(rx))
                .expect("failed to spawn RocksDB worker thread");
            handles.push(handle);
        }

        Self {
            tx: RwLock::new(Some(tx)),
            handles: Mutex::new(handles),
        }
    }

    fn sender(&self) -> Result<flume::Sender<J>, StoreError> {
        self.tx
            .read()
            .unwrap()
            .as_ref()
            .cloned()
            .ok_or(StoreError::Closed)
    }

    async fn send_async(&self, job: J) -> Result<(), StoreError> {
        let tx = self.sender()?;
        tx.send_async(job).await.map_err(|_| StoreError::Closed)
    }

    fn shutdown(&self) {
        // Drop the master sender so workers drain queued jobs and exit on Disconnected.
        let _ = self.tx.write().unwrap().take();
        let handles: Vec<JoinHandle<()>> = self.handles.lock().unwrap().drain(..).collect();
        for handle in handles {
            let _ = handle.join();
        }
    }
}

struct StoreInner {
    #[cfg(not(feature = "io-uring-coroutines"))]
    reads: WorkerPool<ReadJob>,
    #[cfg(feature = "io-uring-coroutines")]
    async_reads: Arc<crate::async_read::AsyncReadTracker>,
    closed: AtomicBool,
    writes: WorkerPool<WriteJob>,
    scans: WorkerPool<ScanJob>,
    db: Arc<DB>,
}

impl Drop for StoreInner {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::SeqCst);
        #[cfg(not(feature = "io-uring-coroutines"))]
        self.reads.shutdown();
        #[cfg(feature = "io-uring-coroutines")]
        self.async_reads.wait_drained();
        self.writes.shutdown();
        self.scans.shutdown();
    }
}

/// Async RocksDB engine backed by dedicated `flume` OS worker pools
/// (or RocksDB's Folly `IoUringBackend` coroutine read executor under `--features io-uring-coroutines`).
#[derive(Clone)]
pub struct KvStore {
    inner: Arc<StoreInner>,
    read_opts: ReadOpts,
    write_opts: WriteOpts,
}

impl KvStore {
    pub fn open(path: impl AsRef<Path>, cfg: StoreConfig) -> Result<Self, StoreError> {
        let mut opts = Options::default();
        opts.create_if_missing(true);
        #[cfg(feature = "io-uring-coroutines")]
        opts.set_read_io_executor_threads(cfg.read_workers.max(1) as i32);
        if cfg.direct_reads {
            opts.set_use_direct_reads(true);
        }
        if cfg.direct_flush_compaction {
            opts.set_use_direct_io_for_flush_and_compaction(true);
        }

        let mut bb = BlockBasedOptions::default();
        if cfg.block_cache_mb > 0 {
            bb.set_block_cache(&Cache::new_lru_cache(cfg.block_cache_mb * 1024 * 1024));
        }
        bb.set_bloom_filter(10.0, false);
        // Keep SST index and Bloom filter blocks resident on the table-reader
        // heap rather than inside the LRU block cache. This avoids cache
        // eviction and pre-warm traps (such as `fill_cache=false` re-reading
        // index and filter blocks on every lookup); memory-constrained
        // deployments with very large SST sets can opt into two-level indexes.
        bb.set_cache_index_and_filter_blocks(false);
        opts.set_block_based_table_factory(&bb);

        let db = DB::open(&opts, path).map_err(|e| StoreError::RocksDb(e.into_string()))?;
        Ok(Self::from_db(Arc::new(db), cfg))
    }

    pub fn from_db(db: Arc<DB>, cfg: StoreConfig) -> Self {
        #[cfg(not(feature = "io-uring-coroutines"))]
        let reads = {
            let max_batch = cfg.max_coalesce_batch.max(1);
            let db = Arc::clone(&db);
            WorkerPool::spawn(
                "rocksdb-read",
                cfg.read_workers,
                cfg.queue_capacity,
                move |rx| {
                    read_worker_loop(&db, rx, max_batch);
                },
            )
        };

        let writes = {
            let db = Arc::clone(&db);
            WorkerPool::spawn(
                "rocksdb-write",
                cfg.write_workers,
                cfg.queue_capacity,
                move |rx| {
                    write_worker_loop(&db, rx);
                },
            )
        };

        let scans = {
            let db = Arc::clone(&db);
            WorkerPool::spawn(
                "rocksdb-scan",
                cfg.scan_workers,
                cfg.queue_capacity,
                move |rx| {
                    scan_worker_loop(&db, rx);
                },
            )
        };

        Self {
            inner: Arc::new(StoreInner {
                #[cfg(not(feature = "io-uring-coroutines"))]
                reads,
                #[cfg(feature = "io-uring-coroutines")]
                async_reads: Arc::new(crate::async_read::AsyncReadTracker::new()),
                closed: AtomicBool::new(false),
                writes,
                scans,
                db,
            }),
            read_opts: cfg.read_opts,
            write_opts: cfg.write_opts,
        }
    }

    /// Returns `true` when `rust-rocksdb` was compiled with C++20 coroutine support.
    pub fn compiled_with_coroutines() -> bool {
        rust_rocksdb::built_with_coroutines()
    }

    /// Returns `true` when compiled with `--features io-uring-coroutines` and the
    /// live RocksDB instance has an active Folly `IoUringBackend` read executor.
    pub fn is_io_uring_coroutines_active(&self) -> bool {
        #[cfg(feature = "io-uring-coroutines")]
        {
            crate::async_read::has_async_executor(&self.inner.db)
        }
        #[cfg(not(feature = "io-uring-coroutines"))]
        {
            false
        }
    }

    /// Human-readable label for the active read execution path.
    pub fn read_path_mode(&self) -> &'static str {
        if self.is_io_uring_coroutines_active() {
            "io_uring_coroutines"
        } else if cfg!(feature = "io-uring-coroutines") {
            "io_uring_coroutines_sync_fallback"
        } else if cfg!(all(
            feature = "io-uring-multiget",
            feature = "coalesce-multiget"
        )) {
            "flume_pool_coalesced_io_uring_multiget"
        } else if cfg!(feature = "io-uring-multiget") {
            "flume_pool_io_uring_multiget"
        } else if cfg!(feature = "coalesce-multiget") {
            "flume_pool_coalesced"
        } else {
            "flume_pool"
        }
    }

    pub fn default_read_opts(&self) -> ReadOpts {
        self.read_opts
    }

    pub fn default_write_opts(&self) -> WriteOpts {
        self.write_opts
    }

    /// Returns a lightweight handle sharing the same DB and worker pools with
    /// overridden default `ReadOpts` (used by HTTP/RESP and as gRPC fallback).
    pub fn with_read_opts(&self, read_opts: ReadOpts) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            read_opts,
            write_opts: self.write_opts,
        }
    }

    /// Returns a lightweight handle sharing the same DB and worker pools with
    /// overridden default `WriteOpts` (used by HTTP/RESP and as gRPC fallback).
    pub fn with_write_opts(&self, write_opts: WriteOpts) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            read_opts: self.read_opts,
            write_opts,
        }
    }

    pub async fn get(&self, key: Bytes, opts: ReadOpts) -> Result<Option<Bytes>, StoreError> {
        #[cfg(feature = "io-uring-coroutines")]
        {
            crate::async_read::get_async(
                &self.inner.db,
                &self.inner.closed,
                &self.inner.async_reads,
                &key,
                opts,
            )
            .await
        }
        #[cfg(not(feature = "io-uring-coroutines"))]
        {
            let (reply, rx) = oneshot::channel();
            self.inner
                .reads
                .send_async(ReadJob::Get(GetTask { key, opts, reply }))
                .await?;
            rx.await.map_err(|_| StoreError::Closed)?
        }
    }

    pub async fn multi_get(
        &self,
        keys: Vec<Bytes>,
        sorted: bool,
        opts: ReadOpts,
    ) -> Result<Vec<Result<Option<Bytes>, StoreError>>, StoreError> {
        #[cfg(feature = "io-uring-coroutines")]
        {
            crate::async_read::multi_get_async(
                &self.inner.db,
                &self.inner.closed,
                &self.inner.async_reads,
                &keys,
                sorted,
                opts,
            )
            .await
        }
        #[cfg(not(feature = "io-uring-coroutines"))]
        {
            if self.inner.closed.load(Ordering::Acquire) {
                return Err(StoreError::Closed);
            }
            if keys.is_empty() {
                return Ok(Vec::new());
            }
            let (reply, rx) = oneshot::channel();
            self.inner
                .reads
                .send_async(ReadJob::MultiGet {
                    keys,
                    sorted,
                    opts,
                    reply,
                })
                .await?;
            rx.await.map_err(|_| StoreError::Closed)?
        }
    }

    pub async fn put(&self, key: Bytes, value: Bytes, opts: WriteOpts) -> Result<(), StoreError> {
        let (reply, rx) = oneshot::channel();
        self.inner
            .writes
            .send_async(WriteJob::Put {
                key,
                value,
                opts,
                reply,
            })
            .await?;
        rx.await.map_err(|_| StoreError::Closed)?
    }

    pub async fn delete(&self, key: Bytes, opts: WriteOpts) -> Result<(), StoreError> {
        let (reply, rx) = oneshot::channel();
        self.inner
            .writes
            .send_async(WriteJob::Delete { key, opts, reply })
            .await?;
        rx.await.map_err(|_| StoreError::Closed)?
    }

    pub async fn write_batch(
        &self,
        ops: Vec<WriteMutation>,
        opts: WriteOpts,
    ) -> Result<(), StoreError> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(StoreError::Closed);
        }
        for op in &ops {
            if let WriteMutation::DeleteRange { start, end } = op
                && start >= end
            {
                return Err(StoreError::InvalidArgument(
                    "delete_range requires start < end".to_string(),
                ));
            }
        }
        if ops.is_empty() {
            return Ok(());
        }

        let (reply, rx) = oneshot::channel();
        self.inner
            .writes
            .send_async(WriteJob::Batch { ops, opts, reply })
            .await?;
        rx.await.map_err(|_| StoreError::Closed)?
    }

    /// Starts a streaming scan on the scan worker pool.
    /// Dropping the returned receiver immediately cancels the RocksDB iterator.
    pub async fn scan(
        &self,
        params: ScanParams,
    ) -> Result<flume::Receiver<Result<Vec<KvItem>, StoreError>>, StoreError> {
        let (chunk_tx, chunk_rx) = flume::bounded(SCAN_CHANNEL_CAPACITY);
        self.inner
            .scans
            .send_async(ScanJob { params, chunk_tx })
            .await?;
        Ok(chunk_rx)
    }

    /// Flushes all active memtables to L0 SST files without blocking Tokio or worker pools.
    pub async fn flush(&self) -> Result<(), StoreError> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(StoreError::Closed);
        }
        let db = Arc::clone(&self.inner.db);
        tokio::task::spawn_blocking(move || {
            db.flush().map_err(|e| StoreError::RocksDb(e.into_string()))
        })
        .await
        .map_err(|_| StoreError::Closed)?
    }

    /// Compacts all SST files in the DB without blocking Tokio or worker pools.
    pub async fn compact(&self) -> Result<(), StoreError> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(StoreError::Closed);
        }
        let db = Arc::clone(&self.inner.db);
        tokio::task::spawn_blocking(move || {
            db.compact_range(None::<&[u8]>, None::<&[u8]>);
        })
        .await
        .map_err(|_| StoreError::Closed)
    }

    /// Drains queued operations and joins all worker threads cleanly.
    pub fn shutdown(&self) {
        self.inner.closed.store(true, Ordering::SeqCst);
        #[cfg(not(feature = "io-uring-coroutines"))]
        self.inner.reads.shutdown();
        #[cfg(feature = "io-uring-coroutines")]
        self.inner.async_reads.wait_drained();
        self.inner.writes.shutdown();
        self.inner.scans.shutdown();
    }
}

#[cfg(not(feature = "io-uring-coroutines"))]
fn make_read_opts(opts: ReadOpts) -> ReadOptions {
    let mut ro = ReadOptions::default();
    ro.fill_cache(opts.fill_cache);
    ro.set_verify_checksums(opts.verify_checksums);
    ro.set_async_io(true);
    ro.set_optimize_multiget_for_io(true);
    ro
}

#[cfg(any(not(feature = "io-uring-coroutines"), test))]
#[inline]
fn read_opts_idx(opts: ReadOpts) -> usize {
    (opts.fill_cache as usize) | ((opts.verify_checksums as usize) << 1)
}

fn make_write_opts(opts: WriteOpts) -> WriteOptions {
    let mut wo = WriteOptions::default();
    wo.set_sync(opts.sync);
    wo.disable_wal(opts.disable_wal);
    wo
}

#[inline]
fn write_opts_idx(opts: WriteOpts) -> usize {
    (opts.sync as usize) | ((opts.disable_wal as usize) << 1)
}

#[cfg(not(feature = "io-uring-coroutines"))]
fn read_worker_loop(db: &DB, rx: flume::Receiver<ReadJob>, max_batch: usize) {
    // Pre-build all 4 (fill_cache, verify_checksums) ReadOptions once per worker
    // so neither server defaults nor per-request gRPC overrides ever FFI-allocate.
    let ro_table: [ReadOptions; 4] = [
        make_read_opts(ReadOpts {
            fill_cache: false,
            verify_checksums: false,
        }),
        make_read_opts(ReadOpts {
            fill_cache: true,
            verify_checksums: false,
        }),
        make_read_opts(ReadOpts {
            fill_cache: false,
            verify_checksums: true,
        }),
        make_read_opts(ReadOpts {
            fill_cache: true,
            verify_checksums: true,
        }),
    ];
    let mut pending_gets: Vec<GetTask> = Vec::with_capacity(max_batch);
    let mut next_job: Option<ReadJob> = None;

    loop {
        let first = match next_job.take() {
            Some(job) => job,
            None => match rx.recv() {
                Ok(job) => job,
                Err(_) => break,
            },
        };

        match first {
            ReadJob::MultiGet {
                keys,
                sorted,
                opts,
                reply,
            } => {
                run_multi_get(db, &ro_table[read_opts_idx(opts)], &keys, sorted, reply);
            }
            ReadJob::Get(task) => {
                let batch_opts = task.opts;
                pending_gets.clear();
                pending_gets.push(task);

                #[cfg(feature = "coalesce-multiget")]
                while pending_gets.len() < max_batch {
                    match rx.try_recv() {
                        Ok(ReadJob::Get(next)) if next.opts == batch_opts => {
                            pending_gets.push(next);
                        }
                        Ok(other) => {
                            next_job = Some(other);
                            break;
                        }
                        Err(_) => break,
                    }
                }

                flush_gets(db, &ro_table[read_opts_idx(batch_opts)], &mut pending_gets);
            }
        }
    }
}

#[cfg(not(feature = "io-uring-coroutines"))]
fn flush_gets(db: &DB, read_opts: &ReadOptions, batch: &mut Vec<GetTask>) {
    if batch.is_empty() {
        return;
    }

    if batch.len() == 1 {
        let task = batch.pop().unwrap();
        let res = db
            .get_pinned_opt(&task.key, read_opts)
            .map(|opt| opt.map(|slice| Bytes::copy_from_slice(&slice)))
            .map_err(|e| StoreError::RocksDb(e.into_string()));
        let _ = task.reply.send(res);
        return;
    }

    match db.batched_multi_get_pinned_batch_opt(
        batch.iter().map(|t| t.key.as_ref()),
        false,
        read_opts,
    ) {
        Ok(pinned) => {
            for (idx, task) in batch.drain(..).enumerate() {
                let res = match pinned.get(idx) {
                    Some(Ok(opt)) => Ok(opt.map(Bytes::copy_from_slice)),
                    Some(Err(e)) => Err(StoreError::RocksDb(e.into_string())),
                    None => Err(StoreError::RocksDb("missing batch slot".to_string())),
                };
                let _ = task.reply.send(res);
            }
        }
        Err(e) => {
            let msg = e.into_string();
            for task in batch.drain(..) {
                let _ = task.reply.send(Err(StoreError::RocksDb(msg.clone())));
            }
        }
    }
}

#[cfg(not(feature = "io-uring-coroutines"))]
fn run_multi_get(
    db: &DB,
    read_opts: &ReadOptions,
    keys: &[Bytes],
    sorted: bool,
    reply: MultiReadReply,
) {
    let res = db
        .batched_multi_get_pinned_batch_opt(keys.iter().map(Bytes::as_ref), sorted, read_opts)
        .map_err(|e| StoreError::RocksDb(e.into_string()))
        .map(|pinned| {
            (0..keys.len())
                .map(|idx| match pinned.get(idx) {
                    Some(Ok(opt)) => Ok(opt.map(Bytes::copy_from_slice)),
                    Some(Err(e)) => Err(StoreError::RocksDb(e.into_string())),
                    None => Err(StoreError::RocksDb("missing batch slot".to_string())),
                })
                .collect()
        });
    let _ = reply.send(res);
}

fn write_worker_loop(db: &DB, rx: flume::Receiver<WriteJob>) {
    // Pre-build all 4 (sync, disable_wal) WriteOptions once per worker.
    let wo_table: [WriteOptions; 4] = [
        make_write_opts(WriteOpts {
            sync: false,
            disable_wal: false,
        }),
        make_write_opts(WriteOpts {
            sync: true,
            disable_wal: false,
        }),
        make_write_opts(WriteOpts {
            sync: false,
            disable_wal: true,
        }),
        make_write_opts(WriteOpts {
            sync: true,
            disable_wal: true,
        }),
    ];

    while let Ok(job) = rx.recv() {
        match job {
            WriteJob::Put {
                key,
                value,
                opts,
                reply,
            } => {
                let res = db
                    .put_opt(&key, &value, &wo_table[write_opts_idx(opts)])
                    .map_err(|e| StoreError::RocksDb(e.into_string()));
                let _ = reply.send(res);
            }
            WriteJob::Delete { key, opts, reply } => {
                let res = db
                    .delete_opt(&key, &wo_table[write_opts_idx(opts)])
                    .map_err(|e| StoreError::RocksDb(e.into_string()));
                let _ = reply.send(res);
            }
            WriteJob::Batch { ops, opts, reply } => {
                let mut wb = WriteBatch::default();
                for op in ops {
                    match op {
                        WriteMutation::Put { key, value } => wb.put(&key, &value),
                        WriteMutation::Delete { key } => wb.delete(&key),
                        WriteMutation::DeleteRange { start, end } => wb.delete_range(&start, &end),
                    }
                }
                let res = db
                    .write_opt(&wb, &wo_table[write_opts_idx(opts)])
                    .map_err(|e| StoreError::RocksDb(e.into_string()));
                let _ = reply.send(res);
            }
        }
    }
}

fn scan_worker_loop(db: &DB, rx: flume::Receiver<ScanJob>) {
    while let Ok(job) = rx.recv() {
        run_scan(db, job.params, job.chunk_tx);
    }
}

fn next_prefix(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut upper = prefix.to_vec();
    while let Some(last) = upper.pop() {
        if last < u8::MAX {
            upper.push(last + 1);
            return Some(upper);
        }
    }
    None
}

fn compute_scan_bounds(params: &ScanParams) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
    let lower = match (&params.start_key, &params.prefix) {
        (Some(s), Some(p)) => Some(if s.as_ref() >= p.as_ref() {
            s.to_vec()
        } else {
            p.to_vec()
        }),
        (Some(s), None) => Some(s.to_vec()),
        (None, Some(p)) => Some(p.to_vec()),
        (None, None) => None,
    };

    let prefix_upper = params.prefix.as_deref().and_then(next_prefix);
    let upper = match (&params.end_key, prefix_upper) {
        (Some(e), Some(pu)) => Some(if e.as_ref() <= pu.as_slice() {
            e.to_vec()
        } else {
            pu
        }),
        (Some(e), None) => Some(e.to_vec()),
        (None, Some(pu)) => Some(pu),
        (None, None) => None,
    };

    (lower, upper)
}

fn run_scan(db: &DB, params: ScanParams, chunk_tx: flume::Sender<Result<Vec<KvItem>, StoreError>>) {
    let (lower, upper) = compute_scan_bounds(&params);
    if let (Some(lb), Some(ub)) = (&lower, &upper)
        && lb >= ub
    {
        return;
    }

    let mut ro = ReadOptions::default();
    ro.fill_cache(params.read_opts.fill_cache);
    ro.set_verify_checksums(params.read_opts.verify_checksums);
    // Intentionally leave `async_io` off for scans: under `io-uring-multiget` + `O_DIRECT`,
    // `FilePrefetchBuffer::ReadAsync` submits 1 SQE per read with 2-buffer speculative
    // lookahead (bypassing sequential checking), which wastes I/O on short scans and
    // regresses throughput ~6–11% vs synchronous `pread` readahead. Keep `io_uring`
    // for batched random reads (`MultiGet` / coalesced `Get`) where it wins big.
    if let Some(lb) = lower {
        ro.set_iterate_lower_bound(lb);
    }
    if let Some(ub) = upper {
        ro.set_iterate_upper_bound(ub);
    }

    let mut iter = db.raw_iterator_opt(ro);
    if params.reverse {
        iter.seek_to_last();
    } else {
        iter.seek_to_first();
    }

    let mut chunk =
        Vec::with_capacity(SCAN_CHUNK_MAX_ITEMS.min(params.limit.unwrap_or(usize::MAX)));
    let mut chunk_bytes = 0usize;
    let mut emitted = 0usize;

    while iter.valid() {
        let Some(k) = iter.key() else {
            break;
        };
        let key = Bytes::copy_from_slice(k);
        let value = if params.keys_only {
            Bytes::new()
        } else {
            Bytes::copy_from_slice(iter.value().unwrap_or(&[]))
        };

        chunk_bytes += key.len() + value.len();
        chunk.push(KvItem { key, value });
        emitted += 1;

        let reached_limit = params.limit.is_some_and(|lim| emitted >= lim);
        if chunk.len() >= SCAN_CHUNK_MAX_ITEMS || chunk_bytes >= SCAN_CHUNK_MAX_BYTES {
            let batch = std::mem::take(&mut chunk);
            chunk_bytes = 0;
            if chunk_tx.send(Ok(batch)).is_err() {
                return;
            }
        }

        if reached_limit {
            break;
        }

        if params.reverse {
            iter.prev();
        } else {
            iter.next();
        }
    }

    if !chunk.is_empty() && chunk_tx.send(Ok(chunk)).is_err() {
        return;
    }

    if let Err(e) = iter.status() {
        let _ = chunk_tx.send(Err(StoreError::RocksDb(e.into_string())));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn test_config() -> StoreConfig {
        StoreConfig {
            read_workers: 2,
            write_workers: 1,
            scan_workers: 1,
            direct_reads: false,
            direct_flush_compaction: false,
            ..StoreConfig::default()
        }
    }

    #[test]
    fn next_prefix_and_scan_bounds_handle_prefix_and_range_intersections() {
        assert_eq!(next_prefix(b"a"), Some(b"b".to_vec()));
        assert_eq!(next_prefix(b"a\xff"), Some(b"b".to_vec()));
        assert_eq!(next_prefix(&[0xff, 0xff]), None);
        assert_eq!(next_prefix(b""), None);

        // Narrower explicit range wins over prefix bounds.
        let (lower, upper) = compute_scan_bounds(&ScanParams {
            prefix: Some(Bytes::from_static(b"u:")),
            start_key: Some(Bytes::from_static(b"u:10")),
            end_key: Some(Bytes::from_static(b"u:20")),
            ..Default::default()
        });
        assert_eq!(lower.as_deref(), Some(b"u:10".as_slice()));
        assert_eq!(upper.as_deref(), Some(b"u:20".as_slice()));

        // Wider explicit range is clamped to prefix bounds.
        let (lower, upper) = compute_scan_bounds(&ScanParams {
            prefix: Some(Bytes::from_static(b"u:")),
            start_key: Some(Bytes::from_static(b"a:")),
            end_key: Some(Bytes::from_static(b"z:")),
            ..Default::default()
        });
        assert_eq!(lower.as_deref(), Some(b"u:".as_slice()));
        assert_eq!(upper.as_deref(), Some(b"u;".as_slice()));

        // Disjoint prefix and range yields lower >= upper.
        let (lower, upper) = compute_scan_bounds(&ScanParams {
            prefix: Some(Bytes::from_static(b"u:")),
            start_key: Some(Bytes::from_static(b"v:")),
            ..Default::default()
        });
        assert!(lower >= upper);
    }

    #[test]
    fn opts_table_indices_are_bijective() {
        assert_eq!(
            read_opts_idx(ReadOpts {
                fill_cache: false,
                verify_checksums: false,
            }),
            0
        );
        assert_eq!(
            read_opts_idx(ReadOpts {
                fill_cache: true,
                verify_checksums: false,
            }),
            1
        );
        assert_eq!(
            read_opts_idx(ReadOpts {
                fill_cache: false,
                verify_checksums: true,
            }),
            2
        );
        assert_eq!(
            read_opts_idx(ReadOpts {
                fill_cache: true,
                verify_checksums: true,
            }),
            3
        );

        assert_eq!(
            write_opts_idx(WriteOpts {
                sync: false,
                disable_wal: false,
            }),
            0
        );
        assert_eq!(
            write_opts_idx(WriteOpts {
                sync: true,
                disable_wal: false,
            }),
            1
        );
        assert_eq!(
            write_opts_idx(WriteOpts {
                sync: false,
                disable_wal: true,
            }),
            2
        );
        assert_eq!(
            write_opts_idx(WriteOpts {
                sync: true,
                disable_wal: true,
            }),
            3
        );
    }

    #[tokio::test]
    async fn with_opts_validation_and_closed_store_semantics() {
        let dir = TempDir::new().expect("tempdir");
        let store = KvStore::open(dir.path(), test_config()).expect("open store");

        let custom_read = ReadOpts {
            fill_cache: false,
            verify_checksums: false,
        };
        let custom_write = WriteOpts {
            sync: true,
            disable_wal: false,
        };
        let alt = store
            .with_read_opts(custom_read)
            .with_write_opts(custom_write);

        assert_eq!(store.default_read_opts(), ReadOpts::default());
        assert_eq!(store.default_write_opts(), WriteOpts::default());
        assert_eq!(alt.default_read_opts(), custom_read);
        assert_eq!(alt.default_write_opts(), custom_write);

        // Overridden handle shares the same underlying DB.
        alt.put(
            Bytes::from_static(b"shared"),
            Bytes::from_static(b"val"),
            alt.default_write_opts(),
        )
        .await
        .expect("put via alt");
        assert_eq!(
            store
                .get(Bytes::from_static(b"shared"), store.default_read_opts())
                .await
                .expect("get via store"),
            Some(Bytes::from_static(b"val"))
        );

        // RocksDB rejects incompatible write options (sync + disable_wal).
        assert!(matches!(
            store
                .put(
                    Bytes::from_static(b"bad"),
                    Bytes::from_static(b"v"),
                    WriteOpts {
                        sync: true,
                        disable_wal: true,
                    },
                )
                .await,
            Err(StoreError::RocksDb(_))
        ));

        // Empty write_batch is a no-op; equal DeleteRange bounds are rejected.
        store
            .write_batch(vec![], WriteOpts::default())
            .await
            .expect("empty batch");
        assert!(matches!(
            store
                .write_batch(
                    vec![WriteMutation::DeleteRange {
                        start: Bytes::from_static(b"k"),
                        end: Bytes::from_static(b"k"),
                    }],
                    WriteOpts::default(),
                )
                .await,
            Err(StoreError::InvalidArgument(_))
        ));

        // After shutdown, all worker-pool operations return StoreError::Closed.
        store.shutdown();
        assert!(matches!(
            store
                .get(Bytes::from_static(b"shared"), ReadOpts::default())
                .await,
            Err(StoreError::Closed)
        ));
        assert!(matches!(
            store
                .multi_get(
                    vec![Bytes::from_static(b"shared")],
                    true,
                    ReadOpts::default(),
                )
                .await,
            Err(StoreError::Closed)
        ));
        assert!(matches!(
            store
                .put(
                    Bytes::from_static(b"k"),
                    Bytes::from_static(b"v"),
                    WriteOpts::default(),
                )
                .await,
            Err(StoreError::Closed)
        ));
        assert!(matches!(
            store
                .delete(Bytes::from_static(b"k"), WriteOpts::default())
                .await,
            Err(StoreError::Closed)
        ));
        assert!(matches!(
            store
                .write_batch(
                    vec![WriteMutation::Delete {
                        key: Bytes::from_static(b"k"),
                    }],
                    WriteOpts::default(),
                )
                .await,
            Err(StoreError::Closed)
        ));
        assert!(matches!(
            store.multi_get(vec![], true, ReadOpts::default()).await,
            Err(StoreError::Closed)
        ));
        assert!(matches!(
            store.write_batch(vec![], WriteOpts::default()).await,
            Err(StoreError::Closed)
        ));
        assert!(matches!(store.flush().await, Err(StoreError::Closed)));
        assert!(matches!(store.compact().await, Err(StoreError::Closed)));
        assert!(matches!(
            store.scan(ScanParams::default()).await,
            Err(StoreError::Closed)
        ));
    }

    #[tokio::test]
    async fn scan_splits_chunks_by_byte_budget() {
        let dir = TempDir::new().expect("tempdir");
        let store = KvStore::open(dir.path(), test_config()).expect("open store");

        // 8 * 16 KiB = 128 KiB (> SCAN_CHUNK_MAX_BYTES = 64 KiB, well below 256 items).
        let payload = Bytes::from(vec![0xab; 16 * 1024]);
        let ops: Vec<WriteMutation> = (0u8..8)
            .map(|i| WriteMutation::Put {
                key: Bytes::from(format!("big:{i:02}")),
                value: payload.clone(),
            })
            .collect();
        store
            .write_batch(ops, WriteOpts::default())
            .await
            .expect("seed big values");

        let rx = store.scan(ScanParams::default()).await.expect("scan");
        let mut chunks = 0usize;
        let mut seen = Vec::new();
        while let Ok(res) = rx.recv_async().await {
            let items = res.expect("chunk ok");
            chunks += 1;
            seen.extend(items);
        }

        assert!(
            chunks >= 2,
            "expected byte-budget chunking, got {chunks} chunk(s)"
        );
        assert_eq!(seen.len(), 8);
        for (i, item) in seen.iter().enumerate() {
            assert_eq!(item.key, Bytes::from(format!("big:{i:02}")));
            assert_eq!(item.value, payload);
        }

        store.shutdown();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancellation_and_drop_safety() {
        use std::future::Future;
        use std::task::{Context, Waker};

        let dir = TempDir::new().expect("tempdir");
        let store = KvStore::open(dir.path(), test_config()).expect("open store");
        store
            .put(
                Bytes::from_static(b"cancel-key"),
                Bytes::from_static(b"cancel-val"),
                WriteOpts::default(),
            )
            .await
            .expect("seed cancel-key");
        store.flush().await.expect("flush");

        let uncached = ReadOpts {
            fill_cache: false,
            verify_checksums: true,
        };
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        // 1. Drop unpolled futures immediately.
        for _ in 0..16 {
            let fut = store.get(Bytes::from_static(b"cancel-key"), uncached);
            drop(fut);
        }

        // 2. Poll once to dispatch onto the worker pool / C++ DB::GetAsync and
        //    DB::MultiGetAsync executor, then drop mid-flight (simulating client
        //    disconnect). Self-owning request state + Arc<DB> guard must prevent
        //    leaks or use-after-free.
        for _ in 0..16 {
            let mut fut = Box::pin(store.get(Bytes::from_static(b"cancel-key"), uncached));
            let _ = fut.as_mut().poll(&mut cx);
            drop(fut);

            let mut mfut = Box::pin(store.multi_get(
                vec![
                    Bytes::from_static(b"cancel-key"),
                    Bytes::from_static(b"missing"),
                ],
                false,
                uncached,
            ));
            let _ = mfut.as_mut().poll(&mut cx);
            drop(mfut);
        }

        assert_eq!(
            store
                .get(Bytes::from_static(b"cancel-key"), uncached)
                .await
                .expect("get after cancelled futures"),
            Some(Bytes::from_static(b"cancel-val"))
        );

        store.shutdown();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn multilevel_sst_reads_and_async_executor_state() {
        use rust_rocksdb::{CompactOptions, WaitForCompactOptions};
        use tokio::task::JoinSet;

        let dir = TempDir::new().expect("tempdir");
        let mut opts = Options::default();
        opts.create_if_missing(true);
        #[cfg(feature = "io-uring-coroutines")]
        opts.set_read_io_executor_threads(4);
        opts.set_write_buffer_size(4 * 1024);
        opts.set_target_file_size_base(4 * 1024);
        opts.set_max_bytes_for_level_base(16 * 1024);
        opts.set_max_bytes_for_level_multiplier(2.0);
        opts.set_num_levels(4);
        opts.set_disable_auto_compactions(true);
        opts.set_level_zero_file_num_compaction_trigger(64);

        let raw_db = Arc::new(DB::open(&opts, dir.path()).expect("open multilevel db"));
        let wait_opts = || {
            let mut w = WaitForCompactOptions::default();
            w.set_flush(true);
            w.set_timeout(30_000_000);
            w
        };

        // Batch 1 -> L2
        let payload = vec![b'x'; 256];
        for i in 0..100u32 {
            raw_db
                .put(format!("k:{i:05}").as_bytes(), &payload)
                .expect("put L2");
        }
        raw_db.flush().expect("flush L2");
        let mut co = CompactOptions::default();
        co.set_change_level(true);
        co.set_target_level(2);
        raw_db.compact_range_opt::<&[u8], &[u8]>(None, None, &co);
        raw_db.wait_for_compact(&wait_opts()).expect("wait L2");

        // Batch 2 -> L1
        for i in 100..200u32 {
            raw_db
                .put(
                    format!("k:{i:05}").as_bytes(),
                    format!("val-{i}").as_bytes(),
                )
                .expect("put L1");
        }
        raw_db.flush().expect("flush L1");
        let mut co = CompactOptions::default();
        co.set_change_level(true);
        co.set_target_level(1);
        raw_db.compact_range_opt::<&[u8], &[u8]>(None, None, &co);
        raw_db.wait_for_compact(&wait_opts()).expect("wait L1");

        // Batch 3 -> stays in L0
        for i in 200..300u32 {
            raw_db
                .put(
                    format!("k:{i:05}").as_bytes(),
                    format!("val-{i}").as_bytes(),
                )
                .expect("put L0");
        }
        raw_db.flush().expect("flush L0");

        let store = KvStore::from_db(raw_db, test_config());

        // Confirm build-time coroutine flag and live io_uring executor detection.
        assert_eq!(
            KvStore::compiled_with_coroutines(),
            cfg!(feature = "io-uring-coroutines")
        );
        if cfg!(feature = "io-uring-coroutines") {
            assert!(
                store.is_io_uring_coroutines_active(),
                "expected live RocksDBAsyncRead io_uring executor when built with io-uring-coroutines"
            );
            assert_eq!(store.read_path_mode(), "io_uring_coroutines");
        }

        let uncached = ReadOpts {
            fill_cache: false,
            verify_checksums: true,
        };

        // Concurrent single-key reads spanning L0, L1, and L2.
        let mut set = JoinSet::new();
        for i in (0..300u32).step_by(5) {
            let store = store.clone();
            set.spawn(async move {
                let key = Bytes::from(format!("k:{i:05}"));
                let got = store.get(key, uncached).await.expect("get");
                (i, got)
            });
        }
        while let Some(res) = set.join_next().await {
            let (i, got) = res.expect("task join");
            let bytes = got.expect("key should exist");
            if i < 100 {
                assert_eq!(bytes.len(), 256);
            } else {
                assert_eq!(bytes.as_ref(), format!("val-{i}").as_bytes());
            }
        }

        // MultiGet spanning L2, L1, L0, and a miss with fill_cache=false.
        let results = store
            .multi_get(
                vec![
                    Bytes::from_static(b"k:00010"),
                    Bytes::from_static(b"k:00150"),
                    Bytes::from_static(b"k:00250"),
                    Bytes::from_static(b"k:missing"),
                ],
                true,
                uncached,
            )
            .await
            .expect("multi_get across levels");

        assert_eq!(results.len(), 4);
        assert_eq!(results[0].as_ref().unwrap().as_ref().unwrap().len(), 256);
        assert_eq!(
            results[1].as_ref().unwrap().as_deref(),
            Some(b"val-150".as_slice())
        );
        assert_eq!(
            results[2].as_ref().unwrap().as_deref(),
            Some(b"val-250".as_slice())
        );
        assert_eq!(results[3].as_ref().unwrap().as_deref(), None);

        store.shutdown();
    }
}
