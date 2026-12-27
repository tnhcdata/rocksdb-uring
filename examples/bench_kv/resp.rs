use std::net::SocketAddr;
use std::time::{Duration, Instant};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use rocksdb_kv::{KvStore, ReadOpts, resp};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinSet;

use crate::{
    BenchArgs, BenchStats, XorShift64, format_batch_key, format_key, format_put_key,
    print_local_banner, print_table_header,
};

fn find_crlf(buf: &[u8], start: usize) -> Option<usize> {
    if start + 1 >= buf.len() {
        return None;
    }
    buf[start..]
        .windows(2)
        .position(|w| w == b"\r\n")
        .map(|p| start + p)
}

async fn spawn_resp_server(
    store: KvStore,
) -> (SocketAddr, oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind resp listener");
    let addr = listener.local_addr().expect("local_addr");
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    let handle = tokio::spawn(async move {
        resp::serve(listener, store, async move {
            let _ = shutdown_rx.await;
        })
        .await
        .expect("resp server failed");
    });

    (addr, shutdown_tx, handle)
}

struct RespClient {
    stream: TcpStream,
    rbuf: BytesMut,
    wbuf: BytesMut,
}

impl RespClient {
    async fn connect(addr: &str) -> Self {
        let stream = TcpStream::connect(addr)
            .await
            .unwrap_or_else(|e| panic!("failed to connect to {addr}: {e}"));
        let _ = stream.set_nodelay(true);
        Self {
            stream,
            rbuf: BytesMut::with_capacity(64 * 1024),
            wbuf: BytesMut::with_capacity(64 * 1024),
        }
    }

    async fn ensure_line(&mut self) -> Bytes {
        loop {
            if let Some(pos) = find_crlf(&self.rbuf, 0) {
                let line = self.rbuf.split_to(pos).freeze();
                self.rbuf.advance(2);
                return line;
            }
            let n = self.stream.read_buf(&mut self.rbuf).await.expect("read");
            assert!(n > 0, "unexpected EOF from RESP server");
        }
    }

    async fn ensure_exact(&mut self, len: usize) -> Bytes {
        while self.rbuf.len() < len {
            let n = self.stream.read_buf(&mut self.rbuf).await.expect("read");
            assert!(n > 0, "unexpected EOF from RESP server");
        }
        self.rbuf.split_to(len).freeze()
    }

    async fn read_simple_or_ok(&mut self) {
        let line = self.ensure_line().await;
        assert!(
            line.starts_with(b"+") || line.starts_with(b":"),
            "unexpected RESP reply: {:?}",
            String::from_utf8_lossy(&line)
        );
    }

    async fn read_bulk_len(&mut self) -> usize {
        let line = self.ensure_line().await;
        assert!(
            line.starts_with(b"$"),
            "expected bulk string, got: {:?}",
            String::from_utf8_lossy(&line)
        );
        let len: isize = std::str::from_utf8(&line[1..])
            .expect("utf8")
            .parse()
            .expect("bulk len");
        assert!(len >= 0, "seeded key returned nil");
        let len = len as usize;
        let _ = self.ensure_exact(len + 2).await;
        len
    }

    async fn read_array_bulk_bytes(&mut self, expected: usize) -> usize {
        let line = self.ensure_line().await;
        assert!(
            line.starts_with(b"*"),
            "expected array, got: {:?}",
            String::from_utf8_lossy(&line)
        );
        let count: usize = std::str::from_utf8(&line[1..])
            .expect("utf8")
            .parse()
            .expect("array len");
        assert_eq!(count, expected, "unexpected MGET array len");
        let mut total = 0usize;
        for _ in 0..count {
            total += self.read_bulk_len().await;
        }
        total
    }

    fn encode_cmd(&mut self, parts: &[&[u8]]) {
        self.wbuf.clear();
        self.wbuf.put_u8(b'*');
        self.wbuf
            .extend_from_slice(parts.len().to_string().as_bytes());
        self.wbuf.extend_from_slice(b"\r\n");
        for p in parts {
            self.wbuf.put_u8(b'$');
            self.wbuf.extend_from_slice(p.len().to_string().as_bytes());
            self.wbuf.extend_from_slice(b"\r\n");
            self.wbuf.extend_from_slice(p);
            self.wbuf.extend_from_slice(b"\r\n");
        }
    }

    async fn get(&mut self, key: &[u8]) -> usize {
        self.encode_cmd(&[b"GET", key]);
        self.stream.write_all(&self.wbuf).await.expect("write GET");
        self.read_bulk_len().await
    }

    async fn mget(&mut self, keys: &[Bytes]) -> usize {
        self.wbuf.clear();
        self.wbuf.put_u8(b'*');
        self.wbuf
            .extend_from_slice((keys.len() + 1).to_string().as_bytes());
        self.wbuf.extend_from_slice(b"\r\n$4\r\nMGET\r\n");
        for k in keys {
            self.wbuf.put_u8(b'$');
            self.wbuf.extend_from_slice(k.len().to_string().as_bytes());
            self.wbuf.extend_from_slice(b"\r\n");
            self.wbuf.extend_from_slice(k);
            self.wbuf.extend_from_slice(b"\r\n");
        }
        self.stream.write_all(&self.wbuf).await.expect("write MGET");
        self.read_array_bulk_bytes(keys.len()).await
    }

    async fn set(&mut self, key: &[u8], val: &[u8]) {
        self.encode_cmd(&[b"SET", key, val]);
        self.stream.write_all(&self.wbuf).await.expect("write SET");
        self.read_simple_or_ok().await;
    }

    async fn mset(&mut self, pairs: &[(Bytes, &[u8])]) {
        self.wbuf.clear();
        self.wbuf.put_u8(b'*');
        self.wbuf
            .extend_from_slice((pairs.len() * 2 + 1).to_string().as_bytes());
        self.wbuf.extend_from_slice(b"\r\n$4\r\nMSET\r\n");
        for (k, v) in pairs {
            self.wbuf.put_u8(b'$');
            self.wbuf.extend_from_slice(k.len().to_string().as_bytes());
            self.wbuf.extend_from_slice(b"\r\n");
            self.wbuf.extend_from_slice(k);
            self.wbuf.extend_from_slice(b"\r\n$");
            self.wbuf.extend_from_slice(v.len().to_string().as_bytes());
            self.wbuf.extend_from_slice(b"\r\n");
            self.wbuf.extend_from_slice(v);
            self.wbuf.extend_from_slice(b"\r\n");
        }
        self.stream.write_all(&self.wbuf).await.expect("write MSET");
        self.read_simple_or_ok().await;
    }

    async fn send_simple_cmd(&mut self, parts: &[&[u8]]) -> Bytes {
        self.encode_cmd(parts);
        self.stream.write_all(&self.wbuf).await.expect("write cmd");
        self.ensure_line().await
    }
}

async fn seed_remote_resp(addr: &str, num_keys: usize, key_bytes: usize, value_bytes: usize) {
    let mut client = RespClient::connect(addr).await;
    let mut rng = XorShift64::new(0x5eed_cafe_beef_1234);
    let batch_size = 500usize;
    let mut vals: Vec<Vec<u8>> = (0..batch_size).map(|_| vec![0u8; value_bytes]).collect();

    let mut i = 0usize;
    while i < num_keys {
        let count = (num_keys - i).min(batch_size);
        let mut keys = Vec::with_capacity(count);
        for slot in &mut vals[..count] {
            rng.fill_bytes(slot);
            keys.push(format_key(i, key_bytes));
            i += 1;
        }
        let pairs: Vec<(Bytes, &[u8])> = keys
            .into_iter()
            .zip(vals[..count].iter().map(Vec::as_slice))
            .collect();
        client.mset(&pairs).await;
    }
}

async fn flush_and_compact_resp(addr: &str) {
    let mut client = RespClient::connect(addr).await;
    let _ = client.send_simple_cmd(&[b"FLUSHMEMTABLE"]).await;
    let _ = client.send_simple_cmd(&[b"COMPACT"]).await;
    // Kvrocks runs COMPACT asynchronously in the background; rocksdb-kv runs it synchronously.
    tokio::time::sleep(Duration::from_secs(2)).await;
}

async fn bench_get(
    name: &'static str,
    addr: &str,
    num_keys: usize,
    key_bytes: usize,
    total_ops: usize,
    concurrency: usize,
) -> BenchStats {
    let workers = concurrency.min(total_ops).max(1);
    let ops_per_task = (total_ops / workers).max(1);
    let actual_ops = ops_per_task * workers;
    let mut clients = Vec::with_capacity(workers);
    for _ in 0..workers {
        clients.push(RespClient::connect(addr).await);
    }

    let start = Instant::now();
    let mut set = JoinSet::new();
    for (task_id, mut client) in clients.into_iter().enumerate() {
        set.spawn(async move {
            let mut rng = XorShift64::new(0x1000 + task_id as u64);
            let mut lats = Vec::with_capacity(ops_per_task);
            let mut total_bytes = 0usize;
            for _ in 0..ops_per_task {
                let idx = (rng.next_u64() as usize) % num_keys;
                let key = format_key(idx, key_bytes);
                let t0 = Instant::now();
                let n = client.get(&key).await;
                lats.push(t0.elapsed().as_micros() as u64);
                total_bytes += n;
            }
            (lats, total_bytes)
        });
    }

    let mut all_lats = Vec::with_capacity(actual_ops);
    let mut total_bytes = 0usize;
    while let Some(res) = set.join_next().await {
        let (lats, bytes) = res.expect("task join");
        all_lats.extend_from_slice(&lats);
        total_bytes += bytes;
    }

    BenchStats {
        name,
        concurrency: workers,
        elapsed: start.elapsed(),
        rpcs: actual_ops,
        keys: actual_ops,
        bytes: total_bytes,
        latencies_us: all_lats,
    }
}

async fn bench_mget(
    name: &'static str,
    addr: &str,
    num_keys: usize,
    key_bytes: usize,
    total_ops: usize,
    batch_size: usize,
    concurrency: usize,
) -> BenchStats {
    let workers = concurrency.min(total_ops).max(1);
    let ops_per_task = (total_ops / workers).max(1);
    let actual_ops = ops_per_task * workers;
    let mut clients = Vec::with_capacity(workers);
    for _ in 0..workers {
        clients.push(RespClient::connect(addr).await);
    }

    let start = Instant::now();
    let mut set = JoinSet::new();
    for (task_id, mut client) in clients.into_iter().enumerate() {
        set.spawn(async move {
            let mut rng = XorShift64::new(0x2000 + task_id as u64);
            let mut lats = Vec::with_capacity(ops_per_task);
            let mut total_bytes = 0usize;
            let mut indices = Vec::with_capacity(batch_size);
            for _ in 0..ops_per_task {
                indices.clear();
                for _ in 0..batch_size {
                    indices.push((rng.next_u64() as usize) % num_keys);
                }
                indices.sort_unstable();
                let keys: Vec<Bytes> = indices.iter().map(|&i| format_key(i, key_bytes)).collect();
                let t0 = Instant::now();
                let n = client.mget(&keys).await;
                lats.push(t0.elapsed().as_micros() as u64);
                total_bytes += n;
            }
            (lats, total_bytes)
        });
    }

    let mut all_lats = Vec::with_capacity(actual_ops);
    let mut total_bytes = 0usize;
    while let Some(res) = set.join_next().await {
        let (lats, bytes) = res.expect("task join");
        all_lats.extend_from_slice(&lats);
        total_bytes += bytes;
    }

    BenchStats {
        name,
        concurrency: workers,
        elapsed: start.elapsed(),
        rpcs: actual_ops,
        keys: actual_ops * batch_size,
        bytes: total_bytes,
        latencies_us: all_lats,
    }
}

async fn bench_set(
    name: &'static str,
    addr: &str,
    total_ops: usize,
    key_bytes: usize,
    value_bytes: usize,
    concurrency: usize,
) -> BenchStats {
    let workers = concurrency.min(total_ops).max(1);
    let ops_per_task = (total_ops / workers).max(1);
    let actual_ops = ops_per_task * workers;
    let mut clients = Vec::with_capacity(workers);
    for _ in 0..workers {
        clients.push(RespClient::connect(addr).await);
    }

    let start = Instant::now();
    let mut set = JoinSet::new();
    for (task_id, mut client) in clients.into_iter().enumerate() {
        set.spawn(async move {
            let mut rng = XorShift64::new(0x4000 + task_id as u64);
            let mut payload = vec![0u8; value_bytes];
            rng.fill_bytes(&mut payload);
            let mut lats = Vec::with_capacity(ops_per_task);
            for i in 0..ops_per_task {
                let key = format_put_key(task_id, i, key_bytes);
                let t0 = Instant::now();
                client.set(&key, &payload).await;
                lats.push(t0.elapsed().as_micros() as u64);
            }
            lats
        });
    }

    let mut all_lats = Vec::with_capacity(actual_ops);
    while let Some(res) = set.join_next().await {
        all_lats.extend_from_slice(&res.expect("task join"));
    }

    BenchStats {
        name,
        concurrency: workers,
        elapsed: start.elapsed(),
        rpcs: actual_ops,
        keys: actual_ops,
        bytes: actual_ops * value_bytes,
        latencies_us: all_lats,
    }
}

async fn bench_mset(
    name: &'static str,
    addr: &str,
    total_ops: usize,
    batch_size: usize,
    key_bytes: usize,
    value_bytes: usize,
    concurrency: usize,
) -> BenchStats {
    let workers = concurrency.min(total_ops).max(1);
    let ops_per_task = (total_ops / workers).max(1);
    let actual_ops = ops_per_task * workers;
    let mut clients = Vec::with_capacity(workers);
    for _ in 0..workers {
        clients.push(RespClient::connect(addr).await);
    }

    let start = Instant::now();
    let mut set = JoinSet::new();
    for (task_id, mut client) in clients.into_iter().enumerate() {
        set.spawn(async move {
            let mut rng = XorShift64::new(0x5000 + task_id as u64);
            let mut payload = vec![0u8; value_bytes];
            rng.fill_bytes(&mut payload);
            let mut lats = Vec::with_capacity(ops_per_task);
            for i in 0..ops_per_task {
                let keys: Vec<Bytes> = (0..batch_size)
                    .map(|j| format_batch_key(task_id, i, j, key_bytes))
                    .collect();
                let pairs: Vec<(Bytes, &[u8])> =
                    keys.into_iter().map(|k| (k, payload.as_slice())).collect();
                let t0 = Instant::now();
                client.mset(&pairs).await;
                lats.push(t0.elapsed().as_micros() as u64);
            }
            lats
        });
    }

    let mut all_lats = Vec::with_capacity(actual_ops);
    while let Some(res) = set.join_next().await {
        all_lats.extend_from_slice(&res.expect("task join"));
    }

    BenchStats {
        name,
        concurrency: workers,
        elapsed: start.elapsed(),
        rpcs: actual_ops,
        keys: actual_ops * batch_size,
        bytes: actual_ops * batch_size * value_bytes,
        latencies_us: all_lats,
    }
}

pub async fn run_external(args: &BenchArgs, target: &str) {
    let seed_start = Instant::now();
    if !args.skip_seed {
        seed_remote_resp(target, args.keys, args.key_bytes, args.value_bytes).await;
    }
    if args.compact {
        if let Some(ref admin_grpc) = args.admin_grpc {
            crate::grpc::flush_and_compact(admin_grpc).await;
        } else {
            flush_and_compact_resp(target).await;
        }
    }
    let seed_elapsed = seed_start.elapsed();

    println!("=== External RESP2 Benchmark (target={target}) ===");
    println!(
        "dataset: {} keys x ({} B key + {} B val), seeded={} ({:.2}s)",
        args.keys,
        args.key_bytes,
        args.value_bytes,
        !args.skip_seed,
        seed_elapsed.as_secs_f64(),
    );
    println!("{}", args.format_concurrency_summary());
    println!();
    print_table_header("Cmds/s");

    bench_get(
        "GET (full keyspace)",
        target,
        args.keys,
        args.key_bytes,
        args.get_ops,
        args.get_concurrency(),
    )
    .await
    .print_row();

    bench_mget(
        "MGET x32 (full keyspace)",
        target,
        args.keys,
        args.key_bytes,
        args.mget_ops,
        args.mget_batch,
        args.mget_concurrency(),
    )
    .await
    .print_row();

    let warm_keys = args.keys.min(16_384);
    let _ = bench_mget(
        "warmup",
        target,
        warm_keys,
        args.key_bytes,
        (warm_keys / args.mget_batch).max(64),
        args.mget_batch,
        32,
    )
    .await;

    bench_get(
        "GET (warm working set)",
        target,
        warm_keys,
        args.key_bytes,
        args.get_ops,
        args.get_concurrency(),
    )
    .await
    .print_row();

    bench_mget(
        "MGET x32 (warm working set)",
        target,
        warm_keys,
        args.key_bytes,
        args.mget_ops,
        args.mget_batch,
        args.mget_concurrency(),
    )
    .await
    .print_row();

    bench_set(
        "SET (async WAL)",
        target,
        args.put_ops,
        args.key_bytes,
        args.value_bytes,
        args.put_concurrency(),
    )
    .await
    .print_row();

    bench_mset(
        "MSET x32 (async WAL)",
        target,
        args.batch_write_ops,
        args.batch_write_size,
        args.key_bytes,
        args.value_bytes,
        args.batch_write_concurrency(),
    )
    .await
    .print_row();
}

pub async fn run_local(
    args: &BenchArgs,
    store: KvStore,
    disk_bytes: u64,
    sst_files: usize,
    seed_elapsed: Duration,
) -> Result<(), Box<dyn std::error::Error>> {
    let extra = if cfg!(feature = "io-uring-coroutines") {
        format!(
            " live_async_executor={}",
            store.is_io_uring_coroutines_active()
        )
    } else {
        String::new()
    };
    print_local_banner(
        "rocksdb-kv RESP2 Benchmark (raw TCP)",
        args,
        disk_bytes,
        sst_files,
        seed_elapsed,
        &extra,
    );
    print_table_header("Cmds/s");

    // 1–2: Cold SST reads (fill_cache=false, empty block cache).
    let cold_store = store.with_read_opts(ReadOpts {
        fill_cache: false,
        ..store.default_read_opts()
    });
    let (cold_addr, cold_tx, cold_handle) = spawn_resp_server(cold_store).await;
    let cold_addr_str = cold_addr.to_string();

    bench_get(
        "GET (cold SST, no-cache)",
        &cold_addr_str,
        args.keys,
        args.key_bytes,
        args.get_ops,
        args.get_concurrency(),
    )
    .await
    .print_row();

    bench_mget(
        "MGET x32 (cold SST)",
        &cold_addr_str,
        args.keys,
        args.key_bytes,
        args.mget_ops,
        args.mget_batch,
        args.mget_concurrency(),
    )
    .await
    .print_row();

    let _ = cold_tx.send(());
    let _ = cold_handle.await;

    // 3–6: Warm cache reads + writes (fill_cache=true).
    let warm_store = store.with_read_opts(ReadOpts {
        fill_cache: true,
        ..store.default_read_opts()
    });
    let (warm_addr, warm_tx, warm_handle) = spawn_resp_server(warm_store).await;
    let warm_addr_str = warm_addr.to_string();

    let warm_keys = args.keys.min(16_384);
    let _ = bench_mget(
        "warmup",
        &warm_addr_str,
        warm_keys,
        args.key_bytes,
        (warm_keys / args.mget_batch).max(64),
        args.mget_batch,
        32,
    )
    .await;

    bench_get(
        "GET (warm cache)",
        &warm_addr_str,
        warm_keys,
        args.key_bytes,
        args.get_ops,
        args.get_concurrency(),
    )
    .await
    .print_row();

    bench_mget(
        "MGET x32 (warm cache)",
        &warm_addr_str,
        warm_keys,
        args.key_bytes,
        args.mget_ops,
        args.mget_batch,
        args.mget_concurrency(),
    )
    .await
    .print_row();

    bench_set(
        "SET (async WAL)",
        &warm_addr_str,
        args.put_ops,
        args.key_bytes,
        args.value_bytes,
        args.put_concurrency(),
    )
    .await
    .print_row();

    bench_mset(
        "MSET x32 (async WAL)",
        &warm_addr_str,
        args.batch_write_ops,
        args.batch_write_size,
        args.key_bytes,
        args.value_bytes,
        args.batch_write_concurrency(),
    )
    .await
    .print_row();

    let _ = warm_tx.send(());
    let _ = warm_handle.await;
    Ok(())
}
