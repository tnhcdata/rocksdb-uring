use std::net::SocketAddr;
use std::time::{Duration, Instant};

use bytes::{Buf, Bytes, BytesMut};
use rocksdb_kv::{KvStore, ReadOpts, http};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinSet;

use crate::{
    BenchArgs, BenchStats, XorShift64, format_key, format_put_key, print_local_banner,
    print_table_header,
};

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

async fn spawn_http_server(
    store: KvStore,
) -> (SocketAddr, oneshot::Sender<()>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind http listener");
    let addr = listener.local_addr().expect("local_addr");
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    let handle = tokio::spawn(async move {
        http::serve(listener, store, async move {
            let _ = shutdown_rx.await;
        })
        .await
        .expect("http server failed");
    });

    (addr, shutdown_tx, handle)
}

/// Minimal HTTP/1.1 keep-alive client over raw TCP (zero extra crate dependencies).
struct HttpClient {
    stream: TcpStream,
    host_header: String,
    rbuf: BytesMut,
    wbuf: BytesMut,
}

impl HttpClient {
    async fn connect(addr: &str) -> Self {
        let host = addr
            .strip_prefix("http://")
            .unwrap_or(addr)
            .trim_end_matches('/');
        let stream = TcpStream::connect(host)
            .await
            .unwrap_or_else(|e| panic!("failed to connect to {host}: {e}"));
        let _ = stream.set_nodelay(true);
        Self {
            stream,
            host_header: host.to_string(),
            rbuf: BytesMut::with_capacity(64 * 1024),
            wbuf: BytesMut::with_capacity(64 * 1024),
        }
    }

    async fn read_response(&mut self) -> (u16, usize) {
        let header_end = loop {
            if let Some(pos) = find_header_end(&self.rbuf) {
                break pos;
            }
            let n = self
                .stream
                .read_buf(&mut self.rbuf)
                .await
                .expect("http read headers");
            assert!(n > 0, "unexpected EOF from HTTP server");
        };

        let header_bytes = self.rbuf.split_to(header_end + 4);
        let header_str = std::str::from_utf8(&header_bytes[..header_end]).expect("utf8 headers");
        let mut lines = header_str.split("\r\n");
        let status_line = lines.next().expect("status line");
        let status: u16 = status_line
            .split_whitespace()
            .nth(1)
            .expect("status code")
            .parse()
            .expect("numeric status");

        let mut content_len = 0usize;
        for line in lines {
            if let Some((name, val)) = line.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                content_len = val.trim().parse().expect("content-length");
            }
        }

        while self.rbuf.len() < content_len {
            let n = self
                .stream
                .read_buf(&mut self.rbuf)
                .await
                .expect("http read body");
            assert!(n > 0, "unexpected EOF while reading HTTP body");
        }
        self.rbuf.advance(content_len);
        (status, content_len)
    }

    async fn get(&mut self, key: &[u8]) -> usize {
        self.wbuf.clear();
        self.wbuf.extend_from_slice(b"GET /kv/");
        self.wbuf.extend_from_slice(key);
        self.wbuf.extend_from_slice(b" HTTP/1.1\r\nHost: ");
        self.wbuf.extend_from_slice(self.host_header.as_bytes());
        self.wbuf
            .extend_from_slice(b"\r\nConnection: keep-alive\r\n\r\n");

        self.stream
            .write_all(&self.wbuf)
            .await
            .expect("http write GET");
        let (status, len) = self.read_response().await;
        assert_eq!(status, 200, "expected 200 OK on GET /kv/{:?}", key);
        len
    }

    async fn put(&mut self, key: &[u8], val: &[u8]) {
        self.wbuf.clear();
        self.wbuf.extend_from_slice(b"PUT /kv/");
        self.wbuf.extend_from_slice(key);
        self.wbuf.extend_from_slice(b" HTTP/1.1\r\nHost: ");
        self.wbuf.extend_from_slice(self.host_header.as_bytes());
        self.wbuf.extend_from_slice(b"\r\nContent-Length: ");
        self.wbuf
            .extend_from_slice(val.len().to_string().as_bytes());
        self.wbuf
            .extend_from_slice(b"\r\nConnection: keep-alive\r\n\r\n");
        self.wbuf.extend_from_slice(val);

        self.stream
            .write_all(&self.wbuf)
            .await
            .expect("http write PUT");
        let (status, _) = self.read_response().await;
        assert!(
            status == 200 || status == 204,
            "expected 200/204 on PUT, got {status}"
        );
    }
}

async fn seed_remote_http(addr: &str, num_keys: usize, key_bytes: usize, value_bytes: usize) {
    let workers = 32usize.min(num_keys).max(1);
    let mut set = JoinSet::new();
    for worker_id in 0..workers {
        let addr = addr.to_string();
        set.spawn(async move {
            let mut client = HttpClient::connect(&addr).await;
            let mut rng = XorShift64::new(0x5eed_cafe_beef_1234 + worker_id as u64);
            let mut val = vec![0u8; value_bytes];
            let mut i = worker_id;
            while i < num_keys {
                rng.fill_bytes(&mut val);
                let key = format_key(i, key_bytes);
                client.put(&key, &val).await;
                i += workers;
            }
        });
    }
    while let Some(res) = set.join_next().await {
        res.expect("seed http task join");
    }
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
        clients.push(HttpClient::connect(addr).await);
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

async fn bench_put(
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
        clients.push(HttpClient::connect(addr).await);
    }

    let start = Instant::now();
    let mut set = JoinSet::new();
    for (task_id, mut client) in clients.into_iter().enumerate() {
        set.spawn(async move {
            let mut rng = XorShift64::new(0x4000 + task_id as u64);
            let mut payload = vec![0u8; value_bytes];
            rng.fill_bytes(&mut payload);
            let payload = Bytes::from(payload);
            let mut lats = Vec::with_capacity(ops_per_task);
            for i in 0..ops_per_task {
                let key = format_put_key(task_id, i, key_bytes);
                let t0 = Instant::now();
                client.put(&key, &payload).await;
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

async fn warmup_keys(addr: &str, warm_keys: usize, key_bytes: usize) {
    let workers = 32usize.min(warm_keys).max(1);
    let mut set = JoinSet::new();
    for worker_id in 0..workers {
        let addr = addr.to_string();
        set.spawn(async move {
            let mut client = HttpClient::connect(&addr).await;
            let mut i = worker_id;
            while i < warm_keys {
                let key = format_key(i, key_bytes);
                let _ = client.get(&key).await;
                i += workers;
            }
        });
    }
    while let Some(res) = set.join_next().await {
        res.expect("warmup http task join");
    }
}

pub async fn run_external(args: &BenchArgs, target: &str) {
    let seed_start = Instant::now();
    if !args.skip_seed {
        seed_remote_http(target, args.keys, args.key_bytes, args.value_bytes).await;
    }
    if args.compact {
        if let Some(ref admin_grpc) = args.admin_grpc {
            crate::grpc::flush_and_compact(admin_grpc).await;
        } else {
            eprintln!(
                "note: --compact with --protocol http requires --admin-grpc <HOST:PORT> (HTTP/1.1 is data-plane only)"
            );
        }
    }
    let seed_elapsed = seed_start.elapsed();

    println!("=== External HTTP/1.1 Benchmark (target={target}) ===");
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
    print_table_header("Reqs/s");

    bench_get(
        "GET /kv (full keyspace)",
        target,
        args.keys,
        args.key_bytes,
        args.get_ops,
        args.get_concurrency(),
    )
    .await
    .print_row();

    let warm_keys = args.keys.min(16_384);
    warmup_keys(target, warm_keys, args.key_bytes).await;

    bench_get(
        "GET /kv (warm working set)",
        target,
        warm_keys,
        args.key_bytes,
        args.get_ops,
        args.get_concurrency(),
    )
    .await
    .print_row();

    bench_put(
        "PUT /kv (async WAL)",
        target,
        args.put_ops,
        args.key_bytes,
        args.value_bytes,
        args.put_concurrency(),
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
    print_local_banner(
        "rocksdb-kv Axum HTTP/1.1 Benchmark",
        args,
        disk_bytes,
        sst_files,
        seed_elapsed,
        "",
    );
    print_table_header("Reqs/s");

    // 1: Cold SST reads (fill_cache=false, empty block cache).
    let cold_store = store.with_read_opts(ReadOpts {
        fill_cache: false,
        ..store.default_read_opts()
    });
    let (cold_addr, cold_tx, cold_handle) = spawn_http_server(cold_store).await;
    let cold_addr_str = cold_addr.to_string();

    bench_get(
        "GET /kv (cold SST, no-cache)",
        &cold_addr_str,
        args.keys,
        args.key_bytes,
        args.get_ops,
        args.get_concurrency(),
    )
    .await
    .print_row();

    let _ = cold_tx.send(());
    let _ = cold_handle.await;

    // 2–3: Warm cache reads + writes (fill_cache=true).
    let warm_store = store.with_read_opts(ReadOpts {
        fill_cache: true,
        ..store.default_read_opts()
    });
    let (warm_addr, warm_tx, warm_handle) = spawn_http_server(warm_store).await;
    let warm_addr_str = warm_addr.to_string();

    let warm_keys = args.keys.min(16_384);
    warmup_keys(&warm_addr_str, warm_keys, args.key_bytes).await;

    bench_get(
        "GET /kv (warm cache)",
        &warm_addr_str,
        warm_keys,
        args.key_bytes,
        args.get_ops,
        args.get_concurrency(),
    )
    .await
    .print_row();

    bench_put(
        "PUT /kv (async WAL)",
        &warm_addr_str,
        args.put_ops,
        args.key_bytes,
        args.value_bytes,
        args.put_concurrency(),
    )
    .await
    .print_row();

    let _ = warm_tx.send(());
    let _ = warm_handle.await;
    Ok(())
}
