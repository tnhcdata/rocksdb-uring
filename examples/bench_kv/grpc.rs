use std::time::{Duration, Instant};

use bytes::Bytes;
use rocksdb_kv::pb::kv_client::KvClient;
use rocksdb_kv::pb::{
    Empty, GetRequest, MultiGetRequest, PutOp, PutRequest, ReadOpts, ScanRequest,
    WriteBatchRequest, WriteOp, WriteOpts, write_op,
};
use rocksdb_kv::{KvService, KvStore};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinSet;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Channel, Endpoint, Server};

use crate::{
    BenchArgs, BenchStats, XorShift64, format_batch_key, format_key, format_put_key,
    print_local_banner, print_table_header,
};

async fn connect_pool(endpoint: &str, count: usize) -> Vec<KvClient<Channel>> {
    let mut clients = Vec::with_capacity(count);
    for _ in 0..count {
        let ep = Endpoint::from_shared(endpoint.to_string())
            .expect("valid endpoint")
            .tcp_nodelay(true)
            .initial_connection_window_size(Some(16 * 1024 * 1024))
            .initial_stream_window_size(Some(4 * 1024 * 1024));
        let channel = ep.connect().await.expect("connect grpc channel");
        clients.push(
            KvClient::new(channel)
                .max_decoding_message_size(32 * 1024 * 1024)
                .max_encoding_message_size(32 * 1024 * 1024),
        );
    }
    clients
}

async fn bench_get(
    name: &'static str,
    clients: &[KvClient<Channel>],
    num_keys: usize,
    key_bytes: usize,
    total_ops: usize,
    concurrency: usize,
    fill_cache: bool,
) -> BenchStats {
    let workers = concurrency.min(total_ops).max(1);
    let ops_per_task = (total_ops / workers).max(1);
    let actual_ops = ops_per_task * workers;
    let start = Instant::now();
    let mut set = JoinSet::new();

    for task_id in 0..workers {
        let mut client = clients[task_id % clients.len()].clone();
        set.spawn(async move {
            let mut rng = XorShift64::new(0x1000 + task_id as u64);
            let mut lats = Vec::with_capacity(ops_per_task);
            let mut total_bytes = 0usize;
            for _ in 0..ops_per_task {
                let idx = (rng.next_u64() as usize) % num_keys;
                let key = format_key(idx, key_bytes);
                let t0 = Instant::now();
                let resp = client
                    .get(GetRequest {
                        key,
                        opts: Some(ReadOpts {
                            fill_cache: Some(fill_cache),
                            verify_checksums: Some(true),
                        }),
                    })
                    .await
                    .expect("get")
                    .into_inner();
                lats.push(t0.elapsed().as_micros() as u64);
                let val = resp.value.expect("seeded key must exist");
                total_bytes += val.len();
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

#[allow(clippy::too_many_arguments)]
async fn bench_multi_get(
    name: &'static str,
    clients: &[KvClient<Channel>],
    num_keys: usize,
    key_bytes: usize,
    total_ops: usize,
    batch_size: usize,
    concurrency: usize,
    fill_cache: bool,
) -> BenchStats {
    let workers = concurrency.min(total_ops).max(1);
    let ops_per_task = (total_ops / workers).max(1);
    let actual_ops = ops_per_task * workers;
    let start = Instant::now();
    let mut set = JoinSet::new();

    for task_id in 0..workers {
        let mut client = clients[task_id % clients.len()].clone();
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
                let resp = client
                    .multi_get(MultiGetRequest {
                        keys,
                        sorted: true,
                        opts: Some(ReadOpts {
                            fill_cache: Some(fill_cache),
                            verify_checksums: Some(true),
                        }),
                    })
                    .await
                    .expect("multi_get")
                    .into_inner();
                lats.push(t0.elapsed().as_micros() as u64);
                for item in resp.items {
                    assert!(item.error.is_empty(), "mget item error: {}", item.error);
                    total_bytes += item.value.expect("seeded key must exist").len();
                }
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

async fn bench_scan(
    name: &'static str,
    clients: &[KvClient<Channel>],
    num_keys: usize,
    key_bytes: usize,
    total_ops: usize,
    limit: u32,
    concurrency: usize,
) -> BenchStats {
    let workers = concurrency.min(total_ops).max(1);
    let ops_per_task = (total_ops / workers).max(1);
    let actual_ops = ops_per_task * workers;
    let max_start = num_keys.saturating_sub(limit as usize + 1).max(1);
    let start = Instant::now();
    let mut set = JoinSet::new();

    for task_id in 0..workers {
        let mut client = clients[task_id % clients.len()].clone();
        set.spawn(async move {
            let mut rng = XorShift64::new(0x3000 + task_id as u64);
            let mut lats = Vec::with_capacity(ops_per_task);
            let mut total_keys = 0usize;
            let mut total_bytes = 0usize;
            for _ in 0..ops_per_task {
                let start_idx = (rng.next_u64() as usize) % max_start;
                let t0 = Instant::now();
                let mut stream = client
                    .scan(ScanRequest {
                        start_key: format_key(start_idx, key_bytes),
                        end_key: Bytes::new(),
                        prefix: Bytes::new(),
                        reverse: false,
                        limit,
                        keys_only: false,
                        opts: Some(ReadOpts {
                            fill_cache: Some(false),
                            verify_checksums: Some(true),
                        }),
                    })
                    .await
                    .expect("scan")
                    .into_inner();
                while let Some(chunk) = stream.next().await {
                    let chunk = chunk.expect("scan chunk");
                    total_keys += chunk.items.len();
                    for item in chunk.items {
                        total_bytes += item.key.len() + item.value.len();
                    }
                }
                lats.push(t0.elapsed().as_micros() as u64);
            }
            (lats, total_keys, total_bytes)
        });
    }

    let mut all_lats = Vec::with_capacity(actual_ops);
    let mut total_keys = 0usize;
    let mut total_bytes = 0usize;
    while let Some(res) = set.join_next().await {
        let (lats, keys, bytes) = res.expect("task join");
        all_lats.extend_from_slice(&lats);
        total_keys += keys;
        total_bytes += bytes;
    }

    BenchStats {
        name,
        concurrency: workers,
        elapsed: start.elapsed(),
        rpcs: actual_ops,
        keys: total_keys,
        bytes: total_bytes,
        latencies_us: all_lats,
    }
}

async fn bench_put(
    name: &'static str,
    clients: &[KvClient<Channel>],
    total_ops: usize,
    key_bytes: usize,
    value_bytes: usize,
    concurrency: usize,
) -> BenchStats {
    let workers = concurrency.min(total_ops).max(1);
    let ops_per_task = (total_ops / workers).max(1);
    let actual_ops = ops_per_task * workers;
    let start = Instant::now();
    let mut set = JoinSet::new();

    for task_id in 0..workers {
        let mut client = clients[task_id % clients.len()].clone();
        set.spawn(async move {
            let mut rng = XorShift64::new(0x4000 + task_id as u64);
            let mut payload = vec![0u8; value_bytes];
            rng.fill_bytes(&mut payload);
            let payload = Bytes::from(payload);
            let mut lats = Vec::with_capacity(ops_per_task);
            for i in 0..ops_per_task {
                let key = format_put_key(task_id, i, key_bytes);
                let t0 = Instant::now();
                client
                    .put(PutRequest {
                        key,
                        value: payload.clone(),
                        opts: Some(WriteOpts {
                            sync: Some(false),
                            disable_wal: Some(false),
                        }),
                    })
                    .await
                    .expect("put");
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

async fn bench_write_batch(
    name: &'static str,
    clients: &[KvClient<Channel>],
    total_ops: usize,
    batch_size: usize,
    key_bytes: usize,
    value_bytes: usize,
    concurrency: usize,
) -> BenchStats {
    let workers = concurrency.min(total_ops).max(1);
    let ops_per_task = (total_ops / workers).max(1);
    let actual_ops = ops_per_task * workers;
    let start = Instant::now();
    let mut set = JoinSet::new();

    for task_id in 0..workers {
        let mut client = clients[task_id % clients.len()].clone();
        set.spawn(async move {
            let mut rng = XorShift64::new(0x5000 + task_id as u64);
            let mut payload = vec![0u8; value_bytes];
            rng.fill_bytes(&mut payload);
            let payload = Bytes::from(payload);
            let mut lats = Vec::with_capacity(ops_per_task);
            for i in 0..ops_per_task {
                let ops: Vec<WriteOp> = (0..batch_size)
                    .map(|j| WriteOp {
                        op: Some(write_op::Op::Put(PutOp {
                            key: format_batch_key(task_id, i, j, key_bytes),
                            value: payload.clone(),
                        })),
                    })
                    .collect();
                let t0 = Instant::now();
                client
                    .write_batch(WriteBatchRequest {
                        ops,
                        opts: Some(WriteOpts {
                            sync: Some(false),
                            disable_wal: Some(false),
                        }),
                    })
                    .await
                    .expect("write_batch");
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

async fn seed_remote_grpc(
    clients: &[KvClient<Channel>],
    num_keys: usize,
    key_bytes: usize,
    value_bytes: usize,
) {
    let mut client = clients[0].clone();
    let mut rng = XorShift64::new(0x5eed_cafe_beef_1234);
    let batch_size = 500usize;
    let mut val = vec![0u8; value_bytes];

    let mut i = 0usize;
    while i < num_keys {
        let count = (num_keys - i).min(batch_size);
        let mut ops = Vec::with_capacity(count);
        for _ in 0..count {
            rng.fill_bytes(&mut val);
            ops.push(WriteOp {
                op: Some(write_op::Op::Put(PutOp {
                    key: format_key(i, key_bytes),
                    value: Bytes::copy_from_slice(&val),
                })),
            });
            i += 1;
        }
        client
            .write_batch(WriteBatchRequest {
                ops,
                opts: Some(WriteOpts {
                    sync: Some(false),
                    disable_wal: Some(true),
                }),
            })
            .await
            .expect("seed grpc write_batch");
    }
}

async fn run_workloads(clients: &[KvClient<Channel>], args: &BenchArgs, cold_label: bool) {
    print_table_header("RPCs/s");

    // 1–3: Cold / full-keyspace reads (fill_cache=false).
    bench_get(
        if cold_label {
            "Get (cold SST, no-cache)"
        } else {
            "Get (full keyspace, no-cache)"
        },
        clients,
        args.keys,
        args.key_bytes,
        args.get_ops,
        args.get_concurrency(),
        false,
    )
    .await
    .print_row();

    bench_multi_get(
        if cold_label {
            "MultiGet x32 (cold SST)"
        } else {
            "MultiGet x32 (full keyspace)"
        },
        clients,
        args.keys,
        args.key_bytes,
        args.mget_ops,
        args.mget_batch,
        args.mget_concurrency(),
        false,
    )
    .await
    .print_row();

    bench_scan(
        if cold_label {
            "Scan 256 (cold SST, stream)"
        } else {
            "Scan 256 (stream, no-cache)"
        },
        clients,
        args.keys,
        args.key_bytes,
        args.scan_ops,
        args.scan_limit,
        args.scan_concurrency(),
    )
    .await
    .print_row();

    // Warm block cache by reading a working set with fill_cache=true.
    let warm_keys = args.keys.min(16_384);
    let _ = bench_multi_get(
        "warmup",
        clients,
        warm_keys,
        args.key_bytes,
        (warm_keys / args.mget_batch).max(64),
        args.mget_batch,
        32,
        true,
    )
    .await;

    // 4–5: Warm block-cache reads.
    bench_get(
        "Get (warm cache)",
        clients,
        warm_keys,
        args.key_bytes,
        args.get_ops,
        args.get_concurrency(),
        true,
    )
    .await
    .print_row();

    bench_multi_get(
        "MultiGet x32 (warm cache)",
        clients,
        warm_keys,
        args.key_bytes,
        args.mget_ops,
        args.mget_batch,
        args.mget_concurrency(),
        true,
    )
    .await
    .print_row();

    // 6–7: Writes (async WAL).
    bench_put(
        "Put (async WAL)",
        clients,
        args.put_ops,
        args.key_bytes,
        args.value_bytes,
        args.put_concurrency(),
    )
    .await
    .print_row();

    bench_write_batch(
        "WriteBatch x32 (async WAL)",
        clients,
        args.batch_write_ops,
        args.batch_write_size,
        args.key_bytes,
        args.value_bytes,
        args.batch_write_concurrency(),
    )
    .await
    .print_row();
}

fn normalize_endpoint(target: &str) -> String {
    if target.starts_with("http://") || target.starts_with("https://") {
        target.to_string()
    } else {
        format!("http://{target}")
    }
}

pub async fn flush_and_compact(target: &str) {
    let endpoint = normalize_endpoint(target);
    let mut client = connect_pool(&endpoint, 1).await.pop().unwrap();
    client.flush(Empty {}).await.expect("grpc flush");
    client.compact(Empty {}).await.expect("grpc compact");
}

pub async fn run_external(args: &BenchArgs, target: &str) {
    let endpoint = normalize_endpoint(target);
    let clients = connect_pool(&endpoint, args.channels).await;

    let seed_start = Instant::now();
    if !args.skip_seed {
        seed_remote_grpc(&clients, args.keys, args.key_bytes, args.value_bytes).await;
    }
    if args.compact {
        let mut admin = clients[0].clone();
        admin.flush(Empty {}).await.expect("grpc flush");
        admin.compact(Empty {}).await.expect("grpc compact");
    }
    let seed_elapsed = seed_start.elapsed();

    println!("=== External gRPC Benchmark (target={endpoint}) ===");
    println!(
        "dataset: {} keys x ({} B key + {} B val), seeded={} ({:.2}s) | channels={}",
        args.keys,
        args.key_bytes,
        args.value_bytes,
        !args.skip_seed,
        seed_elapsed.as_secs_f64(),
        args.channels,
    );
    println!("{}", args.format_concurrency_summary());
    println!();

    run_workloads(&clients, args, false).await;
}

pub async fn run_local(
    args: &BenchArgs,
    store: KvStore,
    disk_bytes: u64,
    sst_files: usize,
    seed_elapsed: Duration,
) -> Result<(), Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    // `serve_with_incoming_shutdown` ignores tonic's `tcp_nodelay` builder option,
    // so set TCP_NODELAY explicitly on each accepted socket to avoid Linux's 40ms
    // delayed-ACK tail latency.
    let incoming = TcpListenerStream::new(listener).map(|res| {
        if let Ok(ref stream) = res {
            let _ = stream.set_nodelay(true);
        }
        res
    });
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

    let svc = KvService::new(store)
        .into_server()
        .max_decoding_message_size(32 * 1024 * 1024)
        .max_encoding_message_size(32 * 1024 * 1024);

    let server_task = tokio::spawn(async move {
        Server::builder()
            .initial_connection_window_size(Some(16 * 1024 * 1024))
            .initial_stream_window_size(Some(4 * 1024 * 1024))
            .add_service(svc)
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = shutdown_rx.await;
            })
            .await
            .expect("grpc server failed");
    });

    let endpoint = format!("http://{addr}");
    let clients = connect_pool(&endpoint, args.channels).await;

    print_local_banner(
        "rocksdb-kv gRPC Benchmark",
        args,
        disk_bytes,
        sst_files,
        seed_elapsed,
        &format!(" channels={}", args.channels),
    );
    run_workloads(&clients, args, true).await;

    drop(clients);
    let _ = shutdown_tx.send(());
    let _ = server_task.await;
    Ok(())
}
