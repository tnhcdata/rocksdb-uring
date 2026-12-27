use bytes::Bytes;
use rocksdb_kv::pb::kv_client::KvClient;
use rocksdb_kv::pb::{
    DeleteRequest, Empty, GetRequest, KeyRange, MultiGetRequest, PutOp, PutRequest, ReadOpts,
    ScanRequest, WriteBatchRequest, WriteOp, WriteOpts, write_op,
};
use rocksdb_kv::{KvService, KvStore, StoreConfig};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::Code;
use tonic::transport::{Channel, Server};

struct TestHarness {
    client: KvClient<Channel>,
    store: KvStore,
    shutdown_tx: Option<oneshot::Sender<()>>,
    server_task: tokio::task::JoinHandle<()>,
    _dir: TempDir,
}

impl TestHarness {
    async fn start(cfg: StoreConfig) -> Self {
        let dir = TempDir::new().expect("tempdir");
        let store = KvStore::open(dir.path(), cfg).expect("open store");
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let incoming = TcpListenerStream::new(listener);

        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let svc = KvService::new(store.clone()).into_server();

        let server_task = tokio::spawn(async move {
            Server::builder()
                .add_service(svc)
                .serve_with_incoming_shutdown(incoming, async move {
                    let _ = shutdown_rx.await;
                })
                .await
                .expect("grpc server failed");
        });

        let endpoint = format!("http://{addr}");
        let client = KvClient::connect(endpoint).await.expect("connect");

        Self {
            client,
            store,
            shutdown_tx: Some(shutdown_tx),
            server_task,
            _dir: dir,
        }
    }

    async fn stop(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let _ = self.server_task.await;
        self.store.shutdown();
    }
}

async fn collect_scan(client: &mut KvClient<Channel>, req: ScanRequest) -> Vec<(Bytes, Bytes)> {
    let mut stream = client.scan(req).await.expect("scan").into_inner();
    let mut out = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.expect("scan chunk");
        for pair in chunk.items {
            out.push((pair.key, pair.value));
        }
    }
    out
}

#[tokio::test]
async fn binary_put_get_delete_and_empty_value_semantics() {
    let mut h = TestHarness::start(StoreConfig {
        direct_reads: false,
        direct_flush_compaction: false,
        ..StoreConfig::default()
    })
    .await;

    // Arbitrary non-UTF8 binary key and value.
    let bin_key = Bytes::from_static(&[0x00, 0xff, 0xfe, 0x01]);
    let bin_val = Bytes::from_static(&[0xde, 0xad, 0xbe, 0xef, 0x00]);

    // Missing key returns None (not an RPC error).
    let resp = h
        .client
        .get(GetRequest {
            key: bin_key.clone(),
            opts: None,
        })
        .await
        .expect("get missing")
        .into_inner();
    assert_eq!(resp.value, None);

    // Put binary key/value with sync=true.
    h.client
        .put(PutRequest {
            key: bin_key.clone(),
            value: bin_val.clone(),
            opts: Some(WriteOpts {
                sync: Some(true),
                disable_wal: Some(false),
            }),
        })
        .await
        .expect("put binary");

    let resp = h
        .client
        .get(GetRequest {
            key: bin_key.clone(),
            opts: Some(ReadOpts {
                fill_cache: Some(false),
                verify_checksums: Some(true),
            }),
        })
        .await
        .expect("get binary")
        .into_inner();
    assert_eq!(resp.value, Some(bin_val));

    // Empty value b"" is distinct from missing key (also exercises disable_wal=true).
    let empty_key = Bytes::from_static(b"empty-val");
    h.client
        .put(PutRequest {
            key: empty_key.clone(),
            value: Bytes::new(),
            opts: Some(WriteOpts {
                sync: Some(false),
                disable_wal: Some(true),
            }),
        })
        .await
        .expect("put empty value");

    let resp = h
        .client
        .get(GetRequest {
            key: empty_key.clone(),
            opts: None,
        })
        .await
        .expect("get empty value")
        .into_inner();
    assert_eq!(resp.value, Some(Bytes::new()));

    // Delete removes the key.
    h.client
        .delete(DeleteRequest {
            key: bin_key.clone(),
            opts: None,
        })
        .await
        .expect("delete");

    let resp = h
        .client
        .get(GetRequest {
            key: bin_key,
            opts: None,
        })
        .await
        .expect("get after delete")
        .into_inner();
    assert_eq!(resp.value, None);

    h.stop().await;
}

#[tokio::test]
async fn multi_get_and_concurrent_coalesced_gets() {
    // 1 read worker encourages concurrent Gets to coalesce in the flume queue.
    let mut h = TestHarness::start(StoreConfig {
        read_workers: 1,
        write_workers: 2,
        scan_workers: 2,
        max_coalesce_batch: 16,
        direct_reads: false,
        direct_flush_compaction: false,
        ..StoreConfig::default()
    })
    .await;

    let mut ops = Vec::new();
    for i in 0u32..64 {
        ops.push(WriteOp {
            op: Some(write_op::Op::Put(PutOp {
                key: Bytes::from(format!("k:{i:04}")),
                value: Bytes::from(format!("v:{i:04}")),
            })),
        });
    }
    h.client
        .write_batch(WriteBatchRequest { ops, opts: None })
        .await
        .expect("seed batch");

    // Positional MultiGet with hits and misses (unsorted).
    let req_keys = vec![
        Bytes::from_static(b"k:0010"),
        Bytes::from_static(b"missing"),
        Bytes::from_static(b"k:0002"),
    ];
    let resp = h
        .client
        .multi_get(MultiGetRequest {
            keys: req_keys,
            sorted: false,
            opts: None,
        })
        .await
        .expect("multi_get")
        .into_inner();
    assert_eq!(resp.items.len(), 3);
    assert_eq!(resp.items[0].value, Some(Bytes::from_static(b"v:0010")));
    assert_eq!(resp.items[1].value, None);
    assert_eq!(resp.items[2].value, Some(Bytes::from_static(b"v:0002")));
    assert!(resp.items.iter().all(|i| i.error.is_empty()));

    // Positional MultiGet with pre-sorted keys (`sorted: true`).
    let sorted_resp = h
        .client
        .multi_get(MultiGetRequest {
            keys: vec![
                Bytes::from_static(b"k:0002"),
                Bytes::from_static(b"k:0010"),
                Bytes::from_static(b"missing"),
            ],
            sorted: true,
            opts: None,
        })
        .await
        .expect("sorted multi_get")
        .into_inner();
    assert_eq!(sorted_resp.items.len(), 3);
    assert_eq!(
        sorted_resp.items[0].value,
        Some(Bytes::from_static(b"v:0002"))
    );
    assert_eq!(
        sorted_resp.items[1].value,
        Some(Bytes::from_static(b"v:0010"))
    );
    assert_eq!(sorted_resp.items[2].value, None);

    // Empty MultiGet succeeds with empty items.
    let empty = h
        .client
        .multi_get(MultiGetRequest {
            keys: vec![],
            sorted: true,
            opts: None,
        })
        .await
        .expect("empty multi_get")
        .into_inner();
    assert!(empty.items.is_empty());

    // Fan out 64 concurrent Gets (mixing default and fill_cache=false opts) to exercise coalescing.
    let mut tasks = Vec::with_capacity(64);
    for i in 0u32..64 {
        let mut client = h.client.clone();
        tasks.push(tokio::spawn(async move {
            let opts = if i % 7 == 0 {
                Some(ReadOpts {
                    fill_cache: Some(false),
                    verify_checksums: Some(true),
                })
            } else {
                None
            };
            let res = client
                .get(GetRequest {
                    key: Bytes::from(format!("k:{i:04}")),
                    opts,
                })
                .await
                .expect("concurrent get")
                .into_inner();
            assert_eq!(res.value, Some(Bytes::from(format!("v:{i:04}"))));
        }));
    }
    for task in tasks {
        task.await.expect("join");
    }

    h.stop().await;
}

#[tokio::test]
async fn write_batch_delete_range_and_validation() {
    let mut h = TestHarness::start(StoreConfig {
        direct_reads: false,
        direct_flush_compaction: false,
        ..StoreConfig::default()
    })
    .await;

    // Seed keys a..=f.
    let seed: Vec<WriteOp> = (b'a'..=b'f')
        .map(|c| WriteOp {
            op: Some(write_op::Op::Put(PutOp {
                key: Bytes::from(vec![c]),
                value: Bytes::from(vec![c.to_ascii_uppercase()]),
            })),
        })
        .collect();
    h.client
        .write_batch(WriteBatchRequest {
            ops: seed,
            opts: None,
        })
        .await
        .expect("seed");

    // Atomic batch: delete_range [b, e), delete f, put g.
    h.client
        .write_batch(WriteBatchRequest {
            ops: vec![
                WriteOp {
                    op: Some(write_op::Op::DeleteRange(KeyRange {
                        start: Bytes::from_static(b"b"),
                        end: Bytes::from_static(b"e"),
                    })),
                },
                WriteOp {
                    op: Some(write_op::Op::DeleteKey(Bytes::from_static(b"f"))),
                },
                WriteOp {
                    op: Some(write_op::Op::Put(PutOp {
                        key: Bytes::from_static(b"g"),
                        value: Bytes::from_static(b"G"),
                    })),
                },
            ],
            opts: None,
        })
        .await
        .expect("mixed batch");

    let pairs = collect_scan(&mut h.client, ScanRequest::default()).await;
    let keys: Vec<Bytes> = pairs.into_iter().map(|(k, _)| k).collect();
    assert_eq!(
        keys,
        vec![
            Bytes::from_static(b"a"),
            Bytes::from_static(b"e"),
            Bytes::from_static(b"g"),
        ]
    );

    // Empty WriteBatch is a no-op.
    h.client
        .write_batch(WriteBatchRequest {
            ops: vec![],
            opts: None,
        })
        .await
        .expect("empty batch");

    // Invalid delete_range (start > end and start == end) is rejected with INVALID_ARGUMENT.
    for (start, end) in [(&b"z"[..], &b"a"[..]), (&b"m"[..], &b"m"[..])] {
        let err = h
            .client
            .write_batch(WriteBatchRequest {
                ops: vec![WriteOp {
                    op: Some(write_op::Op::DeleteRange(KeyRange {
                        start: Bytes::copy_from_slice(start),
                        end: Bytes::copy_from_slice(end),
                    })),
                }],
                opts: None,
            })
            .await
            .expect_err("invalid range must fail");
        assert_eq!(err.code(), Code::InvalidArgument);
    }

    // Unset WriteOp.op is rejected with INVALID_ARGUMENT.
    let err = h
        .client
        .write_batch(WriteBatchRequest {
            ops: vec![WriteOp { op: None }],
            opts: None,
        })
        .await
        .expect_err("empty op must fail");
    assert_eq!(err.code(), Code::InvalidArgument);

    h.stop().await;
}

#[tokio::test]
async fn scan_bounds_prefix_reverse_limit_keys_only_and_chunking() {
    let mut h = TestHarness::start(StoreConfig {
        direct_reads: false,
        direct_flush_compaction: false,
        ..StoreConfig::default()
    })
    .await;

    // Insert 300 user keys (> 256 chunk size) + 2 order keys + 2 all-0xFF prefixed keys.
    let mut ops = Vec::with_capacity(304);
    for i in 0u32..300 {
        ops.push(WriteOp {
            op: Some(write_op::Op::Put(PutOp {
                key: Bytes::from(format!("u:{i:04}")),
                value: Bytes::from(format!("val-{i:04}")),
            })),
        });
    }
    ops.push(WriteOp {
        op: Some(write_op::Op::Put(PutOp {
            key: Bytes::from_static(b"o:1"),
            value: Bytes::from_static(b"ord1"),
        })),
    });
    ops.push(WriteOp {
        op: Some(write_op::Op::Put(PutOp {
            key: Bytes::from_static(b"o:2"),
            value: Bytes::from_static(b"ord2"),
        })),
    });
    ops.push(WriteOp {
        op: Some(write_op::Op::Put(PutOp {
            key: Bytes::from_static(&[0xff, 0xff, 0x01]),
            value: Bytes::from_static(b"hi1"),
        })),
    });
    ops.push(WriteOp {
        op: Some(write_op::Op::Put(PutOp {
            key: Bytes::from_static(&[0xff, 0xff, 0x02]),
            value: Bytes::from_static(b"hi2"),
        })),
    });
    h.client
        .write_batch(WriteBatchRequest { ops, opts: None })
        .await
        .expect("seed");

    // Multi-chunk prefix scan (300 items -> 2 chunks).
    let mut stream = h
        .client
        .scan(ScanRequest {
            prefix: Bytes::from_static(b"u:"),
            ..Default::default()
        })
        .await
        .expect("prefix scan")
        .into_inner();
    let mut chunk_count = 0;
    let mut total = 0;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.expect("chunk");
        chunk_count += 1;
        total += chunk.items.len();
    }
    assert!(
        chunk_count >= 2,
        "expected multiple chunks, got {chunk_count}"
    );
    assert_eq!(total, 300);

    // Reverse bounded scan with limit & keys_only.
    let rev = collect_scan(
        &mut h.client,
        ScanRequest {
            start_key: Bytes::from_static(b"u:0010"),
            end_key: Bytes::from_static(b"u:0020"),
            reverse: true,
            limit: 3,
            keys_only: true,
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        rev,
        vec![
            (Bytes::from_static(b"u:0019"), Bytes::new()),
            (Bytes::from_static(b"u:0018"), Bytes::new()),
            (Bytes::from_static(b"u:0017"), Bytes::new()),
        ]
    );

    // Reverse prefix scan.
    let pref_rev = collect_scan(
        &mut h.client,
        ScanRequest {
            prefix: Bytes::from_static(b"o:"),
            reverse: true,
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        pref_rev,
        vec![
            (Bytes::from_static(b"o:2"), Bytes::from_static(b"ord2")),
            (Bytes::from_static(b"o:1"), Bytes::from_static(b"ord1")),
        ]
    );

    // Prefix combined with start_key and end_key (intersection of both constraints).
    let pref_bounded = collect_scan(
        &mut h.client,
        ScanRequest {
            prefix: Bytes::from_static(b"u:001"),
            start_key: Bytes::from_static(b"u:0018"),
            end_key: Bytes::from_static(b"u:0025"),
            keys_only: true,
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        pref_bounded,
        vec![
            (Bytes::from_static(b"u:0018"), Bytes::new()),
            (Bytes::from_static(b"u:0019"), Bytes::new()),
        ]
    );

    // All-0xFF prefix (no upper bound overflow).
    let ff = collect_scan(
        &mut h.client,
        ScanRequest {
            prefix: Bytes::from_static(&[0xff, 0xff]),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(ff.len(), 2);
    assert_eq!(ff[0].1, Bytes::from_static(b"hi1"));
    assert_eq!(ff[1].1, Bytes::from_static(b"hi2"));

    // Inverted bounds return empty stream cleanly.
    let empty = collect_scan(
        &mut h.client,
        ScanRequest {
            start_key: Bytes::from_static(b"u:0020"),
            end_key: Bytes::from_static(b"u:0010"),
            ..Default::default()
        },
    )
    .await;
    assert!(empty.is_empty());

    // Early client drop cancels scan cleanly without blocking shutdown.
    let mut stream = h
        .client
        .scan(ScanRequest::default())
        .await
        .expect("open scan")
        .into_inner();
    let first = stream.next().await.expect("first chunk").expect("ok");
    assert!(!first.items.is_empty());
    drop(stream);

    h.stop().await;
}

#[tokio::test]
async fn admin_flush_compact_and_unavailable_after_shutdown() {
    let mut h = TestHarness::start(StoreConfig {
        direct_reads: false,
        direct_flush_compaction: false,
        ..StoreConfig::default()
    })
    .await;

    h.client
        .put(PutRequest {
            key: Bytes::from_static(b"persist"),
            value: Bytes::from_static(b"ok"),
            opts: None,
        })
        .await
        .expect("put");

    h.client.flush(Empty {}).await.expect("flush");
    h.client.compact(Empty {}).await.expect("compact");

    let got = h
        .client
        .get(GetRequest {
            key: Bytes::from_static(b"persist"),
            opts: None,
        })
        .await
        .expect("get after compact")
        .into_inner();
    assert_eq!(got.value, Some(Bytes::from_static(b"ok")));

    // Once the store shuts down, RPCs map StoreError::Closed to UNAVAILABLE.
    h.store.shutdown();
    let err = h
        .client
        .get(GetRequest {
            key: Bytes::from_static(b"persist"),
            opts: None,
        })
        .await
        .expect_err("get after shutdown must fail");
    assert_eq!(err.code(), Code::Unavailable);

    h.stop().await;
}
