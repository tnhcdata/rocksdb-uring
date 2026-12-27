use rocksdb_kv::{KvStore, StoreConfig, resp};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

struct RespHarness {
    addr: std::net::SocketAddr,
    store: KvStore,
    shutdown_tx: Option<oneshot::Sender<()>>,
    server_task: tokio::task::JoinHandle<()>,
    _dir: TempDir,
}

impl RespHarness {
    async fn start() -> Self {
        let dir = TempDir::new().expect("tempdir");
        let store = KvStore::open(
            dir.path(),
            StoreConfig {
                direct_reads: false,
                direct_flush_compaction: false,
                ..StoreConfig::default()
            },
        )
        .expect("open store");
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

        let server_task = tokio::spawn({
            let store = store.clone();
            async move {
                resp::serve(listener, store, async move {
                    let _ = shutdown_rx.await;
                })
                .await
                .expect("resp server failed");
            }
        });

        Self {
            addr,
            store,
            shutdown_tx: Some(shutdown_tx),
            server_task,
            _dir: dir,
        }
    }

    async fn connect(&self) -> TcpStream {
        TcpStream::connect(self.addr).await.expect("connect resp")
    }

    async fn stop(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let _ = self.server_task.await;
        self.store.shutdown();
    }
}

fn resp_cmd(args: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

async fn send_expect(stream: &mut TcpStream, req: &[u8], expected: &[u8]) {
    stream.write_all(req).await.expect("write resp");
    let mut buf = vec![0u8; expected.len()];
    stream.read_exact(&mut buf).await.expect("read resp");
    assert_eq!(buf, expected);
}

#[tokio::test]
async fn ping_set_get_del_empty_value_and_case_insensitivity() {
    let h = RespHarness::start().await;
    let mut conn = h.connect().await;

    // PING with 0 and 1 argument (case-insensitive).
    send_expect(&mut conn, &resp_cmd(&[b"ping"]), b"+PONG\r\n").await;
    send_expect(
        &mut conn,
        &resp_cmd(&[b"PING", b"hello"]),
        b"$5\r\nhello\r\n",
    )
    .await;

    // SET/GET with binary payload containing NUL and CRLF.
    let bin_val: &[u8] = b"\x00a\r\nb\xff";
    send_expect(&mut conn, &resp_cmd(&[b"set", b"bin", bin_val]), b"+OK\r\n").await;
    let expected_bin = [b"$6\r\n".as_slice(), bin_val, b"\r\n"].concat();
    send_expect(&mut conn, &resp_cmd(&[b"get", b"bin"]), &expected_bin).await;

    // Empty value ($0\r\n\r\n) is distinct from missing key ($-1\r\n).
    send_expect(&mut conn, &resp_cmd(&[b"SET", b"empty", b""]), b"+OK\r\n").await;
    send_expect(&mut conn, &resp_cmd(&[b"GET", b"empty"]), b"$0\r\n\r\n").await;
    send_expect(&mut conn, &resp_cmd(&[b"GET", b"missing"]), b"$-1\r\n").await;

    // DEL supports single and multi-key deletes and reports the submitted key count.
    send_expect(&mut conn, &resp_cmd(&[b"DEL", b"bin"]), b":1\r\n").await;
    send_expect(&mut conn, &resp_cmd(&[b"GET", b"bin"]), b"$-1\r\n").await;
    send_expect(
        &mut conn,
        &resp_cmd(&[b"del", b"empty", b"never-existed"]),
        b":2\r\n",
    )
    .await;
    send_expect(&mut conn, &resp_cmd(&[b"GET", b"empty"]), b"$-1\r\n").await;

    drop(conn);
    h.stop().await;
}

#[tokio::test]
async fn mset_mget_sorted_and_unsorted_pipelining_and_admin() {
    let h = RespHarness::start().await;
    let mut conn = h.connect().await;

    // Pipeline MSET + unsorted MGET + sorted MGET in a single write.
    let mut pipeline = Vec::new();
    pipeline.extend_from_slice(&resp_cmd(&[
        b"MSET", b"k1", b"v1", b"k2", b"v2", b"k3", b"v3",
    ]));
    pipeline.extend_from_slice(&resp_cmd(&[b"MGET", b"k3", b"missing", b"k1"]));
    pipeline.extend_from_slice(&resp_cmd(&[b"MGET", b"k1", b"k2", b"k3"]));

    let expected = [
        b"+OK\r\n".as_slice(),
        b"*3\r\n$2\r\nv3\r\n$-1\r\n$2\r\nv1\r\n",
        b"*3\r\n$2\r\nv1\r\n$2\r\nv2\r\n$2\r\nv3\r\n",
    ]
    .concat();
    send_expect(&mut conn, &pipeline, &expected).await;

    // Admin FLUSHMEMTABLE + COMPACT preserve stored data.
    send_expect(&mut conn, &resp_cmd(&[b"FLUSHMEMTABLE"]), b"+OK\r\n").await;
    send_expect(&mut conn, &resp_cmd(&[b"COMPACT"]), b"+OK\r\n").await;
    send_expect(&mut conn, &resp_cmd(&[b"GET", b"k2"]), b"$2\r\nv2\r\n").await;

    drop(conn);
    h.stop().await;
}

#[tokio::test]
async fn arity_unknown_protocol_and_closed_store_errors() {
    let h = RespHarness::start().await;
    let mut conn = h.connect().await;

    // Command-level errors return -ERR and keep the connection usable.
    send_expect(&mut conn, b"*0\r\n", b"-ERR empty command\r\n").await;
    send_expect(
        &mut conn,
        &resp_cmd(&[b"GET"]),
        b"-ERR GET expects 1 argument\r\n",
    )
    .await;
    send_expect(
        &mut conn,
        &resp_cmd(&[b"MGET"]),
        b"-ERR MGET expects >= 1 argument\r\n",
    )
    .await;
    send_expect(
        &mut conn,
        &resp_cmd(&[b"SET", b"only-key"]),
        b"-ERR SET expects 2 arguments (key value)\r\n",
    )
    .await;
    send_expect(
        &mut conn,
        &resp_cmd(&[b"MSET", b"k1", b"v1", b"dangling"]),
        b"-ERR MSET expects key/value pairs\r\n",
    )
    .await;
    send_expect(
        &mut conn,
        &resp_cmd(&[b"DEL"]),
        b"-ERR DEL expects >= 1 argument\r\n",
    )
    .await;
    send_expect(
        &mut conn,
        &resp_cmd(&[b"FLUSHMEMTABLE", b"extra"]),
        b"-ERR FLUSHMEMTABLE expects 0 arguments\r\n",
    )
    .await;
    send_expect(
        &mut conn,
        &resp_cmd(&[b"COMPACT", b"extra"]),
        b"-ERR COMPACT expects 0 arguments\r\n",
    )
    .await;
    send_expect(
        &mut conn,
        &resp_cmd(&[b"UNKNOWN"]),
        b"-ERR unsupported command\r\n",
    )
    .await;
    send_expect(&mut conn, &resp_cmd(&[b"PING"]), b"+PONG\r\n").await;

    // Protocol framing error replies with -ERR and closes the connection.
    send_expect(
        &mut conn,
        b"INVALID\r\n",
        b"-ERR expected RESP2 array '*'\r\n",
    )
    .await;
    let mut eof = [0u8; 1];
    assert_eq!(conn.read(&mut eof).await.expect("read eof"), 0);

    // Commands after store shutdown return -ERR store has shut down.
    h.store.shutdown();
    let mut conn2 = h.connect().await;
    send_expect(
        &mut conn2,
        &resp_cmd(&[b"GET", b"k"]),
        b"-ERR store has shut down\r\n",
    )
    .await;

    drop(conn2);
    h.stop().await;
}

#[tokio::test]
async fn graceful_shutdown_closes_idle_connections_and_drains_cleanly() {
    let mut h = RespHarness::start().await;
    let mut idle_conn = h.connect().await;
    send_expect(&mut idle_conn, &resp_cmd(&[b"PING"]), b"+PONG\r\n").await;

    // Trigger server shutdown while idle_conn is still open.
    // resp::serve must wake the idle connection, close it cleanly, and return
    // without waiting for the client to drop its socket first.
    if let Some(tx) = h.shutdown_tx.take() {
        let _ = tx.send(());
    }
    h.server_task.await.expect("resp server drained cleanly");

    let mut eof = [0u8; 1];
    assert_eq!(
        idle_conn
            .read(&mut eof)
            .await
            .expect("read eof after shutdown"),
        0
    );
    h.store.shutdown();
}

#[tokio::test]
async fn graceful_shutdown_drains_pipelined_connection_cleanly() {
    let mut h = RespHarness::start().await;
    let mut conn = h.connect().await;
    // Ensure the connection has been accepted by resp::serve before triggering shutdown.
    send_expect(&mut conn, &resp_cmd(&[b"PING"]), b"+PONG\r\n").await;

    let mut pipeline = Vec::new();
    for i in 0..64 {
        let key = format!("pipe:{i}");
        let val = format!("val:{i}");
        pipeline.extend_from_slice(&resp_cmd(&[b"SET", key.as_bytes(), val.as_bytes()]));
    }
    conn.write_all(&pipeline).await.expect("write pipeline");

    // Trigger shutdown immediately after writing the pipeline. The server must
    // finish any in-flight command, flush its reply buffer, stop before unstarted
    // commands, and close cleanly without returning partial frames or -ERR.
    if let Some(tx) = h.shutdown_tx.take() {
        let _ = tx.send(());
    }
    h.server_task.await.expect("resp server drained cleanly");

    let mut reply_bytes = Vec::new();
    conn.read_to_end(&mut reply_bytes)
        .await
        .expect("read clean EOF");
    assert_eq!(
        reply_bytes.len() % 5,
        0,
        "unexpected partial reply frame: {:?}",
        String::from_utf8_lossy(&reply_bytes)
    );
    for frame in reply_bytes.as_chunks::<5>().0 {
        assert_eq!(frame, b"+OK\r\n");
    }

    h.store.shutdown();
}

#[tokio::test]
async fn oversized_resp_array_returns_err_and_closes_connection() {
    let h = RespHarness::start().await;
    let mut conn = h.connect().await;

    send_expect(
        &mut conn,
        b"*999999999\r\n",
        b"-ERR array length exceeds limit\r\n",
    )
    .await;
    let mut eof = [0u8; 1];
    assert_eq!(conn.read(&mut eof).await.expect("read eof"), 0);

    h.stop().await;
}
