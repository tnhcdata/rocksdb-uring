use rocksdb_kv::{KvStore, StoreConfig, http};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

struct HttpHarness {
    addr: std::net::SocketAddr,
    store: KvStore,
    shutdown_tx: Option<oneshot::Sender<()>>,
    server_task: tokio::task::JoinHandle<()>,
    _dir: TempDir,
}

impl HttpHarness {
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
                http::serve(listener, store, async move {
                    let _ = shutdown_rx.await;
                })
                .await
                .expect("http server failed");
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

    async fn request(&self, method: &str, path: &str, body: &[u8]) -> (String, String, Vec<u8>) {
        let mut req = if body.is_empty() && method != "PUT" {
            format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .into_bytes()
        } else {
            format!(
                "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            )
            .into_bytes()
        };
        req.extend_from_slice(body);

        let mut stream = TcpStream::connect(self.addr).await.expect("connect http");
        stream.write_all(&req).await.expect("write http");
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.expect("read http");

        let split = raw
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .expect("http header terminator");
        let head = std::str::from_utf8(&raw[..split]).expect("utf8 headers");
        let (status_line, headers) = head.split_once("\r\n").unwrap_or((head, ""));
        let resp_body = raw[split + 4..].to_vec();
        (
            status_line.to_string(),
            headers.to_ascii_lowercase(),
            resp_body,
        )
    }

    async fn stop(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let _ = self.server_task.await;
        self.store.shutdown();
    }
}

#[tokio::test]
async fn health_binary_roundtrip_empty_value_and_delete() {
    let h = HttpHarness::start().await;

    // Health check reports runtime I/O mode as JSON.
    let (status, headers, body) = h.request("GET", "/health", b"").await;
    assert_eq!(status, "HTTP/1.1 200 OK");
    assert!(headers.contains("content-type: application/json"));
    let health_json = std::str::from_utf8(&body).expect("utf8 health json");
    assert!(
        health_json.contains(r#""status":"ok""#),
        "body={health_json}"
    );
    assert!(
        health_json.contains(&format!(r#""version":"{}""#, env!("CARGO_PKG_VERSION"))),
        "body={health_json}"
    );
    assert!(
        health_json.contains(&format!(
            r#""io_uring_multiget_feature":{}"#,
            cfg!(feature = "io-uring-multiget")
        )),
        "body={health_json}"
    );
    assert!(
        health_json.contains(&format!(
            r#""io_uring_coroutines_feature":{}"#,
            cfg!(feature = "io-uring-coroutines")
        )),
        "body={health_json}"
    );
    assert!(
        health_json.contains(&format!(
            r#""coroutines_compiled":{}"#,
            KvStore::compiled_with_coroutines()
        )),
        "body={health_json}"
    );
    assert!(
        health_json.contains(&format!(
            r#""io_uring_coroutines_active":{}"#,
            h.store.is_io_uring_coroutines_active()
        )),
        "body={health_json}"
    );
    assert!(
        health_json.contains(&format!(
            r#""read_path_mode":"{}""#,
            h.store.read_path_mode()
        )),
        "body={health_json}"
    );

    let (status, _, _) = h.request("GET", "/kv/missing", b"").await;
    assert_eq!(status, "HTTP/1.1 404 Not Found");

    // Raw binary PUT + GET with application/octet-stream content type.
    let bin_val: &[u8] = b"\x00hello\xff\r\nworld\x01";
    let (status, _, _) = h.request("PUT", "/kv/item-1", bin_val).await;
    assert_eq!(status, "HTTP/1.1 204 No Content");

    let (status, headers, body) = h.request("GET", "/kv/item-1", b"").await;
    assert_eq!(status, "HTTP/1.1 200 OK");
    assert!(headers.contains("content-type: application/octet-stream"));
    assert_eq!(body, bin_val);

    // Empty value b"" returns 200 OK with empty body, distinct from 404 Not Found.
    let (status, _, _) = h.request("PUT", "/kv/empty", b"").await;
    assert_eq!(status, "HTTP/1.1 204 No Content");

    let (status, headers, body) = h.request("GET", "/kv/empty", b"").await;
    assert_eq!(status, "HTTP/1.1 200 OK");
    assert!(headers.contains("content-type: application/octet-stream"));
    assert!(body.is_empty());

    // DELETE removes the key and is idempotent on missing keys.
    let (status, _, _) = h.request("DELETE", "/kv/item-1", b"").await;
    assert_eq!(status, "HTTP/1.1 204 No Content");

    let (status, _, _) = h.request("GET", "/kv/item-1", b"").await;
    assert_eq!(status, "HTTP/1.1 404 Not Found");

    let (status, _, _) = h.request("DELETE", "/kv/item-1", b"").await;
    assert_eq!(status, "HTTP/1.1 204 No Content");

    h.stop().await;
}

#[tokio::test]
async fn returns_503_after_store_shutdown() {
    let h = HttpHarness::start().await;
    h.store.shutdown();

    let (status, _, _) = h.request("GET", "/kv/k", b"").await;
    assert_eq!(status, "HTTP/1.1 503 Service Unavailable");

    let (status, _, _) = h.request("PUT", "/kv/k", b"v").await;
    assert_eq!(status, "HTTP/1.1 503 Service Unavailable");

    let (status, _, _) = h.request("DELETE", "/kv/k", b"").await;
    assert_eq!(status, "HTTP/1.1 503 Service Unavailable");

    h.stop().await;
}
