use bytes::Bytes;
use rocksdb_kv::pb::kv_client::KvClient;
use rocksdb_kv::pb::{Empty, GetRequest, MultiGetRequest, PutRequest};
use rocksdb_kv::{KvService, KvStore, StoreConfig, http, resp};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

async fn http_request(addr: std::net::SocketAddr, req: &[u8]) -> Vec<u8> {
    let mut stream = TcpStream::connect(addr).await.expect("connect http");
    stream.write_all(req).await.expect("write http");
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.expect("read http");
    resp
}

async fn resp_roundtrip(
    addr: std::net::SocketAddr,
    payload: &[u8],
    expected_len: usize,
) -> Vec<u8> {
    let mut stream = TcpStream::connect(addr).await.expect("connect resp");
    stream.write_all(payload).await.expect("write resp");
    let mut buf = vec![0u8; expected_len];
    stream.read_exact(&mut buf).await.expect("read resp");
    buf
}

#[tokio::test]
async fn grpc_http_and_resp_share_single_kv_store() {
    let dir = TempDir::new().expect("tempdir");
    // Exercises StoreConfig::default() (direct I/O enabled) across all three frontends.
    let store = KvStore::open(dir.path(), StoreConfig::default()).expect("open store");

    let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let resp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();

    let grpc_addr = grpc_listener.local_addr().unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let resp_addr = resp_listener.local_addr().unwrap();

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let wait_done = |mut rx: watch::Receiver<bool>| async move {
        while !*rx.borrow_and_update() {
            if rx.changed().await.is_err() {
                break;
            }
        }
    };

    let grpc_task = tokio::spawn({
        let store = store.clone();
        let rx = shutdown_rx.clone();
        async move {
            Server::builder()
                .add_service(KvService::new(store).into_server())
                .serve_with_incoming_shutdown(TcpListenerStream::new(grpc_listener), wait_done(rx))
                .await
                .unwrap();
        }
    });
    let http_task = tokio::spawn({
        let store = store.clone();
        let rx = shutdown_rx.clone();
        async move {
            http::serve(http_listener, store, wait_done(rx))
                .await
                .unwrap();
        }
    });
    let resp_task = tokio::spawn({
        let store = store.clone();
        let rx = shutdown_rx.clone();
        async move {
            resp::serve(resp_listener, store, wait_done(rx))
                .await
                .unwrap();
        }
    });

    let mut grpc_client = KvClient::connect(format!("http://{grpc_addr}"))
        .await
        .unwrap();

    // 1. Write binary value via HTTP/1.1 -> read identically via RESP2 and gRPC.
    let bin_val: &[u8] = b"\x00hello\xffworld\x01";
    let mut put_req = format!(
        "PUT /kv/from-http HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        bin_val.len()
    )
    .into_bytes();
    put_req.extend_from_slice(bin_val);
    assert!(
        http_request(http_addr, &put_req)
            .await
            .starts_with(b"HTTP/1.1 204 No Content")
    );

    let expected_resp = [b"$13\r\n".as_slice(), bin_val, b"\r\n"].concat();
    assert_eq!(
        resp_roundtrip(
            resp_addr,
            b"*2\r\n$3\r\nGET\r\n$9\r\nfrom-http\r\n",
            expected_resp.len(),
        )
        .await,
        expected_resp
    );

    let grpc_get = grpc_client
        .get(GetRequest {
            key: Bytes::from_static(b"from-http"),
            opts: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(grpc_get.value, Some(Bytes::copy_from_slice(bin_val)));

    // 2. Write via RESP2 (MSET) -> read via gRPC (MultiGet) and HTTP/1.1.
    assert_eq!(
        resp_roundtrip(
            resp_addr,
            b"*5\r\n$4\r\nMSET\r\n$2\r\nk1\r\n$2\r\nv1\r\n$2\r\nk2\r\n$2\r\nv2\r\n",
            5,
        )
        .await,
        b"+OK\r\n"
    );

    let mget = grpc_client
        .multi_get(MultiGetRequest {
            keys: vec![Bytes::from_static(b"k1"), Bytes::from_static(b"k2")],
            sorted: true,
            opts: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(mget.items[0].value, Some(Bytes::from_static(b"v1")));
    assert_eq!(mget.items[1].value, Some(Bytes::from_static(b"v2")));

    let get_http = http_request(
        http_addr,
        b"GET /kv/k1 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(get_http.starts_with(b"HTTP/1.1 200 OK"));
    assert!(get_http.ends_with(b"v1"));

    // 3. Write via gRPC -> delete via HTTP/1.1 and RESP2 -> confirm absent across protocols.
    grpc_client
        .put(PutRequest {
            key: Bytes::from_static(b"from-grpc"),
            value: Bytes::from_static(b"gv"),
            opts: None,
        })
        .await
        .unwrap();

    assert!(
        http_request(
            http_addr,
            b"DELETE /kv/from-grpc HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await
        .starts_with(b"HTTP/1.1 204 No Content")
    );
    assert_eq!(
        resp_roundtrip(resp_addr, b"*2\r\n$3\r\nGET\r\n$9\r\nfrom-grpc\r\n", 5).await,
        b"$-1\r\n"
    );

    assert_eq!(
        resp_roundtrip(resp_addr, b"*2\r\n$3\r\nDEL\r\n$2\r\nk1\r\n", 4).await,
        b":1\r\n"
    );
    assert!(
        http_request(
            http_addr,
            b"GET /kv/k1 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        )
        .await
        .starts_with(b"HTTP/1.1 404 Not Found")
    );

    // 4. Admin Flush (gRPC) + Compact (RESP2), then verify remaining data survives.
    grpc_client.flush(Empty {}).await.unwrap();
    assert_eq!(
        resp_roundtrip(resp_addr, b"*1\r\n$7\r\nCOMPACT\r\n", 5).await,
        b"+OK\r\n"
    );

    let still_there = grpc_client
        .get(GetRequest {
            key: Bytes::from_static(b"from-http"),
            opts: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(still_there.value, Some(Bytes::copy_from_slice(bin_val)));

    // 5. Coordinated graceful shutdown of all three servers.
    let _ = shutdown_tx.send(true);
    grpc_task.await.unwrap();
    http_task.await.unwrap();
    resp_task.await.unwrap();
    store.shutdown();
}
