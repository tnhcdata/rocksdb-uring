use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;

use clap::Parser;
use rocksdb_kv::{KvService, KvStore, StoreConfig, http, resp};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;

/// Listen address that can be disabled with `off`, `none`, or empty string.
#[derive(Debug, Clone, Copy)]
struct ListenAddr(Option<SocketAddr>);

impl FromStr for ListenAddr {
    type Err = std::net::AddrParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let trimmed = s.trim();
        if trimmed.is_empty()
            || trimmed.eq_ignore_ascii_case("off")
            || trimmed.eq_ignore_ascii_case("none")
        {
            return Ok(Self(None));
        }
        trimmed.parse::<SocketAddr>().map(|addr| Self(Some(addr)))
    }
}

impl fmt::Display for ListenAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(addr) => write!(f, "{addr}"),
            None => write!(f, "off"),
        }
    }
}

const DEFAULT_GRPC_ADDR: &str = "0.0.0.0:50051";
const DEFAULT_HTTP_ADDR: &str = "0.0.0.0:8080";
const DEFAULT_RESP_ADDR: &str = "0.0.0.0:6379";
const DEFAULT_DATA_DIR: &str = "./data";

#[derive(Debug, Parser)]
#[command(
    name = "rocksdb-kv",
    version,
    about = "Multi-protocol (gRPC + HTTP/1.1 + RESP2) RocksDB KV server"
)]
struct Cli {
    /// gRPC listen address (pass `off` to disable)
    #[arg(long, env = "KV_GRPC_ADDR", value_name = "ADDR|off", default_value = DEFAULT_GRPC_ADDR, help_heading = "Network")]
    grpc_addr: ListenAddr,

    /// Axum HTTP/1.1 raw-bytes listen address (pass `off` to disable)
    #[arg(long, env = "KV_HTTP_ADDR", value_name = "ADDR|off", default_value = DEFAULT_HTTP_ADDR, help_heading = "Network")]
    http_addr: ListenAddr,

    /// Redis RESP2 TCP listen address (pass `off` to disable)
    #[arg(long, env = "KV_RESP_ADDR", value_name = "ADDR|off", default_value = DEFAULT_RESP_ADDR, help_heading = "Network")]
    resp_addr: ListenAddr,

    /// RocksDB data directory
    #[arg(long, env = "KV_DATA_DIR", value_name = "PATH", default_value = DEFAULT_DATA_DIR, help_heading = "Storage")]
    data_dir: PathBuf,

    #[command(flatten)]
    store: StoreConfig,
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

async fn wait_shutdown(mut rx: watch::Receiver<bool>) {
    while !*rx.borrow_and_update() {
        if rx.changed().await.is_err() {
            break;
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    let cfg = cli.store;

    if cli.grpc_addr.0.is_none() && cli.http_addr.0.is_none() && cli.resp_addr.0.is_none() {
        return Err("at least one protocol listener (--grpc-addr, --http-addr, --resp-addr) must be enabled".into());
    }

    std::fs::create_dir_all(&cli.data_dir)?;
    let store = KvStore::open(&cli.data_dir, cfg)?;

    let grpc_listener = match cli.grpc_addr.0 {
        Some(addr) => Some(TcpListener::bind(addr).await?),
        None => None,
    };
    let http_listener = match cli.http_addr.0 {
        Some(addr) => Some(TcpListener::bind(addr).await?),
        None => None,
    };
    let resp_listener = match cli.resp_addr.0 {
        Some(addr) => Some(TcpListener::bind(addr).await?),
        None => None,
    };

    let fmt_listener = |l: &Option<TcpListener>| -> String {
        l.as_ref()
            .and_then(|t| t.local_addr().ok())
            .map_or_else(|| "off".to_string(), |a| a.to_string())
    };

    println!(
        "rocksdb-kv v{} listening on grpc={} http={} resp={} | data_dir={} | workers=({},{},{}) | direct_reads={} direct_flush_compaction={} fill_cache={} verify_checksums={} sync_writes={} disable_wal={} | coalesce_multiget={} io_uring_multiget={} io_uring_coroutines={} read_path_mode={}",
        env!("CARGO_PKG_VERSION"),
        fmt_listener(&grpc_listener),
        fmt_listener(&http_listener),
        fmt_listener(&resp_listener),
        cli.data_dir.display(),
        cfg.read_workers,
        cfg.write_workers,
        cfg.scan_workers,
        cfg.direct_reads,
        cfg.direct_flush_compaction,
        cfg.read_opts.fill_cache,
        cfg.read_opts.verify_checksums,
        cfg.write_opts.sync,
        cfg.write_opts.disable_wal,
        cfg!(feature = "coalesce-multiget"),
        cfg!(feature = "io-uring-multiget"),
        cfg!(feature = "io-uring-coroutines"),
        store.read_path_mode(),
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut servers: JoinSet<Result<(), String>> = JoinSet::new();

    if let Some(listener) = grpc_listener {
        let incoming = TcpListenerStream::new(listener).map(|res| {
            if let Ok(ref stream) = res {
                let _ = stream.set_nodelay(true);
            }
            res
        });
        let svc = KvService::new(store.clone())
            .into_server()
            .max_decoding_message_size(32 * 1024 * 1024)
            .max_encoding_message_size(32 * 1024 * 1024);
        let rx = shutdown_rx.clone();
        servers.spawn(async move {
            Server::builder()
                .add_service(svc)
                .serve_with_incoming_shutdown(incoming, wait_shutdown(rx))
                .await
                .map_err(|e| format!("grpc server error: {e}"))
        });
    }

    if let Some(listener) = http_listener {
        let http_store = store.clone();
        let rx = shutdown_rx.clone();
        servers.spawn(async move {
            http::serve(listener, http_store, wait_shutdown(rx))
                .await
                .map_err(|e| format!("http server error: {e}"))
        });
    }

    if let Some(listener) = resp_listener {
        let resp_store = store.clone();
        let rx = shutdown_rx.clone();
        servers.spawn(async move {
            resp::serve(listener, resp_store, wait_shutdown(rx))
                .await
                .map_err(|e| format!("resp server error: {e}"))
        });
    }

    let mut first_err: Option<Box<dyn std::error::Error>> = None;
    tokio::select! {
        _ = shutdown_signal() => {}
        Some(res) = servers.join_next() => {
            match res {
                Ok(Ok(())) => {
                    first_err = Some("a protocol server exited unexpectedly".into());
                }
                Ok(Err(err)) => {
                    first_err = Some(err.into());
                }
                Err(join_err) => {
                    first_err = Some(join_err.into());
                }
            }
        }
    }

    let _ = shutdown_tx.send(true);

    while let Some(res) = servers.join_next().await {
        match res {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                if first_err.is_none() {
                    first_err = Some(err.into());
                }
            }
            Err(join_err) => {
                if first_err.is_none() {
                    first_err = Some(join_err.into());
                }
            }
        }
    }

    store.shutdown();
    match first_err {
        Some(err) => Err(err),
        None => Ok(()),
    }
}
