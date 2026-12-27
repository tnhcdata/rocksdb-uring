use std::future::Future;

use axum::Router;
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use bytes::Bytes;
use tokio::net::TcpListener;

use crate::store::{KvStore, StoreError};

const MAX_BODY_BYTES: usize = 32 * 1024 * 1024;

fn map_error(err: StoreError) -> Response {
    let status = match err {
        StoreError::InvalidArgument(_) => StatusCode::BAD_REQUEST,
        StoreError::Closed => StatusCode::SERVICE_UNAVAILABLE,
        StoreError::RocksDb(_) => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (status, err.to_string()).into_response()
}

async fn health(State(store): State<KvStore>) -> Response {
    let body = format!(
        r#"{{"status":"ok","version":"{}","io_uring_multiget_feature":{},"io_uring_coroutines_feature":{},"coroutines_compiled":{},"io_uring_coroutines_active":{},"read_path_mode":"{}"}}"#,
        env!("CARGO_PKG_VERSION"),
        cfg!(feature = "io-uring-multiget"),
        cfg!(feature = "io-uring-coroutines"),
        KvStore::compiled_with_coroutines(),
        store.is_io_uring_coroutines_active(),
        store.read_path_mode(),
    );
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )],
        body,
    )
        .into_response()
}

async fn get_key(State(store): State<KvStore>, Path(key): Path<String>) -> Response {
    match store.get(Bytes::from(key), store.default_read_opts()).await {
        Ok(Some(value)) => (
            StatusCode::OK,
            [(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/octet-stream"),
            )],
            value,
        )
            .into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(err) => map_error(err),
    }
}

async fn put_key(State(store): State<KvStore>, Path(key): Path<String>, body: Bytes) -> Response {
    match store
        .put(Bytes::from(key), body, store.default_write_opts())
        .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => map_error(err),
    }
}

async fn delete_key(State(store): State<KvStore>, Path(key): Path<String>) -> Response {
    match store
        .delete(Bytes::from(key), store.default_write_opts())
        .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(err) => map_error(err),
    }
}

/// Builds the Axum HTTP/1.1 raw-bytes router using `store`'s default I/O options.
///
/// Routes (simple URL-safe keys, raw `application/octet-stream` values, no JSON):
/// - `GET    /health`
/// - `GET    /kv/{key}` -> `200 OK` (raw bytes) | `404 Not Found`
/// - `PUT    /kv/{key}` (raw bytes body) -> `204 No Content`
/// - `DELETE /kv/{key}` -> `204 No Content`
pub fn router(store: KvStore) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/kv/{key}", get(get_key).put(put_key).delete(delete_key))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .with_state(store)
}

/// Serves the Axum HTTP/1.1 raw-bytes frontend using `store`'s default I/O options.
pub async fn serve(
    listener: TcpListener,
    store: KvStore,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    axum::serve(listener, router(store))
        .with_graceful_shutdown(shutdown)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn store_error_maps_to_expected_http_status_codes() {
        assert_eq!(
            map_error(StoreError::InvalidArgument("bad".into())).status(),
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            map_error(StoreError::Closed).status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            map_error(StoreError::RocksDb("io".into())).status(),
            StatusCode::INTERNAL_SERVER_ERROR
        );
    }
}
