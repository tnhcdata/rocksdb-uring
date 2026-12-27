use std::pin::Pin;

use bytes::Bytes;
use futures_core::Stream;
use tokio_stream::StreamExt;
use tonic::{Request, Response, Status};

use crate::pb;
use crate::pb::kv_server::{Kv, KvServer};
use crate::store::{KvItem, KvStore, ReadOpts, ScanParams, StoreError, WriteMutation, WriteOpts};

#[derive(Clone)]
pub struct KvService {
    store: KvStore,
}

impl KvService {
    pub fn new(store: KvStore) -> Self {
        Self { store }
    }

    pub fn into_server(self) -> KvServer<Self> {
        KvServer::new(self)
    }
}

fn map_store_error(err: StoreError) -> Status {
    match err {
        StoreError::InvalidArgument(msg) => Status::invalid_argument(msg),
        StoreError::Closed => Status::unavailable(err.to_string()),
        StoreError::RocksDb(msg) => Status::internal(msg),
    }
}

fn map_read_opts(
    opts: Option<pb::ReadOpts>,
    default_fill_cache: bool,
    default_verify: bool,
) -> ReadOpts {
    match opts {
        Some(o) => ReadOpts {
            fill_cache: o.fill_cache.unwrap_or(default_fill_cache),
            verify_checksums: o.verify_checksums.unwrap_or(default_verify),
        },
        None => ReadOpts {
            fill_cache: default_fill_cache,
            verify_checksums: default_verify,
        },
    }
}

fn map_write_opts(opts: Option<pb::WriteOpts>, defaults: WriteOpts) -> WriteOpts {
    match opts {
        Some(o) => WriteOpts {
            sync: o.sync.unwrap_or(defaults.sync),
            disable_wal: o.disable_wal.unwrap_or(defaults.disable_wal),
        },
        None => defaults,
    }
}

fn non_empty(b: Bytes) -> Option<Bytes> {
    if b.is_empty() { None } else { Some(b) }
}

fn map_chunk(res: Result<Vec<KvItem>, StoreError>) -> Result<pb::ScanChunk, Status> {
    let items = res
        .map_err(map_store_error)?
        .into_iter()
        .map(|item| pb::KvPair {
            key: item.key,
            value: item.value,
        })
        .collect();
    Ok(pb::ScanChunk { items })
}

#[tonic::async_trait]
impl Kv for KvService {
    type ScanStream = Pin<Box<dyn Stream<Item = Result<pb::ScanChunk, Status>> + Send + 'static>>;

    async fn get(
        &self,
        request: Request<pb::GetRequest>,
    ) -> Result<Response<pb::GetResponse>, Status> {
        let req = request.into_inner();
        let defaults = self.store.default_read_opts();
        let opts = map_read_opts(req.opts, defaults.fill_cache, defaults.verify_checksums);
        let value = self
            .store
            .get(req.key, opts)
            .await
            .map_err(map_store_error)?;
        Ok(Response::new(pb::GetResponse { value }))
    }

    async fn multi_get(
        &self,
        request: Request<pb::MultiGetRequest>,
    ) -> Result<Response<pb::MultiGetResponse>, Status> {
        let req = request.into_inner();
        let defaults = self.store.default_read_opts();
        let opts = map_read_opts(req.opts, defaults.fill_cache, defaults.verify_checksums);
        let results = self
            .store
            .multi_get(req.keys, req.sorted, opts)
            .await
            .map_err(map_store_error)?;

        let items = results
            .into_iter()
            .map(|entry| match entry {
                Ok(value) => pb::MultiGetItem {
                    value,
                    error: String::new(),
                },
                Err(err) => pb::MultiGetItem {
                    value: None,
                    error: err.to_string(),
                },
            })
            .collect();

        Ok(Response::new(pb::MultiGetResponse { items }))
    }

    async fn put(&self, request: Request<pb::PutRequest>) -> Result<Response<pb::Empty>, Status> {
        let req = request.into_inner();
        let opts = map_write_opts(req.opts, self.store.default_write_opts());
        self.store
            .put(req.key, req.value, opts)
            .await
            .map_err(map_store_error)?;
        Ok(Response::new(pb::Empty {}))
    }

    async fn delete(
        &self,
        request: Request<pb::DeleteRequest>,
    ) -> Result<Response<pb::Empty>, Status> {
        let req = request.into_inner();
        let opts = map_write_opts(req.opts, self.store.default_write_opts());
        self.store
            .delete(req.key, opts)
            .await
            .map_err(map_store_error)?;
        Ok(Response::new(pb::Empty {}))
    }

    async fn write_batch(
        &self,
        request: Request<pb::WriteBatchRequest>,
    ) -> Result<Response<pb::Empty>, Status> {
        let req = request.into_inner();
        let opts = map_write_opts(req.opts, self.store.default_write_opts());

        let mut ops = Vec::with_capacity(req.ops.len());
        for write_op in req.ops {
            let op = write_op
                .op
                .ok_or_else(|| Status::invalid_argument("WriteOp.op must be set"))?;
            match op {
                pb::write_op::Op::Put(p) => ops.push(WriteMutation::Put {
                    key: p.key,
                    value: p.value,
                }),
                pb::write_op::Op::DeleteKey(key) => ops.push(WriteMutation::Delete { key }),
                pb::write_op::Op::DeleteRange(range) => ops.push(WriteMutation::DeleteRange {
                    start: range.start,
                    end: range.end,
                }),
            }
        }

        self.store
            .write_batch(ops, opts)
            .await
            .map_err(map_store_error)?;
        Ok(Response::new(pb::Empty {}))
    }

    async fn scan(
        &self,
        request: Request<pb::ScanRequest>,
    ) -> Result<Response<Self::ScanStream>, Status> {
        let req = request.into_inner();
        let defaults = self.store.default_read_opts();
        let params = ScanParams {
            start_key: non_empty(req.start_key),
            end_key: non_empty(req.end_key),
            prefix: non_empty(req.prefix),
            reverse: req.reverse,
            limit: (req.limit > 0).then_some(req.limit as usize),
            keys_only: req.keys_only,
            read_opts: map_read_opts(req.opts, false, defaults.verify_checksums),
        };

        let rx = self.store.scan(params).await.map_err(map_store_error)?;
        let stream = rx.into_stream().map(map_chunk);
        Ok(Response::new(Box::pin(stream)))
    }

    async fn flush(&self, _request: Request<pb::Empty>) -> Result<Response<pb::Empty>, Status> {
        self.store.flush().await.map_err(map_store_error)?;
        Ok(Response::new(pb::Empty {}))
    }

    async fn compact(&self, _request: Request<pb::Empty>) -> Result<Response<pb::Empty>, Status> {
        self.store.compact().await.map_err(map_store_error)?;
        Ok(Response::new(pb::Empty {}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_opts_inherit_server_defaults_and_allow_partial_override() {
        let inherited = map_read_opts(None, false, false);
        assert!(!inherited.fill_cache);
        assert!(!inherited.verify_checksums);

        let partial = map_read_opts(
            Some(pb::ReadOpts {
                fill_cache: Some(true),
                verify_checksums: None,
            }),
            false,
            false,
        );
        assert!(partial.fill_cache);
        assert!(!partial.verify_checksums);

        let override_both = map_read_opts(
            Some(pb::ReadOpts {
                fill_cache: Some(false),
                verify_checksums: Some(false),
            }),
            true,
            true,
        );
        assert!(!override_both.fill_cache);
        assert!(!override_both.verify_checksums);
    }

    #[test]
    fn write_opts_inherit_server_defaults_and_allow_partial_override() {
        let server = WriteOpts {
            sync: true,
            disable_wal: false,
        };

        let inherited = map_write_opts(None, server);
        assert!(inherited.sync);
        assert!(!inherited.disable_wal);

        let override_sync_only = map_write_opts(
            Some(pb::WriteOpts {
                sync: Some(false),
                disable_wal: None,
            }),
            server,
        );
        assert!(!override_sync_only.sync);
        assert!(!override_sync_only.disable_wal);

        let override_wal_only = map_write_opts(
            Some(pb::WriteOpts {
                sync: None,
                disable_wal: Some(true),
            }),
            server,
        );
        assert!(override_wal_only.sync);
        assert!(override_wal_only.disable_wal);
    }

    #[test]
    fn store_error_maps_to_expected_grpc_status_codes() {
        assert_eq!(
            map_store_error(StoreError::InvalidArgument("bad".into())).code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            map_store_error(StoreError::Closed).code(),
            tonic::Code::Unavailable
        );
        assert_eq!(
            map_store_error(StoreError::RocksDb("io".into())).code(),
            tonic::Code::Internal
        );
    }
}
