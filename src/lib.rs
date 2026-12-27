pub mod pb {
    tonic::include_proto!("kv.v1");
}

#[cfg(feature = "io-uring-coroutines")]
mod async_read;
pub mod grpc;
pub mod http;
pub mod resp;
pub mod store;

pub use grpc::KvService;
pub use store::{
    KvItem, KvStore, ReadOpts, ScanParams, StoreConfig, StoreError, WriteMutation, WriteOpts,
};
