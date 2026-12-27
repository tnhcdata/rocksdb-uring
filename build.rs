use std::env;
use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/kv.proto");

    tonic_prost_build::configure()
        .bytes(".")
        .compile_protos(&["proto/kv.proto"], &["proto"])?;

    if env::var_os("CARGO_FEATURE_IO_URING_COROUTINES").is_some() {
        compile_async_bridge();
    }

    Ok(())
}

fn compile_async_bridge() {
    println!("cargo:rerun-if-changed=cpp/rocksdb_async_bridge.h");
    println!("cargo:rerun-if-changed=cpp/rocksdb_async_bridge.cc");

    let rocksdb_include = env::var_os("DEP_ROCKSDB_INCLUDE")
        .map(PathBuf::from)
        .expect(
            "DEP_ROCKSDB_INCLUDE not set; ensure `rust-librocksdb-sys` is a direct dependency",
        );

    let target_env = env::var("CARGO_CFG_TARGET_ENV").unwrap_or_default();
    let is_msvc = target_env == "msvc";

    let mut build = cc::Build::new();
    build
        .cpp(true)
        .include("cpp")
        .include(&rocksdb_include)
        .define("NDEBUG", Some("1"))
        .define("ROCKSDB_USE_RTTI", None)
        .file("cpp/rocksdb_async_bridge.cc");

    if is_msvc {
        build.flag("-std:c++20").flag("-EHs");
    } else {
        build.flag("-std=c++20");
    }

    build.compile("rocksdb_async_bridge");

    // Cargo doesn't propagate link-args from -sys crates, so embed rpath for
    // Folly's dynamically linked glog/gflags shared libraries.
    if let Ok(dir) = env::var("DEP_ROCKSDB_FOLLY_GLOG_LIBDIR") {
        println!("cargo:rustc-link-arg=-Wl,-rpath,{dir}");
    }
    if let Ok(dir) = env::var("DEP_ROCKSDB_FOLLY_GFLAGS_LIBDIR") {
        println!("cargo:rustc-link-arg=-Wl,-rpath,{dir}");
    }
}
