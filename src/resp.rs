use std::future::Future;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::store::{KvStore, WriteMutation};

const MAX_BULK_BYTES: usize = 32 * 1024 * 1024;
const MAX_ARRAY_ARGS: usize = 65_536;
const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
const MAX_PREALLOC_ARGS: usize = 1024;

enum ParseResult {
    Complete(Vec<Bytes>),
    Incomplete,
    Error(&'static str),
}

fn find_crlf(buf: &[u8], start: usize) -> Option<usize> {
    if start + 1 >= buf.len() {
        return None;
    }
    buf[start..]
        .windows(2)
        .position(|w| w == b"\r\n")
        .map(|p| start + p)
}

fn parse_usize_ascii(bytes: &[u8]) -> Option<usize> {
    std::str::from_utf8(bytes).ok()?.parse::<usize>().ok()
}

/// Parses one RESP2 array-of-bulk-strings command from `buf`, advancing `buf`
/// only when a complete frame is present.
fn try_parse_command(buf: &mut BytesMut) -> ParseResult {
    if buf.is_empty() {
        return ParseResult::Incomplete;
    }
    if buf[0] != b'*' {
        return ParseResult::Error("expected RESP2 array '*'");
    }
    let Some(line_end) = find_crlf(buf, 1) else {
        return ParseResult::Incomplete;
    };
    let Some(argc) = parse_usize_ascii(&buf[1..line_end]) else {
        return ParseResult::Error("invalid array length");
    };
    if argc > MAX_ARRAY_ARGS {
        return ParseResult::Error("array length exceeds limit");
    }

    let mut pos = line_end + 2;
    let mut spans = Vec::with_capacity(argc.min(MAX_PREALLOC_ARGS));
    for _ in 0..argc {
        if pos >= buf.len() {
            return ParseResult::Incomplete;
        }
        if buf[pos] != b'$' {
            return ParseResult::Error("expected bulk string '$'");
        }
        let Some(len_end) = find_crlf(buf, pos + 1) else {
            return ParseResult::Incomplete;
        };
        let Some(len) = parse_usize_ascii(&buf[pos + 1..len_end]) else {
            return ParseResult::Error("invalid bulk string length");
        };
        if len > MAX_BULK_BYTES {
            return ParseResult::Error("bulk string length exceeds limit");
        }
        let data_start = len_end + 2;
        let Some(data_end) = data_start.checked_add(len) else {
            return ParseResult::Error("bulk string length overflow");
        };
        let Some(next_pos) = data_end.checked_add(2) else {
            return ParseResult::Error("bulk string length overflow");
        };
        if next_pos > MAX_FRAME_BYTES {
            return ParseResult::Error("frame too large");
        }
        if next_pos > buf.len() {
            return ParseResult::Incomplete;
        }
        if &buf[data_end..next_pos] != b"\r\n" {
            return ParseResult::Error("missing CRLF after bulk string");
        }
        spans.push((data_start, data_end));
        pos = next_pos;
    }

    let frame = buf.split_to(pos).freeze();
    let args = spans.into_iter().map(|(s, e)| frame.slice(s..e)).collect();
    ParseResult::Complete(args)
}

fn write_bulk(out: &mut BytesMut, data: Option<&[u8]>) {
    match data {
        Some(bytes) => {
            out.put_u8(b'$');
            out.extend_from_slice(bytes.len().to_string().as_bytes());
            out.extend_from_slice(b"\r\n");
            out.extend_from_slice(bytes);
            out.extend_from_slice(b"\r\n");
        }
        None => out.extend_from_slice(b"$-1\r\n"),
    }
}

fn write_error(out: &mut BytesMut, msg: &str) {
    out.extend_from_slice(b"-ERR ");
    for &b in msg.as_bytes() {
        out.put_u8(if b == b'\r' || b == b'\n' { b' ' } else { b });
    }
    out.extend_from_slice(b"\r\n");
}

async fn wait_shutdown(rx: &mut watch::Receiver<bool>) {
    while !*rx.borrow_and_update() {
        if rx.changed().await.is_err() {
            break;
        }
    }
}

/// Maximum time and bytes to linger-drain after server-initiated `shutdown(SHUT_WR)`.
const LINGER_TIMEOUT: Duration = Duration::from_millis(50);
const LINGER_MAX_BYTES: usize = 256 * 1024;

/// Flushes pending replies, half-closes the write side (sending TCP FIN), and
/// briefly drains unread/in-flight client bytes until the peer's FIN (or a
/// bounded timeout/byte cap) so `close()` does not emit a TCP RST that discards
/// flushed replies on the client side (RFC 7230 §6.6 lingering close).
async fn close_cleanly(stream: &mut TcpStream, wbuf: &mut BytesMut) {
    if !wbuf.is_empty() {
        let _ = stream.write_all(wbuf).await;
        wbuf.clear();
    }
    let _ = stream.shutdown().await;
    let _ = tokio::time::timeout(LINGER_TIMEOUT, async {
        let mut discard = [0u8; 4096];
        let mut drained = 0usize;
        while drained < LINGER_MAX_BYTES {
            match stream.read(&mut discard).await {
                Ok(0) | Err(_) => break,
                Ok(n) => drained += n,
            }
        }
    })
    .await;
}

async fn handle_conn(
    mut stream: TcpStream,
    store: KvStore,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let _ = stream.set_nodelay(true);
    let mut rbuf = BytesMut::with_capacity(64 * 1024);
    let mut wbuf = BytesMut::with_capacity(64 * 1024);
    let read_opts = store.default_read_opts();
    let write_opts = store.default_write_opts();

    loop {
        if *shutdown_rx.borrow() {
            close_cleanly(&mut stream, &mut wbuf).await;
            return;
        }
        let read_res = tokio::select! {
            biased;
            _ = wait_shutdown(&mut shutdown_rx) => {
                close_cleanly(&mut stream, &mut wbuf).await;
                return;
            }
            res = stream.read_buf(&mut rbuf) => res,
        };
        match read_res {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }

        // Drain complete commands currently buffered (supports TCP pipelining).
        // On graceful shutdown, stop before starting any unstarted pipelined
        // command so the client receives replies for every executed command
        // followed by a clean EOF.
        let mut stop_after_flush = false;
        loop {
            if *shutdown_rx.borrow() {
                stop_after_flush = true;
                break;
            }

            let args = match try_parse_command(&mut rbuf) {
                ParseResult::Complete(args) => args,
                ParseResult::Incomplete => {
                    if rbuf.len() > MAX_FRAME_BYTES {
                        write_error(&mut wbuf, "frame too large");
                        close_cleanly(&mut stream, &mut wbuf).await;
                        return;
                    }
                    break;
                }
                ParseResult::Error(msg) => {
                    write_error(&mut wbuf, msg);
                    close_cleanly(&mut stream, &mut wbuf).await;
                    return;
                }
            };

            if args.is_empty() {
                write_error(&mut wbuf, "empty command");
                continue;
            }

            let cmd = &args[0];
            if cmd.eq_ignore_ascii_case(b"GET") {
                if args.len() != 2 {
                    write_error(&mut wbuf, "GET expects 1 argument");
                    continue;
                }
                match store.get(args[1].clone(), read_opts).await {
                    Ok(val) => write_bulk(&mut wbuf, val.as_deref()),
                    Err(e) => write_error(&mut wbuf, &e.to_string()),
                }
            } else if cmd.eq_ignore_ascii_case(b"MGET") {
                if args.len() < 2 {
                    write_error(&mut wbuf, "MGET expects >= 1 argument");
                    continue;
                }
                let keys: Vec<Bytes> = args[1..].to_vec();
                let sorted = keys.windows(2).all(|w| w[0] <= w[1]);
                match store.multi_get(keys, sorted, read_opts).await {
                    Ok(results) => {
                        if let Some(err) = results.iter().find_map(|r| r.as_ref().err()) {
                            write_error(&mut wbuf, &err.to_string());
                        } else {
                            wbuf.put_u8(b'*');
                            wbuf.extend_from_slice(results.len().to_string().as_bytes());
                            wbuf.extend_from_slice(b"\r\n");
                            for val in results.into_iter().flatten() {
                                write_bulk(&mut wbuf, val.as_deref());
                            }
                        }
                    }
                    Err(e) => write_error(&mut wbuf, &e.to_string()),
                }
            } else if cmd.eq_ignore_ascii_case(b"SET") {
                if args.len() != 3 {
                    write_error(&mut wbuf, "SET expects 2 arguments (key value)");
                    continue;
                }
                match store
                    .put(args[1].clone(), args[2].clone(), write_opts)
                    .await
                {
                    Ok(()) => wbuf.extend_from_slice(b"+OK\r\n"),
                    Err(e) => write_error(&mut wbuf, &e.to_string()),
                }
            } else if cmd.eq_ignore_ascii_case(b"MSET") {
                if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) {
                    write_error(&mut wbuf, "MSET expects key/value pairs");
                    continue;
                }
                let pairs = args[1..].as_chunks::<2>().0;
                let mut ops = Vec::with_capacity(pairs.len());
                for [key, value] in pairs {
                    ops.push(WriteMutation::Put {
                        key: key.clone(),
                        value: value.clone(),
                    });
                }
                match store.write_batch(ops, write_opts).await {
                    Ok(()) => wbuf.extend_from_slice(b"+OK\r\n"),
                    Err(e) => write_error(&mut wbuf, &e.to_string()),
                }
            } else if cmd.eq_ignore_ascii_case(b"DEL") {
                if args.len() < 2 {
                    write_error(&mut wbuf, "DEL expects >= 1 argument");
                    continue;
                }
                // RocksDB deletes without checking prior existence, so we return the
                // number of keys submitted rather than issuing an extra read per key.
                let ops: Vec<WriteMutation> = args[1..]
                    .iter()
                    .map(|k| WriteMutation::Delete { key: k.clone() })
                    .collect();
                let n = ops.len();
                match store.write_batch(ops, write_opts).await {
                    Ok(()) => {
                        wbuf.put_u8(b':');
                        wbuf.extend_from_slice(n.to_string().as_bytes());
                        wbuf.extend_from_slice(b"\r\n");
                    }
                    Err(e) => write_error(&mut wbuf, &e.to_string()),
                }
            } else if cmd.eq_ignore_ascii_case(b"PING") {
                if args.len() == 2 {
                    write_bulk(&mut wbuf, Some(&args[1]));
                } else {
                    wbuf.extend_from_slice(b"+PONG\r\n");
                }
            } else if cmd.eq_ignore_ascii_case(b"FLUSHMEMTABLE") {
                if args.len() != 1 {
                    write_error(&mut wbuf, "FLUSHMEMTABLE expects 0 arguments");
                    continue;
                }
                match store.flush().await {
                    Ok(()) => wbuf.extend_from_slice(b"+OK\r\n"),
                    Err(e) => write_error(&mut wbuf, &e.to_string()),
                }
            } else if cmd.eq_ignore_ascii_case(b"COMPACT") {
                if args.len() != 1 {
                    write_error(&mut wbuf, "COMPACT expects 0 arguments");
                    continue;
                }
                match store.compact().await {
                    Ok(()) => wbuf.extend_from_slice(b"+OK\r\n"),
                    Err(e) => write_error(&mut wbuf, &e.to_string()),
                }
            } else {
                write_error(&mut wbuf, "unsupported command");
            }
        }

        if !wbuf.is_empty() {
            if stream.write_all(&wbuf).await.is_err() {
                return;
            }
            wbuf.clear();
        }
        if stop_after_flush {
            close_cleanly(&mut stream, &mut wbuf).await;
            return;
        }
    }
}

/// Backoff delay after transient resource-exhaustion `accept()` errors (e.g. EMFILE/ENFILE).
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(50);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AcceptErrorAction {
    RetryImmediate,
    Backoff,
    Fatal,
}

fn classify_accept_error(err: &std::io::Error) -> AcceptErrorAction {
    use std::io::ErrorKind;

    match err.kind() {
        ErrorKind::ConnectionRefused
        | ErrorKind::ConnectionAborted
        | ErrorKind::ConnectionReset
        | ErrorKind::Interrupted
        | ErrorKind::WouldBlock => return AcceptErrorAction::RetryImmediate,
        ErrorKind::OutOfMemory => return AcceptErrorAction::Backoff,
        _ => {}
    }

    #[cfg(target_os = "linux")]
    if matches!(err.raw_os_error(), Some(23 | 24 | 105)) {
        // ENFILE (23), EMFILE (24), ENOBUFS (105)
        return AcceptErrorAction::Backoff;
    }

    #[cfg(target_os = "macos")]
    if matches!(err.raw_os_error(), Some(23 | 24 | 55)) {
        // ENFILE (23), EMFILE (24), ENOBUFS (55)
        return AcceptErrorAction::Backoff;
    }

    AcceptErrorAction::Fatal
}

/// Serves the RESP2 Redis-protocol frontend using `store`'s default I/O options.
///
/// On `shutdown`, stops accepting new connections, signals active connections to
/// finish any currently executing command and flush its reply, and waits for all
/// connection tasks to exit before returning.
pub async fn serve(
    listener: TcpListener,
    store: KvStore,
    shutdown: impl Future<Output = ()>,
) -> std::io::Result<()> {
    let (conn_shutdown_tx, conn_shutdown_rx) = watch::channel(false);
    let mut conns = JoinSet::new();
    tokio::pin!(shutdown);

    let accept_err = loop {
        tokio::select! {
            _ = &mut shutdown => break None,
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _)) => {
                        while conns.try_join_next().is_some() {}
                        let store = store.clone();
                        let rx = conn_shutdown_rx.clone();
                        conns.spawn(handle_conn(stream, store, rx));
                    }
                    Err(err) => match classify_accept_error(&err) {
                        AcceptErrorAction::RetryImmediate => continue,
                        AcceptErrorAction::Backoff => {
                            tokio::select! {
                                _ = &mut shutdown => break None,
                                _ = tokio::time::sleep(ACCEPT_ERROR_BACKOFF) => {}
                            }
                        }
                        AcceptErrorAction::Fatal => break Some(err),
                    },
                }
            }
        }
    };

    let _ = conn_shutdown_tx.send(true);
    while conns.join_next().await.is_some() {}

    match accept_err {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn try_parse_command_handles_complete_binary_incomplete_and_pipelined_frames() {
        // Binary payload containing NUL and CRLF, plus empty bulk string.
        let mut buf =
            BytesMut::from(&b"*4\r\n$3\r\nSET\r\n$2\r\nk1\r\n$6\r\na\r\n\x00bc\r\n$0\r\n\r\n"[..]);
        match try_parse_command(&mut buf) {
            ParseResult::Complete(args) => {
                assert_eq!(
                    args,
                    vec![
                        Bytes::from_static(b"SET"),
                        Bytes::from_static(b"k1"),
                        Bytes::from_static(b"a\r\n\x00bc"),
                        Bytes::new(),
                    ]
                );
            }
            _ => panic!("expected complete binary frame"),
        }
        assert!(buf.is_empty());

        // Byte-by-byte fragmented delivery returns Incomplete until the final byte.
        let full = b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n";
        let mut partial = BytesMut::new();
        for &byte in &full[..full.len() - 1] {
            partial.put_u8(byte);
            let len_before = partial.len();
            assert!(matches!(
                try_parse_command(&mut partial),
                ParseResult::Incomplete
            ));
            assert_eq!(partial.len(), len_before);
        }
        partial.put_u8(full[full.len() - 1]);
        match try_parse_command(&mut partial) {
            ParseResult::Complete(args) => {
                assert_eq!(
                    args,
                    vec![Bytes::from_static(b"GET"), Bytes::from_static(b"foo")]
                );
            }
            _ => panic!("expected complete frame after final byte"),
        }
        assert!(partial.is_empty());

        // Two pipelined frames in one buffer drain in order.
        let mut pipelined =
            BytesMut::from(&b"*1\r\n$4\r\nPING\r\n*2\r\n$3\r\nGET\r\n$1\r\na\r\n"[..]);
        match try_parse_command(&mut pipelined) {
            ParseResult::Complete(args) => assert_eq!(args, vec![Bytes::from_static(b"PING")]),
            _ => panic!("expected first pipelined frame"),
        }
        match try_parse_command(&mut pipelined) {
            ParseResult::Complete(args) => {
                assert_eq!(
                    args,
                    vec![Bytes::from_static(b"GET"), Bytes::from_static(b"a")]
                );
            }
            _ => panic!("expected second pipelined frame"),
        }
        assert!(pipelined.is_empty());
    }

    #[test]
    fn try_parse_command_rejects_malformed_and_oversized_frames() {
        let too_many_args = format!("*{}\r\n", MAX_ARRAY_ARGS + 1);
        let too_large_bulk = format!("*1\r\n${}\r\n", MAX_BULK_BYTES + 1);
        let overflow_bulk = format!("*1\r\n${}\r\n", usize::MAX);

        let cases: &[(&[u8], &str)] = &[
            (b"PING\r\n", "expected RESP2 array '*'"),
            (b"*abc\r\n", "invalid array length"),
            (too_many_args.as_bytes(), "array length exceeds limit"),
            (b"*1\r\n+PING\r\n", "expected bulk string '$'"),
            (b"*1\r\n$xyz\r\n", "invalid bulk string length"),
            (
                too_large_bulk.as_bytes(),
                "bulk string length exceeds limit",
            ),
            (overflow_bulk.as_bytes(), "bulk string length exceeds limit"),
            (b"*1\r\n$3\r\nGETXX", "missing CRLF after bulk string"),
        ];
        for (input, expected_err) in cases {
            let mut buf = BytesMut::from(*input);
            match try_parse_command(&mut buf) {
                ParseResult::Error(msg) => assert_eq!(msg, *expected_err),
                _ => panic!(
                    "expected parse error for {:?}",
                    String::from_utf8_lossy(input)
                ),
            }
        }
    }

    #[test]
    fn write_error_sanitizes_newlines() {
        let mut out = BytesMut::new();
        write_error(&mut out, "io error\r\nline two\nline three");
        assert_eq!(&out[..], b"-ERR io error  line two line three\r\n");
    }

    #[test]
    fn classify_accept_error_distinguishes_transient_backoff_and_fatal() {
        use std::io::{Error, ErrorKind};

        for kind in [
            ErrorKind::ConnectionAborted,
            ErrorKind::ConnectionReset,
            ErrorKind::ConnectionRefused,
            ErrorKind::Interrupted,
            ErrorKind::WouldBlock,
        ] {
            assert_eq!(
                classify_accept_error(&Error::from(kind)),
                AcceptErrorAction::RetryImmediate
            );
        }

        assert_eq!(
            classify_accept_error(&Error::from(ErrorKind::OutOfMemory)),
            AcceptErrorAction::Backoff
        );
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            assert_eq!(
                classify_accept_error(&Error::from_raw_os_error(24)), // EMFILE
                AcceptErrorAction::Backoff
            );
            assert_eq!(
                classify_accept_error(&Error::from_raw_os_error(23)), // ENFILE
                AcceptErrorAction::Backoff
            );
        }

        assert_eq!(
            classify_accept_error(&Error::from(ErrorKind::InvalidInput)),
            AcceptErrorAction::Fatal
        );
    }
}
