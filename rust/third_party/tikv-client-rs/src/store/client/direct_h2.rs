// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Synchronous cleartext HTTP/2 (`h2c` prior knowledge) gRPC transport for
//! connection-owned TiKV `BatchCommands` and PD `Tso` streams.
//!
//! This module is 100% safe Rust and implements RFC 7540 framing, RFC 7541
//! HPACK header encoding and gRPC trailer decoding, connection and stream flow
//! control (including RFC 7540 §6.5.2 / §6.9.1 window-overflow checks),
//! `SETTINGS`/`PING`/`WINDOW_UPDATE`/`CONTINUATION`/`PADDED` handling, and
//! reusable send/receive buffers for zero-allocation steady-state RPCs on a
//! synchronous SQL connection thread.
//!
//! Any TLS-enabled deployment, forwarding header, active failpoint, or
//! transport error transparently falls back to the standard `tonic`/`h2` stack.

use std::any::Any;
use std::collections::{HashMap, VecDeque};
use std::io::{ErrorKind, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::{mpsc, OnceLock, RwLock as StdRwLock};
use std::time::{Duration, Instant};

use prost::Message;

use crate::proto::{kvrpcpb, pdpb, tikvpb};
use crate::store::command::{BatchCommandRequest, BatchCommandResponse};
use crate::store::Request;
use crate::{Error, Result};

const H2_CLIENT_PREFACE: &[u8; 24] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

const FRAME_DATA: u8 = 0x0;
const FRAME_HEADERS: u8 = 0x1;
const FRAME_PRIORITY: u8 = 0x2;
const FRAME_RST_STREAM: u8 = 0x3;
const FRAME_SETTINGS: u8 = 0x4;
const FRAME_PING: u8 = 0x6;
const FRAME_GOAWAY: u8 = 0x7;
const FRAME_WINDOW_UPDATE: u8 = 0x8;
const FRAME_CONTINUATION: u8 = 0x9;

const FLAG_END_STREAM: u8 = 0x1;
const FLAG_ACK: u8 = 0x1;
const FLAG_END_HEADERS: u8 = 0x4;
const FLAG_PADDED: u8 = 0x8;
const FLAG_PRIORITY: u8 = 0x20;

const SETTINGS_ENABLE_PUSH: u16 = 0x2;
const SETTINGS_INITIAL_WINDOW_SIZE: u16 = 0x4;
const SETTINGS_MAX_FRAME_SIZE: u16 = 0x5;

const DEFAULT_H2_WINDOW: u32 = 65_535;
const MAX_H2_WINDOW: i64 = 0x7fff_ffff;
const LOCAL_INITIAL_WINDOW: u32 = 16 * 1024 * 1024;
const LOCAL_WINDOW_UPDATE_THRESHOLD: u32 = 4 * 1024 * 1024;
const LOCAL_MAX_FRAME_SIZE: u32 = 1024 * 1024;
const DEFAULT_PEER_MAX_FRAME_SIZE: usize = 16_384;
const MAX_H2_FRAME_SIZE: usize = 16_777_215;
const MAX_TRAILER_BLOCK_SIZE: usize = 64 * 1024;

const STREAM_ID: u32 = 1;
const DEFAULT_MAX_DECODING_MESSAGE_SIZE: usize = 128 * 1024 * 1024;
const RECV_READ_CHUNK: usize = 16 * 1024;
const READ_POLL_SLICE: Duration = Duration::from_millis(50);
const WRITE_POLL_SLICE: Duration = Duration::from_millis(200);

/// Distinguishes transport failures before bytes hit the socket from failures
/// after a write (which make 1PC/Async-Commit prewrites undetermined).
#[derive(Debug)]
pub(crate) enum DirectCallError {
    BeforeSend(Error),
    AfterSend(Error),
}

impl DirectCallError {
    pub(crate) fn into_error(self) -> Error {
        match self {
            Self::BeforeSend(e) | Self::AfterSend(e) => e,
        }
    }
}

fn parse_cleartext_authority(address: &str) -> Result<&str> {
    let trimmed = address.trim();
    if trimmed.is_empty() {
        return Err(Error::StringError(
            "direct_h2: empty target address".to_owned(),
        ));
    }
    if trimmed.starts_with("https://") {
        return Err(Error::StringError(
            "direct_h2: TLS endpoint is not eligible for cleartext h2c".to_owned(),
        ));
    }
    let rest = trimmed.strip_prefix("http://").unwrap_or(trimmed);
    let authority = rest.split('/').next().unwrap_or(rest);
    if authority.is_empty() {
        return Err(Error::StringError(format!(
            "direct_h2: invalid target address `{address}`"
        )));
    }
    Ok(authority)
}

/// Computes `Instant::now() + timeout` without panicking when callers pass
/// unbounded budgets such as `Duration::MAX` (e.g., contexts with no deadline).
#[inline]
fn deadline_after(timeout: Duration) -> Instant {
    const MAX_DEADLINE_TIMEOUT: Duration = Duration::from_secs(365 * 86_400);
    let capped = timeout.min(MAX_DEADLINE_TIMEOUT);
    Instant::now()
        .checked_add(capped)
        .unwrap_or_else(|| Instant::now() + Duration::from_secs(86_400))
}

fn connect_tcp(authority: &str, dial_timeout: Duration) -> Result<TcpStream> {
    let deadline = deadline_after(dial_timeout);
    let addrs = authority
        .to_socket_addrs()
        .map_err(|err| Error::StringError(format!("direct_h2: resolve `{authority}`: {err}")))?;
    let mut last_err = None;
    for addr in addrs {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err(Error::GrpcAPI(tonic::Status::deadline_exceeded(format!(
                "direct_h2: connect `{authority}` timed out"
            ))));
        }
        match TcpStream::connect_timeout(&addr, rem) {
            Ok(stream) => {
                let _ = stream.set_nodelay(true);
                return Ok(stream);
            }
            Err(err) => last_err = Some(err),
        }
    }
    Err(Error::StringError(format!(
        "direct_h2: connect `{authority}` failed: {}",
        last_err
            .map(|e| e.to_string())
            .unwrap_or_else(|| "no resolved addresses".to_owned())
    )))
}

fn encode_hpack_int(buf: &mut Vec<u8>, prefix_bits: u8, prefix_mask: u8, value: usize) {
    let max_prefix = (1usize << prefix_bits) - 1;
    if value < max_prefix {
        buf.push(prefix_mask | (value as u8));
        return;
    }
    buf.push(prefix_mask | (max_prefix as u8));
    let mut rem = value - max_prefix;
    while rem >= 128 {
        buf.push(((rem & 0x7f) as u8) | 0x80);
        rem >>= 7;
    }
    buf.push(rem as u8);
}

fn encode_hpack_string(buf: &mut Vec<u8>, bytes: &[u8]) {
    encode_hpack_int(buf, 7, 0x00, bytes.len());
    buf.extend_from_slice(bytes);
}

fn encode_hpack_indexed_name(buf: &mut Vec<u8>, static_index: usize, value: &[u8]) {
    encode_hpack_int(buf, 4, 0x00, static_index);
    encode_hpack_string(buf, value);
}

fn encode_hpack_new_name(buf: &mut Vec<u8>, name: &[u8], value: &[u8]) {
    buf.push(0x00);
    encode_hpack_string(buf, name);
    encode_hpack_string(buf, value);
}

// RFC 7541 Appendix B static Huffman code table: (code, bit_len) for symbols 0..=255.
const HPACK_HUFFMAN_CODES: [(u32, u8); 256] = [
    (0x1ff8, 13), (0x7fffd8, 23), (0xfffffe2, 28), (0xfffffe3, 28),
    (0xfffffe4, 28), (0xfffffe5, 28), (0xfffffe6, 28), (0xfffffe7, 28),
    (0xfffffe8, 28), (0xffffea, 24), (0x3ffffffc, 30), (0xfffffe9, 28),
    (0xfffffea, 28), (0x3ffffffd, 30), (0xfffffeb, 28), (0xfffffec, 28),
    (0xfffffed, 28), (0xfffffee, 28), (0xfffffef, 28), (0xffffff0, 28),
    (0xffffff1, 28), (0xffffff2, 28), (0x3ffffffe, 30), (0xffffff3, 28),
    (0xffffff4, 28), (0xffffff5, 28), (0xffffff6, 28), (0xffffff7, 28),
    (0xffffff8, 28), (0xffffff9, 28), (0xffffffa, 28), (0xffffffb, 28),
    (0x14, 6), (0x3f8, 10), (0x3f9, 10), (0xffa, 12),
    (0x1ff9, 13), (0x15, 6), (0xf8, 8), (0x7fa, 11),
    (0x3fa, 10), (0x3fb, 10), (0xf9, 8), (0x7fb, 11),
    (0xfa, 8), (0x16, 6), (0x17, 6), (0x18, 6),
    (0x0, 5), (0x1, 5), (0x2, 5), (0x19, 6),
    (0x1a, 6), (0x1b, 6), (0x1c, 6), (0x1d, 6),
    (0x1e, 6), (0x1f, 6), (0x5c, 7), (0xfb, 8),
    (0x7ffc, 15), (0x20, 6), (0xffb, 12), (0x3fc, 10),
    (0x1ffa, 13), (0x21, 6), (0x5d, 7), (0x5e, 7),
    (0x5f, 7), (0x60, 7), (0x61, 7), (0x62, 7),
    (0x63, 7), (0x64, 7), (0x65, 7), (0x66, 7),
    (0x67, 7), (0x68, 7), (0x69, 7), (0x6a, 7),
    (0x6b, 7), (0x6c, 7), (0x6d, 7), (0x6e, 7),
    (0x6f, 7), (0x70, 7), (0x71, 7), (0x72, 7),
    (0xfc, 8), (0x73, 7), (0xfd, 8), (0x1ffb, 13),
    (0x7fff0, 19), (0x1ffc, 13), (0x3ffc, 14), (0x22, 6),
    (0x7ffd, 15), (0x3, 5), (0x23, 6), (0x4, 5),
    (0x24, 6), (0x5, 5), (0x25, 6), (0x26, 6),
    (0x27, 6), (0x6, 5), (0x74, 7), (0x75, 7),
    (0x28, 6), (0x29, 6), (0x2a, 6), (0x7, 5),
    (0x2b, 6), (0x76, 7), (0x2c, 6), (0x8, 5),
    (0x9, 5), (0x2d, 6), (0x77, 7), (0x78, 7),
    (0x79, 7), (0x7a, 7), (0x7b, 7), (0x7ffe, 15),
    (0x7fc, 11), (0x3ffd, 14), (0x1ffd, 13), (0xffffffc, 28),
    (0xfffe6, 20), (0x3fffd2, 22), (0xfffe7, 20), (0xfffe8, 20),
    (0x3fffd3, 22), (0x3fffd4, 22), (0x3fffd5, 22), (0x7fffd9, 23),
    (0x3fffd6, 22), (0x7fffda, 23), (0x7fffdb, 23), (0x7fffdc, 23),
    (0x7fffdd, 23), (0x7fffde, 23), (0xffffeb, 24), (0x7fffdf, 23),
    (0xffffec, 24), (0xffffed, 24), (0x3fffd7, 22), (0x7fffe0, 23),
    (0xffffee, 24), (0x7fffe1, 23), (0x7fffe2, 23), (0x7fffe3, 23),
    (0x7fffe4, 23), (0x1fffdc, 21), (0x3fffd8, 22), (0x7fffe5, 23),
    (0x3fffd9, 22), (0x7fffe6, 23), (0x7fffe7, 23), (0xffffef, 24),
    (0x3fffda, 22), (0x1fffdd, 21), (0xfffe9, 20), (0x3fffdb, 22),
    (0x3fffdc, 22), (0x7fffe8, 23), (0x7fffe9, 23), (0x1fffde, 21),
    (0x7fffea, 23), (0x3fffdd, 22), (0x3fffde, 22), (0xfffff0, 24),
    (0x1fffdf, 21), (0x3fffdf, 22), (0x7fffeb, 23), (0x7fffec, 23),
    (0x1fffe0, 21), (0x1fffe1, 21), (0x3fffe0, 22), (0x1fffe2, 21),
    (0x7fffed, 23), (0x3fffe1, 22), (0x7fffee, 23), (0x7fffef, 23),
    (0xfffea, 20), (0x3fffe2, 22), (0x3fffe3, 22), (0x3fffe4, 22),
    (0x7ffff0, 23), (0x3fffe5, 22), (0x3fffe6, 22), (0x7ffff1, 23),
    (0x3ffffe0, 26), (0x3ffffe1, 26), (0xfffeb, 20), (0x7fff1, 19),
    (0x3fffe7, 22), (0x7ffff2, 23), (0x3fffe8, 22), (0x1ffffec, 25),
    (0x3ffffe2, 26), (0x3ffffe3, 26), (0x3ffffe4, 26), (0x7ffffde, 27),
    (0x7ffffdf, 27), (0x3ffffe5, 26), (0xfffff1, 24), (0x1ffffed, 25),
    (0x7fff2, 19), (0x1fffe3, 21), (0x3ffffe6, 26), (0x7ffffe0, 27),
    (0x7ffffe1, 27), (0x3ffffe7, 26), (0x7ffffe2, 27), (0xfffff2, 24),
    (0x1fffe4, 21), (0x1fffe5, 21), (0x3ffffe8, 26), (0x3ffffe9, 26),
    (0xffffffd, 28), (0x7ffffe3, 27), (0x7ffffe4, 27), (0x7ffffe5, 27),
    (0xfffec, 20), (0xfffff3, 24), (0xfffed, 20), (0x1fffe6, 21),
    (0x3fffe9, 22), (0x1fffe7, 21), (0x1fffe8, 21), (0x7ffff3, 23),
    (0x3fffea, 22), (0x3fffeb, 22), (0x1ffffee, 25), (0x1ffffef, 25),
    (0xfffff4, 24), (0xfffff5, 24), (0x3ffffea, 26), (0x7ffff4, 23),
    (0x3ffffeb, 26), (0x7ffffe6, 27), (0x3ffffec, 26), (0x3ffffed, 26),
    (0x7ffffe7, 27), (0x7ffffe8, 27), (0x7ffffe9, 27), (0x7ffffea, 27),
    (0x7ffffeb, 27), (0xffffffe, 28), (0x7ffffec, 27), (0x7ffffed, 27),
    (0x7ffffee, 27), (0x7ffffef, 27), (0x7fffff0, 27), (0x3ffffee, 26),
];

#[derive(Clone, Copy, Default)]
struct HuffNode {
    children: [u16; 2],
    sym: Option<u8>,
}

fn hpack_huffman_tree() -> &'static [HuffNode] {
    static TREE: std::sync::OnceLock<Vec<HuffNode>> = std::sync::OnceLock::new();
    TREE.get_or_init(|| {
        let mut nodes = vec![HuffNode::default()];
        for (sym, &(code, nbits)) in HPACK_HUFFMAN_CODES.iter().enumerate() {
            let mut cur = 0usize;
            for bit_pos in (0..nbits).rev() {
                let bit = ((code >> bit_pos) & 1) as usize;
                let next = nodes[cur].children[bit] as usize;
                if next == 0 {
                    let created = nodes.len();
                    nodes.push(HuffNode::default());
                    nodes[cur].children[bit] = created as u16;
                    cur = created;
                } else {
                    cur = next;
                }
            }
            nodes[cur].sym = Some(sym as u8);
        }
        nodes
    })
}

fn decode_hpack_huffman(src: &[u8]) -> Option<Vec<u8>> {
    let tree = hpack_huffman_tree();
    let mut out = Vec::with_capacity(src.len() * 2);
    let mut cur = 0usize;
    let mut bit_depth = 0u8;
    let mut all_ones = true;
    for &byte in src {
        for shift in (0..8).rev() {
            let bit = ((byte >> shift) & 1) as usize;
            if bit == 0 {
                all_ones = false;
            }
            let next = tree[cur].children[bit] as usize;
            if next == 0 {
                return None;
            }
            cur = next;
            bit_depth += 1;
            if let Some(sym) = tree[cur].sym {
                out.push(sym);
                cur = 0;
                bit_depth = 0;
                all_ones = true;
            }
        }
    }
    if bit_depth > 7 || !all_ones {
        return None;
    }
    Some(out)
}

fn decode_hpack_int(block: &[u8], pos: &mut usize, prefix_bits: u8) -> Option<usize> {
    if *pos >= block.len() {
        return None;
    }
    let max_prefix = (1usize << prefix_bits) - 1;
    let mut val = (block[*pos] as usize) & max_prefix;
    *pos += 1;
    if val < max_prefix {
        return Some(val);
    }
    let mut shift = 0u32;
    loop {
        if *pos >= block.len() || shift > 28 {
            return None;
        }
        let b = block[*pos];
        *pos += 1;
        val = val.checked_add(((b & 0x7f) as usize).checked_shl(shift)?)?;
        if (b & 0x80) == 0 {
            return Some(val);
        }
        shift += 7;
    }
}

fn decode_hpack_string(block: &[u8], pos: &mut usize) -> Option<Vec<u8>> {
    if *pos >= block.len() {
        return None;
    }
    let huffman = (block[*pos] & 0x80) != 0;
    let len = decode_hpack_int(block, pos, 7)?;
    let end = pos.checked_add(len)?;
    if end > block.len() {
        return None;
    }
    let raw = &block[*pos..end];
    *pos = end;
    if huffman {
        decode_hpack_huffman(raw)
    } else {
        Some(raw.to_vec())
    }
}

fn percent_decode_grpc_message(raw: &[u8]) -> String {
    let mut out = Vec::with_capacity(raw.len());
    let mut i = 0;
    let hex = |b: u8| -> Option<u8> {
        match b {
            b'0'..=b'9' => Some(b - b'0'),
            b'a'..=b'f' => Some(b - b'a' + 10),
            b'A'..=b'F' => Some(b - b'A' + 10),
            _ => None,
        }
    };
    while i < raw.len() {
        if raw[i] == b'%' && i + 2 < raw.len() {
            if let (Some(hi), Some(lo)) = (hex(raw[i + 1]), hex(raw[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(raw[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

const HPACK_DEFAULT_MAX_DYN_BYTES: usize = 4096;

/// RFC 7541 Appendix A static table header names (indices 1..=61) so dynamic
/// table byte accounting (`name.len() + val.len() + 32`) matches the peer encoder.
const HPACK_STATIC_NAMES: [&[u8]; 61] = [
    b":authority", b":method", b":method", b":path", b":path", b":scheme", b":scheme",
    b":status", b":status", b":status", b":status", b":status", b":status", b":status",
    b"accept-charset", b"accept-encoding", b"accept-language", b"accept-ranges", b"accept",
    b"access-control-allow-origin", b"age", b"allow", b"authorization", b"cache-control",
    b"content-disposition", b"content-encoding", b"content-language", b"content-length",
    b"content-location", b"content-range", b"content-type", b"cookie", b"date", b"etag",
    b"expect", b"expires", b"from", b"host", b"if-match", b"if-modified-since",
    b"if-none-match", b"if-range", b"if-unmodified-since", b"last-modified", b"link",
    b"location", b"max-forwards", b"proxy-authenticate", b"proxy-authorization", b"range",
    b"referer", b"refresh", b"retry-after", b"server", b"set-cookie",
    b"strict-transport-security", b"transfer-encoding", b"user-agent", b"vary", b"via",
    b"www-authenticate",
];

#[derive(Default)]
struct HpackDynTable {
    entries: VecDeque<(Vec<u8>, Vec<u8>)>,
    bytes: usize,
    max_bytes: usize,
}

impl HpackDynTable {
    fn new() -> Self {
        Self {
            entries: VecDeque::new(),
            bytes: 0,
            max_bytes: HPACK_DEFAULT_MAX_DYN_BYTES,
        }
    }

    fn update_max_bytes(&mut self, new_max: usize) {
        self.max_bytes = new_max.min(HPACK_DEFAULT_MAX_DYN_BYTES);
        self.evict();
    }

    fn insert(&mut self, name: Vec<u8>, val: Vec<u8>) {
        let entry_bytes = name.len().saturating_add(val.len()).saturating_add(32);
        if entry_bytes > self.max_bytes {
            self.entries.clear();
            self.bytes = 0;
            return;
        }
        self.bytes = self.bytes.saturating_add(entry_bytes);
        self.entries.push_front((name, val));
        self.evict();
    }

    fn evict(&mut self) {
        while self.bytes > self.max_bytes {
            if let Some((k, v)) = self.entries.pop_back() {
                let sz = k.len().saturating_add(v.len()).saturating_add(32);
                self.bytes = self.bytes.saturating_sub(sz);
            } else {
                self.bytes = 0;
                break;
            }
        }
    }
}

/// Extracts `grpc-status` and `grpc-message` from an HTTP/2 HEADERS/trailers block.
fn decode_grpc_trailers_status(
    block: &[u8],
    dyn_table: &mut HpackDynTable,
) -> Option<tonic::Status> {
    let lookup_name = |idx: usize, dyn_table: &HpackDynTable| -> Option<Vec<u8>> {
        if idx == 0 {
            return None;
        }
        if idx <= 61 {
            return Some(HPACK_STATIC_NAMES[idx - 1].to_vec());
        }
        dyn_table.entries.get(idx - 62).map(|(k, _)| k.clone())
    };
    let lookup_pair =
        |idx: usize, dyn_table: &HpackDynTable| -> Option<(Vec<u8>, Vec<u8>)> {
            if idx == 0 {
                return None;
            }
            if idx <= 61 {
                return Some((HPACK_STATIC_NAMES[idx - 1].to_vec(), Vec::new()));
            }
            dyn_table.entries.get(idx - 62).cloned()
        };

    let mut pos = 0usize;
    let mut grpc_status: Option<i32> = None;
    let mut grpc_message = String::new();

    while pos < block.len() {
        let first = block[pos];
        if (first & 0x80) != 0 {
            // Indexed Header Field (7-bit prefix)
            let idx = decode_hpack_int(block, &mut pos, 7)?;
            let (name, val) = lookup_pair(idx, dyn_table)?;
            if name == b"grpc-status" {
                if let Ok(s) = std::str::from_utf8(&val) {
                    if let Ok(code) = s.trim().parse::<i32>() {
                        grpc_status = Some(code);
                    }
                }
            } else if name == b"grpc-message" {
                grpc_message = percent_decode_grpc_message(&val);
            }
        } else if (first & 0x40) != 0 {
            // Literal Header Field with Incremental Indexing (6-bit prefix)
            let name_idx = decode_hpack_int(block, &mut pos, 6)?;
            let name = if name_idx == 0 {
                decode_hpack_string(block, &mut pos)?
            } else {
                lookup_name(name_idx, dyn_table)?
            };
            let val = decode_hpack_string(block, &mut pos)?;
            if name == b"grpc-status" {
                if let Ok(s) = std::str::from_utf8(&val) {
                    if let Ok(code) = s.trim().parse::<i32>() {
                        grpc_status = Some(code);
                    }
                }
            } else if name == b"grpc-message" {
                grpc_message = percent_decode_grpc_message(&val);
            }
            dyn_table.insert(name, val);
        } else if (first & 0x20) != 0 {
            // Dynamic Table Size Update (5-bit prefix)
            let max_size = decode_hpack_int(block, &mut pos, 5)?;
            dyn_table.update_max_bytes(max_size);
        } else {
            // Literal without Indexing / Never Indexed (4-bit prefix)
            let name_idx = decode_hpack_int(block, &mut pos, 4)?;
            let name = if name_idx == 0 {
                decode_hpack_string(block, &mut pos)?
            } else {
                lookup_name(name_idx, dyn_table)?
            };
            let val = decode_hpack_string(block, &mut pos)?;
            if name == b"grpc-status" {
                if let Ok(s) = std::str::from_utf8(&val) {
                    if let Ok(code) = s.trim().parse::<i32>() {
                        grpc_status = Some(code);
                    }
                }
            } else if name == b"grpc-message" {
                grpc_message = percent_decode_grpc_message(&val);
            }
        }
    }

    grpc_status.and_then(|code| {
        if code == 0 {
            None
        } else {
            Some(tonic::Status::new(
                tonic::Code::from_i32(code),
                grpc_message,
            ))
        }
    })
}

fn push_frame_header(buf: &mut Vec<u8>, len: usize, frame_type: u8, flags: u8, stream_id: u32) {
    let len = len as u32;
    buf.push(((len >> 16) & 0xff) as u8);
    buf.push(((len >> 8) & 0xff) as u8);
    buf.push((len & 0xff) as u8);
    buf.push(frame_type);
    buf.push(flags);
    buf.extend_from_slice(&(stream_id & 0x7fff_ffff).to_be_bytes());
}

fn write_frame_header_at(buf: &mut [u8], len: usize, frame_type: u8, flags: u8, stream_id: u32) {
    let len = len as u32;
    buf[0] = ((len >> 16) & 0xff) as u8;
    buf[1] = ((len >> 8) & 0xff) as u8;
    buf[2] = (len & 0xff) as u8;
    buf[3] = frame_type;
    buf[4] = flags;
    let sid = (stream_id & 0x7fff_ffff).to_be_bytes();
    buf[5..9].copy_from_slice(&sid);
}

/// Low-level bidirectional gRPC stream over a dedicated cleartext HTTP/2 TCP socket.
pub(crate) struct DirectH2Stream {
    stream: TcpStream,
    max_decoding_message_size: usize,
    peer_max_frame_size: usize,
    peer_initial_window_size: i64,
    send_conn_window: i64,
    send_stream_window: i64,
    recv_conn_unacked: u32,
    recv_stream_unacked: u32,
    last_read_timeout: Option<Duration>,
    last_write_timeout: Option<Duration>,
    send_buf: Vec<u8>,
    encode_buf: Vec<u8>,
    recv_buf: Vec<u8>,
    recv_len: usize,
    recv_pos: usize,
    grpc_accum: Vec<u8>,
    hpack_dyn: HpackDynTable,
    closed: bool,
    /// Set when peer sent `GOAWAY` with `last_stream_id < STREAM_ID`, proving
    /// per RFC 7540 Section 6.8 that our stream was never processed.
    goaway_before_stream: bool,
}

impl DirectH2Stream {
    pub(crate) fn connect(
        address: &str,
        path: &str,
        extra_headers: &[(&str, &str)],
        dial_timeout: Duration,
        max_decoding_message_size: usize,
    ) -> Result<Self> {
        let authority = parse_cleartext_authority(address)?;
        let stream = connect_tcp(authority, dial_timeout)?;
        let mut this = Self {
            stream,
            max_decoding_message_size: if max_decoding_message_size == 0 {
                DEFAULT_MAX_DECODING_MESSAGE_SIZE
            } else {
                max_decoding_message_size
            },
            peer_max_frame_size: DEFAULT_PEER_MAX_FRAME_SIZE,
            peer_initial_window_size: i64::from(DEFAULT_H2_WINDOW),
            send_conn_window: i64::from(DEFAULT_H2_WINDOW),
            send_stream_window: i64::from(DEFAULT_H2_WINDOW),
            recv_conn_unacked: 0,
            recv_stream_unacked: 0,
            last_read_timeout: None,
            last_write_timeout: None,
            send_buf: Vec::with_capacity(4096),
            encode_buf: Vec::with_capacity(4096),
            recv_buf: vec![0u8; RECV_READ_CHUNK * 2],
            recv_len: 0,
            recv_pos: 0,
            grpc_accum: Vec::new(),
            hpack_dyn: HpackDynTable::new(),
            closed: false,
            goaway_before_stream: false,
        };
        this.send_preface_and_headers(authority, path, extra_headers, dial_timeout)?;
        Ok(this)
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.closed
    }

    fn set_read_timeout_cached(&mut self, timeout: Duration) -> Result<()> {
        let effective = if timeout.is_zero() {
            Duration::from_millis(1)
        } else {
            timeout.min(READ_POLL_SLICE)
        };
        if self.last_read_timeout == Some(effective) {
            return Ok(());
        }
        self.stream
            .set_read_timeout(Some(effective))
            .map_err(|err| Error::StringError(format!("direct_h2: set_read_timeout: {err}")))?;
        self.last_read_timeout = Some(effective);
        Ok(())
    }

    fn set_write_timeout_cached(&mut self, timeout: Duration) -> Result<()> {
        let effective = if timeout.is_zero() {
            Duration::from_millis(1)
        } else {
            timeout.min(WRITE_POLL_SLICE)
        };
        if self.last_write_timeout == Some(effective) {
            return Ok(());
        }
        self.stream
            .set_write_timeout(Some(effective))
            .map_err(|err| Error::StringError(format!("direct_h2: set_write_timeout: {err}")))?;
        self.last_write_timeout = Some(effective);
        Ok(())
    }

    /// Writes `data` completely, accurately classifying failures before the first
    /// byte reaches the socket (`BeforeSend`) vs partial-write failures (`AfterSend`).
    fn write_all_with_timeout_tracked(
        &mut self,
        data: &[u8],
        timeout: Duration,
    ) -> std::result::Result<(), DirectCallError> {
        let wrap = |any_written: bool, err: Error| {
            if any_written {
                DirectCallError::AfterSend(err)
            } else {
                DirectCallError::BeforeSend(err)
            }
        };
        self.set_write_timeout_cached(timeout)
            .map_err(DirectCallError::BeforeSend)?;
        let mut written = 0usize;
        let deadline = deadline_after(timeout);
        while written < data.len() {
            match self.stream.write(&data[written..]) {
                Ok(0) => {
                    self.closed = true;
                    return Err(wrap(
                        written > 0,
                        Error::StringError("direct_h2: connection closed during write".to_owned()),
                    ));
                }
                Ok(n) => written += n,
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(err)
                    if err.kind() == ErrorKind::WouldBlock || err.kind() == ErrorKind::TimedOut =>
                {
                    if Instant::now() >= deadline {
                        self.closed = true;
                        return Err(wrap(
                            written > 0,
                            Error::GrpcAPI(tonic::Status::deadline_exceeded(
                                "direct_h2 write timed out",
                            )),
                        ));
                    }
                    let rem = deadline.saturating_duration_since(Instant::now());
                    if let Err(e) = self.set_write_timeout_cached(rem) {
                        self.closed = true;
                        return Err(wrap(written > 0, e));
                    }
                }
                Err(err) => {
                    self.closed = true;
                    return Err(wrap(
                        written > 0,
                        Error::StringError(format!("direct_h2: write failed: {err}")),
                    ));
                }
            }
        }
        Ok(())
    }

    fn write_all_with_timeout(&mut self, data: &[u8], timeout: Duration) -> Result<()> {
        self.write_all_with_timeout_tracked(data, timeout)
            .map_err(DirectCallError::into_error)
    }

    fn send_preface_and_headers(
        &mut self,
        authority: &str,
        path: &str,
        extra_headers: &[(&str, &str)],
        timeout: Duration,
    ) -> Result<()> {
        self.send_buf.clear();
        self.send_buf.extend_from_slice(H2_CLIENT_PREFACE);

        push_frame_header(&mut self.send_buf, 18, FRAME_SETTINGS, 0, 0);
        self.send_buf
            .extend_from_slice(&SETTINGS_ENABLE_PUSH.to_be_bytes());
        self.send_buf.extend_from_slice(&0u32.to_be_bytes());
        self.send_buf
            .extend_from_slice(&SETTINGS_INITIAL_WINDOW_SIZE.to_be_bytes());
        self.send_buf
            .extend_from_slice(&LOCAL_INITIAL_WINDOW.to_be_bytes());
        self.send_buf
            .extend_from_slice(&SETTINGS_MAX_FRAME_SIZE.to_be_bytes());
        self.send_buf
            .extend_from_slice(&LOCAL_MAX_FRAME_SIZE.to_be_bytes());

        let conn_inc = LOCAL_INITIAL_WINDOW - DEFAULT_H2_WINDOW;
        push_frame_header(&mut self.send_buf, 4, FRAME_WINDOW_UPDATE, 0, 0);
        self.send_buf.extend_from_slice(&conn_inc.to_be_bytes());

        self.encode_buf.clear();
        self.encode_buf.push(0x83);
        self.encode_buf.push(0x86);
        encode_hpack_indexed_name(&mut self.encode_buf, 4, path.as_bytes());
        encode_hpack_indexed_name(&mut self.encode_buf, 1, authority.as_bytes());
        encode_hpack_indexed_name(&mut self.encode_buf, 31, b"application/grpc");
        encode_hpack_new_name(&mut self.encode_buf, b"te", b"trailers");
        for (name, val) in extra_headers {
            encode_hpack_new_name(&mut self.encode_buf, name.as_bytes(), val.as_bytes());
        }

        push_frame_header(
            &mut self.send_buf,
            self.encode_buf.len(),
            FRAME_HEADERS,
            FLAG_END_HEADERS,
            STREAM_ID,
        );
        self.send_buf.extend_from_slice(&self.encode_buf);

        let buf = std::mem::take(&mut self.send_buf);
        let res = self.write_all_with_timeout(&buf, timeout);
        self.send_buf = buf;
        res
    }

    fn append_pending_recv_window_updates(&mut self, out: &mut Vec<u8>) {
        if self.recv_conn_unacked >= LOCAL_WINDOW_UPDATE_THRESHOLD {
            let inc = self.recv_conn_unacked;
            self.recv_conn_unacked = 0;
            push_frame_header(out, 4, FRAME_WINDOW_UPDATE, 0, 0);
            out.extend_from_slice(&(inc & 0x7fff_ffff).to_be_bytes());
        }
        if self.recv_stream_unacked >= LOCAL_WINDOW_UPDATE_THRESHOLD {
            let inc = self.recv_stream_unacked;
            self.recv_stream_unacked = 0;
            push_frame_header(out, 4, FRAME_WINDOW_UPDATE, 0, STREAM_ID);
            out.extend_from_slice(&(inc & 0x7fff_ffff).to_be_bytes());
        }
    }

    fn maybe_flush_recv_window_updates(&mut self, timeout: Duration) -> Result<()> {
        if self.recv_conn_unacked < LOCAL_WINDOW_UPDATE_THRESHOLD
            && self.recv_stream_unacked < LOCAL_WINDOW_UPDATE_THRESHOLD
        {
            return Ok(());
        }
        let mut ctrl = [0u8; 26];
        let mut len = 0;
        if self.recv_conn_unacked >= LOCAL_WINDOW_UPDATE_THRESHOLD {
            let inc = self.recv_conn_unacked;
            self.recv_conn_unacked = 0;
            write_frame_header_at(&mut ctrl[len..len + 9], 4, FRAME_WINDOW_UPDATE, 0, 0);
            ctrl[len + 9..len + 13].copy_from_slice(&(inc & 0x7fff_ffff).to_be_bytes());
            len += 13;
        }
        if self.recv_stream_unacked >= LOCAL_WINDOW_UPDATE_THRESHOLD {
            let inc = self.recv_stream_unacked;
            self.recv_stream_unacked = 0;
            write_frame_header_at(
                &mut ctrl[len..len + 9],
                4,
                FRAME_WINDOW_UPDATE,
                0,
                STREAM_ID,
            );
            ctrl[len + 9..len + 13].copy_from_slice(&(inc & 0x7fff_ffff).to_be_bytes());
            len += 13;
        }
        self.write_all_with_timeout(&ctrl[..len], timeout)
    }

    /// Encode and send a single gRPC message over stream 1, classifying pre-write
    /// failures (`BeforeSend`) vs partial-write failures (`AfterSend`).
    /// Performs a non-blocking read probe before writing a new request so that
    /// peer-initiated idle TCP closes (`FIN`/`RST`) or queued `GOAWAY` /
    /// `RST_STREAM` frames are detected and classified as `BeforeSend` rather
    /// than succeeding in POSIX `write()` onto a half-closed socket and
    /// surfacing as `AfterSend` (`UndeterminedError`).
    fn drain_incoming_before_send(
        &mut self,
        timeout: Duration,
    ) -> std::result::Result<(), DirectCallError> {
        if let Err(err) = self.stream.set_nonblocking(true) {
            self.closed = true;
            return Err(DirectCallError::BeforeSend(Error::StringError(format!(
                "direct_h2: set_nonblocking(true) failed: {err}"
            ))));
        }
        let mut read_err: Option<Error> = None;
        let mut total_read = 0usize;
        const MAX_PRE_SEND_DRAIN: usize = 64 * 1024;
        loop {
            if total_read >= MAX_PRE_SEND_DRAIN {
                break;
            }
            if self.recv_pos > 0 && self.recv_pos == self.recv_len {
                self.recv_pos = 0;
                self.recv_len = 0;
            } else if self.recv_len == self.recv_buf.len() {
                if self.recv_pos > 0 {
                    self.recv_buf.copy_within(self.recv_pos..self.recv_len, 0);
                    self.recv_len -= self.recv_pos;
                    self.recv_pos = 0;
                } else {
                    let new_cap = (self.recv_buf.len() * 2).min(MAX_PRE_SEND_DRAIN + RECV_READ_CHUNK);
                    if new_cap <= self.recv_buf.len() {
                        break;
                    }
                    self.recv_buf.resize(new_cap, 0);
                }
            }
            match self.stream.read(&mut self.recv_buf[self.recv_len..]) {
                Ok(0) => {
                    self.closed = true;
                    read_err = Some(Error::StringError(
                        "direct_h2: peer closed idle connection before send".to_owned(),
                    ));
                    break;
                }
                Ok(n) => {
                    self.recv_len += n;
                    total_read += n;
                }
                Err(err) if err.kind() == ErrorKind::Interrupted => continue,
                Err(err) if err.kind() == ErrorKind::WouldBlock => break,
                Err(err) => {
                    self.closed = true;
                    read_err = Some(Error::StringError(format!(
                        "direct_h2: idle connection read failed before send: {err}"
                    )));
                    break;
                }
            }
        }
        if let Err(err) = self.stream.set_nonblocking(false) {
            self.closed = true;
            return Err(DirectCallError::BeforeSend(Error::StringError(format!(
                "direct_h2: set_nonblocking(false) failed: {err}"
            ))));
        }
        if let Some(err) = read_err {
            return Err(DirectCallError::BeforeSend(err));
        }

        let deadline = deadline_after(timeout);
        while self.recv_len - self.recv_pos >= 9 {
            let header = &self.recv_buf[self.recv_pos..self.recv_pos + 9];
            let payload_len =
                ((header[0] as usize) << 16) | ((header[1] as usize) << 8) | (header[2] as usize);
            let frame_type = header[3];
            let flags = header[4];
            let stream_id =
                u32::from_be_bytes([header[5], header[6], header[7], header[8]]) & 0x7fff_ffff;
            if frame_type == FRAME_DATA {
                break;
            }
            if payload_len > MAX_H2_FRAME_SIZE {
                self.closed = true;
                return Err(DirectCallError::BeforeSend(Error::StringError(format!(
                    "direct_h2: invalid frame length {payload_len} before send"
                ))));
            }
            if self.recv_len - self.recv_pos < 9 + payload_len {
                break;
            }
            let payload_start = self.recv_pos + 9;
            let payload_end = payload_start + payload_len;
            self.recv_pos = payload_end;
            self.handle_non_data_frame(
                frame_type,
                flags,
                stream_id,
                payload_start,
                payload_end,
                deadline,
                timeout,
                None,
            )
            .map_err(DirectCallError::BeforeSend)?;
            if self.closed {
                return Err(DirectCallError::BeforeSend(Error::StringError(
                    "direct_h2: stream closed while draining idle control frames".to_owned(),
                )));
            }
        }
        Ok(())
    }

    pub(crate) fn send_message_tracked<M: Message>(
        &mut self,
        msg: &M,
        timeout: Duration,
    ) -> std::result::Result<(), DirectCallError> {
        self.send_message_inner(msg, timeout, true)
    }

    pub(crate) fn send_message_no_probe<M: Message>(
        &mut self,
        msg: &M,
        timeout: Duration,
    ) -> std::result::Result<(), DirectCallError> {
        self.send_message_inner(msg, timeout, false)
    }

    fn send_message_inner<M: Message>(
        &mut self,
        msg: &M,
        timeout: Duration,
        probe_before_send: bool,
    ) -> std::result::Result<(), DirectCallError> {
        if self.closed {
            return Err(DirectCallError::BeforeSend(Error::StringError(
                "direct_h2: stream already closed".to_owned(),
            )));
        }
        if probe_before_send {
            self.drain_incoming_before_send(timeout)?;
        }
        let msg_len = msg.encoded_len();
        let grpc_len = 5usize.checked_add(msg_len).ok_or_else(|| {
            DirectCallError::BeforeSend(Error::StringError(
                "direct_h2: message length overflow".to_owned(),
            ))
        })?;
        let avail_window = self.send_conn_window.min(self.send_stream_window);

        if grpc_len <= self.peer_max_frame_size && (grpc_len as i64) <= avail_window {
            let mut buf = std::mem::take(&mut self.send_buf);
            buf.clear();
            self.append_pending_recv_window_updates(&mut buf);
            let frame_start = buf.len();
            buf.resize(frame_start + 14, 0);
            if let Err(err) = msg.encode(&mut buf) {
                self.send_buf = buf;
                return Err(DirectCallError::BeforeSend(Error::StringError(format!(
                    "direct_h2: encode error: {err}"
                ))));
            }
            debug_assert_eq!(buf.len() - (frame_start + 14), msg_len);
            write_frame_header_at(
                &mut buf[frame_start..frame_start + 9],
                grpc_len,
                FRAME_DATA,
                0,
                STREAM_ID,
            );
            buf[frame_start + 9] = 0;
            buf[frame_start + 10..frame_start + 14]
                .copy_from_slice(&(msg_len as u32).to_be_bytes());

            let res = self.write_all_with_timeout_tracked(&buf, timeout);
            self.send_buf = buf;
            if res.is_ok() {
                self.send_conn_window -= grpc_len as i64;
                self.send_stream_window -= grpc_len as i64;
            }
            return res;
        }

        self.encode_buf.clear();
        self.encode_buf.reserve(grpc_len);
        self.encode_buf.push(0);
        self.encode_buf
            .extend_from_slice(&(msg_len as u32).to_be_bytes());
        msg.encode(&mut self.encode_buf).map_err(|err| {
            DirectCallError::BeforeSend(Error::StringError(format!(
                "direct_h2: encode error: {err}"
            )))
        })?;

        let deadline = deadline_after(timeout);
        let payload = std::mem::take(&mut self.encode_buf);
        let res = self.send_chunked_payload_tracked(&payload, deadline);
        self.encode_buf = payload;
        res
    }

    pub(crate) fn send_message<M: Message>(&mut self, msg: &M, timeout: Duration) -> Result<()> {
        self.send_message_no_probe(msg, timeout)
            .map_err(DirectCallError::into_error)
    }

    fn send_chunked_payload_tracked(
        &mut self,
        payload: &[u8],
        deadline: Instant,
    ) -> std::result::Result<(), DirectCallError> {
        let mut offset = 0usize;
        while offset < payload.len() {
            let wrap = |off: usize, err: Error| {
                if off > 0 {
                    DirectCallError::AfterSend(err)
                } else {
                    DirectCallError::BeforeSend(err)
                }
            };
            let mut avail = self.send_conn_window.min(self.send_stream_window);
            while avail <= 0 {
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    self.closed = true;
                    return Err(wrap(
                        offset,
                        Error::GrpcAPI(tonic::Status::deadline_exceeded(
                            "direct_h2 timed out waiting for HTTP/2 send window",
                        )),
                    ));
                }
                self.read_one_frame_for_control_or_buffer(deadline)
                    .map_err(|e| wrap(offset, e))?;
                avail = self.send_conn_window.min(self.send_stream_window);
            }
            let chunk_len = (payload.len() - offset)
                .min(self.peer_max_frame_size)
                .min(avail as usize);
            let mut buf = std::mem::take(&mut self.send_buf);
            buf.clear();
            self.append_pending_recv_window_updates(&mut buf);
            push_frame_header(&mut buf, chunk_len, FRAME_DATA, 0, STREAM_ID);
            buf.extend_from_slice(&payload[offset..offset + chunk_len]);
            let rem = deadline.saturating_duration_since(Instant::now());
            let write_res = self.write_all_with_timeout_tracked(&buf, rem);
            self.send_buf = buf;
            if let Err(err) = write_res {
                return Err(if offset > 0 {
                    DirectCallError::AfterSend(err.into_error())
                } else {
                    err
                });
            }
            self.send_conn_window -= chunk_len as i64;
            self.send_stream_window -= chunk_len as i64;
            offset += chunk_len;
        }
        Ok(())
    }

    fn ensure_recv_bytes(
        &mut self,
        needed: usize,
        deadline: Instant,
        initial_timeout: Duration,
        cancel: Option<&dyn Fn() -> bool>,
    ) -> Result<()> {
        let mut used_initial = false;
        while self.recv_len - self.recv_pos < needed {
            if self.recv_pos > 0 {
                if self.recv_pos == self.recv_len {
                    self.recv_len = 0;
                    self.recv_pos = 0;
                } else if self.recv_pos >= RECV_READ_CHUNK
                    || self.recv_buf.len() - self.recv_len < needed
                {
                    self.recv_buf.copy_within(self.recv_pos..self.recv_len, 0);
                    self.recv_len -= self.recv_pos;
                    self.recv_pos = 0;
                }
            }
            let timeout = if !used_initial {
                used_initial = true;
                initial_timeout
            } else {
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem.is_zero() {
                    self.closed = true;
                    return Err(Error::GrpcAPI(tonic::Status::deadline_exceeded(
                        "direct_h2 read timed out",
                    )));
                }
                rem
            };
            self.set_read_timeout_cached(timeout)?;

            let old_len = self.recv_len;
            let to_read = (needed - (old_len - self.recv_pos)).max(RECV_READ_CHUNK);
            let end = old_len + to_read;
            if end > self.recv_buf.len() {
                self.recv_buf.resize(end, 0);
            }
            match self.stream.read(&mut self.recv_buf[old_len..end]) {
                Ok(0) => {
                    self.closed = true;
                    return Err(Error::StringError(
                        "direct_h2: peer closed HTTP/2 connection".to_owned(),
                    ));
                }
                Ok(n) => {
                    self.recv_len = old_len + n;
                }
                Err(err) if err.kind() == ErrorKind::Interrupted => {}
                Err(err)
                    if err.kind() == ErrorKind::WouldBlock || err.kind() == ErrorKind::TimedOut =>
                {
                    if cancel.is_some_and(|c| c())
                        || crate::async_util::background_rpc_cancellation()
                            .is_some_and(|c| c.is_cancelled())
                    {
                        self.closed = true;
                        return Err(Error::ContextCanceled);
                    }
                    if Instant::now() >= deadline {
                        self.closed = true;
                        return Err(Error::GrpcAPI(tonic::Status::deadline_exceeded(
                            "direct_h2 read timed out",
                        )));
                    }
                }
                Err(err) => {
                    self.closed = true;
                    return Err(Error::StringError(format!("direct_h2: read failed: {err}")));
                }
            }
        }
        Ok(())
    }

    fn try_decode_from_accum<M: Message + Default>(&mut self) -> Result<Option<M>> {
        if self.grpc_accum.len() < 5 {
            return Ok(None);
        }
        let compressed = self.grpc_accum[0];
        if compressed != 0 {
            self.closed = true;
            return Err(Error::StringError(
                "direct_h2: unexpected compressed gRPC response".to_owned(),
            ));
        }
        let msg_len = u32::from_be_bytes([
            self.grpc_accum[1],
            self.grpc_accum[2],
            self.grpc_accum[3],
            self.grpc_accum[4],
        ]) as usize;
        if msg_len > self.max_decoding_message_size {
            self.closed = true;
            return Err(Error::GrpcAPI(tonic::Status::out_of_range(format!(
                "direct_h2: message length {msg_len} exceeds max decoding size {}",
                self.max_decoding_message_size
            ))));
        }
        let total = 5 + msg_len;
        if self.grpc_accum.len() < total {
            return Ok(None);
        }
        let decoded = M::decode(&self.grpc_accum[5..total]).map_err(|err| {
            self.closed = true;
            Error::StringError(format!("direct_h2: decode error: {err}"))
        })?;
        if self.grpc_accum.len() == total {
            self.grpc_accum.clear();
        } else {
            self.grpc_accum.drain(..total);
        }
        Ok(Some(decoded))
    }

    fn read_one_frame_for_control_or_buffer(&mut self, deadline: Instant) -> Result<()> {
        let rem = deadline.saturating_duration_since(Instant::now());
        self.ensure_recv_bytes(9, deadline, rem, None)?;
        let header = &self.recv_buf[self.recv_pos..self.recv_pos + 9];
        let payload_len =
            ((header[0] as usize) << 16) | ((header[1] as usize) << 8) | (header[2] as usize);
        let frame_type = header[3];
        let flags = header[4];
        let stream_id =
            u32::from_be_bytes([header[5], header[6], header[7], header[8]]) & 0x7fff_ffff;
        if payload_len > MAX_H2_FRAME_SIZE {
            self.closed = true;
            return Err(Error::StringError(format!(
                "direct_h2: invalid frame length {payload_len}"
            )));
        }
        self.ensure_recv_bytes(9 + payload_len, deadline, rem, None)?;
        let payload_start = self.recv_pos + 9;
        let payload_end = payload_start + payload_len;
        self.recv_pos = payload_end;

        if frame_type == FRAME_DATA {
            if stream_id == 0 {
                self.closed = true;
                return Err(Error::StringError(
                    "direct_h2: protocol error: DATA frame on stream 0".to_owned(),
                ));
            }
            self.recv_conn_unacked = self.recv_conn_unacked.saturating_add(payload_len as u32);
            if stream_id != STREAM_ID {
                self.maybe_flush_recv_window_updates(rem)?;
                return Ok(());
            }
            let data_range = Self::strip_padding(
                &self.recv_buf[payload_start..payload_end],
                flags,
                payload_start,
            )
            .inspect_err(|_| self.closed = true)?;
            self.recv_stream_unacked = self.recv_stream_unacked.saturating_add(payload_len as u32);
            self.grpc_accum
                .extend_from_slice(&self.recv_buf[data_range.0..data_range.1]);
            if (flags & FLAG_END_STREAM) != 0 {
                self.closed = true;
            }
            self.maybe_flush_recv_window_updates(rem)?;
            return Ok(());
        }
        self.handle_non_data_frame(
            frame_type,
            flags,
            stream_id,
            payload_start,
            payload_end,
            deadline,
            rem,
            None,
        )
    }

    fn strip_padding(payload: &[u8], flags: u8, base_offset: usize) -> Result<(usize, usize)> {
        if (flags & FLAG_PADDED) == 0 {
            return Ok((base_offset, base_offset + payload.len()));
        }
        if payload.is_empty() {
            return Err(Error::StringError(
                "direct_h2: padded frame missing pad length".to_owned(),
            ));
        }
        let pad_len = payload[0] as usize;
        if 1 + pad_len > payload.len() {
            return Err(Error::StringError(
                "direct_h2: padded frame pad length exceeds payload".to_owned(),
            ));
        }
        Ok((base_offset + 1, base_offset + payload.len() - pad_len))
    }

    fn strip_headers_prefix(payload: &[u8], flags: u8) -> Result<&[u8]> {
        let mut start = 0usize;
        let mut end = payload.len();
        if (flags & FLAG_PADDED) != 0 {
            if payload.is_empty() {
                return Err(Error::StringError(
                    "direct_h2: padded HEADERS frame missing pad length".to_owned(),
                ));
            }
            let pad_len = payload[0] as usize;
            start += 1;
            if start + pad_len > end {
                return Err(Error::StringError(
                    "direct_h2: padded HEADERS frame pad length exceeds payload".to_owned(),
                ));
            }
            end -= pad_len;
        }
        if (flags & FLAG_PRIORITY) != 0 {
            if start + 5 > end {
                return Err(Error::StringError(
                    "direct_h2: PRIORITY HEADERS frame truncated".to_owned(),
                ));
            }
            start += 5;
        }
        Ok(&payload[start..end])
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_non_data_frame(
        &mut self,
        frame_type: u8,
        flags: u8,
        stream_id: u32,
        payload_start: usize,
        payload_end: usize,
        deadline: Instant,
        initial_timeout: Duration,
        cancel: Option<&dyn Fn() -> bool>,
    ) -> Result<()> {
        match frame_type {
            FRAME_SETTINGS => {
                if stream_id != 0 {
                    self.closed = true;
                    return Err(Error::StringError(
                        "direct_h2: SETTINGS frame with non-zero stream id".to_owned(),
                    ));
                }
                if (flags & FLAG_ACK) == 0 {
                    let payload_len = payload_end - payload_start;
                    if payload_len % 6 != 0 {
                        self.closed = true;
                        return Err(Error::StringError(
                            "direct_h2: invalid SETTINGS frame length".to_owned(),
                        ));
                    }
                    let mut pos = payload_start;
                    while pos < payload_end {
                        let id = u16::from_be_bytes([self.recv_buf[pos], self.recv_buf[pos + 1]]);
                        let val = u32::from_be_bytes([
                            self.recv_buf[pos + 2],
                            self.recv_buf[pos + 3],
                            self.recv_buf[pos + 4],
                            self.recv_buf[pos + 5],
                        ]);
                        match id {
                            SETTINGS_INITIAL_WINDOW_SIZE => {
                                if i64::from(val) > MAX_H2_WINDOW {
                                    self.closed = true;
                                    return Err(Error::StringError(
                                        "direct_h2: flow control error: SETTINGS_INITIAL_WINDOW_SIZE > 2^31-1"
                                            .to_owned(),
                                    ));
                                }
                                let new_init = i64::from(val);
                                let delta = new_init - self.peer_initial_window_size;
                                let updated = self.send_stream_window + delta;
                                if updated > MAX_H2_WINDOW {
                                    self.closed = true;
                                    return Err(Error::StringError(
                                        "direct_h2: flow control error: stream send window overflow"
                                            .to_owned(),
                                    ));
                                }
                                self.peer_initial_window_size = new_init;
                                self.send_stream_window = updated;
                            }
                            SETTINGS_MAX_FRAME_SIZE => {
                                let v = val as usize;
                                if !(16_384..=MAX_H2_FRAME_SIZE).contains(&v) {
                                    self.closed = true;
                                    return Err(Error::StringError(format!(
                                        "direct_h2: invalid SETTINGS_MAX_FRAME_SIZE {v}"
                                    )));
                                }
                                self.peer_max_frame_size = v;
                            }
                            _ => {}
                        }
                        pos += 6;
                    }
                    let ack = [0u8, 0, 0, FRAME_SETTINGS, FLAG_ACK, 0, 0, 0, 0];
                    self.write_all_with_timeout(&ack, initial_timeout)?;
                }
                Ok(())
            }
            FRAME_PING => {
                if stream_id != 0 {
                    self.closed = true;
                    return Err(Error::StringError(
                        "direct_h2: PING frame with non-zero stream id".to_owned(),
                    ));
                }
                if (flags & FLAG_ACK) == 0 {
                    if payload_end - payload_start != 8 {
                        self.closed = true;
                        return Err(Error::StringError(
                            "direct_h2: invalid PING payload length".to_owned(),
                        ));
                    }
                    let mut pong = [0u8; 17];
                    pong[2] = 8;
                    pong[3] = FRAME_PING;
                    pong[4] = FLAG_ACK;
                    pong[9..17].copy_from_slice(&self.recv_buf[payload_start..payload_end]);
                    self.write_all_with_timeout(&pong, initial_timeout)?;
                }
                Ok(())
            }
            FRAME_WINDOW_UPDATE => {
                if payload_end - payload_start != 4 {
                    self.closed = true;
                    return Err(Error::StringError(
                        "direct_h2: invalid WINDOW_UPDATE length".to_owned(),
                    ));
                }
                let inc = u32::from_be_bytes([
                    self.recv_buf[payload_start],
                    self.recv_buf[payload_start + 1],
                    self.recv_buf[payload_start + 2],
                    self.recv_buf[payload_start + 3],
                ]) & 0x7fff_ffff;
                if inc == 0 {
                    self.closed = true;
                    return Err(Error::StringError(
                        "direct_h2: zero WINDOW_UPDATE increment".to_owned(),
                    ));
                }
                if stream_id == 0 {
                    let updated = self.send_conn_window + i64::from(inc);
                    if updated > MAX_H2_WINDOW {
                        self.closed = true;
                        return Err(Error::StringError(
                            "direct_h2: flow control error: connection send window overflow"
                                .to_owned(),
                        ));
                    }
                    self.send_conn_window = updated;
                } else if stream_id == STREAM_ID {
                    let updated = self.send_stream_window + i64::from(inc);
                    if updated > MAX_H2_WINDOW {
                        self.closed = true;
                        return Err(Error::StringError(
                            "direct_h2: flow control error: stream send window overflow".to_owned(),
                        ));
                    }
                    self.send_stream_window = updated;
                }
                Ok(())
            }
            FRAME_HEADERS => {
                let mut hpack_block = Vec::new();
                if stream_id == STREAM_ID {
                    let first_fragment = Self::strip_headers_prefix(
                        &self.recv_buf[payload_start..payload_end],
                        flags,
                    )
                    .inspect_err(|_| self.closed = true)?;
                    if first_fragment.len() <= MAX_TRAILER_BLOCK_SIZE {
                        hpack_block.extend_from_slice(first_fragment);
                    }
                }
                let mut cur_flags = flags;
                while (cur_flags & FLAG_END_HEADERS) == 0 {
                    self.ensure_recv_bytes(9, deadline, initial_timeout, cancel)?;
                    let h = &self.recv_buf[self.recv_pos..self.recv_pos + 9];
                    let clen = ((h[0] as usize) << 16) | ((h[1] as usize) << 8) | (h[2] as usize);
                    let ctype = h[3];
                    cur_flags = h[4];
                    let csid = u32::from_be_bytes([h[5], h[6], h[7], h[8]]) & 0x7fff_ffff;
                    if ctype != FRAME_CONTINUATION || clen > MAX_H2_FRAME_SIZE || csid != stream_id
                    {
                        self.closed = true;
                        return Err(Error::StringError(
                            "direct_h2: invalid CONTINUATION frame".to_owned(),
                        ));
                    }
                    self.ensure_recv_bytes(9 + clen, deadline, initial_timeout, cancel)?;
                    if stream_id == STREAM_ID
                        && hpack_block.len() + clen <= MAX_TRAILER_BLOCK_SIZE
                    {
                        hpack_block.extend_from_slice(
                            &self.recv_buf[self.recv_pos + 9..self.recv_pos + 9 + clen],
                        );
                    }
                    self.recv_pos += 9 + clen;
                }
                if stream_id == STREAM_ID {
                    let status = decode_grpc_trailers_status(&hpack_block, &mut self.hpack_dyn);
                    if (flags & FLAG_END_STREAM) != 0 {
                        self.closed = true;
                        if let Some(grpc_err) = status {
                            return Err(Error::GrpcAPI(grpc_err));
                        }
                        return Err(Error::StringError(
                            "direct_h2: server ended gRPC stream with trailers".to_owned(),
                        ));
                    }
                }
                Ok(())
            }
            FRAME_RST_STREAM => {
                let err_code = if payload_end - payload_start >= 4 {
                    u32::from_be_bytes([
                        self.recv_buf[payload_start],
                        self.recv_buf[payload_start + 1],
                        self.recv_buf[payload_start + 2],
                        self.recv_buf[payload_start + 3],
                    ])
                } else {
                    0
                };
                if stream_id == STREAM_ID {
                    self.closed = true;
                    return Err(Error::StringError(format!(
                        "direct_h2: server sent RST_STREAM (code={err_code})"
                    )));
                }
                Ok(())
            }
            FRAME_GOAWAY => {
                let (last_stream_id, err_code) = if payload_end - payload_start >= 8 {
                    let lsid = u32::from_be_bytes([
                        self.recv_buf[payload_start],
                        self.recv_buf[payload_start + 1],
                        self.recv_buf[payload_start + 2],
                        self.recv_buf[payload_start + 3],
                    ]) & 0x7fff_ffff;
                    let code = u32::from_be_bytes([
                        self.recv_buf[payload_start + 4],
                        self.recv_buf[payload_start + 5],
                        self.recv_buf[payload_start + 6],
                        self.recv_buf[payload_start + 7],
                    ]);
                    (lsid, code)
                } else {
                    (u32::MAX, 0)
                };
                if last_stream_id < STREAM_ID {
                    self.goaway_before_stream = true;
                }
                self.closed = true;
                Err(Error::StringError(format!(
                    "direct_h2: server sent GOAWAY (last_stream_id={last_stream_id}, code={err_code})"
                )))
            }
            FRAME_PRIORITY | _ => Ok(()),
        }
    }

    /// Receive and decode the next gRPC message from stream 1.
    pub(crate) fn recv_message<M: Message + Default>(&mut self, timeout: Duration) -> Result<M> {
        self.recv_message_cancellable(timeout, None)
    }

    pub(crate) fn recv_message_cancellable<M: Message + Default>(
        &mut self,
        timeout: Duration,
        cancel: Option<&dyn Fn() -> bool>,
    ) -> Result<M> {
        if let Some(msg) = self.try_decode_from_accum()? {
            return Ok(msg);
        }
        if self.closed {
            return Err(Error::StringError(
                "direct_h2: stream already closed".to_owned(),
            ));
        }
        let deadline = deadline_after(timeout);
        loop {
            self.ensure_recv_bytes(9, deadline, timeout, cancel)?;
            let header = &self.recv_buf[self.recv_pos..self.recv_pos + 9];
            let payload_len =
                ((header[0] as usize) << 16) | ((header[1] as usize) << 8) | (header[2] as usize);
            let frame_type = header[3];
            let flags = header[4];
            let stream_id =
                u32::from_be_bytes([header[5], header[6], header[7], header[8]]) & 0x7fff_ffff;
            if payload_len > MAX_H2_FRAME_SIZE {
                self.closed = true;
                return Err(Error::StringError(format!(
                    "direct_h2: invalid frame length {payload_len}"
                )));
            }
            self.ensure_recv_bytes(9 + payload_len, deadline, timeout, cancel)?;
            let payload_start = self.recv_pos + 9;
            let payload_end = payload_start + payload_len;
            self.recv_pos = payload_end;

            if frame_type == FRAME_DATA {
                if stream_id == 0 {
                    self.closed = true;
                    return Err(Error::StringError(
                        "direct_h2: protocol error: DATA frame on stream 0".to_owned(),
                    ));
                }
                self.recv_conn_unacked = self.recv_conn_unacked.saturating_add(payload_len as u32);
                if stream_id != STREAM_ID {
                    self.maybe_flush_recv_window_updates(timeout)?;
                    continue;
                }
                let (data_start, data_end) = Self::strip_padding(
                    &self.recv_buf[payload_start..payload_end],
                    flags,
                    payload_start,
                )
                .inspect_err(|_| self.closed = true)?;
                self.recv_stream_unacked =
                    self.recv_stream_unacked.saturating_add(payload_len as u32);
                if (flags & FLAG_END_STREAM) != 0 {
                    self.closed = true;
                }

                // Zero-copy fast path: single DATA frame holds exact gRPC message.
                let data = &self.recv_buf[data_start..data_end];
                if self.grpc_accum.is_empty() && data.len() >= 5 {
                    let compressed = data[0];
                    if compressed != 0 {
                        self.closed = true;
                        return Err(Error::StringError(
                            "direct_h2: unexpected compressed gRPC response".to_owned(),
                        ));
                    }
                    let msg_len =
                        u32::from_be_bytes([data[1], data[2], data[3], data[4]]) as usize;
                    if msg_len > self.max_decoding_message_size {
                        self.closed = true;
                        return Err(Error::GrpcAPI(tonic::Status::out_of_range(format!(
                            "direct_h2: message length {msg_len} exceeds max decoding size {}",
                            self.max_decoding_message_size
                        ))));
                    }
                    let total = 5 + msg_len;
                    if data.len() >= total {
                        let decoded = M::decode(&data[5..total]).map_err(|err| {
                            self.closed = true;
                            Error::StringError(format!("direct_h2: decode error: {err}"))
                        })?;
                        if data.len() > total {
                            self.grpc_accum.extend_from_slice(&data[total..]);
                        }
                        if self.recv_pos == self.recv_len {
                            self.recv_len = 0;
                            self.recv_pos = 0;
                        }
                        self.maybe_flush_recv_window_updates(timeout)?;
                        return Ok(decoded);
                    }
                }

                // Multi-frame path: accumulate until full gRPC message arrives.
                // Preserve pre-allocated `recv_buf` capacity and reset `recv_len` / `recv_pos`
                // consistently whenever all currently buffered socket bytes are consumed.
                self.grpc_accum.extend_from_slice(data);
                if self.recv_pos == self.recv_len {
                    self.recv_len = 0;
                    self.recv_pos = 0;
                }
                self.maybe_flush_recv_window_updates(timeout)?;
                if let Some(decoded) = self.try_decode_from_accum()? {
                    return Ok(decoded);
                }
                if self.closed {
                    return Err(Error::StringError(
                        "direct_h2: stream closed before full message received".to_owned(),
                    ));
                }
                continue;
            }

            self.handle_non_data_frame(
                frame_type,
                flags,
                stream_id,
                payload_start,
                payload_end,
                deadline,
                timeout,
                cancel,
            )?;
            if self.recv_pos == self.recv_len {
                self.recv_len = 0;
                self.recv_pos = 0;
            }
        }
    }
}

/// Direct synchronous TiKV `/tikvpb.Tikv/BatchCommands` client over a dedicated h2c socket.
pub(crate) struct DirectBatchClient {
    stream: DirectH2Stream,
    next_request_id: u64,
    address: String,
}

impl DirectBatchClient {
    pub(crate) fn connect(
        address: &str,
        dial_timeout: Duration,
        max_decoding_message_size: usize,
    ) -> Result<Self> {
        let stream = DirectH2Stream::connect(
            address,
            "/tikvpb.Tikv/BatchCommands",
            &[("tikv-batch-conn-index", "0")],
            dial_timeout,
            max_decoding_message_size,
        )?;
        Ok(Self {
            stream,
            next_request_id: 1,
            address: address.to_owned(),
        })
    }

    pub(crate) fn address(&self) -> &str {
        &self.address
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.stream.is_closed()
    }

    /// Sends one command inside a `BatchCommandsRequest` and waits synchronously for its response.
    pub(crate) fn call_one(
        &mut self,
        cmd: tikvpb::batch_commands_request::request::Cmd,
        timeout: Duration,
    ) -> Result<(
        tikvpb::batch_commands_response::response::Cmd,
        Option<kvrpcpb::HealthFeedback>,
    )> {
        self.call_one_cancellable(cmd, timeout, None)
    }

    pub(crate) fn call_one_cancellable(
        &mut self,
        cmd: tikvpb::batch_commands_request::request::Cmd,
        timeout: Duration,
        cancel: Option<&dyn Fn() -> bool>,
    ) -> Result<(
        tikvpb::batch_commands_response::response::Cmd,
        Option<kvrpcpb::HealthFeedback>,
    )> {
        self.call_one_tracked_cancellable(cmd, timeout, cancel)
            .map_err(DirectCallError::into_error)
    }

    pub(crate) fn call_one_tracked_cancellable(
        &mut self,
        cmd: tikvpb::batch_commands_request::request::Cmd,
        timeout: Duration,
        cancel: Option<&dyn Fn() -> bool>,
    ) -> std::result::Result<
        (
            tikvpb::batch_commands_response::response::Cmd,
            Option<kvrpcpb::HealthFeedback>,
        ),
        DirectCallError,
    > {
        self.call_one_recoverable_cancellable(cmd, timeout, cancel)
            .map(|(_req_cmd, resp_cmd, feedback)| (resp_cmd, feedback))
            .map_err(|(err, _req_cmd)| err)
    }

    /// Sends one command and returns `(sent_cmd, resp_cmd, feedback)` on success
    /// or `(err, sent_cmd)` on failure without cloning the request payload.
    pub(crate) fn call_one_recoverable_cancellable(
        &mut self,
        cmd: tikvpb::batch_commands_request::request::Cmd,
        timeout: Duration,
        cancel: Option<&dyn Fn() -> bool>,
    ) -> std::result::Result<
        (
            tikvpb::batch_commands_request::request::Cmd,
            tikvpb::batch_commands_response::response::Cmd,
            Option<kvrpcpb::HealthFeedback>,
        ),
        (
            DirectCallError,
            tikvpb::batch_commands_request::request::Cmd,
        ),
    > {
        if cancel.is_some_and(|c| c()) {
            return Err((DirectCallError::BeforeSend(Error::ContextCanceled), cmd));
        }
        let id = self.next_request_id;
        self.next_request_id = self.next_request_id.wrapping_add(1).max(1);
        let mut req = tikvpb::BatchCommandsRequest {
            requests: vec![tikvpb::batch_commands_request::Request { cmd: Some(cmd) }],
            request_ids: vec![id],
            client_send_time_ns: 0,
        };
        // Idempotent single-request read path (Get / Cop): never escalates to
        // UndeterminedError, so skip the pre-send non-blocking fcntl probe.
        let send_res = self.stream.send_message_no_probe(&req, timeout);
        let orig_cmd = req
            .requests
            .pop()
            .and_then(|r| r.cmd)
            .expect("single request command present");
        if let Err(err) = send_res {
            return Err((err, orig_cmd));
        }
        let deadline = deadline_after(timeout);
        let mut last_feedback = None;
        let mut first_iter = true;
        loop {
            let rem = if first_iter {
                first_iter = false;
                timeout
            } else {
                if cancel.is_some_and(|c| c()) {
                    self.stream.closed = true;
                    return Err((
                        DirectCallError::AfterSend(Error::ContextCanceled),
                        orig_cmd,
                    ));
                }
                let r = deadline.saturating_duration_since(Instant::now());
                if r.is_zero() {
                    self.stream.closed = true;
                    return Err((
                        DirectCallError::AfterSend(Error::GrpcAPI(
                            tonic::Status::deadline_exceeded(
                                "direct_h2 BatchCommands call_one timed out",
                            ),
                        )),
                        orig_cmd,
                    ));
                }
                r
            };
            let resp: tikvpb::BatchCommandsResponse =
                match self.stream.recv_message_cancellable(rem, cancel) {
                    Ok(resp) => resp,
                    Err(err) => return Err((DirectCallError::AfterSend(err), orig_cmd)),
                };
            if resp.health_feedback.is_some() {
                last_feedback = resp.health_feedback;
            }
            if resp.request_ids.is_empty() && resp.responses.is_empty() {
                continue;
            }
            if resp.request_ids.len() != resp.responses.len() {
                self.stream.closed = true;
                return Err((
                    DirectCallError::AfterSend(Error::StringError(format!(
                        "direct_h2: mismatched BatchCommandsResponse ids={} responses={}",
                        resp.request_ids.len(),
                        resp.responses.len()
                    ))),
                    orig_cmd,
                ));
            }
            for (rid, r) in resp.request_ids.into_iter().zip(resp.responses.into_iter()) {
                if rid == id {
                    let Some(resp_cmd) = r.cmd else {
                        self.stream.closed = true;
                        return Err((
                            DirectCallError::AfterSend(Error::StringError(
                                "direct_h2: empty BatchCommandsResponse cmd".to_owned(),
                            )),
                            orig_cmd,
                        ));
                    };
                    return Ok((orig_cmd, resp_cmd, last_feedback));
                }
            }
        }
    }

    /// Sends `cmds` pipelined inside ONE `BatchCommandsRequest` (single TCP write) and
    /// collects all matching responses in input order, accurately distinguishing pre-write
    /// failures (`BeforeSend`) from post-write failures (`AfterSend`).
    pub(crate) fn call_batch_tracked(
        &mut self,
        cmds: Vec<tikvpb::batch_commands_request::request::Cmd>,
        timeout: Duration,
    ) -> std::result::Result<
        (
            Vec<tikvpb::batch_commands_response::response::Cmd>,
            Option<kvrpcpb::HealthFeedback>,
        ),
        DirectCallError,
    > {
        let count = cmds.len();
        if count == 0 {
            return Ok((Vec::new(), None));
        }
        let mut requests = Vec::with_capacity(count);
        let mut request_ids = Vec::with_capacity(count);
        let first_id = self.next_request_id;
        for cmd in cmds {
            let id = self.next_request_id;
            self.next_request_id = self.next_request_id.wrapping_add(1).max(1);
            requests.push(tikvpb::batch_commands_request::Request { cmd: Some(cmd) });
            request_ids.push(id);
        }
        let req = tikvpb::BatchCommandsRequest {
            requests,
            request_ids: request_ids.clone(),
            client_send_time_ns: 0,
        };
        self.stream.send_message_tracked(&req, timeout)?;

        let mut results: Vec<Option<tikvpb::batch_commands_response::response::Cmd>> =
            (0..count).map(|_| None).collect();
        let mut remaining = count;
        let mut last_feedback = None;
        let deadline = deadline_after(timeout);
        let mut first_iter = true;
        while remaining > 0 {
            let rem = if first_iter {
                first_iter = false;
                timeout
            } else {
                let r = deadline.saturating_duration_since(Instant::now());
                if r.is_zero() {
                    self.stream.closed = true;
                    return Err(DirectCallError::AfterSend(Error::GrpcAPI(
                        tonic::Status::deadline_exceeded(
                            "direct_h2 BatchCommands call_batch timed out",
                        ),
                    )));
                }
                r
            };
            let resp: tikvpb::BatchCommandsResponse =
                self.stream.recv_message(rem).map_err(|err| {
                    if self.stream.goaway_before_stream {
                        DirectCallError::BeforeSend(err)
                    } else {
                        DirectCallError::AfterSend(err)
                    }
                })?;
            if resp.health_feedback.is_some() {
                last_feedback = resp.health_feedback;
            }
            if resp.request_ids.len() != resp.responses.len() {
                self.stream.closed = true;
                return Err(DirectCallError::AfterSend(Error::StringError(format!(
                    "direct_h2: mismatched BatchCommandsResponse ids={} responses={}",
                    resp.request_ids.len(),
                    resp.responses.len()
                ))));
            }
            for (rid, r) in resp.request_ids.into_iter().zip(resp.responses.into_iter()) {
                let slot = if rid >= first_id {
                    let offset = (rid - first_id) as usize;
                    if offset < count && request_ids[offset] == rid {
                        Some(offset)
                    } else {
                        request_ids.iter().position(|&x| x == rid)
                    }
                } else {
                    request_ids.iter().position(|&x| x == rid)
                };
                if let Some(idx) = slot {
                    if results[idx].is_none() {
                        let cmd = r.cmd.ok_or_else(|| {
                            self.stream.closed = true;
                            DirectCallError::AfterSend(Error::StringError(
                                "direct_h2: empty BatchCommandsResponse cmd".to_owned(),
                            ))
                        })?;
                        results[idx] = Some(cmd);
                        remaining -= 1;
                    }
                }
            }
        }
        let out = results
            .into_iter()
            .map(|opt| opt.expect("all batch slots populated"))
            .collect();
        Ok((out, last_feedback))
    }

    /// Sends `cmds` pipelined inside ONE `BatchCommandsRequest` (single TCP write) and
    /// collects all matching responses in input order.
    #[allow(dead_code)]
    pub(crate) fn call_batch(
        &mut self,
        cmds: Vec<tikvpb::batch_commands_request::request::Cmd>,
        timeout: Duration,
    ) -> Result<(
        Vec<tikvpb::batch_commands_response::response::Cmd>,
        Option<kvrpcpb::HealthFeedback>,
    )> {
        self.call_batch_tracked(cmds, timeout)
            .map_err(DirectCallError::into_error)
    }

    /// Sends any `Request` supported by `BatchCommandRequest::from_store_request`,
    /// polling `cancel` during socket waits and classifying pre-write vs post-write errors.
    pub(crate) fn call_any_tracked_cancellable(
        &mut self,
        request: &dyn Request,
        timeout: Duration,
        cancel: Option<&dyn Fn() -> bool>,
    ) -> std::result::Result<(Box<dyn Any>, Option<kvrpcpb::HealthFeedback>), DirectCallError> {
        let batch_req = BatchCommandRequest::from_store_request(request).ok_or_else(|| {
            DirectCallError::BeforeSend(Error::StringError(format!(
                "direct_h2: request `{}` is not batchable",
                request.label()
            )))
        })?;
        let proto = batch_req.into_proto();
        let cmd = proto.cmd.ok_or_else(|| {
            DirectCallError::BeforeSend(Error::StringError(
                "direct_h2: empty batch command proto".to_owned(),
            ))
        })?;
        let (resp_cmd, feedback) = self.call_one_tracked_cancellable(cmd, timeout, cancel)?;
        let typed = BatchCommandResponse::from_proto(tikvpb::batch_commands_response::Response {
            cmd: Some(resp_cmd),
        })
        .map_err(DirectCallError::AfterSend)?;
        Ok((typed.into_any() as Box<dyn Any>, feedback))
    }
}

const MAX_STASHED_TSO: usize = 8;

/// Lock-minimal cross-thread abandoned-sequence queue shared between a
/// connection thread's [`DirectTsoClient`] and any [`DirectTsoPending`] handle
/// moved across threads before drop. Same-thread drops never touch this queue.
#[derive(Default)]
pub(crate) struct CrossThreadAbandonedTso {
    has_items: std::sync::atomic::AtomicBool,
    seqs: std::sync::Mutex<Vec<u64>>,
}

impl CrossThreadAbandonedTso {
    pub(crate) fn push(&self, seq: u64) {
        self.seqs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(seq);
        self.has_items
            .store(true, std::sync::atomic::Ordering::Release);
    }
}

/// Direct synchronous/pipelined PD `/pdpb.PD/Tso` client over a dedicated h2c socket.
pub(crate) struct DirectTsoClient {
    stream: DirectH2Stream,
    address: String,
    cluster_id: u64,
    next_send_seq: u64,
    next_recv_seq: u64,
    stashed: VecDeque<(u64, pdpb::Timestamp)>,
    abandoned: Vec<u64>,
    cross_thread_abandoned: std::sync::Arc<CrossThreadAbandonedTso>,
    last_ts: u64,
}

impl DirectTsoClient {
    pub(crate) fn connect(
        address: &str,
        cluster_id: u64,
        dial_timeout: Duration,
    ) -> Result<Self> {
        let stream = DirectH2Stream::connect(
            address,
            "/pdpb.PD/Tso",
            &[],
            dial_timeout,
            4 * 1024 * 1024,
        )?;
        Ok(Self {
            stream,
            address: address.to_owned(),
            cluster_id,
            next_send_seq: 1,
            next_recv_seq: 1,
            stashed: VecDeque::new(),
            abandoned: Vec::new(),
            cross_thread_abandoned: std::sync::Arc::new(CrossThreadAbandonedTso::default()),
            last_ts: 0,
        })
    }

    pub(crate) fn cross_thread_abandoned(&self) -> std::sync::Arc<CrossThreadAbandonedTso> {
        std::sync::Arc::clone(&self.cross_thread_abandoned)
    }

    fn drain_cross_thread_abandoned(&mut self) {
        if !self
            .cross_thread_abandoned
            .has_items
            .swap(false, std::sync::atomic::Ordering::AcqRel)
        {
            return;
        }
        let drained = {
            let mut guard = self
                .cross_thread_abandoned
                .seqs
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            std::mem::take(&mut *guard)
        };
        for seq in drained {
            self.abandon_seq(seq);
        }
    }

    pub(crate) fn address(&self) -> &str {
        &self.address
    }

    pub(crate) fn cluster_id(&self) -> u64 {
        self.cluster_id
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.stream.is_closed()
    }

    /// Writes a 1-timestamp `TsoRequest` onto the socket immediately without waiting
    /// for PD's reply, returning the sequence number for [`Self::recv_for_seq`].
    pub(crate) fn send_request(&mut self, timeout: Duration) -> Result<u64> {
        let req = pdpb::TsoRequest {
            header: Some(pdpb::RequestHeader {
                cluster_id: self.cluster_id,
                ..Default::default()
            }),
            count: 1,
            dc_location: String::new(),
        };
        self.stream.send_message(&req, timeout)?;
        let seq = self.next_send_seq;
        self.next_send_seq += 1;
        Ok(seq)
    }

    /// Marks an in-flight pipelined sequence as abandoned so its response will be
    /// discarded without stashing when subsequent responses arrive.
    pub(crate) fn abandon_seq(&mut self, seq: u64) {
        if let Some(pos) = self.stashed.iter().position(|(s, _)| *s == seq) {
            self.stashed.remove(pos);
            return;
        }
        if seq >= self.next_recv_seq {
            if self.abandoned.len() < 64 {
                self.abandoned.push(seq);
            } else {
                // Force reconnect rather than forgetting abandoned sequence IDs
                // and mistaking their replies for live stashed timestamps.
                self.stream.closed = true;
            }
        }
    }

    fn read_one_timestamp(&mut self, timeout: Duration) -> Result<pdpb::Timestamp> {
        let resp: pdpb::TsoResponse = self.stream.recv_message(timeout)?;
        if let Some(header) = resp.header.as_ref() {
            if let Some(err) = header.error.as_ref() {
                self.stream.closed = true;
                return Err(Error::StringError(format!(
                    "direct_h2: PD Tso error: {}",
                    err.message
                )));
            }
            if self.cluster_id != 0 && header.cluster_id != 0 && header.cluster_id != self.cluster_id
            {
                self.stream.closed = true;
                return Err(Error::StringError(format!(
                    "direct_h2: PD Tso cluster_id mismatch: expected {}, got {}",
                    self.cluster_id, header.cluster_id
                )));
            }
        }
        if resp.count != 1 {
            self.stream.closed = true;
            return Err(Error::StringError(format!(
                "direct_h2: PD Tso returned invalid count {}",
                resp.count
            )));
        }
        let ts = resp.timestamp.ok_or_else(|| {
            self.stream.closed = true;
            Error::StringError("direct_h2: PD Tso returned empty timestamp".to_owned())
        })?;
        let composed = crate::oracle::compose_ts(ts.physical, ts.logical);
        if composed == 0 || composed <= self.last_ts {
            self.stream.closed = true;
            return Err(Error::StringError(format!(
                "direct_h2: non-monotonic TSO timestamp {} <= {}",
                composed, self.last_ts
            )));
        }
        self.last_ts = composed;
        Ok(ts)
    }

    /// Receives the exact timestamp corresponding to `seq`, draining any earlier
    /// abandoned responses and stashing any earlier still-live pipelined responses.
    pub(crate) fn recv_for_seq(&mut self, seq: u64, timeout: Duration) -> Result<pdpb::Timestamp> {
        self.drain_cross_thread_abandoned();
        if self.stream.closed {
            return Err(Error::StringError("direct_h2: PD Tso stream closed".to_owned()));
        }
        if let Some(pos) = self.stashed.iter().position(|(s, _)| *s == seq) {
            return Ok(self.stashed.remove(pos).unwrap().1);
        }
        if seq < self.next_recv_seq || seq >= self.next_send_seq {
            return Err(Error::StringError(format!(
                "direct_h2: invalid TSO sequence {seq} (recv={}, send={})",
                self.next_recv_seq, self.next_send_seq
            )));
        }
        let deadline = deadline_after(timeout);
        while self.next_recv_seq <= seq {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                self.stream.closed = true;
                return Err(Error::GrpcAPI(tonic::Status::deadline_exceeded(
                    "direct_h2 PD Tso timed out",
                )));
            }
            let ts = self.read_one_timestamp(rem)?;
            let cur = self.next_recv_seq;
            self.next_recv_seq += 1;
            if cur == seq {
                return Ok(ts);
            }
            if let Some(pos) = self.abandoned.iter().position(|&s| s == cur) {
                self.abandoned.swap_remove(pos);
                continue;
            }
            if self.stashed.len() >= MAX_STASHED_TSO {
                self.stream.closed = true;
                return Err(Error::StringError(
                    "direct_h2: too many unconsumed pipelined TSO responses".to_owned(),
                ));
            }
            self.stashed.push_back((cur, ts));
        }
        unreachable!("loop terminates when cur == seq")
    }

    /// Synchronous single-call TSO fetch.
    #[allow(dead_code)]
    pub(crate) fn get_ts(&mut self, timeout: Duration) -> Result<pdpb::Timestamp> {
        let seq = self.send_request(timeout)?;
        self.recv_for_seq(seq, timeout)
    }
}

const DIRECT_COMMIT_QUEUE_CAP: usize = 4096;
const DIRECT_COMMIT_MAX_BATCH: usize = 24;
const DIRECT_COMMIT_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Background secondary / async-commit `CommitRequest` batch for one store.
pub(crate) struct DirectCommitTask {
    pub(crate) address: String,
    pub(crate) store_id: u64,
    pub(crate) store_rpc: super::KvRpcClient,
    pub(crate) request_source: String,
    pub(crate) max_decoding_message_size: usize,
    pub(crate) timeout: Duration,
    pub(crate) requests: Vec<kvrpcpb::CommitRequest>,
    pub(crate) on_fallback: Option<Box<dyn FnOnce(Vec<kvrpcpb::CommitRequest>) + Send + 'static>>,
}

/// Per-store on-demand coalescing worker for background `Commit` RPCs (P1-4 fix):
/// - Isolates each store address onto its own bounded channel + persistent `h2c`
///   stream so a slow/unreachable store never causes Head-of-Line blocking for
///   healthy stores.
/// - Exits idle worker threads (and closes their TCP sockets) after 60s of
///   inactivity under write-locked empty-queue verification so removed/scaled-in
///   stores never leak file descriptors and zero tasks can be lost on race.
/// - Records `CommandType::Commit` store RPC metrics and health feedback.
pub(crate) struct DirectCommitWorker {
    workers: StdRwLock<HashMap<String, mpsc::SyncSender<DirectCommitTask>>>,
}

impl DirectCommitWorker {
    pub(crate) fn global() -> &'static Self {
        static GLOBAL: OnceLock<DirectCommitWorker> = OnceLock::new();
        GLOBAL.get_or_init(|| Self {
            workers: StdRwLock::new(HashMap::new()),
        })
    }

    /// Non-blocking enqueue onto the target store's dedicated worker.
    /// Returns `Err(task)` if the store's queue is full or thread creation fails.
    pub(crate) fn try_submit(
        &self,
        mut task: DirectCommitTask,
    ) -> std::result::Result<(), DirectCommitTask> {
        {
            let guard = self
                .workers
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(tx) = guard.get(&task.address) {
                match tx.try_send(task) {
                    Ok(()) => return Ok(()),
                    Err(mpsc::TrySendError::Full(t)) => return Err(t),
                    Err(mpsc::TrySendError::Disconnected(t)) => task = t,
                }
            }
        }

        let mut guard = self
            .workers
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(tx) = guard.get(&task.address) {
            match tx.try_send(task) {
                Ok(()) => return Ok(()),
                Err(mpsc::TrySendError::Full(t)) => return Err(t),
                Err(mpsc::TrySendError::Disconnected(t)) => {
                    guard.remove(&t.address);
                    task = t;
                }
            }
        }

        let addr = task.address.clone();
        let (tx, rx) = mpsc::sync_channel::<DirectCommitTask>(DIRECT_COMMIT_QUEUE_CAP);
        let worker_addr = addr.clone();
        match std::thread::Builder::new()
            .name("tikv-direct-commit".to_owned())
            .spawn(move || Self::run_store_loop(worker_addr, rx))
        {
            Ok(_) => {
                if let Err(mpsc::TrySendError::Full(t) | mpsc::TrySendError::Disconnected(t)) =
                    tx.try_send(task)
                {
                    return Err(t);
                }
                guard.insert(addr, tx);
                Ok(())
            }
            Err(_) => Err(task),
        }
    }

    fn run_store_loop(address: String, rx: mpsc::Receiver<DirectCommitTask>) {
        let mut client: Option<DirectBatchClient> = None;
        let mut batch: Vec<DirectCommitTask> = Vec::with_capacity(DIRECT_COMMIT_MAX_BATCH);

        loop {
            let first = match rx.recv_timeout(DIRECT_COMMIT_IDLE_TIMEOUT) {
                Ok(task) => task,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    let mut guard = Self::global()
                        .workers
                        .write()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    match rx.try_recv() {
                        Ok(task) => {
                            drop(guard);
                            task
                        }
                        Err(_) => {
                            guard.remove(&address);
                            break;
                        }
                    }
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            };

            batch.clear();
            batch.push(first);
            while batch.len() < DIRECT_COMMIT_MAX_BATCH {
                match rx.try_recv() {
                    Ok(t) => batch.push(t),
                    Err(_) => break,
                }
            }
            Self::process_store_batch(&address, &mut client, &mut batch);
        }
    }

    fn process_store_batch(
        address: &str,
        client: &mut Option<DirectBatchClient>,
        batch: &mut Vec<DirectCommitTask>,
    ) {
        let mut total_reqs = 0usize;
        let mut max_decode = DEFAULT_MAX_DECODING_MESSAGE_SIZE;
        let mut max_timeout = Duration::ZERO;
        for task in batch.iter() {
            total_reqs += task.requests.len();
            if task.max_decoding_message_size > 0 {
                max_decode = max_decode.max(task.max_decoding_message_size);
            }
            max_timeout = max_timeout.max(task.timeout);
        }
        if max_timeout.is_zero() {
            max_timeout = Duration::from_secs(20);
        }
        if total_reqs == 0 {
            batch.clear();
            return;
        }

        if client.as_ref().is_none_or(DirectBatchClient::is_closed) {
            *client = None;
            match DirectBatchClient::connect(address, Duration::from_secs(5), max_decode) {
                Ok(c) => *client = Some(c),
                Err(_) => {
                    for mut task in batch.drain(..) {
                        if let Some(cb) = task.on_fallback.take() {
                            cb(task.requests);
                        }
                    }
                    return;
                }
            }
        }

        let mut cmds = Vec::with_capacity(total_reqs);
        let mut task_ranges: Vec<(usize, usize)> = Vec::with_capacity(batch.len());
        for task in batch.iter() {
            let start = cmds.len();
            for req in &task.requests {
                cmds.push(tikvpb::batch_commands_request::request::Cmd::Commit(
                    req.clone(),
                ));
            }
            task_ranges.push((start, cmds.len()));
        }

        let started = Instant::now();
        let res = client
            .as_mut()
            .expect("connected above")
            .call_batch_tracked(cmds, max_timeout);
        let elapsed = started.elapsed();

        match res {
            Ok((responses, feedback)) => {
                if let Some(first_task) = batch.first() {
                    first_task
                        .store_rpc
                        .notify_health_feedback(feedback.as_ref());
                }
                let mut resp_slots: Vec<Option<tikvpb::batch_commands_response::response::Cmd>> =
                    responses.into_iter().map(Some).collect();
                for (mut task, (start, end)) in batch.drain(..).zip(task_ranges) {
                    let mut failed_reqs = Vec::new();
                    for (offset, req) in (start..end).zip(task.requests.into_iter()) {
                        match resp_slots.get_mut(offset).and_then(Option::take) {
                            Some(tikvpb::batch_commands_response::response::Cmd::Commit(cresp)) => {
                                task.store_rpc.observe_direct_fields(
                                    task.store_id,
                                    Some(crate::store::CommandType::Commit),
                                    false,
                                    &task.request_source,
                                    cresp.exec_details_v2.as_deref(),
                                    elapsed,
                                );
                                if cresp.region_error.is_some() || cresp.error.is_some() {
                                    failed_reqs.push(req);
                                }
                            }
                            _ => {
                                task.store_rpc.observe_direct_fields(
                                    task.store_id,
                                    Some(crate::store::CommandType::Commit),
                                    false,
                                    &task.request_source,
                                    None,
                                    elapsed,
                                );
                                failed_reqs.push(req);
                            }
                        }
                    }
                    if !failed_reqs.is_empty() {
                        if let Some(cb) = task.on_fallback.take() {
                            cb(failed_reqs);
                        }
                    }
                }
            }
            Err(_) => {
                *client = None;
                for mut task in batch.drain(..) {
                    task.store_rpc.observe_direct_fields(
                        task.store_id,
                        Some(crate::store::CommandType::Commit),
                        false,
                        &task.request_source,
                        None,
                        elapsed,
                    );
                    if let Some(cb) = task.on_fallback.take() {
                        cb(task.requests);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener as StdTcpListener;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Arc;
    use tokio::net::TcpListener;
    use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};

    #[test]
    fn direct_batch_client_single_batch_and_large_payloads() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (mut server, _) = rt
            .block_on(crate::store::mockserver::start_mock_tikv_service())
            .unwrap();
        let large_value = vec![0xABu8; 200 * 1024];
        let large_for_server = large_value.clone();
        server.set_batch_commands_handler(Some(Arc::new(move |request| {
            use tikvpb::batch_commands_request::request::Cmd as In;
            use tikvpb::batch_commands_response::response::Cmd as Out;
            let responses = request
                .requests
                .iter()
                .map(|r| {
                    let cmd = match r.cmd.as_ref().unwrap() {
                        In::Get(g) => {
                            let val = if g.key == b"large" {
                                large_for_server.clone()
                            } else {
                                let mut out = b"val:".to_vec();
                                out.extend_from_slice(&g.key);
                                out
                            };
                            Out::Get(kvrpcpb::GetResponse {
                                value: val,
                                ..Default::default()
                            })
                        }
                        In::Prewrite(p) => Out::Prewrite(kvrpcpb::PrewriteResponse {
                            one_pc_commit_ts: p.start_version + 1,
                            ..Default::default()
                        }),
                        In::Commit(_) => Out::Commit(kvrpcpb::CommitResponse::default()),
                        _ => panic!("unexpected cmd"),
                    };
                    tikvpb::batch_commands_response::Response { cmd: Some(cmd) }
                })
                .collect();
            Ok(tikvpb::BatchCommandsResponse {
                request_ids: request.request_ids,
                responses,
                health_feedback: Some(kvrpcpb::HealthFeedback {
                    store_id: 7,
                    feedback_seq_no: 42,
                    slow_score: 1,
                    ..Default::default()
                }),
                ..Default::default()
            })
        })));
        let addr = server.addr().unwrap().to_string();
        let mut client =
            DirectBatchClient::connect(&addr, Duration::from_secs(5), 4 * 1024 * 1024).unwrap();

        let (resp, fb) = client
            .call_one(
                tikvpb::batch_commands_request::request::Cmd::Get(kvrpcpb::GetRequest {
                    key: b"hello".to_vec(),
                    version: 10,
                    ..Default::default()
                }),
                Duration::from_secs(5),
            )
            .unwrap();
        match resp {
            tikvpb::batch_commands_response::response::Cmd::Get(r) => {
                assert_eq!(r.value, b"val:hello");
            }
            other => panic!("unexpected {other:?}"),
        }
        assert_eq!(fb.unwrap().feedback_seq_no, 42);

        let (batch_resps, _) = client
            .call_batch(
                vec![
                    tikvpb::batch_commands_request::request::Cmd::Get(kvrpcpb::GetRequest {
                        key: b"k1".to_vec(),
                        ..Default::default()
                    }),
                    tikvpb::batch_commands_request::request::Cmd::Prewrite(
                        kvrpcpb::PrewriteRequest {
                            start_version: 100,
                            ..Default::default()
                        },
                    ),
                    tikvpb::batch_commands_request::request::Cmd::Get(kvrpcpb::GetRequest {
                        key: b"k2".to_vec(),
                        ..Default::default()
                    }),
                    tikvpb::batch_commands_request::request::Cmd::Commit(
                        kvrpcpb::CommitRequest::default(),
                    ),
                ],
                Duration::from_secs(5),
            )
            .unwrap();
        assert_eq!(batch_resps.len(), 4);

        let (resp, _) = client
            .call_one(
                tikvpb::batch_commands_request::request::Cmd::Get(kvrpcpb::GetRequest {
                    key: b"large".to_vec(),
                    ..Default::default()
                }),
                Duration::from_secs(5),
            )
            .unwrap();
        match resp {
            tikvpb::batch_commands_response::response::Cmd::Get(r) => {
                assert_eq!(r.value, large_value);
            }
            other => panic!("unexpected {other:?}"),
        }

        let big_mutation = vec![0xCDu8; 120 * 1024];
        let (resp, _) = client
            .call_one(
                tikvpb::batch_commands_request::request::Cmd::Prewrite(kvrpcpb::PrewriteRequest {
                    start_version: 500,
                    mutations: vec![kvrpcpb::Mutation {
                        key: b"big".to_vec(),
                        value: big_mutation,
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                Duration::from_secs(5),
            )
            .unwrap();
        assert!(matches!(
            resp,
            tikvpb::batch_commands_response::response::Cmd::Prewrite(r) if r.one_pc_commit_ts == 501
        ));

        rt.block_on(server.stop()).unwrap();
    }

    /// Regression test for P0-1: multi-frame HTTP/2 DATA frames whose cumulative
    /// wire bytes land exactly on `recv_buf.len()` (`RECV_READ_CHUNK * 2 == 32768`)
    /// must not desynchronize `recv_len` / `recv_buf` or panic.
    #[test]
    fn direct_h2_multiframe_exact_recv_buf_boundary_does_not_desync() {
        let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let expected = pdpb::TsoResponse {
            header: Some(pdpb::ResponseHeader {
                cluster_id: 7,
                error: None,
            }),
            count: 1,
            timestamp: Some(pdpb::Timestamp {
                physical: 1_700_000_000_000,
                logical: 99,
                suffix_bits: 0,
            }),
        };
        let mut grpc_msg = Vec::new();
        grpc_msg.push(0u8);
        grpc_msg.extend_from_slice(&(expected.encoded_len() as u32).to_be_bytes());
        expected.encode(&mut grpc_msg).unwrap();

        // Build server wire bytes whose first frames sum to EXACTLY `RECV_READ_CHUNK * 2` (32768 B),
        // ending in the middle of a multi-frame DATA message!
        let target_boundary = RECV_READ_CHUNK * 2;
        let srv = std::thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut preface = [0u8; 64];
            let _ = sock.read(&mut preface).unwrap();

            let mut wire = Vec::new();
            // 1. Server SETTINGS (empty, 9 bytes)
            push_frame_header(&mut wire, 0, FRAME_SETTINGS, 0, 0);
            // 2. Response HEADERS `:status: 200` (0x88, 10 bytes -> total 19 bytes)
            push_frame_header(&mut wire, 1, FRAME_HEADERS, FLAG_END_HEADERS, STREAM_ID);
            wire.push(0x88);
            // 3. Two non-stream-1 / padding-sized DATA frames on stream 3 to advance `recv_pos`
            //    so our stream-1 partial DATA frame lands right on `target_boundary`!
            let partial_data_len = 5usize; // first 5 bytes of `grpc_msg` (incomplete message!)
            let filler_total = target_boundary - wire.len() - (9 + partial_data_len);
            let f1_payload = 16_000usize;
            let f2_payload = filler_total - 9 - f1_payload - 9;
            push_frame_header(&mut wire, f1_payload, FRAME_DATA, 0, 3);
            wire.resize(wire.len() + f1_payload, 0);
            push_frame_header(&mut wire, f2_payload, FRAME_DATA, 0, 3);
            wire.resize(wire.len() + f2_payload, 0);

            // 4. First partial DATA frame on STREAM_ID: `wire.len()` becomes EXACTLY 32768!
            push_frame_header(&mut wire, partial_data_len, FRAME_DATA, 0, STREAM_ID);
            wire.extend_from_slice(&grpc_msg[..partial_data_len]);
            assert_eq!(wire.len(), target_boundary);
            sock.write_all(&wire).unwrap();
            sock.flush().unwrap();
            std::thread::sleep(Duration::from_millis(20));

            // 5. Remainder of the gRPC message in a second DATA frame on STREAM_ID.
            let mut tail = Vec::new();
            let rem = &grpc_msg[partial_data_len..];
            push_frame_header(&mut tail, rem.len(), FRAME_DATA, 0, STREAM_ID);
            tail.extend_from_slice(rem);
            sock.write_all(&tail).unwrap();
            sock.flush().unwrap();
            std::thread::sleep(Duration::from_millis(50));
        });

        let mut stream = DirectH2Stream::connect(
            &format!("http://{addr}"),
            "/pdpb.PD/Tso",
            &[],
            Duration::from_secs(5),
            4 * 1024 * 1024,
        )
        .unwrap();
        let got: pdpb::TsoResponse = stream.recv_message(Duration::from_secs(5)).unwrap();
        assert_eq!(got.timestamp.unwrap().logical, 99);
        srv.join().unwrap();
    }

    /// Regression test for P1-6: pre-closed stream reports `DirectCallError::BeforeSend`
    /// (not `AfterSend`), preventing spurious `UndeterminedError` on idle socket close,
    /// and RFC 7540 window overflow > 2^31-1 is rejected.
    #[test]
    fn direct_h2_before_send_classification_and_rfc7540_window_overflow() {
        let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = std::thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut buf = [0u8; 128];
            let _ = sock.read(&mut buf);
            // Send an invalid WINDOW_UPDATE overflowing 2^31-1 (`inc = 0x7fff_ffff` on top of 65535)
            let mut bad = Vec::new();
            push_frame_header(&mut bad, 4, FRAME_WINDOW_UPDATE, 0, 0);
            bad.extend_from_slice(&0x7fff_ffffu32.to_be_bytes());
            let _ = sock.write_all(&bad);
            std::thread::sleep(Duration::from_millis(50));
        });

        let mut client =
            DirectBatchClient::connect(&addr.to_string(), Duration::from_secs(5), 1024 * 1024)
                .unwrap();
        // Receiving the overflowing WINDOW_UPDATE closes the stream with flow-control error.
        let err = client
            .call_one(
                tikvpb::batch_commands_request::request::Cmd::Get(kvrpcpb::GetRequest::default()),
                Duration::from_secs(2),
            )
            .unwrap_err();
        assert!(err.to_string().contains("flow control error"), "{err}");
        assert!(client.is_closed());

        // Subsequent `call_batch_tracked` on the already-closed client MUST return `BeforeSend`.
        let res = client.call_batch_tracked(
            vec![tikvpb::batch_commands_request::request::Cmd::Prewrite(
                kvrpcpb::PrewriteRequest::default(),
            )],
            Duration::from_secs(2),
        );
        assert!(matches!(res, Err(DirectCallError::BeforeSend(_))), "{res:?}");
        srv.join().unwrap();
    }

    struct MockTsoPd {
        logical: Arc<AtomicU64>,
        fail_unavailable: Arc<AtomicBool>,
    }

    #[tonic::async_trait]
    impl pdpb::pd_server::Pd for MockTsoPd {
        type TsoStream = ReceiverStream<std::result::Result<pdpb::TsoResponse, tonic::Status>>;
        type RegionHeartbeatStream =
            ReceiverStream<std::result::Result<pdpb::RegionHeartbeatResponse, tonic::Status>>;
        type QueryRegionStream =
            ReceiverStream<std::result::Result<pdpb::QueryRegionResponse, tonic::Status>>;
        type WatchGlobalConfigStream =
            ReceiverStream<std::result::Result<pdpb::WatchGlobalConfigResponse, tonic::Status>>;
        type WatchGCSafePointV2Stream =
            ReceiverStream<std::result::Result<pdpb::WatchGcSafePointV2Response, tonic::Status>>;
        type WatchGCStatesStream =
            ReceiverStream<std::result::Result<pdpb::WatchGcStatesResponse, tonic::Status>>;
        type SyncRegionsStream =
            ReceiverStream<std::result::Result<pdpb::SyncRegionResponse, tonic::Status>>;

        async fn tso(
            &self,
            request: tonic::Request<tonic::Streaming<pdpb::TsoRequest>>,
        ) -> std::result::Result<tonic::Response<Self::TsoStream>, tonic::Status> {
            if self.fail_unavailable.load(Ordering::Acquire) {
                return Err(tonic::Status::unavailable("pd not leader"));
            }
            let mut inbound = request.into_inner();
            let (tx, rx) = tokio::sync::mpsc::channel(64);
            let logical = Arc::clone(&self.logical);
            tokio::spawn(async move {
                while let Ok(Some(req)) = inbound.message().await {
                    let count = req.count.max(1);
                    let last_logical = logical.fetch_add(u64::from(count), Ordering::SeqCst)
                        + u64::from(count);
                    let resp = pdpb::TsoResponse {
                        header: Some(pdpb::ResponseHeader {
                            cluster_id: req.header.map_or(0, |h| h.cluster_id),
                            error: None,
                        }),
                        timestamp: Some(pdpb::Timestamp {
                            physical: 1_700_000_000_000,
                            logical: last_logical as i64,
                            suffix_bits: 0,
                        }),
                        count,
                    };
                    if tx.send(Ok(resp)).await.is_err() {
                        break;
                    }
                }
            });
            Ok(tonic::Response::new(ReceiverStream::new(rx)))
        }

        async fn get_members(&self, _: tonic::Request<pdpb::GetMembersRequest>) -> std::result::Result<tonic::Response<pdpb::GetMembersResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn bootstrap(&self, _: tonic::Request<pdpb::BootstrapRequest>) -> std::result::Result<tonic::Response<pdpb::BootstrapResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn is_bootstrapped(&self, _: tonic::Request<pdpb::IsBootstrappedRequest>) -> std::result::Result<tonic::Response<pdpb::IsBootstrappedResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn alloc_id(&self, _: tonic::Request<pdpb::AllocIdRequest>) -> std::result::Result<tonic::Response<pdpb::AllocIdResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn is_snapshot_recovering(&self, _: tonic::Request<pdpb::IsSnapshotRecoveringRequest>) -> std::result::Result<tonic::Response<pdpb::IsSnapshotRecoveringResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn get_store(&self, _: tonic::Request<pdpb::GetStoreRequest>) -> std::result::Result<tonic::Response<pdpb::GetStoreResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn put_store(&self, _: tonic::Request<pdpb::PutStoreRequest>) -> std::result::Result<tonic::Response<pdpb::PutStoreResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn get_all_stores(&self, _: tonic::Request<pdpb::GetAllStoresRequest>) -> std::result::Result<tonic::Response<pdpb::GetAllStoresResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn store_heartbeat(&self, _: tonic::Request<pdpb::StoreHeartbeatRequest>) -> std::result::Result<tonic::Response<pdpb::StoreHeartbeatResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn region_heartbeat(&self, _: tonic::Request<tonic::Streaming<pdpb::RegionHeartbeatRequest>>) -> std::result::Result<tonic::Response<Self::RegionHeartbeatStream>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn get_region(&self, _: tonic::Request<pdpb::GetRegionRequest>) -> std::result::Result<tonic::Response<pdpb::GetRegionResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn get_prev_region(&self, _: tonic::Request<pdpb::GetRegionRequest>) -> std::result::Result<tonic::Response<pdpb::GetRegionResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn get_region_by_id(&self, _: tonic::Request<pdpb::GetRegionByIdRequest>) -> std::result::Result<tonic::Response<pdpb::GetRegionResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn query_region(&self, _: tonic::Request<tonic::Streaming<pdpb::QueryRegionRequest>>) -> std::result::Result<tonic::Response<Self::QueryRegionStream>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn scan_regions(&self, _: tonic::Request<pdpb::ScanRegionsRequest>) -> std::result::Result<tonic::Response<pdpb::ScanRegionsResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn batch_scan_regions(&self, _: tonic::Request<pdpb::BatchScanRegionsRequest>) -> std::result::Result<tonic::Response<pdpb::BatchScanRegionsResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn ask_split(&self, _: tonic::Request<pdpb::AskSplitRequest>) -> std::result::Result<tonic::Response<pdpb::AskSplitResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn report_split(&self, _: tonic::Request<pdpb::ReportSplitRequest>) -> std::result::Result<tonic::Response<pdpb::ReportSplitResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn ask_batch_split(&self, _: tonic::Request<pdpb::AskBatchSplitRequest>) -> std::result::Result<tonic::Response<pdpb::AskBatchSplitResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn report_batch_split(&self, _: tonic::Request<pdpb::ReportBatchSplitRequest>) -> std::result::Result<tonic::Response<pdpb::ReportBatchSplitResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn get_cluster_config(&self, _: tonic::Request<pdpb::GetClusterConfigRequest>) -> std::result::Result<tonic::Response<pdpb::GetClusterConfigResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn put_cluster_config(&self, _: tonic::Request<pdpb::PutClusterConfigRequest>) -> std::result::Result<tonic::Response<pdpb::PutClusterConfigResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn scatter_region(&self, _: tonic::Request<pdpb::ScatterRegionRequest>) -> std::result::Result<tonic::Response<pdpb::ScatterRegionResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn get_gc_safe_point(&self, _: tonic::Request<pdpb::GetGcSafePointRequest>) -> std::result::Result<tonic::Response<pdpb::GetGcSafePointResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn update_gc_safe_point(&self, _: tonic::Request<pdpb::UpdateGcSafePointRequest>) -> std::result::Result<tonic::Response<pdpb::UpdateGcSafePointResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn update_service_gc_safe_point(&self, _: tonic::Request<pdpb::UpdateServiceGcSafePointRequest>) -> std::result::Result<tonic::Response<pdpb::UpdateServiceGcSafePointResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn get_gc_safe_point_v2(&self, _: tonic::Request<pdpb::GetGcSafePointV2Request>) -> std::result::Result<tonic::Response<pdpb::GetGcSafePointV2Response>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn update_gc_safe_point_v2(&self, _: tonic::Request<pdpb::UpdateGcSafePointV2Request>) -> std::result::Result<tonic::Response<pdpb::UpdateGcSafePointV2Response>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn update_service_safe_point_v2(&self, _: tonic::Request<pdpb::UpdateServiceSafePointV2Request>) -> std::result::Result<tonic::Response<pdpb::UpdateServiceSafePointV2Response>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn get_all_gc_safe_point_v2(&self, _: tonic::Request<pdpb::GetAllGcSafePointV2Request>) -> std::result::Result<tonic::Response<pdpb::GetAllGcSafePointV2Response>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn watch_gc_safe_point_v2(&self, _: tonic::Request<pdpb::WatchGcSafePointV2Request>) -> std::result::Result<tonic::Response<Self::WatchGCSafePointV2Stream>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn sync_regions(&self, _: tonic::Request<tonic::Streaming<pdpb::SyncRegionRequest>>) -> std::result::Result<tonic::Response<Self::SyncRegionsStream>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn get_operator(&self, _: tonic::Request<pdpb::GetOperatorRequest>) -> std::result::Result<tonic::Response<pdpb::GetOperatorResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn sync_max_ts(&self, _: tonic::Request<pdpb::SyncMaxTsRequest>) -> std::result::Result<tonic::Response<pdpb::SyncMaxTsResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn split_regions(&self, _: tonic::Request<pdpb::SplitRegionsRequest>) -> std::result::Result<tonic::Response<pdpb::SplitRegionsResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn split_and_scatter_regions(&self, _: tonic::Request<pdpb::SplitAndScatterRegionsRequest>) -> std::result::Result<tonic::Response<pdpb::SplitAndScatterRegionsResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn get_dc_location_info(&self, _: tonic::Request<pdpb::GetDcLocationInfoRequest>) -> std::result::Result<tonic::Response<pdpb::GetDcLocationInfoResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn report_buckets(&self, _: tonic::Request<tonic::Streaming<pdpb::ReportBucketsRequest>>) -> std::result::Result<tonic::Response<pdpb::ReportBucketsResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn report_min_resolved_ts(&self, _: tonic::Request<pdpb::ReportMinResolvedTsRequest>) -> std::result::Result<tonic::Response<pdpb::ReportMinResolvedTsResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn set_external_timestamp(&self, _: tonic::Request<pdpb::SetExternalTimestampRequest>) -> std::result::Result<tonic::Response<pdpb::SetExternalTimestampResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn get_external_timestamp(&self, _: tonic::Request<pdpb::GetExternalTimestampRequest>) -> std::result::Result<tonic::Response<pdpb::GetExternalTimestampResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn get_min_ts(&self, _: tonic::Request<pdpb::GetMinTsRequest>) -> std::result::Result<tonic::Response<pdpb::GetMinTsResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn load_global_config(&self, _: tonic::Request<pdpb::LoadGlobalConfigRequest>) -> std::result::Result<tonic::Response<pdpb::LoadGlobalConfigResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn store_global_config(&self, _: tonic::Request<pdpb::StoreGlobalConfigRequest>) -> std::result::Result<tonic::Response<pdpb::StoreGlobalConfigResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn watch_global_config(&self, _: tonic::Request<pdpb::WatchGlobalConfigRequest>) -> std::result::Result<tonic::Response<Self::WatchGlobalConfigStream>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn get_cluster_info(&self, _: tonic::Request<pdpb::GetClusterInfoRequest>) -> std::result::Result<tonic::Response<pdpb::GetClusterInfoResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn get_gc_state(&self, _: tonic::Request<pdpb::GetGcStateRequest>) -> std::result::Result<tonic::Response<pdpb::GetGcStateResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn advance_gc_safe_point(&self, _: tonic::Request<pdpb::AdvanceGcSafePointRequest>) -> std::result::Result<tonic::Response<pdpb::AdvanceGcSafePointResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn advance_txn_safe_point(&self, _: tonic::Request<pdpb::AdvanceTxnSafePointRequest>) -> std::result::Result<tonic::Response<pdpb::AdvanceTxnSafePointResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn set_gc_barrier(&self, _: tonic::Request<pdpb::SetGcBarrierRequest>) -> std::result::Result<tonic::Response<pdpb::SetGcBarrierResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn delete_gc_barrier(&self, _: tonic::Request<pdpb::DeleteGcBarrierRequest>) -> std::result::Result<tonic::Response<pdpb::DeleteGcBarrierResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn set_global_gc_barrier(&self, _: tonic::Request<pdpb::SetGlobalGcBarrierRequest>) -> std::result::Result<tonic::Response<pdpb::SetGlobalGcBarrierResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn delete_global_gc_barrier(&self, _: tonic::Request<pdpb::DeleteGlobalGcBarrierRequest>) -> std::result::Result<tonic::Response<pdpb::DeleteGlobalGcBarrierResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn watch_gc_states(&self, _: tonic::Request<pdpb::WatchGcStatesRequest>) -> std::result::Result<tonic::Response<Self::WatchGCStatesStream>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
        async fn get_all_keyspaces_gc_states(&self, _: tonic::Request<pdpb::GetAllKeyspacesGcStatesRequest>) -> std::result::Result<tonic::Response<pdpb::GetAllKeyspacesGcStatesResponse>, tonic::Status> { Err(tonic::Status::unimplemented("")) }
    }

    #[test]
    fn direct_tso_client_sequential_pipelined_abandoned_and_grpc_trailer_status() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let fail_unavailable = Arc::new(AtomicBool::new(false));
        let fail_srv = Arc::clone(&fail_unavailable);
        let (addr, shutdown_tx) = rt.block_on(async move {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (tx, rx) = tokio::sync::oneshot::channel::<()>();
            let service = pdpb::pd_server::PdServer::new(MockTsoPd {
                logical: Arc::new(AtomicU64::new(0)),
                fail_unavailable: fail_srv,
            });
            tokio::spawn(async move {
                let _ = tonic::transport::Server::builder()
                    .add_service(service)
                    .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                        let _ = rx.await;
                    })
                    .await;
            });
            (addr.to_string(), tx)
        });

        let mut client =
            DirectTsoClient::connect(&format!("http://{addr}"), 1234, Duration::from_secs(5))
                .unwrap();

        let mut prev = 0i64;
        for _ in 0..20 {
            let ts = client.get_ts(Duration::from_secs(5)).unwrap();
            assert_eq!(ts.physical, 1_700_000_000_000);
            assert!(ts.logical > prev);
            prev = ts.logical;
        }
        assert_eq!(prev, 20);

        let s1 = client.send_request(Duration::from_secs(5)).unwrap();
        let s2 = client.send_request(Duration::from_secs(5)).unwrap();
        let ts2 = client.recv_for_seq(s2, Duration::from_secs(5)).unwrap();
        let ts1 = client.recv_for_seq(s1, Duration::from_secs(5)).unwrap();
        assert_eq!(ts1.logical, 21);
        assert_eq!(ts2.logical, 22);

        let s3 = client.send_request(Duration::from_secs(5)).unwrap();
        client.abandon_seq(s3);
        let ts4 = client.get_ts(Duration::from_secs(5)).unwrap();
        assert_eq!(ts4.logical, 24);

        // Regression test for P1-6: real tonic/h2 server returning gRPC trailer status
        // (`Code::Unavailable`, Huffman-encoded HPACK headers) must decode into `Error::GrpcAPI`.
        fail_unavailable.store(true, Ordering::Release);
        let mut failing_client =
            DirectTsoClient::connect(&format!("http://{addr}"), 1234, Duration::from_secs(5))
                .unwrap();
        let err = failing_client.get_ts(Duration::from_secs(5)).unwrap_err();
        match err {
            Error::GrpcAPI(status) => {
                assert_eq!(status.code(), tonic::Code::Unavailable);
                assert!(status.message().contains("pd not leader"), "{status:?}");
            }
            other => panic!("expected Error::GrpcAPI(Unavailable), got {other:?}"),
        }

        let _ = shutdown_tx.send(());
    }

    #[test]
    fn direct_commit_worker_coalesces_per_store_and_falls_back_on_region_error() {
        use crate::store::{KvConnect, TikvConnect};
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (mut server, _) = rt
            .block_on(crate::store::mockserver::start_mock_tikv_service())
            .unwrap();
        let seen_commits = Arc::new(AtomicU64::new(0));
        let seen_srv = Arc::clone(&seen_commits);
        server.set_batch_commands_handler(Some(Arc::new(move |request| {
            use tikvpb::batch_commands_request::request::Cmd as In;
            use tikvpb::batch_commands_response::response::Cmd as Out;
            let responses = request
                .requests
                .iter()
                .map(|r| match r.cmd.as_ref().unwrap() {
                    In::Commit(c) => {
                        seen_srv.fetch_add(1, Ordering::SeqCst);
                        let resp = if c.keys.iter().any(|k| k == b"region_err_key") {
                            kvrpcpb::CommitResponse {
                                region_error: Some(Box::new(crate::proto::errorpb::Error {
                                    message: "not leader".to_owned(),
                                    ..Default::default()
                                })),
                                ..Default::default()
                            }
                        } else {
                            kvrpcpb::CommitResponse::default()
                        };
                        tikvpb::batch_commands_response::Response {
                            cmd: Some(Out::Commit(resp)),
                        }
                    }
                    other => panic!("unexpected {other:?}"),
                })
                .collect();
            Ok(tikvpb::BatchCommandsResponse {
                request_ids: request.request_ids,
                responses,
                ..Default::default()
            })
        })));

        let addr = server.addr().unwrap().to_string();
        let connector = TikvConnect::new(Arc::default(), Duration::from_secs(4), 1024 * 1024);
        let rpc = rt.block_on(connector.connect(&addr)).unwrap();

        let (done_ok_tx, done_ok_rx) = mpsc::channel::<usize>();
        let (fb_tx, fb_rx) = mpsc::channel::<Vec<Vec<u8>>>();

        DirectCommitWorker::global()
            .try_submit(DirectCommitTask {
                address: addr.clone(),
                store_id: 1,
                store_rpc: rpc.clone(),
                request_source: "external_Commit".to_owned(),
                max_decoding_message_size: 4 * 1024 * 1024,
                timeout: Duration::from_secs(2),
                requests: vec![kvrpcpb::CommitRequest {
                    keys: vec![b"ok_key_1".to_vec()],
                    start_version: 10,
                    commit_version: 20,
                    ..Default::default()
                }],
                on_fallback: Some(Box::new(move |failed| {
                    let _ = done_ok_tx.send(failed.len());
                })),
            })
            .ok()
            .unwrap();

        DirectCommitWorker::global()
            .try_submit(DirectCommitTask {
                address: addr,
                store_id: 1,
                store_rpc: rpc,
                request_source: "external_Commit".to_owned(),
                max_decoding_message_size: 8 * 1024 * 1024,
                timeout: Duration::from_secs(10),
                requests: vec![
                    kvrpcpb::CommitRequest {
                        keys: vec![b"ok_key_2".to_vec()],
                        start_version: 11,
                        commit_version: 21,
                        ..Default::default()
                    },
                    kvrpcpb::CommitRequest {
                        keys: vec![b"region_err_key".to_vec()],
                        start_version: 11,
                        commit_version: 21,
                        ..Default::default()
                    },
                ],
                on_fallback: Some(Box::new(move |failed| {
                    let keys: Vec<Vec<u8>> = failed.into_iter().flat_map(|r| r.keys).collect();
                    let _ = fb_tx.send(keys);
                })),
            })
            .ok()
            .unwrap();

        let fallback_keys = fb_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(fallback_keys, vec![b"region_err_key".to_vec()]);
        assert!(done_ok_rx.recv_timeout(Duration::from_millis(50)).is_err());
        assert_eq!(seen_commits.load(Ordering::SeqCst), 3);

        rt.block_on(server.stop()).unwrap();
    }
}

#[cfg(test)]
mod c2_audit_regression_tests {
    use super::*;

    #[test]
    fn hpack_dynamic_table_evicts_by_rfc7541_byte_budget() {
        let mut dyn_table = HpackDynTable::new();
        // Insert an entry for grpc-status = 14 (Unavailable) via 0x40 literal incremental indexing:
        // 0x40 (new name), len=11 "grpc-status", len=2 "14" -> size = 11 + 2 + 32 = 45 bytes.
        let mut block1 = vec![0x40, 11];
        block1.extend_from_slice(b"grpc-status");
        block1.push(2);
        block1.extend_from_slice(b"14");
        let st1 = decode_grpc_trailers_status(&block1, &mut dyn_table).unwrap();
        assert_eq!(st1.code(), tonic::Code::Unavailable);
        assert_eq!(dyn_table.entries.len(), 1);
        assert_eq!(dyn_table.bytes, 45);

        // Insert 4 large 1024-byte custom headers -> total exceeds 4096 bytes, evicting oldest entries.
        for _ in 0..4 {
            let mut b = vec![0x40, 6];
            b.extend_from_slice(b"x-pad0");
            // 1000-byte value -> 0x7f prefix (7 bits = 127) + varint (1000 - 127 = 873 = 0x69, 0x06)
            b.extend_from_slice(&[127, (873 & 0x7f) as u8 | 0x80, (873 >> 7) as u8]);
            b.extend(std::iter::repeat(b'a').take(1000));
            let _ = decode_grpc_trailers_status(&b, &mut dyn_table);
        }
        assert!(dyn_table.bytes <= HPACK_DEFAULT_MAX_DYN_BYTES);
        assert_eq!(dyn_table.entries.len(), 3);

        // Dynamic table size update 0x20 (0 bytes) clears the table.
        let _ = decode_grpc_trailers_status(&[0x20], &mut dyn_table);
        assert_eq!(dyn_table.entries.len(), 0);
        assert_eq!(dyn_table.bytes, 0);
    }

    #[test]
    fn cross_thread_abandoned_queue_tracks_sequences() {
        let q = CrossThreadAbandonedTso::default();
        assert!(!q.has_items.load(std::sync::atomic::Ordering::Acquire));
        q.push(7);
        q.push(9);
        assert!(q.has_items.swap(false, std::sync::atomic::Ordering::AcqRel));
        let drained = std::mem::take(&mut *q.seqs.lock().unwrap());
        assert_eq!(drained, vec![7, 9]);
    }
    #[test]
    fn deadline_after_duration_max_does_not_panic() {
        let now = Instant::now();
        let deadline = deadline_after(Duration::MAX);
        assert!(deadline > now);
    }

    #[test]
    fn idle_peer_fin_before_send_is_classified_as_before_send() {
        use std::io::Read;
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut buf = [0u8; 512];
            let _ = sock.read(&mut buf);
            drop(sock);
        });

        let mut client = DirectBatchClient::connect(&addr.to_string(), Duration::from_secs(2), 0).unwrap();
        server.join().unwrap();
        std::thread::sleep(Duration::from_millis(20));

        let cmd = tikvpb::batch_commands_request::request::Cmd::Get(kvrpcpb::GetRequest::default());
        let err = client
            .call_batch_tracked(vec![cmd], Duration::from_secs(2))
            .unwrap_err();
        assert!(
            matches!(err, DirectCallError::BeforeSend(_)),
            "idle peer FIN must be BeforeSend, got {err:?}"
        );
    }

    #[test]
    fn idle_peer_goaway_before_send_is_classified_as_before_send() {
        use std::io::{Read, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut buf = [0u8; 512];
            let _ = sock.read(&mut buf);
            let mut goaway = Vec::new();
            push_frame_header(&mut goaway, 8, FRAME_GOAWAY, 0, 0);
            goaway.extend_from_slice(&1u32.to_be_bytes());
            goaway.extend_from_slice(&0u32.to_be_bytes());
            sock.write_all(&goaway).unwrap();
            std::thread::sleep(Duration::from_millis(100));
        });

        let mut client = DirectBatchClient::connect(&addr.to_string(), Duration::from_secs(2), 0).unwrap();
        std::thread::sleep(Duration::from_millis(30));

        let cmd = tikvpb::batch_commands_request::request::Cmd::Get(kvrpcpb::GetRequest::default());
        let err = client
            .call_batch_tracked(vec![cmd], Duration::from_secs(2))
            .unwrap_err();
        assert!(
            matches!(err, DirectCallError::BeforeSend(_)),
            "idle peer GOAWAY must be BeforeSend, got {err:?}"
        );
        server.join().unwrap();
    }

    #[test]
    fn inflight_goaway_zero_last_stream_id_is_classified_as_before_send() {
        use std::io::{Read, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut buf = [0u8; 512];
            let _ = sock.read(&mut buf);
            // Wait for client DATA frame, then respond with GOAWAY(last_stream_id=0).
            let _ = sock.read(&mut buf);
            let mut goaway = Vec::new();
            push_frame_header(&mut goaway, 8, FRAME_GOAWAY, 0, 0);
            goaway.extend_from_slice(&0u32.to_be_bytes());
            goaway.extend_from_slice(&0u32.to_be_bytes());
            sock.write_all(&goaway).unwrap();
        });

        let mut client = DirectBatchClient::connect(&addr.to_string(), Duration::from_secs(2), 0).unwrap();
        let cmd = tikvpb::batch_commands_request::request::Cmd::Get(kvrpcpb::GetRequest::default());
        let err = client
            .call_batch_tracked(vec![cmd], Duration::from_secs(2))
            .unwrap_err();
        assert!(
            matches!(err, DirectCallError::BeforeSend(_)),
            "GOAWAY(last_stream_id=0) must be BeforeSend, got {err:?}"
        );
        server.join().unwrap();
    }

}
