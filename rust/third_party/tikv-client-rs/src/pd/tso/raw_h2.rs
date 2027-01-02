// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Zero-allocation raw HTTP/2 bidirectional gRPC stream for `pdpb.PD/Tso` over
//! plain `http://` TCP. Eliminates `tonic`/`hyper`/`h2`/`Unfold`/extra `mpsc`
//! task-hop overhead on `tidb-one-pd` while speaking standard RFC 7540 HTTP/2
//! + gRPC wire protocol to PD. TLS, forwarded hosts, microservice TSO (`tsopb`),
//! and test mock channels continue using the standard `tonic` stream.

use std::collections::VecDeque;
use std::io::{self, Read, Write};

use tokio::net::TcpStream;

use super::stream::TsoRequestResult;
use super::DEFAULT_KEYSPACE_GROUP_ID;
use crate::async_util::Cancellation;
use crate::pd::errs;
use crate::Error;

const H2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const H2_FRAME_DATA: u8 = 0x0;
const H2_FRAME_HEADERS: u8 = 0x1;
const H2_FRAME_RST_STREAM: u8 = 0x3;
const H2_FRAME_SETTINGS: u8 = 0x4;
const H2_FRAME_PING: u8 = 0x6;
const H2_FRAME_GOAWAY: u8 = 0x7;
const H2_FRAME_WINDOW_UPDATE: u8 = 0x8;

const H2_FLAG_END_STREAM: u8 = 0x1;
const H2_FLAG_ACK: u8 = 0x1;
const H2_FLAG_END_HEADERS: u8 = 0x4;
const H2_FLAG_PADDED: u8 = 0x8;

const INIT_WINDOW: u32 = 16 * 1024 * 1024;
const WINDOW_UPDATE_THRESHOLD: u32 = 512 * 1024;

pub(crate) fn parse_plain_http_target(server_url: &str) -> Option<(String, u16, String)> {
    let rest = server_url.strip_prefix("http://")?;
    let authority = rest.trim_end_matches('/');
    if authority.is_empty() || authority.contains('/') || authority.starts_with('[') {
        return None;
    }
    let (host, port_str) = authority.rsplit_once(':')?;
    if host.is_empty() || host.contains(':') {
        return None;
    }
    let port: u16 = port_str.parse().ok()?;
    Some((host.to_owned(), port, authority.to_owned()))
}

#[inline]
fn put_varint(buf: &mut [u8], mut pos: usize, mut v: u64) -> usize {
    loop {
        let byte = (v & 0x7f) as u8;
        v >>= 7;
        if v != 0 {
            buf[pos] = byte | 0x80;
            pos += 1;
        } else {
            buf[pos] = byte;
            return pos + 1;
        }
    }
}

#[inline]
fn write_h2_header(buf: &mut [u8], len: usize, ftype: u8, flags: u8, stream_id: u32) {
    buf[0] = ((len >> 16) & 0xff) as u8;
    buf[1] = ((len >> 8) & 0xff) as u8;
    buf[2] = (len & 0xff) as u8;
    buf[3] = ftype;
    buf[4] = flags;
    let sid = (stream_id & 0x7fff_ffff).to_be_bytes();
    buf[5..9].copy_from_slice(&sid);
}

#[inline]
fn encode_tso_data_frame(buf: &mut [u8; 64], cluster_id: u64, count: u32) -> usize {
    // Encode pdpb.RequestHeader { cluster_id = 1 } into hdr[..hdr_len].
    let mut hdr = [0u8; 16];
    let mut hdr_len = 0usize;
    if cluster_id != 0 {
        hdr[0] = 0x08; // field 1, varint
        hdr_len = put_varint(&mut hdr, 1, cluster_id);
    }
    // Encode pdpb.TsoRequest { header = 1, count = 2 } into pb[..pb_len].
    let mut pb = [0u8; 32];
    let mut pb_len = 0usize;
    pb[pb_len] = 0x0a; // field 1, length-delimited
    pb_len += 1;
    pb_len = put_varint(&mut pb, pb_len, hdr_len as u64);
    pb[pb_len..pb_len + hdr_len].copy_from_slice(&hdr[..hdr_len]);
    pb_len += hdr_len;
    if count != 0 {
        pb[pb_len] = 0x10; // field 2, varint
        pb_len += 1;
        pb_len = put_varint(&mut pb, pb_len, u64::from(count));
    }
    let payload_len = 5 + pb_len;
    write_h2_header(buf, payload_len, H2_FRAME_DATA, 0, 1);
    buf[9] = 0; // gRPC uncompressed
    buf[10..14].copy_from_slice(&(pb_len as u32).to_be_bytes());
    buf[14..14 + pb_len].copy_from_slice(&pb[..pb_len]);
    9 + payload_len
}

fn push_hpack_int_7bit(out: &mut Vec<u8>, mut val: usize) {
    if val < 127 {
        out.push(val as u8);
    } else {
        out.push(127);
        val -= 127;
        while val >= 128 {
            out.push(((val & 0x7f) as u8) | 0x80);
            val >>= 7;
        }
        out.push(val as u8);
    }
}

fn push_hpack_lit(out: &mut Vec<u8>, name: &str, val: &str) {
    out.push(0x00); // literal header field without indexing, new name
    push_hpack_int_7bit(out, name.len());
    out.extend_from_slice(name.as_bytes());
    push_hpack_int_7bit(out, val.len());
    out.extend_from_slice(val.as_bytes());
}

fn build_handshake_bytes(authority: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(256);
    out.extend_from_slice(H2_PREFACE);
    // SETTINGS: INITIAL_WINDOW_SIZE (0x4) = INIT_WINDOW, MAX_FRAME_SIZE (0x5) = 1 MiB
    let mut settings_pl = [0u8; 12];
    settings_pl[0..2].copy_from_slice(&4u16.to_be_bytes());
    settings_pl[2..6].copy_from_slice(&INIT_WINDOW.to_be_bytes());
    settings_pl[6..8].copy_from_slice(&5u16.to_be_bytes());
    settings_pl[8..12].copy_from_slice(&(1024u32 * 1024).to_be_bytes());
    let mut fh = [0u8; 9];
    write_h2_header(&mut fh, settings_pl.len(), H2_FRAME_SETTINGS, 0, 0);
    out.extend_from_slice(&fh);
    out.extend_from_slice(&settings_pl);
    // Connection WINDOW_UPDATE (+INIT_WINDOW)
    write_h2_header(&mut fh, 4, H2_FRAME_WINDOW_UPDATE, 0, 0);
    out.extend_from_slice(&fh);
    out.extend_from_slice(&INIT_WINDOW.to_be_bytes());
    // Stream 1 HEADERS: POST /pdpb.PD/Tso
    let mut hblock = Vec::with_capacity(160);
    hblock.push(0x83); // :method POST
    hblock.push(0x86); // :scheme http
    push_hpack_lit(&mut hblock, ":path", "/pdpb.PD/Tso");
    push_hpack_lit(&mut hblock, ":authority", authority);
    push_hpack_lit(&mut hblock, "content-type", "application/grpc");
    push_hpack_lit(&mut hblock, "te", "trailers");
    push_hpack_lit(&mut hblock, "user-agent", "grpc-rust/raw-h2");
    write_h2_header(&mut fh, hblock.len(), H2_FRAME_HEADERS, H2_FLAG_END_HEADERS, 1);
    out.extend_from_slice(&fh);
    out.extend_from_slice(&hblock);
    out
}

#[inline]
fn read_varint(data: &[u8], pos: &mut usize) -> Option<u64> {
    let mut result: u64 = 0;
    let mut shift = 0u32;
    while *pos < data.len() {
        let b = data[*pos];
        *pos += 1;
        result |= u64::from(b & 0x7f) << shift;
        if (b & 0x80) == 0 {
            return Some(result);
        }
        shift += 7;
        if shift >= 64 {
            return None;
        }
    }
    None
}

#[inline]
fn skip_wire_field(data: &[u8], pos: &mut usize, wire_type: u64) -> Option<()> {
    match wire_type {
        0 => {
            read_varint(data, pos)?;
            Some(())
        }
        1 => {
            if *pos + 8 > data.len() {
                return None;
            }
            *pos += 8;
            Some(())
        }
        2 => {
            let len = read_varint(data, pos)? as usize;
            if *pos + len > data.len() {
                return None;
            }
            *pos += len;
            Some(())
        }
        5 => {
            if *pos + 4 > data.len() {
                return None;
            }
            *pos += 4;
            Some(())
        }
        _ => None,
    }
}

/// Zero-allocation protobuf decoder for `pdpb.TsoResponse`.
fn decode_tso_response(data: &[u8]) -> std::result::Result<TsoRequestResult, Error> {
    let mut pos = 0usize;
    let mut count: u32 = 0;
    let mut physical: i64 = 0;
    let mut logical: i64 = 0;
    let mut suffix_bits: u32 = 0;
    let mut header_has_error = false;

    while pos < data.len() {
        let tag = read_varint(data, &mut pos)
            .ok_or_else(|| Error::StringError("raw_h2: truncated protobuf tag".to_owned()))?;
        let field = tag >> 3;
        let wire = tag & 0x7;
        match (field, wire) {
            (1, 2) => {
                // ResponseHeader: check if field 2 (error) is present.
                let len = read_varint(data, &mut pos)
                    .ok_or_else(|| Error::StringError("raw_h2: truncated header len".to_owned()))?
                    as usize;
                if pos + len > data.len() {
                    return Err(Error::StringError("raw_h2: header out of bounds".to_owned()));
                }
                let sub = &data[pos..pos + len];
                pos += len;
                let mut sp = 0usize;
                while sp < sub.len() {
                    let stag = read_varint(sub, &mut sp).ok_or_else(|| {
                        Error::StringError("raw_h2: truncated header tag".to_owned())
                    })?;
                    let sf = stag >> 3;
                    let sw = stag & 0x7;
                    if sf == 2 && sw == 2 {
                        let elen = read_varint(sub, &mut sp).unwrap_or(0) as usize;
                        if elen > 0 {
                            header_has_error = true;
                        }
                        sp = sp.saturating_add(elen).min(sub.len());
                    } else {
                        skip_wire_field(sub, &mut sp, sw).ok_or_else(|| {
                            Error::StringError("raw_h2: malformed header field".to_owned())
                        })?;
                    }
                }
            }
            (2, 0) => {
                count = read_varint(data, &mut pos)
                    .ok_or_else(|| Error::StringError("raw_h2: truncated count".to_owned()))?
                    as u32;
            }
            (3, 2) => {
                let len = read_varint(data, &mut pos)
                    .ok_or_else(|| Error::StringError("raw_h2: truncated ts len".to_owned()))?
                    as usize;
                if pos + len > data.len() {
                    return Err(Error::StringError("raw_h2: ts out of bounds".to_owned()));
                }
                let sub = &data[pos..pos + len];
                pos += len;
                let mut sp = 0usize;
                while sp < sub.len() {
                    let stag = read_varint(sub, &mut sp).ok_or_else(|| {
                        Error::StringError("raw_h2: truncated ts tag".to_owned())
                    })?;
                    let sf = stag >> 3;
                    let sw = stag & 0x7;
                    match (sf, sw) {
                        (1, 0) => {
                            physical = read_varint(sub, &mut sp).ok_or_else(|| {
                                Error::StringError("raw_h2: truncated physical".to_owned())
                            })? as i64;
                        }
                        (2, 0) => {
                            logical = read_varint(sub, &mut sp).ok_or_else(|| {
                                Error::StringError("raw_h2: truncated logical".to_owned())
                            })? as i64;
                        }
                        (3, 0) => {
                            suffix_bits = read_varint(sub, &mut sp).ok_or_else(|| {
                                Error::StringError("raw_h2: truncated suffix_bits".to_owned())
                            })? as u32;
                        }
                        _ => {
                            skip_wire_field(sub, &mut sp, sw).ok_or_else(|| {
                                Error::StringError("raw_h2: malformed ts field".to_owned())
                            })?;
                        }
                    }
                }
            }
            _ => {
                skip_wire_field(data, &mut pos, wire).ok_or_else(|| {
                    Error::StringError("raw_h2: malformed TsoResponse field".to_owned())
                })?;
            }
        }
    }

    if header_has_error {
        use prost::Message;
        if let Ok(resp) = crate::proto::pdpb::TsoResponse::decode(data) {
            if let Some(err) = resp.header.and_then(|h| h.error) {
                if !err.message.is_empty() || err.r#type != 0 {
                    return Err(Error::StringError(format!(
                        "PD TSO response error ({}): {}",
                        err.r#type, err.message
                    )));
                }
            }
        }
    }

    Ok(TsoRequestResult {
        physical,
        logical,
        count,
        resp_keyspace_group_id: DEFAULT_KEYSPACE_GROUP_ID,
        suffix_bits,
    })
}

/// Single-owner, zero-Mutex, zero-Arc, zero-Notify raw HTTP/2 `pdpb.PD/Tso`
/// connection driven directly inside `TsoDispatcher::run_raw_h2_fast_loop`.
/// Eliminates all cross-task hops, `yield_now()` `epoll_wait(0)` calls,
/// `Semaphore`, `BatchController` pool lock, and per-batch `Box` closures.
pub(crate) struct RawH2Direct {
    sock: TcpStream,
    io_sock: std::net::TcpStream,
    read_tmp: Box<[u8; 4096]>,
    write_pending: VecDeque<u8>,
    raw_buf: Vec<u8>,
    raw_pos: usize,
    grpc_buf: Vec<u8>,
    grpc_pos: usize,
    unacked_window: u32,
}

impl RawH2Direct {
    pub(crate) async fn connect(
        host: &str,
        port: u16,
        authority: &str,
        ctx: &Cancellation,
        conn_ctx: &Cancellation,
    ) -> std::result::Result<Self, Error> {
        let sock = tokio::select! {
            biased;
            res = TcpStream::connect((host, port)) => match res {
                Ok(s) => s,
                Err(e) => return Err(Error::StringError(format!("raw_h2_direct connect failed: {e}"))),
            },
            _ = ctx.cancelled() => return Err(Error::ContextCanceled),
            _ = conn_ctx.cancelled() => return Err(Error::ContextCanceled),
        };
        let _ = sock.set_nodelay(true);
        let std_sock = sock
            .into_std()
            .map_err(|e| Error::StringError(format!("raw_h2_direct into_std failed: {e}")))?;
        std_sock
            .set_nonblocking(true)
            .map_err(|e| Error::StringError(format!("raw_h2_direct nonblocking failed: {e}")))?;
        let io_sock = std_sock
            .try_clone()
            .map_err(|e| Error::StringError(format!("raw_h2_direct try_clone failed: {e}")))?;
        let sock = TcpStream::from_std(std_sock)
            .map_err(|e| Error::StringError(format!("raw_h2_direct from_std failed: {e}")))?;
        let handshake = build_handshake_bytes(authority);
        let mut direct = Self {
            sock,
            io_sock,
            read_tmp: Box::new([0u8; 4096]),
            write_pending: VecDeque::with_capacity(256),
            raw_buf: Vec::with_capacity(65536),
            raw_pos: 0,
            grpc_buf: Vec::with_capacity(4096),
            grpc_pos: 0,
            unacked_window: 0,
        };
        direct
            .write_or_queue(&handshake)
            .map_err(|e| Error::StringError(format!("raw_h2_direct handshake failed: {e}")))?;
        Ok(direct)
    }

    #[inline]
    pub(crate) fn sock(&self) -> &TcpStream {
        &self.sock
    }

    #[inline]
    pub(crate) fn has_pending_writes(&self) -> bool {
        !self.write_pending.is_empty()
    }

    #[inline]
    fn write_or_queue(&mut self, bytes: &[u8]) -> io::Result<()> {
        if self.write_pending.is_empty() {
            match (&self.io_sock).write(bytes) {
                Ok(n) if n == bytes.len() => return Ok(()),
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "raw_h2_direct write EOF",
                    ));
                }
                Ok(n) => {
                    self.write_pending.extend(&bytes[n..]);
                    return Ok(());
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.write_pending.extend(bytes);
                    return Ok(());
                }
                Err(e) => return Err(e),
            }
        }
        self.write_pending.extend(bytes);
        let _ = self.flush_writes()?;
        Ok(())
    }

    #[inline]
    pub(crate) fn flush_writes(&mut self) -> io::Result<bool> {
        while !self.write_pending.is_empty() {
            let (s1, _) = self.write_pending.as_slices();
            match (&self.io_sock).write(s1) {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "raw_h2_direct write EOF",
                    ));
                }
                Ok(n) => {
                    self.write_pending.drain(..n);
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(true),
                Err(e) => return Err(e),
            }
        }
        Ok(false)
    }

    /// Clears Tokio's cached WRITABLE bit if pending writes exist before parking.
    pub(crate) fn prepare_park_write(&mut self) -> io::Result<bool> {
        while !self.write_pending.is_empty() {
            let (s1, _) = self.write_pending.as_slices();
            match self.sock.try_write(s1) {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "raw_h2_direct write EOF",
                    ));
                }
                Ok(n) => {
                    self.write_pending.drain(..n);
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    return self.flush_writes();
                }
                Err(e) => return Err(e),
            }
        }
        Ok(false)
    }

    #[inline]
    pub(crate) fn send_tso_request(&mut self, cluster_id: u64, count: u32) -> io::Result<()> {
        let mut frame = [0u8; 64];
        let len = encode_tso_data_frame(&mut frame, cluster_id, count);
        self.write_or_queue(&frame[..len])
    }

    /// Direct non-blocking OS `read()` bypassing Tokio's cached READABLE flag
    /// and reusing `self.read_tmp` (zero stack memset).
    #[inline]
    pub(crate) fn try_read_os(&mut self) -> io::Result<usize> {
        match (&self.io_sock).read(&mut self.read_tmp[..]) {
            Ok(0) => Err(io::Error::new(io::ErrorKind::UnexpectedEof, "eof")),
            Ok(n) => {
                self.raw_buf.extend_from_slice(&self.read_tmp[..n]);
                Ok(n)
            }
            Err(e) => Err(e),
        }
    }

    /// Must be called immediately before parking on `self.sock().readable().await`:
    /// drains via Tokio `try_read` to clear any stale READABLE bit, then probes
    /// `io_sock` once so kernel buffer is guaranteed empty and EPOLLET is armed
    /// with zero lost-wakeup window.
    pub(crate) fn prepare_park_read(&mut self) -> io::Result<usize> {
        match self.sock.try_read(&mut self.read_tmp[..]) {
            Ok(0) => return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "eof")),
            Ok(n) => {
                self.raw_buf.extend_from_slice(&self.read_tmp[..n]);
                return Ok(n);
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
            Err(e) => return Err(e),
        }
        self.try_read_os()
    }

    #[inline]
    fn compact_raw(&mut self) {
        if self.raw_pos == self.raw_buf.len() {
            self.raw_buf.clear();
            self.raw_pos = 0;
        } else if self.raw_pos >= 32768 {
            self.raw_buf.drain(..self.raw_pos);
            self.raw_pos = 0;
        }
    }

    #[inline]
    fn compact_grpc(&mut self) {
        if self.grpc_pos == self.grpc_buf.len() {
            self.grpc_buf.clear();
            self.grpc_pos = 0;
        } else if self.grpc_pos >= 2048 {
            self.grpc_buf.drain(..self.grpc_pos);
            self.grpc_pos = 0;
        }
    }

    #[inline]
    fn try_pop_grpc_msg(&mut self) -> Option<std::result::Result<TsoRequestResult, Error>> {
        let avail = self.grpc_buf.len() - self.grpc_pos;
        if avail < 5 {
            return None;
        }
        let hdr = &self.grpc_buf[self.grpc_pos..self.grpc_pos + 5];
        let compressed = hdr[0];
        let msg_len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        if avail < 5 + msg_len {
            return None;
        }
        if compressed != 0 {
            return Some(Err(Error::StringError(
                "raw_h2_direct: unexpected compressed gRPC TsoResponse".to_owned(),
            )));
        }
        let payload = &self.grpc_buf[self.grpc_pos + 5..self.grpc_pos + 5 + msg_len];
        let res = decode_tso_response(payload);
        self.grpc_pos += 5 + msg_len;
        self.compact_grpc();
        Some(res)
    }

    fn maybe_send_window_update(&mut self) -> std::result::Result<(), Error> {
        if self.unacked_window < WINDOW_UPDATE_THRESHOLD {
            return Ok(());
        }
        let inc = self.unacked_window;
        self.unacked_window = 0;
        let mut wu = [0u8; 26];
        write_h2_header(&mut wu[0..9], 4, H2_FRAME_WINDOW_UPDATE, 0, 0);
        wu[9..13].copy_from_slice(&inc.to_be_bytes());
        write_h2_header(&mut wu[13..22], 4, H2_FRAME_WINDOW_UPDATE, 0, 1);
        wu[22..26].copy_from_slice(&inc.to_be_bytes());
        self.write_or_queue(&wu)
            .map_err(|e| Error::StringError(format!("raw_h2_direct window_update failed: {e}")))
    }

    pub(crate) fn pop_next_response(&mut self) -> std::result::Result<Option<TsoRequestResult>, Error> {
        loop {
            if let Some(msg) = self.try_pop_grpc_msg() {
                return msg.map(Some);
            }
            let avail = self.raw_buf.len() - self.raw_pos;
            if avail < 9 {
                self.compact_raw();
                return Ok(None);
            }
            let p = self.raw_pos;
            let len = ((self.raw_buf[p] as usize) << 16)
                | ((self.raw_buf[p + 1] as usize) << 8)
                | (self.raw_buf[p + 2] as usize);
            if avail < 9 + len {
                self.compact_raw();
                return Ok(None);
            }
            let ftype = self.raw_buf[p + 3];
            let flags = self.raw_buf[p + 4];
            let sid = u32::from_be_bytes([
                self.raw_buf[p + 5],
                self.raw_buf[p + 6],
                self.raw_buf[p + 7],
                self.raw_buf[p + 8],
            ]) & 0x7fff_ffff;
            let pl_start = p + 9;
            let pl_end = pl_start + len;
            self.raw_pos = pl_end;

            match ftype {
                H2_FRAME_DATA if sid == 1 => {
                    let mut d_start = pl_start;
                    let mut d_end = pl_end;
                    if (flags & H2_FLAG_PADDED) != 0 {
                        if len == 0 {
                            return Err(Error::StringError("raw_h2_direct: empty padded DATA".to_owned()));
                        }
                        let pad = self.raw_buf[d_start] as usize;
                        d_start += 1;
                        if d_start + pad > d_end {
                            return Err(Error::StringError("raw_h2_direct: invalid DATA padding".to_owned()));
                        }
                        d_end -= pad;
                    }
                    self.grpc_buf.extend_from_slice(&self.raw_buf[d_start..d_end]);
                    self.unacked_window = self.unacked_window.saturating_add(len as u32);
                    self.maybe_send_window_update()?;
                    if let Some(msg) = self.try_pop_grpc_msg() {
                        return msg.map(Some);
                    }
                    if (flags & H2_FLAG_END_STREAM) != 0 {
                        return Err(errs::ERR_CLIENT_TSO_STREAM_CLOSED.error().with_stack().into());
                    }
                }
                H2_FRAME_HEADERS if sid == 1 => {
                    if (flags & H2_FLAG_END_STREAM) != 0 {
                        return Err(errs::ERR_CLIENT_TSO_STREAM_CLOSED.error().with_stack().into());
                    }
                }
                H2_FRAME_SETTINGS => {
                    if (flags & H2_FLAG_ACK) == 0 {
                        let mut ack = [0u8; 9];
                        write_h2_header(&mut ack, 0, H2_FRAME_SETTINGS, H2_FLAG_ACK, 0);
                        self.write_or_queue(&ack)
                            .map_err(|e| Error::StringError(format!("raw_h2_direct settings ack: {e}")))?;
                    }
                }
                H2_FRAME_PING => {
                    if (flags & H2_FLAG_ACK) == 0 && len == 8 {
                        let mut ack = [0u8; 17];
                        write_h2_header(&mut ack[0..9], 8, H2_FRAME_PING, H2_FLAG_ACK, 0);
                        ack[9..17].copy_from_slice(&self.raw_buf[pl_start..pl_end]);
                        self.write_or_queue(&ack)
                            .map_err(|e| Error::StringError(format!("raw_h2_direct ping ack: {e}")))?;
                    }
                }
                H2_FRAME_RST_STREAM if sid == 1 => {
                    return Err(errs::ERR_CLIENT_TSO_STREAM_CLOSED.error().with_stack().into());
                }
                H2_FRAME_GOAWAY => {
                    return Err(errs::ERR_CLIENT_TSO_STREAM_CLOSED.error().with_stack().into());
                }
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn parse_plain_http_target_cases() {
        assert_eq!(
            parse_plain_http_target("http://127.0.0.1:2379"),
            Some(("127.0.0.1".to_owned(), 2379, "127.0.0.1:2379".to_owned()))
        );
        assert_eq!(
            parse_plain_http_target("http://pd-0.local:2379/"),
            Some(("pd-0.local".to_owned(), 2379, "pd-0.local:2379".to_owned()))
        );
        assert_eq!(parse_plain_http_target("https://127.0.0.1:2379"), None);
        assert_eq!(parse_plain_http_target("http://[::1]:2379"), None);
        assert_eq!(parse_plain_http_target("http://127.0.0.1:notaport"), None);
        assert_eq!(parse_plain_http_target("http://127.0.0.1:2379/extra"), None);
    }

    #[test]
    fn encode_request_and_decode_response_roundtrip() {
        let mut frame = [0u8; 64];
        let len = encode_tso_data_frame(&mut frame, 42_000_000_001, 17);
        assert!(len > 14);
        assert_eq!(frame[3], H2_FRAME_DATA);
        let pb_len = u32::from_be_bytes([frame[10], frame[11], frame[12], frame[13]]) as usize;
        let decoded = crate::proto::pdpb::TsoRequest::decode(&frame[14..14 + pb_len]).unwrap();
        assert_eq!(decoded.header.unwrap().cluster_id, 42_000_000_001);
        assert_eq!(decoded.count, 17);

        let resp = crate::proto::pdpb::TsoResponse {
            header: Some(crate::proto::pdpb::ResponseHeader {
                cluster_id: 42_000_000_001,
                error: None,
            }),
            count: 17,
            timestamp: Some(crate::proto::pdpb::Timestamp {
                physical: 1_700_000_123_456,
                logical: 88,
                suffix_bits: 3,
            }),
        };
        let encoded = resp.encode_to_vec();
        let parsed = decode_tso_response(&encoded).unwrap();
        assert_eq!(parsed.physical, 1_700_000_123_456);
        assert_eq!(parsed.logical, 88);
        assert_eq!(parsed.count, 17);
        assert_eq!(parsed.suffix_bits, 3);

        let err_resp = crate::proto::pdpb::TsoResponse {
            header: Some(crate::proto::pdpb::ResponseHeader {
                cluster_id: 1,
                error: Some(crate::proto::pdpb::Error {
                    r#type: crate::proto::pdpb::ErrorType::NotBootstrapped as i32,
                    message: "not leader".to_owned(),
                }),
            }),
            count: 0,
            timestamp: None,
        };
        let err = decode_tso_response(&err_resp.encode_to_vec()).unwrap_err();
        assert!(err.to_string().contains("not leader"));
    }

    #[test]
    fn handshake_hpack_long_authority_and_user_agent() {
        let mut out = Vec::new();
        push_hpack_int_7bit(&mut out, 126);
        assert_eq!(out, vec![126]);
        out.clear();
        push_hpack_int_7bit(&mut out, 127);
        assert_eq!(out, vec![127, 0]);
        out.clear();
        push_hpack_int_7bit(&mut out, 130);
        assert_eq!(out, vec![127, 3]);

        let hs = build_handshake_bytes("127.0.0.1:2379");
        assert!(hs.starts_with(H2_PREFACE));
        assert!(hs.windows(b"user-agent".len()).any(|w| w == b"user-agent"));
        assert!(hs
            .windows(b"grpc-rust/raw-h2".len())
            .any(|w| w == b"grpc-rust/raw-h2"));
    }

    #[tokio::test]
    async fn raw_h2_direct_pipelined_loopback_and_goaway() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut preface = [0u8; 24];
            sock.read_exact(&mut preface).await.unwrap();
            assert_eq!(&preface, H2_PREFACE);

            // Send server SETTINGS + PING to exercise control frame ACKs.
            let mut ctrl = [0u8; 9 + 17];
            write_h2_header(&mut ctrl[0..9], 0, H2_FRAME_SETTINGS, 0, 0);
            write_h2_header(&mut ctrl[9..18], 8, H2_FRAME_PING, 0, 0);
            ctrl[18..26].copy_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8]);
            sock.write_all(&ctrl).await.unwrap();

            let mut handled = 0u32;
            let mut saw_settings_ack = false;
            let mut saw_ping_ack = false;
            let mut logical = 0i64;
            while handled < 2 || !saw_settings_ack || !saw_ping_ack {
                let mut hdr = [0u8; 9];
                sock.read_exact(&mut hdr).await.unwrap();
                let len = ((hdr[0] as usize) << 16) | ((hdr[1] as usize) << 8) | (hdr[2] as usize);
                let ftype = hdr[3];
                let flags = hdr[4];
                let mut payload = vec![0u8; len];
                if len > 0 {
                    sock.read_exact(&mut payload).await.unwrap();
                }
                match ftype {
                    H2_FRAME_SETTINGS if (flags & H2_FLAG_ACK) != 0 => saw_settings_ack = true,
                    H2_FRAME_PING if (flags & H2_FLAG_ACK) != 0 => {
                        assert_eq!(payload, vec![1, 2, 3, 4, 5, 6, 7, 8]);
                        saw_ping_ack = true;
                    }
                    H2_FRAME_DATA => {
                        assert_eq!(payload[0], 0);
                        let pb_len =
                            u32::from_be_bytes([payload[1], payload[2], payload[3], payload[4]])
                                as usize;
                        let req =
                            crate::proto::pdpb::TsoRequest::decode(&payload[5..5 + pb_len])
                                .unwrap();
                        logical += i64::from(req.count);
                        let resp = crate::proto::pdpb::TsoResponse {
                            header: Some(crate::proto::pdpb::ResponseHeader {
                                cluster_id: req.header.unwrap().cluster_id,
                                error: None,
                            }),
                            count: req.count,
                            timestamp: Some(crate::proto::pdpb::Timestamp {
                                physical: 5000,
                                logical,
                                suffix_bits: 0,
                            }),
                        };
                        let encoded = resp.encode_to_vec();
                        let mut frame = Vec::with_capacity(9 + 5 + encoded.len());
                        let mut fh = [0u8; 9];
                        write_h2_header(&mut fh, 5 + encoded.len(), H2_FRAME_DATA, 0, 1);
                        frame.extend_from_slice(&fh);
                        frame.push(0);
                        frame.extend_from_slice(&(encoded.len() as u32).to_be_bytes());
                        frame.extend_from_slice(&encoded);
                        sock.write_all(&frame).await.unwrap();
                        handled += 1;
                    }
                    _ => {}
                }
            }
            // Send GOAWAY to verify clean stream-closed error reporting.
            let mut goaway = [0u8; 17];
            write_h2_header(&mut goaway[0..9], 8, H2_FRAME_GOAWAY, 0, 0);
            sock.write_all(&goaway).await.unwrap();
        });

        let ctx = Cancellation::default();
        let conn_ctx = Cancellation::default();
        let mut client = RawH2Direct::connect(
            "127.0.0.1",
            addr.port(),
            &addr.to_string(),
            &ctx,
            &conn_ctx,
        )
        .await
        .unwrap();

        // Pipeline 2 batches back-to-back.
        client.send_tso_request(77, 3).unwrap();
        client.send_tso_request(77, 5).unwrap();

        let mut results = Vec::new();
        let mut saw_closed = false;
        for _ in 0..64 {
            match client.pop_next_response() {
                Ok(Some(r)) => results.push(r),
                Ok(None) => {
                    if client.has_pending_writes() {
                        let _ = client.flush_writes();
                    }
                    match client.prepare_park_read() {
                        Ok(_) => {}
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                            client.sock().readable().await.unwrap();
                            let _ = client.try_read_os();
                        }
                        Err(_) => {
                            saw_closed = true;
                            break;
                        }
                    }
                }
                Err(_) => {
                    saw_closed = true;
                    break;
                }
            }
            if results.len() == 2 && saw_closed {
                break;
            }
        }
        server.await.unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!((results[0].physical, results[0].logical, results[0].count), (5000, 3, 3));
        assert_eq!((results[1].physical, results[1].logical, results[1].count), (5000, 8, 5));
        assert!(saw_closed);
    }
}

