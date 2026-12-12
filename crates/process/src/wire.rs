#[cfg(feature = "host")]
use corin_core::{CallerIdentity, ErrorPayload};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::{self, BufRead, Read};
use std::path::Path;

pub const DEFAULT_WIRE_PROTOCOL_VERSION: &str = "corin-process/1";
pub const CAPABILITY_STREAM: &str = "stream";
pub const DEFAULT_MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_ALLOWED_FRAME_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WireErrorCodes {
    pub unavailable: String,
    pub disconnected: String,
    pub protocol: String,
}

impl Default for WireErrorCodes {
    fn default() -> Self {
        Self {
            unavailable: "process.unavailable".to_string(),
            disconnected: "process.disconnected".to_string(),
            protocol: "process.protocol".to_string(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireCallerIdentity {
    pub fiber_uid: u64,
    pub plugin: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row_label: Option<String>,
    pub is_root: bool,
}

#[cfg(feature = "host")]
impl From<&CallerIdentity> for WireCallerIdentity {
    fn from(c: &CallerIdentity) -> Self {
        Self {
            fiber_uid: c.fiber_uid,
            plugin: c.plugin.clone(),
            row_label: c.row_label.clone(),
            is_root: c.is_root,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WireErrorPayload {
    pub code: String,
    pub category: String,
    pub certainty: String,
    pub retry: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "serde_json::Value::is_null")]
    pub detail: Value,
}

impl std::fmt::Display for WireErrorPayload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for WireErrorPayload {}

impl WireErrorPayload {
    pub fn new(
        code: impl Into<String>,
        category: impl Into<String>,
        certainty: impl Into<String>,
        retry: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code: code.into(),
            category: category.into(),
            certainty: certainty.into(),
            retry: retry.into(),
            message: message.into(),
            detail: Value::Null,
        }
    }

    pub fn with_detail(mut self, detail: Value) -> Self {
        self.detail = detail;
        self
    }

    pub fn unavailable(codes: &WireErrorCodes, message: impl Into<String>) -> Self {
        Self::new(
            codes.unavailable.clone(),
            "transport",
            "not_executed",
            "safe",
            message,
        )
    }

    pub fn disconnected(codes: &WireErrorCodes, message: impl Into<String>) -> Self {
        Self::new(
            codes.disconnected.clone(),
            "transport",
            "unknown",
            "unknown",
            message,
        )
    }

    pub fn protocol_not_executed(codes: &WireErrorCodes, message: impl Into<String>) -> Self {
        Self::new(
            codes.protocol.clone(),
            "protocol",
            "not_executed",
            "never",
            message,
        )
    }

    pub fn protocol_unknown(codes: &WireErrorCodes, message: impl Into<String>) -> Self {
        Self::new(
            codes.protocol.clone(),
            "protocol",
            "unknown",
            "never",
            message,
        )
    }

    pub fn host_cancel(certainty: &'static str, message: impl Into<String>) -> Self {
        Self::new("host_cancel", "cancel", certainty, "unknown", message)
    }

    pub fn host_lifecycle(certainty: &'static str, message: impl Into<String>) -> Self {
        Self::new("host_lifecycle", "lifecycle", certainty, "unknown", message)
    }

    #[cfg(feature = "host")]
    pub fn to_corin_payload(&self) -> ErrorPayload {
        let non_empty = |s: &str| {
            if s.is_empty() {
                "unknown".to_string()
            } else {
                s.to_string()
            }
        };
        let mut payload = ErrorPayload::new(self.message.clone())
            .with_code(non_empty(&self.code))
            .with_category(non_empty(&self.category))
            .with_certainty(non_empty(&self.certainty))
            .with_retry(non_empty(&self.retry));
        if !self.detail.is_null() {
            payload = payload.with_detail(self.detail.clone());
        }
        payload
    }

    #[cfg(feature = "host")]
    pub fn to_corin_error(&self) -> corin_core::Error {
        Box::new(self.to_corin_payload())
    }
}

#[cfg(feature = "host")]
impl From<&WireErrorPayload> for ErrorPayload {
    fn from(value: &WireErrorPayload) -> Self {
        value.to_corin_payload()
    }
}

#[cfg(feature = "host")]
impl From<WireErrorPayload> for ErrorPayload {
    fn from(value: WireErrorPayload) -> Self {
        value.to_corin_payload()
    }
}

#[cfg(feature = "host")]
impl From<&ErrorPayload> for WireErrorPayload {
    fn from(value: &ErrorPayload) -> Self {
        Self {
            code: value.code.clone(),
            category: value.category.clone(),
            certainty: value.certainty.clone(),
            retry: value.retry.clone(),
            message: value.error.clone(),
            detail: value.detail.clone(),
        }
    }
}

#[cfg(feature = "host")]
impl From<ErrorPayload> for WireErrorPayload {
    fn from(value: ErrorPayload) -> Self {
        Self::from(&value)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HostToWorker {
    Configure {
        id: u64,
        config: Value,
    },
    Req {
        id: u64,
        method: String,
        args: Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        deadline_ms: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        correlation_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        caller: Option<WireCallerIdentity>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        call_id: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_call_id: Option<u64>,
    },
    ReqStream {
        id: u64,
        method: String,
        args: Value,
        #[serde(default)]
        initial_credits: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        deadline_ms: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        correlation_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        caller: Option<WireCallerIdentity>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        call_id: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_call_id: Option<u64>,
    },
    StreamCredit {
        id: u64,
        credits: u32,
    },
    Cancel {
        id: u64,
        reason: String,
    },
    Ping {
        seq: u64,
    },
    Shutdown {
        deadline_ms: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerHello {
    pub proto: String,
    pub worker_version: String,
    pub pid: u32,
    #[serde(default)]
    pub capabilities: Vec<String>,
}

impl WorkerHello {
    pub fn supports_stream(&self) -> bool {
        self.capabilities.iter().any(|c| c == CAPABILITY_STREAM)
    }
}

fn deserialize_some_value<'de, D>(deserializer: D) -> Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Value::deserialize(deserializer).map(Some)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorkerToHost {
    Hello {
        proto: String,
        worker_version: String,
        pid: u32,
        #[serde(default)]
        capabilities: Vec<String>,
    },
    Res {
        id: u64,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "deserialize_some_value"
        )]
        ok: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        err: Option<WireErrorPayload>,
    },
    StreamChunk {
        id: u64,
        chunk: Value,
    },
    StreamEnd {
        id: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        err: Option<WireErrorPayload>,
    },
    Pong {
        seq: u64,
    },
}

#[derive(Debug)]
pub enum BoundedLine {
    Line(Vec<u8>),
    TruncatedEof(Vec<u8>),
    Eof,
    TooLong(usize),
}

pub fn read_bounded_line<R: BufRead>(reader: &mut R, max_bytes: usize) -> io::Result<BoundedLine> {
    let mut buf = Vec::new();
    let drain_cap = max_bytes.saturating_mul(4).max(65_536);
    let drain_to_eol = |reader: &mut R, mut total: usize| -> io::Result<usize> {
        let mut drained = 0usize;
        while drained < drain_cap {
            let avail = match reader.fill_buf() {
                Ok(s) => s,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            };
            if avail.is_empty() {
                break;
            }
            if let Some(nl) = avail.iter().position(|&b| b == b'\n') {
                total = total.saturating_add(nl);
                reader.consume(nl + 1);
                break;
            }
            let n = avail.len();
            total = total.saturating_add(n);
            drained = drained.saturating_add(n);
            reader.consume(n);
        }
        Ok(total)
    };
    loop {
        let available = match reader.fill_buf() {
            Ok(slice) => slice,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        if available.is_empty() {
            return if buf.is_empty() {
                Ok(BoundedLine::Eof)
            } else if buf.len() > max_bytes {
                Ok(BoundedLine::TooLong(buf.len()))
            } else {
                Ok(BoundedLine::TruncatedEof(buf))
            };
        }
        if let Some(nl_pos) = available.iter().position(|&b| b == b'\n') {
            let chunk = &available[..nl_pos];
            let ends_cr =
                chunk.last() == Some(&b'\r') || (chunk.is_empty() && buf.last() == Some(&b'\r'));
            let logical_len = buf
                .len()
                .saturating_add(chunk.len())
                .saturating_sub(usize::from(ends_cr));
            if logical_len > max_bytes {
                reader.consume(nl_pos + 1);
                return Ok(BoundedLine::TooLong(logical_len));
            }
            buf.extend_from_slice(chunk);
            reader.consume(nl_pos + 1);
            if buf.last() == Some(&b'\r') {
                buf.pop();
            }
            return Ok(BoundedLine::Line(buf));
        }
        let avail_len = available.len();
        let next_len = buf.len().saturating_add(avail_len);
        let pending_trailing_cr =
            next_len == max_bytes.saturating_add(1) && available.last() == Some(&b'\r');
        if next_len > max_bytes && !pending_trailing_cr {
            let total = next_len;
            reader.consume(avail_len);
            let total = drain_to_eol(reader, total)?;
            return Ok(BoundedLine::TooLong(total));
        }
        buf.extend_from_slice(available);
        reader.consume(avail_len);
    }
}

pub fn sha256_file_hex(path: &Path) -> io::Result<String> {
    sha256_reader_hex(std::fs::File::open(path)?)
}

/// Digest the exact bytes already captured by the caller, without reopening a path.
pub fn sha256_reader_hex(mut file: impl Read) -> io::Result<String> {
    let mut hasher = Sha256::new();
    let mut chunk = [0u8; 16 * 1024];
    loop {
        let n = file.read(&mut chunk)?;
        if n == 0 {
            break;
        }
        hasher.update(&chunk[..n]);
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{b:02x}");
    }
    Ok(hex)
}

struct Sha256 {
    state: [u32; 8],
    buf: [u8; 64],
    buf_len: usize,
    total_bits: u64,
}

impl Sha256 {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];

    fn new() -> Self {
        Self {
            state: [
                0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
                0x5be0cd19,
            ],
            buf: [0u8; 64],
            buf_len: 0,
            total_bits: 0,
        }
    }

    fn update(&mut self, mut data: &[u8]) {
        self.total_bits = self.total_bits.wrapping_add((data.len() as u64) * 8);
        if self.buf_len > 0 {
            let take = (64 - self.buf_len).min(data.len());
            self.buf[self.buf_len..self.buf_len + take].copy_from_slice(&data[..take]);
            self.buf_len += take;
            data = &data[take..];
            if self.buf_len == 64 {
                let block = self.buf;
                self.compress(&block);
                self.buf_len = 0;
            }
        }
        while data.len() >= 64 {
            let mut block = [0u8; 64];
            block.copy_from_slice(&data[..64]);
            self.compress(&block);
            data = &data[64..];
        }
        if !data.is_empty() {
            self.buf[..data.len()].copy_from_slice(data);
            self.buf_len = data.len();
        }
    }

    fn finalize(mut self) -> [u8; 32] {
        self.buf[self.buf_len] = 0x80;
        self.buf_len += 1;
        if self.buf_len > 56 {
            self.buf[self.buf_len..64].fill(0);
            let block = self.buf;
            self.compress(&block);
            self.buf_len = 0;
        }
        self.buf[self.buf_len..56].fill(0);
        self.buf[56..64].copy_from_slice(&self.total_bits.to_be_bytes());
        let block = self.buf;
        self.compress(&block);

        let mut out = [0u8; 32];
        for (i, word) in self.state.iter().enumerate() {
            out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
        }
        out
    }

    fn compress(&mut self, block: &[u8; 64]) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                block[i * 4],
                block[i * 4 + 1],
                block[i * 4 + 2],
                block[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = self.state;
        for (i, &wi) in w.iter().enumerate() {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = h
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(Self::K[i])
                .wrapping_add(wi);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        let vals = [a, b, c, d, e, f, g, h];
        for (slot, delta) in self.state.iter_mut().zip(vals) {
            *slot = slot.wrapping_add(delta);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn bounded_line_reader_enforces_limit_and_handles_crlf() {
        let mut cursor = Cursor::new(b"{\"a\":1}\r\n{\"b\":2}\n0123456789abcdef\n");
        let BoundedLine::Line(l1) = read_bounded_line(&mut cursor, 12).unwrap() else {
            panic!("expected line 1");
        };
        assert_eq!(l1, br#"{"a":1}"#);
        let BoundedLine::Line(l2) = read_bounded_line(&mut cursor, 12).unwrap() else {
            panic!("expected line 2");
        };
        assert_eq!(l2, br#"{"b":2}"#);
        let BoundedLine::TooLong(n) = read_bounded_line(&mut cursor, 12).unwrap() else {
            panic!("expected TooLong on 16-byte line");
        };
        assert!(n > 12);
        assert!(matches!(
            read_bounded_line(&mut cursor, 12).unwrap(),
            BoundedLine::Eof
        ));
    }

    #[test]
    fn sha256_file_matches_nist_abc_vector() {
        let tmp =
            std::env::temp_dir().join(format!("corin_wire_sha256_{}.tmp", std::process::id()));
        std::fs::write(&tmp, b"abc").unwrap();
        let hex = sha256_file_hex(&tmp).unwrap();
        let _ = std::fs::remove_file(&tmp);
        assert_eq!(
            hex,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }
}

#[cfg(test)]
mod c_proc_2_wire_tests {
    use super::{read_bounded_line, BoundedLine, WireErrorPayload};
    use serde_json::json;
    use std::io::BufReader;

    struct ChunkedReader<'a> {
        chunks: &'a [&'a [u8]],
        idx: usize,
    }
    impl<'a> std::io::Read for ChunkedReader<'a> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            if self.idx >= self.chunks.len() {
                return Ok(0);
            }
            let c = self.chunks[self.idx];
            let n = c.len().min(buf.len());
            buf[..n].copy_from_slice(&c[..n]);
            self.idx += 1;
            Ok(n)
        }
    }

    #[test]
    fn wire_error_payload_preserves_detail_and_bounded_line_drains_oversized_multichunk() {
        let err = WireErrorPayload::new("E_CODE", "business", "executed", "never", "bad")
            .with_detail(json!({"field": "x"}));
        let round: WireErrorPayload =
            serde_json::from_str(&serde_json::to_string(&err).unwrap()).unwrap();
        assert_eq!(round.detail, json!({"field": "x"}));

        let mut crlf_exact = BufReader::new(std::io::Cursor::new(b"12345\r\n"));
        assert!(matches!(
            read_bounded_line(&mut crlf_exact, 5).unwrap(),
            BoundedLine::Line(v) if v == b"12345"
        ));

        let mut reader = BufReader::with_capacity(
            4,
            ChunkedReader {
                chunks: &[b"abcd", b"efgh", b"ij\n", b"ok\n"],
                idx: 0,
            },
        );
        assert!(matches!(
            read_bounded_line(&mut reader, 6).unwrap(),
            BoundedLine::TooLong(_)
        ));
        assert!(matches!(
            read_bounded_line(&mut reader, 6).unwrap(),
            BoundedLine::Line(v) if v == b"ok"
        ));
    }

    #[test]
    fn bounded_line_crlf_at_max_bytes_is_chunk_boundary_independent() {
        let mut split_cr_lf = BufReader::new(ChunkedReader {
            chunks: &[b"12345\r", b"\nnext\n"],
            idx: 0,
        });
        assert!(matches!(
            read_bounded_line(&mut split_cr_lf, 5).unwrap(),
            BoundedLine::Line(v) if v == b"12345"
        ));
        assert!(matches!(
            read_bounded_line(&mut split_cr_lf, 5).unwrap(),
            BoundedLine::Line(v) if v == b"next"
        ));

        let mut split_before_cr = BufReader::new(ChunkedReader {
            chunks: &[b"12345", b"\r", b"\n"],
            idx: 0,
        });
        assert!(matches!(
            read_bounded_line(&mut split_before_cr, 5).unwrap(),
            BoundedLine::Line(v) if v == b"12345"
        ));

        let mut cr_then_non_lf = BufReader::new(ChunkedReader {
            chunks: &[b"12345\r", b"x\n"],
            idx: 0,
        });
        assert!(matches!(
            read_bounded_line(&mut cr_then_non_lf, 5).unwrap(),
            BoundedLine::TooLong(_)
        ));

        let mut cr_then_eof = BufReader::new(ChunkedReader {
            chunks: &[b"12345\r"],
            idx: 0,
        });
        assert!(matches!(
            read_bounded_line(&mut cr_then_eof, 5).unwrap(),
            BoundedLine::TooLong(6)
        ));
    }
}
