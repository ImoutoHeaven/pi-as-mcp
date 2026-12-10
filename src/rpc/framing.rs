//! Strict `\n`-only JSONL framing and bounded diagnostic ring buffer (`docs/design.md` §4.1).

use serde_json::Value;

/// Maximum retained bytes for stderr and non-JSON stdout diagnostics (4 KiB).
pub const DIAGNOSTIC_RING_CAP: usize = 4 * 1024;

/// Bounded UTF-8-safe ring buffer retaining the trailing [`DIAGNOSTIC_RING_CAP`] bytes
/// of diagnostic output (stderr and malformed/non-JSON stdout lines).
#[derive(Debug, Clone)]
pub struct DiagnosticRing {
    buf: Vec<u8>,
    cap: usize,
}

impl Default for DiagnosticRing {
    fn default() -> Self {
        Self::new(DIAGNOSTIC_RING_CAP)
    }
}

impl DiagnosticRing {
    /// Create a new diagnostic ring with the given byte capacity.
    pub fn new(cap: usize) -> Self {
        Self {
            buf: Vec::with_capacity(cap.min(DIAGNOSTIC_RING_CAP)),
            cap,
        }
    }

    /// Append raw bytes, discarding the oldest bytes when capacity is exceeded.
    pub fn push_bytes(&mut self, bytes: &[u8]) {
        if self.cap == 0 || bytes.is_empty() {
            return;
        }
        if bytes.len() >= self.cap {
            self.buf.clear();
            self.buf.extend_from_slice(&bytes[bytes.len() - self.cap..]);
            return;
        }
        let overflow = (self.buf.len() + bytes.len()).saturating_sub(self.cap);
        if overflow > 0 {
            self.buf.drain(..overflow);
        }
        self.buf.extend_from_slice(bytes);
    }

    /// Append a diagnostic line (adding a trailing `\n` if not already present).
    pub fn push_line(&mut self, line: &str) {
        self.push_bytes(line.as_bytes());
        if !line.ends_with('\n') {
            self.push_bytes(b"\n");
        }
    }

    /// Whether the ring buffer is empty.
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    /// Current retained byte length.
    pub fn len(&self) -> usize {
        self.buf.len()
    }

    /// Render the retained tail as a lossy UTF-8 string, skipping any leading partial
    /// UTF-8 continuation bytes left over after ring truncation.
    pub fn as_text(&self) -> String {
        let mut start = 0;
        while start < self.buf.len() && (self.buf[start] & 0b1100_0000) == 0b1000_0000 {
            start += 1;
        }
        String::from_utf8_lossy(&self.buf[start..]).into_owned()
    }
}

/// One framed record emitted by [`JsonlFramer`].
#[derive(Debug, Clone, PartialEq)]
pub enum FramedRecord {
    /// Successfully parsed JSON value.
    Json(Value),
    /// Non-JSON or invalid-UTF-8 stdout line captured for diagnostics.
    NonJson(String),
}

/// Strict `0x0A` (`\n`)-only JSONL byte framer (`docs/design.md` §4.1).
///
/// - Splits byte chunks strictly on `0x0A` (`\n`).
/// - Strips at most one trailing `0x0D` (`\r`).
/// - Skips blank (empty or ASCII/Unicode whitespace-only) lines.
/// - Handles partial UTF-8 multibyte sequences split across arbitrary chunk boundaries.
/// - Never splits on Unicode line/paragraph separators (`U+2028` / `U+2029`).
#[derive(Debug, Default)]
pub struct JsonlFramer {
    buf: Vec<u8>,
}

impl JsonlFramer {
    /// Create an empty framer.
    pub fn new() -> Self {
        Self { buf: Vec::new() }
    }

    /// Push a raw stdout byte chunk and return all complete framed records.
    pub fn push_bytes(&mut self, chunk: &[u8]) -> Vec<FramedRecord> {
        let mut out = Vec::new();
        if chunk.is_empty() {
            return out;
        }

        let mut start = 0;
        for (idx, &b) in chunk.iter().enumerate() {
            if b == b'\n' {
                let record = if self.buf.is_empty() {
                    parse_raw_line(&chunk[start..idx])
                } else {
                    self.buf.extend_from_slice(&chunk[start..idx]);
                    let parsed = parse_raw_line(&self.buf);
                    self.buf.clear();
                    parsed
                };
                if let Some(rec) = record {
                    out.push(rec);
                }
                start = idx + 1;
            }
        }

        if start < chunk.len() {
            self.buf.extend_from_slice(&chunk[start..]);
        }

        out
    }

    /// Flush any remaining unterminated bytes at EOF.
    pub fn finish(&mut self) -> Option<FramedRecord> {
        if self.buf.is_empty() {
            return None;
        }
        let parsed = parse_raw_line(&self.buf);
        self.buf.clear();
        parsed
    }
}

fn parse_raw_line(raw: &[u8]) -> Option<FramedRecord> {
    let stripped = raw.strip_suffix(b"\r").unwrap_or(raw);
    match std::str::from_utf8(stripped) {
        Ok(text) => {
            if text.trim().is_empty() {
                return None;
            }
            match serde_json::from_str::<Value>(text) {
                Ok(val) => Some(FramedRecord::Json(val)),
                Err(_) => Some(FramedRecord::NonJson(text.to_string())),
            }
        }
        Err(_) => {
            let lossy = String::from_utf8_lossy(stripped);
            if lossy.trim().is_empty() {
                return None;
            }
            Some(FramedRecord::NonJson(lossy.into_owned()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn splits_crlf_and_skips_blank_lines() {
        let mut framer = JsonlFramer::new();
        let input = b"\n\r\n   \r\n{\"a\":1}\r\n\t \n{\"b\":2}\n";
        let records = framer.push_bytes(input);
        assert_eq!(
            records,
            vec![
                FramedRecord::Json(json!({"a": 1})),
                FramedRecord::Json(json!({"b": 2})),
            ]
        );
        assert_eq!(framer.finish(), None);
    }

    #[test]
    fn strips_at_most_one_trailing_cr() {
        let mut framer = JsonlFramer::new();
        // A bare `\r\r\n` has one `\r` stripped and the remaining `\r` is whitespace-only -> skipped.
        // A valid JSON line ending in `\r\n` parses cleanly.
        let records = framer.push_bytes(b"{\"ok\":true}\r\n");
        assert_eq!(records, vec![FramedRecord::Json(json!({"ok": true}))]);

        // Two trailing `\r` inside a non-JSON line keeps one `\r` (does not strip all `\r`).
        let records = framer.push_bytes(b"hello\r\r\n");
        assert_eq!(records, vec![FramedRecord::NonJson("hello\r".to_string())]);
    }

    #[test]
    fn handles_split_multibyte_utf8_across_chunks() {
        let mut framer = JsonlFramer::new();
        let full = "{\"text\":\"你好世界🚀\"}\n".as_bytes();
        // Split every single byte to exercise every UTF-8 continuation boundary.
        let mut all = Vec::new();
        for byte in full {
            all.extend(framer.push_bytes(&[*byte]));
        }
        assert_eq!(all, vec![FramedRecord::Json(json!({"text": "你好世界🚀"}))]);
    }

    #[test]
    fn never_splits_on_unicode_line_or_paragraph_separators() {
        let mut framer = JsonlFramer::new();
        // Literal UTF-8 U+2028 (E2 80 A8) and U+2029 (E2 80 A9) inside a JSON string.
        let line = "{\"msg\":\"before\u{2028}middle\u{2029}after\"}\n";
        let records = framer.push_bytes(line.as_bytes());
        assert_eq!(
            records,
            vec![FramedRecord::Json(
                json!({"msg": "before\u{2028}middle\u{2029}after"})
            )]
        );
    }

    #[test]
    fn malformed_json_and_diagnostic_ring_bounded_4kib() {
        let mut framer = JsonlFramer::new();
        let mut ring = DiagnosticRing::default();

        let records = framer.push_bytes(b"not json at all\n{\"ok\":1}\n{broken\n");
        assert_eq!(records.len(), 3);
        assert_eq!(records[0], FramedRecord::NonJson("not json at all".into()));
        assert_eq!(records[1], FramedRecord::Json(json!({"ok": 1})));
        assert_eq!(records[2], FramedRecord::NonJson("{broken".into()));

        for rec in &records {
            if let FramedRecord::NonJson(line) = rec {
                ring.push_line(line);
            }
        }
        assert_eq!(ring.as_text(), "not json at all\n{broken\n");

        // Overflow past 4 KiB and verify bounded retention + UTF-8 safety.
        let big = "你".repeat(2000); // 6000 bytes
        ring.push_bytes(big.as_bytes());
        assert!(ring.len() <= DIAGNOSTIC_RING_CAP);
        let text = ring.as_text();
        assert!(!text.is_empty());
        assert!(text.chars().all(|c| c == '你'));
    }
}
