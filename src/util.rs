//! Small helpers the rest of the relay shares: the clock, the log, RFC 3339 timestamps,
//! base64 and a constant-time comparison.

use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Where the relay reads the time and waits between retries. Tests use [`TestClock`].
pub trait Clock: Send + Sync {
    /// Wall-clock time in nanoseconds since the Unix epoch.
    fn now_ns(&self) -> i64;
    fn sleep(&self, d: Duration);
}

/// The real clock.
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ns(&self) -> i64 {
        match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(d) => i64::try_from(d.as_nanos()).unwrap_or(i64::MAX),
            Err(_) => 0,
        }
    }

    fn sleep(&self, d: Duration) {
        std::thread::sleep(d);
    }
}

/// A clock that only moves when told to; sleeping advances it instantly.
#[derive(Default)]
pub struct TestClock {
    ns: Mutex<i64>,
}

impl TestClock {
    pub fn at_ms(ms: i64) -> Self {
        TestClock { ns: Mutex::new(ms * 1_000_000) }
    }

    pub fn advance(&self, d: Duration) {
        let mut ns = self.ns.lock().unwrap();
        *ns += i64::try_from(d.as_nanos()).unwrap_or(i64::MAX);
    }
}

impl Clock for TestClock {
    fn now_ns(&self) -> i64 {
        *self.ns.lock().unwrap()
    }

    fn sleep(&self, d: Duration) {
        self.advance(d);
    }
}

/// Where the relay prints its one-line log messages: standard output, or a buffer in tests.
#[derive(Clone, Default)]
pub struct Log {
    capture: Option<Arc<Mutex<String>>>,
}

impl Log {
    pub fn stdout() -> Self {
        Log { capture: None }
    }

    /// A log that keeps its lines in memory; read them with [`Log::captured`].
    pub fn capture() -> Self {
        Log { capture: Some(Arc::new(Mutex::new(String::new()))) }
    }

    /// Prints one line, ignoring a closed pipe.
    pub fn say(&self, line: &str) {
        match &self.capture {
            Some(buf) => {
                let mut buf = buf.lock().unwrap();
                buf.push_str(line);
                buf.push('\n');
            }
            None => {
                let mut out = std::io::stdout().lock();
                let _ = writeln!(out, "{line}");
                let _ = out.flush();
            }
        }
    }

    /// Everything a capturing log has printed so far.
    pub fn captured(&self) -> String {
        match &self.capture {
            Some(buf) => buf.lock().unwrap().clone(),
            None => String::new(),
        }
    }
}

/// Formats a wall-clock time in nanoseconds as RFC 3339 UTC, with as many fractional digits as
/// it needs (none for a whole second), such as `2026-12-26T20:36:48.968Z`.
pub fn timestamp(ns: i64) -> String {
    let secs = ns.div_euclid(1_000_000_000);
    let frac = ns.rem_euclid(1_000_000_000);
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    let mut out = format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    );
    if frac != 0 {
        let digits = format!("{frac:09}");
        out.push('.');
        out.push_str(digits.trim_end_matches('0'));
    }
    out.push('Z');
    out
}

/// The proleptic Gregorian date of a day count since 1970-01-01 (Howard Hinnant's algorithm).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let y = yoe + era * 400 + i64::from(m <= 2);
    (y, m, d)
}

const BASE64_ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Standard base64 with padding.
pub fn base64(data: &[u8]) -> String {
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(BASE64_ALPHABET[((n >> (18 - 6 * i)) & 63) as usize] as char);
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// Whether `a` and `b` are equal, taking the same time wherever they differ.
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamps_are_rfc3339_utc_with_trimmed_fractions() {
        assert_eq!(timestamp(0), "1970-01-01T00:00:00Z");
        assert_eq!(timestamp(1_798_317_408_968_000_000), "2026-12-26T20:36:48.968Z");
        assert_eq!(timestamp(1_798_317_408_968_194_836), "2026-12-26T20:36:48.968194836Z");
        // A leap day, and the last nanosecond of a year.
        assert_eq!(timestamp(951_782_400_000_000_000), "2000-02-29T00:00:00Z");
        assert_eq!(timestamp(1_767_225_599_999_999_999), "2025-12-31T23:59:59.999999999Z");
        assert_eq!(timestamp(-1_000_000_000), "1969-12-31T23:59:59Z");
    }

    #[test]
    fn base64_pads_short_chunks() {
        assert_eq!(base64(b""), "");
        assert_eq!(base64(b"f"), "Zg==");
        assert_eq!(base64(b"fo"), "Zm8=");
        assert_eq!(base64(b"foo"), "Zm9v");
        assert_eq!(base64(&[0xff, 0x00, 0x41]), "/wBB");
        assert_eq!(base64(&[0xfb, 0xff]), "+/8=");
    }

    #[test]
    fn ct_eq_needs_equal_length_and_bytes() {
        assert!(ct_eq(b"s3cret", b"s3cret"));
        assert!(!ct_eq(b"s3cret", b"s3creT"));
        assert!(!ct_eq(b"s3cret", b"s3cret-but-longer"));
        assert!(ct_eq(b"", b""));
    }

    #[test]
    fn the_test_clock_moves_only_when_told() {
        let c = TestClock::at_ms(5);
        assert_eq!(c.now_ns(), 5_000_000);
        c.sleep(Duration::from_millis(500));
        assert_eq!(c.now_ns(), 505_000_000);
    }
}
