//! A small HTTP/1.1 server on `std::net`: reads one request per connection, hands it to the
//! [`App`], and writes the answer with `Connection: close`.

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::app::{reason, App, Request, Response};
use crate::util::Log;

/// Largest webhook body the relay accepts.
pub const MAX_BODY_BYTES: usize = 1_048_576;
/// Largest request line plus headers.
const MAX_HEAD_BYTES: usize = 64 * 1024;
/// How long a client may take to send its request, and to read the answer.
const IO_TIMEOUT: Duration = Duration::from_secs(10);
/// Connections handled at once; more are answered `503` right away.
const MAX_CONNECTIONS: usize = 256;
/// How long a stopping server waits for requests already being handled.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(15);

/// A request line and header block, before the body is read.
#[derive(Debug)]
pub struct Head {
    pub method: String,
    /// The request target reduced to its path and query.
    pub target: Vec<u8>,
    pub header_block: Vec<u8>,
    framing: Framing,
    expect_continue: bool,
}

#[derive(Debug, PartialEq, Eq)]
enum Framing {
    Length(usize),
    Chunked,
}

/// Why a request could not be read: the status to answer with.
#[derive(Debug, PartialEq, Eq)]
pub struct Refused(pub u16);

impl From<io::Error> for Refused {
    fn from(e: io::Error) -> Self {
        match e.kind() {
            io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock => Refused(408),
            _ => Refused(400),
        }
    }
}

/// Reads one line ending in LF, counting it against `budget`.
fn read_line<R: BufRead>(r: &mut R, budget: &mut usize, too_long: u16) -> Result<Vec<u8>, Refused> {
    let mut line = Vec::new();
    r.take(*budget as u64 + 1).read_until(b'\n', &mut line)?;
    if line.len() > *budget {
        return Err(Refused(too_long));
    }
    *budget -= line.len();
    if line.last() != Some(&b'\n') {
        return Err(Refused(400));
    }
    line.pop();
    if line.last() == Some(&b'\r') {
        line.pop();
    }
    Ok(line)
}

/// The path and query of a request target in origin form (`/a?b`) or absolute form
/// (`http://host/a?b`).
fn origin_target(target: &[u8]) -> Option<Vec<u8>> {
    if target.starts_with(b"/") {
        return Some(target.to_vec());
    }
    let lower = target.to_ascii_lowercase();
    let rest = if lower.starts_with(b"http://") {
        &target[7..]
    } else if lower.starts_with(b"https://") {
        &target[8..]
    } else {
        return None;
    };
    match rest.iter().position(|&b| b == b'/' || b == b'?') {
        Some(i) if rest[i] == b'/' => Some(rest[i..].to_vec()),
        Some(i) => Some([b"/", &rest[i..]].concat()),
        None => Some(b"/".to_vec()),
    }
}

/// Reads the request line and headers. `Ok(None)` when the client closed the connection
/// without sending anything.
pub fn read_head<R: BufRead>(r: &mut R) -> Result<Option<Head>, Refused> {
    let mut budget = MAX_HEAD_BYTES;
    if r.fill_buf()?.is_empty() {
        return Ok(None);
    }
    // Tolerate empty lines before the request line (RFC 9112, section 2.2).
    let mut line = read_line(r, &mut budget, 431)?;
    while line.is_empty() {
        line = read_line(r, &mut budget, 431)?;
    }
    let mut parts = line.split(|&b| b == b' ');
    let (Some(method), Some(target), Some(version), None) = (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(Refused(400));
    };
    if !version.starts_with(b"HTTP/1.") {
        return Err(Refused(if version.starts_with(b"HTTP/") { 505 } else { 400 }));
    }
    let method = String::from_utf8(method.to_vec()).map_err(|_| Refused(400))?;
    if method.is_empty() || !method.bytes().all(|b| b.is_ascii_alphabetic()) {
        return Err(Refused(400));
    }
    let target = origin_target(target).ok_or(Refused(400))?;

    let mut header_block = Vec::new();
    let mut length: Option<usize> = None;
    let mut chunked = false;
    let mut expect_continue = false;
    loop {
        let line = read_line(r, &mut budget, 431)?;
        if line.is_empty() {
            break;
        }
        if line[0] == b' ' || line[0] == b'\t' {
            return Err(Refused(400)); // obsolete line folding
        }
        let colon = line.iter().position(|&b| b == b':').ok_or(Refused(400))?;
        let name = &line[..colon];
        if name.is_empty() || name.ends_with(b" ") || name.ends_with(b"\t") {
            return Err(Refused(400));
        }
        let value = String::from_utf8_lossy(&line[colon + 1..]).trim().to_ascii_lowercase();
        if name.eq_ignore_ascii_case(b"content-length") {
            let n: usize = value.parse().map_err(|_| Refused(400))?;
            if length.is_some_and(|l| l != n) {
                return Err(Refused(400));
            }
            length = Some(n);
        } else if name.eq_ignore_ascii_case(b"transfer-encoding") {
            if value != "chunked" {
                return Err(Refused(501));
            }
            chunked = true;
        } else if name.eq_ignore_ascii_case(b"expect") && value == "100-continue" {
            expect_continue = true;
        }
        header_block.extend_from_slice(&line);
        header_block.extend_from_slice(b"\r\n");
    }
    let framing = match (chunked, length) {
        (true, Some(_)) => return Err(Refused(400)),
        (true, None) => Framing::Chunked,
        (false, n) => Framing::Length(n.unwrap_or(0)),
    };
    Ok(Some(Head { method, target, header_block, framing, expect_continue }))
}

/// Whether the body is known to be too large before reading it.
fn declared_too_large(head: &Head, max: usize) -> bool {
    matches!(head.framing, Framing::Length(n) if n > max)
}

/// Reads the body that `head` announces, refusing one longer than `max` bytes with `413`.
pub fn read_body<R: BufRead>(r: &mut R, head: &Head, max: usize) -> Result<Vec<u8>, Refused> {
    match head.framing {
        Framing::Length(n) if n > max => Err(Refused(413)),
        Framing::Length(n) => {
            let mut body = vec![0; n];
            r.read_exact(&mut body)?;
            Ok(body)
        }
        Framing::Chunked => {
            let mut body = Vec::new();
            loop {
                let mut budget = 4096;
                let line = read_line(r, &mut budget, 400)?;
                let size = line.split(|&b| b == b';').next().unwrap_or_default();
                let size = std::str::from_utf8(size).map_err(|_| Refused(400))?.trim();
                let size = usize::from_str_radix(size, 16).map_err(|_| Refused(400))?;
                if size == 0 {
                    break;
                }
                if body.len() + size > max {
                    return Err(Refused(413));
                }
                let start = body.len();
                body.resize(start + size, 0);
                r.read_exact(&mut body[start..])?;
                if !read_line(r, &mut budget, 400)?.is_empty() {
                    return Err(Refused(400));
                }
            }
            // Trailer fields, ignored.
            let mut budget = MAX_HEAD_BYTES;
            while !read_line(r, &mut budget, 431)?.is_empty() {}
            Ok(body)
        }
    }
}

/// Writes `resp` with `Content-Length` and `Connection: close`, leaving out the body for `HEAD`.
pub fn write_response<W: Write>(w: &mut W, resp: &Response, head_only: bool) -> io::Result<()> {
    let mut out = format!("HTTP/1.1 {} {}\r\n", resp.status, reason(resp.status));
    out.push_str(&format!("Content-Type: {}\r\n", resp.content_type));
    out.push_str(&format!("Content-Length: {}\r\n", resp.body.len()));
    for (name, value) in &resp.headers {
        out.push_str(&format!("{name}: {value}\r\n"));
    }
    out.push_str("Connection: close\r\n\r\n");
    let mut bytes = out.into_bytes();
    if !head_only {
        bytes.extend_from_slice(&resp.body);
    }
    w.write_all(&bytes)?;
    w.flush()
}

/// Answers a request that could not be read, then reads and drops what the client is still
/// sending for a moment, so closing the socket does not reset the connection before the client
/// reads the answer.
fn refuse(stream: &mut TcpStream, status: u16) {
    let _ = write_response(stream, &Response::status(status), false);
    let _ = stream.shutdown(Shutdown::Write);
    let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
    let _ = io::copy(&mut stream.take(4 * MAX_BODY_BYTES as u64), &mut io::sink());
}

/// Reads one request from `stream`, answers it, and closes the connection.
pub fn handle_connection(stream: TcpStream, app: &App) {
    let _ = stream.set_read_timeout(Some(IO_TIMEOUT));
    let _ = stream.set_write_timeout(Some(IO_TIMEOUT));
    let Ok(mut write_half) = stream.try_clone() else { return };
    let mut reader = BufReader::new(stream);
    let head = match read_head(&mut reader) {
        Ok(Some(head)) => head,
        Ok(None) => return,
        Err(Refused(status)) => return refuse(&mut write_half, status),
    };
    if declared_too_large(&head, MAX_BODY_BYTES) {
        return refuse(&mut write_half, 413);
    }
    if head.expect_continue && write_half.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").is_err() {
        return;
    }
    let body = match read_body(&mut reader, &head, MAX_BODY_BYTES) {
        Ok(body) => body,
        Err(Refused(status)) => return refuse(&mut write_half, status),
    };
    let req = Request::new(&head.method, &head.target, &head.header_block, &body);
    let resp = app.handle(&req);
    let _ = write_response(&mut write_half, &resp, head.method == "HEAD");
    let _ = write_half.shutdown(Shutdown::Write);
}

/// Accepts connections until `stop` is set and a connection wakes the loop, handling each on its
/// own thread. Then waits for requests already being handled.
pub fn serve(listener: &TcpListener, app: Arc<App>, stop: &AtomicBool, log: &Log) {
    let active = Arc::new(AtomicUsize::new(0));
    for conn in listener.incoming() {
        if stop.load(Ordering::SeqCst) {
            break;
        }
        let mut stream = match conn {
            Ok(s) => s,
            Err(err) => {
                log.say(&format!("error: could not accept a connection: {err}"));
                std::thread::sleep(Duration::from_millis(50));
                continue;
            }
        };
        if active.load(Ordering::SeqCst) >= MAX_CONNECTIONS {
            let _ = stream.set_write_timeout(Some(Duration::from_secs(1)));
            let _ = write_response(&mut stream, &Response::status(503), false);
            continue;
        }
        active.fetch_add(1, Ordering::SeqCst);
        let (app, done) = (Arc::clone(&app), Arc::clone(&active));
        let spawned = std::thread::Builder::new().name("conn".into()).spawn(move || {
            handle_connection(stream, &app);
            done.fetch_sub(1, Ordering::SeqCst);
        });
        if spawned.is_err() {
            active.fetch_sub(1, Ordering::SeqCst);
        }
    }
    let deadline = Instant::now() + DRAIN_TIMEOUT;
    while active.load(Ordering::SeqCst) > 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn head_of(raw: &str) -> Result<Option<Head>, Refused> {
        read_head(&mut Cursor::new(raw.as_bytes().to_vec()))
    }

    fn request_of(raw: &[u8]) -> Result<(Head, Vec<u8>), Refused> {
        let mut r = Cursor::new(raw.to_vec());
        let head = read_head(&mut r)?.unwrap();
        let body = read_body(&mut r, &head, 16)?;
        Ok((head, body))
    }

    #[test]
    fn reads_a_content_length_request() {
        let (head, body) =
            request_of(b"\r\nPOST /stripe?x=1 HTTP/1.1\r\nHost: a\r\nContent-Length: 5\r\nX-When: 10:30\r\n\r\nhelloEXTRA").unwrap();
        assert_eq!(head.method, "POST");
        assert_eq!(head.target, b"/stripe?x=1");
        assert_eq!(head.header_block, b"Host: a\r\nContent-Length: 5\r\nX-When: 10:30\r\n");
        assert!(!head.expect_continue);
        assert_eq!(body, b"hello");
    }

    #[test]
    fn reads_a_chunked_request_with_extensions_and_trailers() {
        let (_, body) = request_of(
            b"POST / HTTP/1.1\nTransfer-Encoding: Chunked\nExpect: 100-continue\n\n4;ext=1\r\nWiki\r\n5\r\npedia\r\n0\r\nX-T: 1\r\n\r\n",
        )
        .unwrap();
        assert_eq!(body, b"Wikipedia");
    }

    #[test]
    fn notices_expect_continue_and_a_missing_body() {
        let (head, body) = request_of(b"POST /a HTTP/1.0\r\nExpect: 100-Continue\r\n\r\n").unwrap();
        assert!(head.expect_continue);
        assert!(body.is_empty());
    }

    #[test]
    fn bodies_over_the_limit_are_refused_with_413() {
        assert_eq!(request_of(b"POST / HTTP/1.1\r\nContent-Length: 17\r\n\r\n").unwrap_err(), Refused(413));
        assert!(request_of(b"POST / HTTP/1.1\r\nContent-Length: 16\r\n\r\n0123456789abcdef").is_ok());
        let chunked = b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n10\r\n0123456789abcdef\r\n1\r\nx\r\n0\r\n\r\n";
        assert_eq!(request_of(chunked).unwrap_err(), Refused(413));
    }

    #[test]
    fn malformed_requests_are_refused() {
        assert_eq!(head_of("").unwrap().map(|h| h.method), None);
        for (raw, status) in [
            ("GARBAGE\r\n\r\n", 400),
            ("POST /a HTTP/2.0\r\n\r\n", 505),
            ("POST * HTTP/1.1\r\n\r\n", 400),
            ("POST /a HTTP/1.1\r\nno-colon\r\n\r\n", 400),
            ("POST /a HTTP/1.1\r\nContent-Length: x\r\n\r\n", 400),
            ("POST /a HTTP/1.1\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\n", 400),
            ("POST /a HTTP/1.1\r\nTransfer-Encoding: gzip\r\n\r\n", 501),
            ("POST /a HTTP/1.1\r\nTransfer-Encoding: chunked\r\nContent-Length: 1\r\n\r\n", 400),
            ("POST /a HTTP/1.1\r\nX-A: 1\r\n folded\r\n\r\n", 400),
            ("POST /a HTTP/1.1\r\nHost: a", 400),
        ] {
            assert_eq!(head_of(raw).unwrap_err(), Refused(status), "{raw:?}");
        }
        let huge = format!("POST /a HTTP/1.1\r\nX-Big: {}\r\n\r\n", "a".repeat(MAX_HEAD_BYTES));
        assert_eq!(head_of(&huge).unwrap_err(), Refused(431));
        assert_eq!(
            request_of(b"POST / HTTP/1.1\r\nContent-Length: 4\r\n\r\nab").unwrap_err(),
            Refused(400)
        );
    }

    #[test]
    fn absolute_targets_keep_only_the_path_and_query() {
        assert_eq!(origin_target(b"http://relay.test/a/b?c=1").unwrap(), b"/a/b?c=1");
        assert_eq!(origin_target(b"HTTPS://relay.test").unwrap(), b"/");
        assert_eq!(origin_target(b"http://relay.test?x").unwrap(), b"/?x");
        assert_eq!(origin_target(b"relay.test:80"), None);
    }

    #[test]
    fn responses_are_framed_and_head_leaves_out_the_body() {
        let resp = Response::text(200, "ok\n").with_header("X-A", "1");
        let mut out = Vec::new();
        write_response(&mut out, &resp, false).unwrap();
        assert_eq!(
            String::from_utf8(out).unwrap(),
            "HTTP/1.1 200 OK\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: 3\r\nX-A: 1\r\nConnection: close\r\n\r\nok\n"
        );
        let mut out = Vec::new();
        write_response(&mut out, &resp, true).unwrap();
        assert!(String::from_utf8(out).unwrap().ends_with("Connection: close\r\n\r\n"));
    }
}
