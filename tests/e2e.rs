//! End-to-end tests for the built relay binary.
//!
//! Everything runs on 127.0.0.1: the relay binary, and in-process destination servers from
//! `tests/support/sink.rs`. Nothing touches the public internet.

mod support;

use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;
use support::sink::{Sink, SinkOptions};

const BINARY: &str = env!("CARGO_BIN_EXE_rust-webhooks");
const TOKEN: &str = "e2e-token";

/// A fresh directory under the system temp directory, removed when dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("rust-webhooks-e2e-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

struct Answer {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Answer {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(n, _)| n.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }

    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or_else(|e| panic!("{e}: {}", String::from_utf8_lossy(&self.body)))
    }
}

/// Reads an HTTP/1.1 answer that ends when the server closes the connection.
fn read_answer(reader: &mut impl BufRead) -> std::io::Result<Answer> {
    let mut status_line = String::new();
    reader.read_line(&mut status_line)?;
    let status = status_line.split_whitespace().nth(1).and_then(|s| s.parse().ok()).unwrap_or(0);
    let mut headers = Vec::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line)?;
        let line = line.trim_end();
        if line.is_empty() {
            break;
        }
        if let Some((n, v)) = line.split_once(':') {
            headers.push((n.trim().to_string(), v.trim().to_string()));
        }
    }
    let mut body = Vec::new();
    reader.read_to_end(&mut body)?;
    Ok(Answer { status, headers, body })
}

/// Sends raw bytes to the relay and reads its answer.
fn raw(port: u16, request: &[u8]) -> std::io::Result<Answer> {
    let mut stream = TcpStream::connect(("127.0.0.1", port))?;
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    stream.write_all(request)?;
    read_answer(&mut BufReader::new(stream))
}

fn request(port: u16, method: &str, target: &str, body: &[u8], headers: &[(&str, &str)]) -> Answer {
    let mut req = format!("{method} {target} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n");
    if !body.is_empty() || method == "POST" {
        req.push_str(&format!("Content-Length: {}\r\n", body.len()));
    }
    for (n, v) in headers {
        req.push_str(&format!("{n}: {v}\r\n"));
    }
    req.push_str("\r\n");
    let mut bytes = req.into_bytes();
    bytes.extend_from_slice(body);
    raw(port, &bytes).unwrap()
}

fn wait_for<T>(what: &str, mut check: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        if let Some(v) = check() {
            return v;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("timed out waiting for {what}");
}

fn read_jsonl(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

fn base64_decode(s: &str) -> Vec<u8> {
    let val = |c: u8| match c {
        b'A'..=b'Z' => c - b'A',
        b'a'..=b'z' => c - b'a' + 26,
        b'0'..=b'9' => c - b'0' + 52,
        b'+' => 62,
        b'/' => 63,
        _ => panic!("bad base64 byte {c}"),
    };
    let bytes: Vec<u8> = s.bytes().filter(|&c| c != b'=').collect();
    let mut out = Vec::new();
    for chunk in bytes.chunks(4) {
        let n = chunk.iter().enumerate().fold(0u32, |acc, (i, &c)| acc | (u32::from(val(c)) << (18 - 6 * i)));
        for i in 0..chunk.len() - 1 {
            out.push((n >> (16 - 8 * i)) as u8);
        }
    }
    out
}

/// A running relay process with its own data directory and captured output.
struct Relay {
    port: u16,
    data_dir: PathBuf,
    log_path: PathBuf,
    child: Child,
}

impl Relay {
    fn start(data_dir: &Path, destinations: &[String], token: Option<&str>) -> Relay {
        let port = free_port();
        let log_path = data_dir.with_file_name(format!("relay-{port}.log"));
        let log = std::fs::File::create(&log_path).unwrap();
        let mut cmd = Command::new(BINARY);
        cmd.args(["--port", &port.to_string(), "--data-dir", data_dir.to_str().unwrap()]);
        for d in destinations {
            cmd.args(["--to", d]);
        }
        cmd.env_remove("RELAY_TOKEN");
        if let Some(t) = token {
            cmd.env("RELAY_TOKEN", t);
        }
        let child = cmd.stdout(log.try_clone().unwrap()).stderr(log).spawn().unwrap();
        let mut relay = Relay { port, data_dir: data_dir.to_path_buf(), log_path, child };
        wait_for("relay to listen", || {
            if let Some(status) = relay.child.try_wait().unwrap() {
                panic!("relay exited early with {status}:\n{}", relay.output());
            }
            let up = raw(port, b"GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n").map(|a| a.status == 200);
            up.unwrap_or(false).then_some(())
        });
        relay
    }

    fn output(&self) -> String {
        std::fs::read_to_string(&self.log_path).unwrap_or_default()
    }

    fn webhooks(&self) -> Vec<Value> {
        read_jsonl(&self.data_dir.join("webhooks.jsonl"))
    }

    fn deliveries(&self) -> Vec<Value> {
        read_jsonl(&self.data_dir.join("deliveries.jsonl"))
    }

    fn signal(&self, name: &str) {
        let ok = Command::new("kill").args([&format!("-{name}"), &self.child.id().to_string()]).status().unwrap();
        assert!(ok.success());
    }

    /// Stops the relay with SIGINT and returns its exit code.
    fn stop(&mut self) -> i32 {
        if self.child.try_wait().unwrap().is_none() {
            self.signal("INT");
        }
        self.wait()
    }

    fn wait(&mut self) -> i32 {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status.code().unwrap_or(-1);
            }
            if Instant::now() > deadline {
                let _ = self.child.kill();
                panic!("relay did not stop:\n{}", self.output());
            }
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn bearer() -> String {
    format!("Bearer {TOKEN}")
}

#[test]
fn stores_forwards_retries_and_lists() {
    let tmp = TempDir::new("main");
    let data = tmp.0.join("data");
    let flaky = Sink::start(SinkOptions { fail_first: 2, ..Default::default() });
    let healthy = Sink::start(SinkOptions::default());
    let down = Sink::start(SinkOptions { status: 503, ..Default::default() });
    let relay = Relay::start(&data, &[flaky.url(), healthy.url(), down.url()], Some(TOKEN));

    let body = br#"{"event":"invoice.paid","amount":4200}"#;
    let answer = request(
        relay.port,
        "POST",
        "/stripe/events?source=test",
        body,
        &[
            ("Content-Type", "application/json"),
            ("Authorization", "Bearer sender-secret"),
            ("Stripe-Signature", "t=1,v1=abc"),
        ],
    );
    assert_eq!(answer.status, 202, "{}", String::from_utf8_lossy(&answer.body));
    let accepted = answer.json();
    let wid = accepted["id"].as_str().unwrap().to_string();
    assert_eq!(accepted["stored"], true);
    assert_eq!(accepted["forwarding_to"], 3);

    // The webhook is on disk before forwarding finishes, with secrets redacted.
    let stored = relay.webhooks();
    assert_eq!(stored.len(), 1);
    let w = &stored[0];
    assert_eq!(w["id"], wid.as_str());
    assert_eq!(w["path"], "/stripe/events");
    assert_eq!(w["query"], "source=test");
    assert_eq!(w["body"], std::str::from_utf8(body).unwrap());
    let received_at = w["received_at"].as_str().unwrap();
    assert!(received_at.len() >= 20 && received_at.ends_with('Z') && &received_at[10..11] == "T", "{received_at}");
    let header = |name: &str| {
        w["headers"].as_array().unwrap().iter().find(|h| h["name"].as_str().unwrap().eq_ignore_ascii_case(name)).map(|h| h["value"].clone())
    };
    assert_eq!(header("authorization").unwrap(), "[redacted]");
    assert_eq!(header("stripe-signature").unwrap(), "[redacted]");
    assert_eq!(header("content-type").unwrap(), "application/json");
    let raw_store = std::fs::read_to_string(data.join("webhooks.jsonl")).unwrap();
    assert!(!raw_store.contains("sender-secret"));

    let deliveries = wait_for("3 deliveries", || {
        let d = relay.deliveries();
        (d.len() == 3).then_some(d)
    });
    let by_dest = |url: &str| deliveries.iter().find(|d| d["destination"] == url).unwrap().clone();
    assert_eq!((by_dest(&flaky.url())["ok"].clone(), by_dest(&flaky.url())["attempts"].clone()), (true.into(), 3.into()));
    assert_eq!((by_dest(&healthy.url())["ok"].clone(), by_dest(&healthy.url())["attempts"].clone()), (true.into(), 1.into()));
    assert_eq!((by_dest(&down.url())["ok"].clone(), by_dest(&down.url())["attempts"].clone()), (false.into(), 4.into()));
    assert_eq!(by_dest(&down.url())["status"], 503);
    assert_eq!(by_dest(&down.url())["error"], "destination answered 503");

    assert_eq!(flaky.requests().len(), 3);
    assert_eq!(healthy.requests().len(), 1);
    assert_eq!(down.requests().len(), 4);
    let got = &healthy.requests()[0];
    assert_eq!(got.method, "POST");
    assert_eq!(got.body, body);
    assert_eq!(got.path, "/in");
    assert_eq!(got.header("content-type"), Some("application/json"));
    assert_eq!(got.header("stripe-signature"), Some("t=1,v1=abc"));
    assert_eq!(got.header("authorization"), Some("Bearer sender-secret"));
    assert_eq!(got.header("x-webhook-relay-id"), Some(wid.as_str()));
    assert_eq!(got.header("x-webhook-relay-path"), Some("/stripe/events"));

    let out = relay.output();
    assert!(out.contains(&format!("received POST /stripe/events ({} bytes) as {wid}", body.len())), "{out}");
    assert!(out.contains(&format!("forwarded {wid} -> {}: ok 200 after 3 attempts", flaky.url())), "{out}");
    assert!(out.contains(&format!("forwarded {wid} -> {}: ok 200 after 1 attempt", healthy.url())), "{out}");
    assert!(
        out.contains(&format!("forwarded {wid} -> {}: FAILED after 4 attempts (destination answered 503)", down.url())),
        "{out}"
    );

    let missing = request(relay.port, "GET", "/webhooks", b"", &[]);
    assert_eq!(missing.status, 401);
    assert_eq!(missing.header("WWW-Authenticate"), Some("Bearer"));
    assert_eq!(request(relay.port, "GET", "/webhooks", b"", &[("Authorization", "Bearer nope")]).status, 401);
    let listed = request(relay.port, "GET", "/webhooks", b"", &[("Authorization", &bearer())]);
    assert_eq!(listed.status, 200);
    assert_eq!(listed.header("Content-Type"), Some("application/json"));
    let listing = listed.json();
    assert_eq!(listing["total"], 1);
    assert_eq!(listing["webhooks"][0]["webhook"]["id"], wid.as_str());
    assert_eq!(listing["webhooks"][0]["deliveries"].as_array().unwrap().len(), 3);
}

#[test]
fn binary_body_round_trips() {
    let tmp = TempDir::new("binary");
    let healthy = Sink::start(SinkOptions::default());
    let relay = Relay::start(&tmp.0.join("data"), &[healthy.url()], Some(TOKEN));
    let body: Vec<u8> = (0..=255).collect();
    let answer = request(relay.port, "POST", "/bin", &body, &[("Content-Type", "application/octet-stream")]);
    assert_eq!(answer.status, 202);
    wait_for("forward", || (!healthy.requests().is_empty()).then_some(()));
    assert_eq!(healthy.requests()[0].body, body);
    let w = &relay.webhooks()[0];
    assert_eq!(w["body_encoding"], "base64");
    assert_eq!(base64_decode(w["body"].as_str().unwrap()), body);
    assert_eq!(w["body_bytes"], 256);
}

#[test]
fn restart_keeps_history_and_continues_ids() {
    let tmp = TempDir::new("restart");
    let data = tmp.0.join("data");
    let mut relay = Relay::start(&data, &[], None);
    assert_eq!(request(relay.port, "POST", "/a", b"1", &[]).status, 202);
    assert_eq!(relay.stop(), 0);
    let out = relay.output();
    assert!(out.contains("stopped"), "{out}");
    assert!(out.contains("webhooks are stored only"), "{out}");
    assert!(out.contains("warning: no token set"), "{out}");

    let again = Relay::start(&data, &[], None);
    let answer = request(again.port, "POST", "/b", b"2", &[]);
    assert_eq!(answer.status, 202);
    assert!(answer.json()["id"].as_str().unwrap().ends_with("_2"));
    let listed = request(again.port, "GET", "/webhooks?limit=10", b"", &[]);
    assert_eq!(listed.status, 200);
    let listing = listed.json();
    assert_eq!(listing["total"], 2);
    let paths: Vec<&str> = listing["webhooks"].as_array().unwrap().iter().map(|x| x["webhook"]["path"].as_str().unwrap()).collect();
    assert_eq!(paths, ["/b", "/a"]);
}

#[test]
fn sigterm_forwards_what_is_queued_before_exiting() {
    let tmp = TempDir::new("drain");
    // Two failures mean the forward takes about a second, so it is still running at SIGTERM.
    let flaky = Sink::start(SinkOptions { fail_first: 2, ..Default::default() });
    let mut relay = Relay::start(&tmp.0.join("data"), &[flaky.url()], Some(TOKEN));
    assert_eq!(request(relay.port, "POST", "/one", b"1", &[]).status, 202);
    assert_eq!(request(relay.port, "POST", "/two", b"2", &[]).status, 202);
    relay.signal("TERM");
    assert_eq!(relay.wait(), 0);
    let deliveries = relay.deliveries();
    assert_eq!(deliveries.len(), 2, "{}", relay.output());
    assert!(deliveries.iter().all(|d| d["ok"] == true));
    let out = relay.output();
    let stopped = out.find("stopped").expect("stopped line");
    assert!(out.rfind("forwarded ").unwrap() < stopped, "{out}");
    // The listener is closed.
    assert!(TcpStream::connect(("127.0.0.1", relay.port)).is_err());
}

#[test]
fn http_edges_are_answered_like_the_blood_relay() {
    let tmp = TempDir::new("edges");
    let healthy = Sink::start(SinkOptions::default());
    let relay = Relay::start(&tmp.0.join("data"), &[healthy.url()], None);

    let health = request(relay.port, "GET", "/healthz", b"", &[]);
    assert_eq!((health.status, health.body.as_slice()), (200, &b"ok\n"[..]));
    let put = request(relay.port, "PUT", "/hook", b"x", &[]);
    assert_eq!((put.status, put.header("Allow")), (405, Some("POST")));
    let post_list = request(relay.port, "POST", "/webhooks", b"x", &[]);
    assert_eq!((post_list.status, post_list.header("Allow")), (405, Some("GET, HEAD")));

    // Over 1 MiB is refused before it is read, and nothing is stored.
    let big = vec![b'a'; 1_048_577];
    assert_eq!(request(relay.port, "POST", "/big", &big, &[]).status, 413);
    let exact = vec![b'a'; 1_048_576];
    assert_eq!(request(relay.port, "POST", "/exact", &exact, &[]).status, 202);

    // A chunked body is read whole and forwarded with a Content-Length.
    let chunked = raw(
        relay.port,
        b"POST /chunked HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n",
    )
    .unwrap();
    assert_eq!(chunked.status, 202);

    // Expect: 100-continue gets an interim answer before the body is sent.
    let mut stream = TcpStream::connect(("127.0.0.1", relay.port)).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    stream.write_all(b"POST /expect HTTP/1.1\r\nHost: x\r\nContent-Length: 3\r\nExpect: 100-continue\r\n\r\n").unwrap();
    let mut reader = BufReader::new(stream.try_clone().unwrap());
    let mut interim = String::new();
    reader.read_line(&mut interim).unwrap();
    assert_eq!(interim, "HTTP/1.1 100 Continue\r\n");
    reader.read_line(&mut interim).unwrap();
    stream.write_all(b"abc").unwrap();
    assert_eq!(read_answer(&mut reader).unwrap().status, 202);

    assert_eq!(raw(relay.port, b"NONSENSE\r\n\r\n").unwrap().status, 400);
    assert_eq!(raw(relay.port, b"POST /x HTTP/1.1\r\nTransfer-Encoding: gzip\r\n\r\n").unwrap().status, 501);

    let paths: Vec<String> = relay.webhooks().iter().map(|w| w["path"].as_str().unwrap().to_string()).collect();
    assert_eq!(paths, ["/exact", "/chunked", "/expect"]);
    wait_for("3 forwards", || (healthy.requests().len() == 3).then_some(()));
    let forwarded = healthy.requests();
    let chunked = forwarded.iter().find(|r| r.header("x-webhook-relay-path") == Some("/chunked")).unwrap();
    assert_eq!(chunked.body, b"hello world");
    assert_eq!(chunked.header("transfer-encoding"), None);
    assert_eq!(chunked.header("content-length"), Some("11"));
    let expect = forwarded.iter().find(|r| r.header("x-webhook-relay-path") == Some("/expect")).unwrap();
    assert_eq!(expect.header("expect"), None);
}

fn run_binary(args: &[&str], env_token: Option<&str>) -> std::process::Output {
    let mut cmd = Command::new(BINARY);
    cmd.args(args).env_remove("RELAY_TOKEN").stdin(Stdio::null());
    if let Some(t) = env_token {
        cmd.env("RELAY_TOKEN", t);
    }
    cmd.output().unwrap()
}

#[test]
fn refuses_a_bad_destination() {
    let tmp = TempDir::new("baddest");
    let data = tmp.0.join("data");
    let out = run_binary(&["--to", "ftp://x.test", "--data-dir", data.to_str().unwrap()], None);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("destination must start with http:// or https://"));
    let out = run_binary(&["--to", "https:///nohost", "--data-dir", data.to_str().unwrap()], None);
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("destination has no host"));
}

#[test]
fn startup_errors_and_flags_have_their_exit_codes() {
    let tmp = TempDir::new("flags");
    let data = tmp.0.join("data");
    let data = data.to_str().unwrap();

    let empty = run_binary(&["--data-dir", data], Some(""));
    assert_eq!(empty.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&empty.stderr).contains("--token / RELAY_TOKEN is set but empty"));

    let unknown = run_binary(&["--nope"], None);
    assert_eq!(unknown.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&unknown.stderr).contains("unexpected argument '--nope'"));

    let bad_port = run_binary(&["--port", "99999"], None);
    assert_eq!(bad_port.status.code(), Some(2));

    let help = run_binary(&["--help"], None);
    assert_eq!(help.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&help.stdout).contains("--to <URL>"));

    let version = run_binary(&["--version"], None);
    assert_eq!(version.status.code(), Some(0));
    assert_eq!(String::from_utf8_lossy(&version.stdout).trim(), format!("rust-webhooks {}", env!("CARGO_PKG_VERSION")));

    let busy = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = busy.local_addr().unwrap().port().to_string();
    let in_use = run_binary(&["--port", &port, "--data-dir", data], None);
    assert_eq!(in_use.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&in_use.stderr).contains(&format!("could not listen on 127.0.0.1:{port}")));

    let file = tmp.0.join("a-file");
    std::fs::write(&file, "x").unwrap();
    let not_dir = run_binary(&["--data-dir", file.join("sub").to_str().unwrap()], None);
    assert_eq!(not_dir.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&not_dir.stderr).contains("could not create data directory"));
}
