//! A local webhook destination for tests and manual runs, on `std::net` only. It listens on
//! 127.0.0.1 and keeps every request it gets. With `fail_first: N`, the first N requests get
//! `500` and later ones `200`; with `status: S`, every request gets S.
//!
//! The end-to-end tests use it in-process, and `examples/sink.rs` runs it from the command line.

#![allow(dead_code)]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

/// One request a sink received.
#[derive(Clone, Debug)]
pub struct Received {
    pub method: String,
    pub path: String,
    /// Header names lowercased; a repeated header keeps its last value.
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
    /// What the sink answered.
    pub status: u16,
}

impl Received {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().rev().find(|(n, _)| n == name).map(|(_, v)| v.as_str())
    }
}

#[derive(Clone, Default)]
pub struct SinkOptions {
    pub port: u16,
    pub fail_first: usize,
    pub status: u16,
}

type OnRequest = Box<dyn Fn(&Received) + Send + Sync>;

/// A running destination and the requests it has received.
pub struct Sink {
    addr: SocketAddr,
    requests: Arc<Mutex<Vec<Received>>>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Sink {
    pub fn start(opts: SinkOptions) -> Sink {
        Sink::start_with(opts, None)
    }

    pub fn start_with(opts: SinkOptions, on_request: Option<OnRequest>) -> Sink {
        let listener = TcpListener::bind(("127.0.0.1", opts.port)).expect("bind sink");
        let addr = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let on_request = Arc::new(on_request);
        let thread = {
            let (requests, stop) = (Arc::clone(&requests), Arc::clone(&stop));
            std::thread::spawn(move || {
                for conn in listener.incoming() {
                    if stop.load(Ordering::SeqCst) {
                        break;
                    }
                    let Ok(stream) = conn else { continue };
                    let (requests, opts, on_request) = (Arc::clone(&requests), opts.clone(), Arc::clone(&on_request));
                    std::thread::spawn(move || {
                        if let Some(r) = answer(stream, &requests, &opts) {
                            if let Some(f) = on_request.as_ref() {
                                f(&r);
                            }
                        }
                    });
                }
            })
        };
        Sink { addr, requests, stop, thread: Some(thread) }
    }

    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    pub fn url(&self) -> String {
        format!("http://{}/in", self.addr)
    }

    pub fn requests(&self) -> Vec<Received> {
        self.requests.lock().unwrap().clone()
    }

    /// Blocks until the sink is stopped from another thread or the process ends.
    pub fn join(mut self) {
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

impl Drop for Sink {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.addr);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// Reads one request (with a `Content-Length` body) and answers it.
fn answer(stream: TcpStream, requests: &Mutex<Vec<Received>>, opts: &SinkOptions) -> Option<Received> {
    let mut reader = BufReader::new(stream.try_clone().ok()?);
    let mut line = String::new();
    reader.read_line(&mut line).ok()?;
    let mut parts = line.split_whitespace();
    let (method, path) = (parts.next()?.to_string(), parts.next()?.to_string());
    let mut headers = Vec::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).ok()?;
        let line = line.trim_end();
        if line.is_empty() {
            break;
        }
        let (name, value) = line.split_once(':')?;
        headers.push((name.trim().to_ascii_lowercase(), value.trim().to_string()));
    }
    let len = headers
        .iter()
        .find(|(n, _)| n == "content-length")
        .and_then(|(_, v)| v.parse().ok())
        .unwrap_or(0);
    let mut body = vec![0; len];
    reader.read_exact(&mut body).ok()?;
    let record = {
        let mut requests = requests.lock().unwrap();
        let n = requests.len() + 1;
        let status = if opts.status != 0 {
            opts.status
        } else if n <= opts.fail_first {
            500
        } else {
            200
        };
        let record = Received { method, path, headers, body, status };
        requests.push(record.clone());
        record
    };
    let mut stream = stream;
    let _ = write!(stream, "HTTP/1.1 {} Sink\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", record.status);
    Some(record)
}
