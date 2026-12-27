//! A local webhook destination for trying the relay. It listens on 127.0.0.1, prints the port it
//! bound on its first line, then prints one JSON line per request it gets.
//!
//!     cargo run --example sink -- --port 9000 --fail-first 2
//!
//! `--port 0` picks any free port. `--fail-first N` answers `500` to the first N requests and
//! `200` after; `--status S` answers S to every request.

#[path = "../tests/support/sink.rs"]
mod sink;

use sink::{Sink, SinkOptions};

fn main() {
    let mut opts = SinkOptions::default();
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        let value = args.next().unwrap_or_default();
        let n: usize = value.parse().unwrap_or_else(|_| {
            eprintln!("usage: sink [--port N] [--fail-first N] [--status S]");
            std::process::exit(2);
        });
        match flag.as_str() {
            "--port" if n <= 65535 => opts.port = n as u16,
            "--fail-first" => opts.fail_first = n,
            "--status" if (100..=599).contains(&n) => opts.status = n as u16,
            _ => {
                eprintln!("usage: sink [--port N] [--fail-first N] [--status S]");
                std::process::exit(2);
            }
        }
    }
    let sink = Sink::start_with(
        opts,
        Some(Box::new(|r| {
            let line = serde_json::json!({
                "status": r.status,
                "path": r.path,
                "body": String::from_utf8_lossy(&r.body),
            });
            println!("{line}");
        })),
    );
    println!("{}", sink.port());
    sink.join();
}
