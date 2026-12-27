//! Running the relay: checks the flags, opens the store and the listener, starts the forwarding
//! worker, and on `SIGINT` or `SIGTERM` stops accepting requests and forwards what is queued.

use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::sync_channel;
use std::sync::Arc;
use std::time::Duration;

use signal_hook::consts::{SIGINT, SIGTERM};
use signal_hook::iterator::Signals;

use crate::app::{App, Settings, QUEUE_CAPACITY};
use crate::cli::{check_destination, parse, Exit, NAME, VERSION};
use crate::forward::{Forwarder, HttpTransport};
use crate::server::serve;
use crate::store::count_webhooks;
use crate::util::{Clock, Log, SystemClock};

/// Runs the relay with the arguments after the program name and the value of `RELAY_TOKEN`.
/// Returns the process exit code: `0` after a clean stop, `1` when it could not start, `2` for a
/// usage error.
pub fn run(args: Vec<String>, env_token: Option<String>) -> u8 {
    let cli = match parse(args, env_token) {
        Ok(cli) => cli,
        Err(exit @ (Exit::Help | Exit::Version)) => {
            println!("{exit}");
            return 0;
        }
        Err(usage) => {
            eprintln!("{usage}");
            return 2;
        }
    };
    for url in &cli.to {
        if let Some(problem) = check_destination(url) {
            eprintln!("error: {problem}");
            return 2;
        }
    }
    if cli.token.as_deref() == Some("") {
        eprintln!("error: --token / RELAY_TOKEN is set but empty");
        return 2;
    }
    let dir = PathBuf::from(&cli.data_dir);
    if let Err(err) = std::fs::create_dir_all(&dir) {
        eprintln!("error: could not create data directory {}: {err}", dir.display());
        return 1;
    }
    let first_seq = count_webhooks(&dir).unwrap_or(0) + 1;
    let host = if cli.listen_all { "0.0.0.0" } else { "127.0.0.1" };
    let listener = match TcpListener::bind((host, cli.port)) {
        Ok(l) => l,
        Err(err) => {
            eprintln!("error: could not listen on {host}:{}: {err}", cli.port);
            return 1;
        }
    };
    let port = listener.local_addr().map(|a| a.port()).unwrap_or(cli.port);

    let stop = Arc::new(AtomicBool::new(false));
    let mut signals = match Signals::new([SIGINT, SIGTERM]) {
        Ok(s) => s,
        Err(err) => {
            eprintln!("error: could not watch for signals: {err}");
            return 1;
        }
    };
    let signal_handle = signals.handle();
    let signal_thread = {
        let stop = Arc::clone(&stop);
        let wake = SocketAddr::from(([127, 0, 0, 1], port));
        std::thread::spawn(move || {
            for _ in signals.forever() {
                if stop.swap(true, Ordering::SeqCst) {
                    eprintln!("error: stopping now; webhooks still queued are stored but not forwarded");
                    std::process::exit(1);
                }
                // Wake the accept loop so it sees the stop flag.
                let _ = TcpStream::connect_timeout(&wake, Duration::from_secs(1));
            }
        })
    };

    let log = Log::stdout();
    log.say(&format!("{NAME} {VERSION} listening on http://{host}:{port}"));
    log.say(&format!("storing webhooks in {}", dir.display()));
    if cli.to.is_empty() {
        log.say("no destinations configured (--to URL); webhooks are stored only");
    }
    for url in &cli.to {
        log.say(&format!("forwarding to {url}"));
    }
    if cli.token.is_none() {
        log.say("warning: no token set; anyone who can reach this port can list stored webhooks");
    }

    let (jobs, queue) = sync_channel(QUEUE_CAPACITY);
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    let settings = Settings { data_dir: dir.clone(), token: cli.token.clone(), destinations: cli.to.len() };
    let app = Arc::new(App::new(settings, jobs, first_seq, Arc::clone(&clock), log.clone()));
    // Destinations are configured by the operator, and relaying to a local service over plain
    // HTTP is a common use, so both are allowed.
    let forwarder = Forwarder {
        data_dir: dir,
        destinations: cli.to,
        transport: Box::new(HttpTransport::default()),
        clock,
        log: log.clone(),
    };
    let worker = std::thread::spawn(move || {
        // Ends once the queue is closed and everything in it has been forwarded.
        for job in queue {
            forwarder.deliver(&job);
        }
    });

    serve(&listener, Arc::clone(&app), &stop, &log);
    drop(listener);
    app.close_queue();
    let _ = worker.join();
    signal_handle.close();
    let _ = signal_thread.join();
    log.say("stopped");
    0
}
