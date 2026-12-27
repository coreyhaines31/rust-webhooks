//! Forwarding: sends a stored webhook to each destination, retrying a failed attempt a fixed
//! number of times with a fixed delay, and records the outcome.

use std::io::Read;
use std::path::Path;
use std::time::Duration;

use crate::headers::{is_valid_header, Header};
use crate::store::{save_delivery, Delivery};
use crate::util::{timestamp, Clock, Log};

/// Attempts per destination: the first try plus three retries.
pub const MAX_ATTEMPTS: u32 = 4;
/// Wait between attempts to one destination.
pub const RETRY_DELAY: Duration = Duration::from_millis(500);
/// Limit for one attempt, from connecting to reading the whole response.
pub const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(5);
/// The most response body the relay reads from a destination; it only needs the status.
const MAX_RESPONSE_BYTES: u64 = 64 * 1024;

pub const RELAY_ID_HEADER: &str = "X-Webhook-Relay-Id";
pub const RELAY_PATH_HEADER: &str = "X-Webhook-Relay-Path";

/// A received webhook waiting to be forwarded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Job {
    pub id: String,
    pub path: String,
    /// Headers to pass on, already stripped of hop-by-hop headers.
    pub headers: Vec<Header>,
    pub body: Vec<u8>,
}

/// One `POST` to a destination.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutRequest {
    pub url: String,
    pub headers: Vec<Header>,
    pub body: Vec<u8>,
}

/// Sends a request and returns the status the destination answered, or why it did not answer.
pub trait Transport: Send + Sync {
    fn post(&self, req: &OutRequest) -> Result<u16, String>;
}

/// The result of one attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Attempt {
    Delivered { status: u16 },
    /// Worth trying again: no response, a timeout, `408`, `425`, `429` or a `5xx`.
    Retry { status: u16, error: String },
    /// Not worth trying again, such as a `4xx` the destination will keep answering.
    GiveUp { status: u16, error: String },
}

/// Builds the request for one attempt. A received header that is not valid to send (for
/// example one with a control byte in its value) is left out. Repeated headers are joined into
/// one value, and the relay's own `X-Webhook-Relay-*` headers replace any the sender set.
pub fn build_request(dest: &str, job: &Job) -> OutRequest {
    let mut headers: Vec<Header> = Vec::new();
    for h in &job.headers {
        if !is_valid_header(&h.name, &h.value)
            || h.name.eq_ignore_ascii_case(RELAY_ID_HEADER)
            || h.name.eq_ignore_ascii_case(RELAY_PATH_HEADER)
        {
            continue;
        }
        match headers.iter_mut().find(|x| x.name.eq_ignore_ascii_case(&h.name)) {
            Some(prev) => {
                let sep = if h.name.eq_ignore_ascii_case("cookie") { "; " } else { ", " };
                prev.value.push_str(sep);
                prev.value.push_str(&h.value);
            }
            None => headers.push(h.clone()),
        }
    }
    headers.push(Header::new(RELAY_ID_HEADER, &job.id));
    // The path came from a request line, so it has no control bytes; check anyway.
    if is_valid_header(RELAY_PATH_HEADER, &job.path) {
        headers.push(Header::new(RELAY_PATH_HEADER, &job.path));
    }
    OutRequest { url: dest.to_string(), headers, body: job.body.clone() }
}

/// Whether a status is worth another attempt.
pub fn is_retryable_status(status: u16) -> bool {
    matches!(status, 408 | 425 | 429 | 500..=599)
}

/// Sends one attempt and classifies the outcome.
pub fn attempt_once(transport: &dyn Transport, dest: &str, job: &Job) -> Attempt {
    let status = match transport.post(&build_request(dest, job)) {
        Ok(status) => status,
        Err(error) => return Attempt::Retry { status: 0, error },
    };
    if (200..300).contains(&status) {
        return Attempt::Delivered { status };
    }
    let error = format!("destination answered {status}");
    if is_retryable_status(status) {
        Attempt::Retry { status, error }
    } else {
        Attempt::GiveUp { status, error }
    }
}

/// Forwards `job` to `dest`, retrying up to [`MAX_ATTEMPTS`] attempts in all with
/// [`RETRY_DELAY`] between them. `finished_at` is filled in from the clock.
pub fn forward(transport: &dyn Transport, clock: &dyn Clock, dest: &str, job: &Job) -> Delivery {
    let mut attempt = 1;
    loop {
        let (done, ok, status, error) = match attempt_once(transport, dest, job) {
            Attempt::Delivered { status } => (true, true, status, String::new()),
            Attempt::GiveUp { status, error } => (true, false, status, error),
            Attempt::Retry { status, error } => (attempt >= MAX_ATTEMPTS, false, status, error),
        };
        if done {
            return Delivery {
                webhook_id: job.id.clone(),
                destination: dest.to_string(),
                ok,
                status,
                attempts: attempt,
                error,
                finished_at: timestamp(clock.now_ns()),
            };
        }
        clock.sleep(RETRY_DELAY);
        attempt += 1;
    }
}

/// One line for the log about a finished delivery.
pub fn describe_delivery(d: &Delivery) -> String {
    let tries = if d.attempts == 1 { "1 attempt".to_string() } else { format!("{} attempts", d.attempts) };
    if d.ok {
        format!("forwarded {} -> {}: ok {} after {tries}", d.webhook_id, d.destination, d.status)
    } else {
        format!("forwarded {} -> {}: FAILED after {tries} ({})", d.webhook_id, d.destination, d.error)
    }
}

/// What the forwarding worker needs: where to send, how, and where to record the outcome.
pub struct Forwarder {
    pub data_dir: std::path::PathBuf,
    pub destinations: Vec<String>,
    pub transport: Box<dyn Transport>,
    pub clock: std::sync::Arc<dyn Clock>,
    pub log: Log,
}

impl Forwarder {
    /// Forwards `job` to every destination in order, printing and storing each outcome.
    /// Returns the deliveries in destination order.
    pub fn deliver(&self, job: &Job) -> Vec<Delivery> {
        deliver(&self.data_dir, &self.destinations, job, self.transport.as_ref(), self.clock.as_ref(), &self.log)
    }
}

/// Forwards `job` to every destination in order, printing and storing each outcome.
pub fn deliver(
    dir: &Path,
    destinations: &[String],
    job: &Job,
    transport: &dyn Transport,
    clock: &dyn Clock,
    log: &Log,
) -> Vec<Delivery> {
    destinations
        .iter()
        .map(|dest| {
            let d = forward(transport, clock, dest, job);
            log.say(&describe_delivery(&d));
            if let Err(err) = save_delivery(dir, &d) {
                log.say(&format!("error: could not store delivery for {}: {err}", d.webhook_id));
            }
            d
        })
        .collect()
}

/// The real HTTP client. It does not follow redirects, so a `3xx` is recorded as the answer.
pub struct HttpTransport {
    agent: ureq::Agent,
}

impl Default for HttpTransport {
    fn default() -> Self {
        let agent = ureq::AgentBuilder::new()
            .timeout_connect(ATTEMPT_TIMEOUT)
            .timeout(ATTEMPT_TIMEOUT)
            .redirects(0)
            .build();
        HttpTransport { agent }
    }
}

impl Transport for HttpTransport {
    fn post(&self, req: &OutRequest) -> Result<u16, String> {
        let mut r = self.agent.post(&req.url);
        for h in &req.headers {
            r = r.set(&h.name, &h.value);
        }
        let resp = match r.send_bytes(&req.body) {
            Ok(resp) => resp,
            Err(ureq::Error::Status(_, resp)) => resp,
            Err(ureq::Error::Transport(t)) => return Err(t.to_string()),
        };
        let status = resp.status();
        // Read (a bounded part of) the answer so the destination sees a clean exchange.
        let _ = std::io::copy(&mut resp.into_reader().take(MAX_RESPONSE_BYTES), &mut std::io::sink());
        Ok(status)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::headers::find_header;
    use crate::store::load_deliveries;
    use crate::store::tests::TempDir;
    use crate::util::TestClock;
    use std::sync::Mutex;

    /// Answers each request by the path of its URL and keeps what it was sent.
    #[derive(Default)]
    struct Stub {
        answers: Vec<(&'static str, Result<u16, String>)>,
        requests: Mutex<Vec<OutRequest>>,
    }

    impl Stub {
        fn on(mut self, path: &'static str, answer: Result<u16, String>) -> Self {
            self.answers.push((path, answer));
            self
        }

        fn requests(&self) -> Vec<OutRequest> {
            self.requests.lock().unwrap().clone()
        }
    }

    impl Transport for Stub {
        fn post(&self, req: &OutRequest) -> Result<u16, String> {
            self.requests.lock().unwrap().push(req.clone());
            self.answers
                .iter()
                .find(|(p, _)| req.url.ends_with(p))
                .map(|(_, a)| a.clone())
                .unwrap_or(Ok(404))
        }
    }

    fn job_of(body: &str) -> Job {
        Job {
            id: "wh_1_1".into(),
            path: "/stripe".into(),
            headers: vec![
                Header::new("Content-Type", "application/json"),
                Header::new("X-Hub-Signature-256", "sha256=f00"),
            ],
            body: body.as_bytes().to_vec(),
        }
    }

    #[test]
    fn a_destination_that_answers_2xx_gets_one_attempt_carrying_the_webhook() {
        let stub = Stub::default().on("/ok", Ok(204));
        let clock = TestClock::default();
        let d = forward(&stub, &clock, "https://dest.test/ok", &job_of("{\"a\":1}"));
        assert!(d.ok);
        assert_eq!((d.status, d.attempts, d.error.as_str()), (204, 1, ""));
        assert_eq!(d.webhook_id, "wh_1_1");
        assert_eq!(d.destination, "https://dest.test/ok");
        assert_eq!(clock.now_ns(), 0);

        let reqs = stub.requests();
        assert_eq!(reqs.len(), 1);
        assert_eq!(reqs[0].url, "https://dest.test/ok");
        assert_eq!(find_header(&reqs[0].headers, "Content-Type"), Some("application/json"));
        assert_eq!(find_header(&reqs[0].headers, "X-Hub-Signature-256"), Some("sha256=f00"));
        assert_eq!(find_header(&reqs[0].headers, "X-Webhook-Relay-Id"), Some("wh_1_1"));
        assert_eq!(find_header(&reqs[0].headers, "X-Webhook-Relay-Path"), Some("/stripe"));
        assert_eq!(reqs[0].body, b"{\"a\":1}");
    }

    #[test]
    fn a_header_that_is_not_valid_to_send_is_left_out_and_the_rest_still_go() {
        let stub = Stub::default().on("/ok", Ok(200));
        let mut job = job_of("{}");
        job.headers.push(Header::new("X-Bad", "a\u{1}b"));
        job.headers.push(Header::new("X-Good", "yes"));
        let d = forward(&stub, &TestClock::default(), "https://dest.test/ok", &job);
        assert!(d.ok);
        let reqs = stub.requests();
        assert_eq!(find_header(&reqs[0].headers, "X-Bad"), None);
        assert_eq!(find_header(&reqs[0].headers, "X-Good"), Some("yes"));
    }

    #[test]
    fn repeated_headers_are_joined_and_relay_headers_cannot_be_spoofed() {
        let mut job = job_of("{}");
        job.headers.push(Header::new("Accept", "a"));
        job.headers.push(Header::new("accept", "b"));
        job.headers.push(Header::new("Cookie", "x=1"));
        job.headers.push(Header::new("Cookie", "y=2"));
        job.headers.push(Header::new("x-webhook-relay-id", "forged"));
        let req = build_request("http://d.test/", &job);
        assert_eq!(find_header(&req.headers, "accept"), Some("a, b"));
        assert_eq!(find_header(&req.headers, "cookie"), Some("x=1; y=2"));
        let ids: Vec<_> = req.headers.iter().filter(|h| h.name.eq_ignore_ascii_case(RELAY_ID_HEADER)).collect();
        assert_eq!(ids.len(), 1);
        assert_eq!(ids[0].value, "wh_1_1");
    }

    #[test]
    fn a_destination_that_keeps_failing_gets_four_attempts_500_ms_apart() {
        let stub = Stub::default().on("/down", Ok(503));
        let clock = TestClock::default();
        let d = forward(&stub, &clock, "https://dest.test/down", &job_of("{}"));
        assert!(!d.ok);
        assert_eq!(d.status, 503);
        assert_eq!(d.attempts, MAX_ATTEMPTS);
        assert_eq!(d.error, "destination answered 503");
        assert_eq!(stub.requests().len(), 4);
        // Three waits between four attempts.
        assert_eq!(clock.now_ns(), 3 * 500_000_000);
    }

    #[test]
    fn a_connection_failure_is_retried() {
        let stub = Stub::default().on("/gone", Err("connection refused".into()));
        let d = forward(&stub, &TestClock::default(), "https://dest.test/gone", &job_of("{}"));
        assert!(!d.ok);
        assert_eq!((d.status, d.attempts), (0, 4));
        assert!(d.error.contains("connection refused"));
    }

    #[test]
    fn a_4xx_other_than_408_425_and_429_is_not_retried() {
        let stub = Stub::default().on("/missing", Ok(404)).on("/slow-down", Ok(429)).on("/moved", Ok(301));
        let clock = TestClock::default();
        let gone = forward(&stub, &clock, "https://dest.test/missing", &job_of("{}"));
        assert!(!gone.ok);
        assert_eq!((gone.status, gone.attempts), (404, 1));
        assert_eq!(clock.now_ns(), 0);
        let moved = forward(&stub, &clock, "https://dest.test/moved", &job_of("{}"));
        assert_eq!((moved.ok, moved.status, moved.attempts), (false, 301, 1));
        let limited = forward(&stub, &clock, "https://dest.test/slow-down", &job_of("{}"));
        assert!(!limited.ok);
        assert_eq!((limited.status, limited.attempts), (429, 4));
    }

    #[test]
    fn retryable_statuses() {
        for s in [408, 425, 429, 500, 501, 502, 503, 504, 599] {
            assert!(is_retryable_status(s), "{s}");
        }
        for s in [200, 301, 400, 401, 404, 409, 410, 422, 600] {
            assert!(!is_retryable_status(s), "{s}");
        }
    }

    #[test]
    fn deliver_forwards_to_every_destination_then_prints_and_stores_each_outcome() {
        let dir = TempDir::new();
        let stub = Stub::default().on("/a", Ok(200)).on("/b", Ok(400));
        let log = Log::capture();
        let dests = vec!["https://one.test/a".to_string(), "https://two.test/b".to_string()];
        let ds = deliver(&dir.0, &dests, &job_of("{}"), &stub, &TestClock::default(), &log);
        assert_eq!(ds.len(), 2);
        assert!(ds[0].ok && !ds[1].ok);
        let stored = load_deliveries(&dir.0).unwrap();
        assert_eq!(stored.len(), 2);
        assert_eq!(stored[0].destination, "https://one.test/a");
        assert_eq!(stored[1].status, 400);
        let out = log.captured();
        assert!(out.contains("forwarded wh_1_1 -> https://one.test/a: ok 200 after 1 attempt\n"), "{out}");
        assert!(out.contains("forwarded wh_1_1 -> https://two.test/b: FAILED after 1 attempt (destination answered 400)\n"));
    }

    /// The real client against a local server: the request it sends, and a refused connection.
    #[test]
    fn the_http_transport_posts_the_body_and_headers() {
        use std::io::{BufRead, BufReader, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream);
            let mut head = String::new();
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line == "\r\n" {
                    break;
                }
                head.push_str(&line);
            }
            let len: usize = head
                .lines()
                .find_map(|l| l.to_ascii_lowercase().strip_prefix("content-length:").map(|v| v.trim().parse().unwrap()))
                .unwrap();
            let mut body = vec![0; len];
            reader.read_exact(&mut body).unwrap();
            reader.get_mut().write_all(b"HTTP/1.1 418 I'm a teapot\r\nContent-Length: 2\r\n\r\nno").unwrap();
            (head, body)
        });
        let req = build_request(&format!("http://{addr}/in"), &job_of("{\"a\":1}"));
        assert_eq!(HttpTransport::default().post(&req), Ok(418));
        let (head, body) = server.join().unwrap();
        assert!(head.starts_with("POST /in HTTP/1.1\r\n"), "{head}");
        assert!(head.contains("X-Hub-Signature-256: sha256=f00\r\n"), "{head}");
        assert!(head.contains("X-Webhook-Relay-Id: wh_1_1\r\n"), "{head}");
        assert_eq!(body, b"{\"a\":1}");

        // Nothing listens on this port any more.
        let closed = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        let err = HttpTransport::default().post(&build_request(&format!("http://{closed}/"), &job_of(""))).unwrap_err();
        assert!(err.to_ascii_lowercase().contains("connect"), "{err}");
    }
}
