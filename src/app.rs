//! The HTTP side of the relay: receives webhooks, stores them, queues them for forwarding, and
//! lists what it has stored. It works on parsed requests; `server` reads them off the network.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{SyncSender, TrySendError};
use std::sync::{Arc, Mutex};

use serde::Serialize;

use crate::forward::Job;
use crate::headers::{find_header, forwardable, parse_header_lines, safe_to_store, Header};
use crate::store::{list, make_webhook, save_webhook};
use crate::util::{ct_eq, timestamp, Clock, Log};

/// Webhooks waiting to be forwarded; when full, new webhooks are stored but answered `503`.
pub const QUEUE_CAPACITY: usize = 1024;
/// Default and largest page size for `GET /webhooks`.
pub const DEFAULT_LIST_LIMIT: usize = 50;
pub const MAX_LIST_LIMIT: usize = 500;

/// What the HTTP side needs to know.
pub struct Settings {
    /// Directory holding `webhooks.jsonl` and `deliveries.jsonl`.
    pub data_dir: PathBuf,
    /// When set, `GET /webhooks` requires `Authorization: Bearer <token>`.
    pub token: Option<String>,
    /// How many destinations are configured; with none, webhooks are stored but not queued.
    pub destinations: usize,
}

/// A parsed request. `path` and `query` are the raw bytes of the request target, split at the
/// first `?`; `header_block` is the raw header lines.
#[derive(Clone, Debug, Default)]
pub struct Request {
    pub method: String,
    pub path: Vec<u8>,
    pub query: Vec<u8>,
    pub header_block: Vec<u8>,
    pub body: Vec<u8>,
}

impl Request {
    /// A request from its parts, as tests and the server build it.
    pub fn new(method: &str, target: &[u8], header_block: &[u8], body: &[u8]) -> Self {
        let (path, query) = match target.iter().position(|&b| b == b'?') {
            Some(i) => (&target[..i], &target[i + 1..]),
            None => (target, &[][..]),
        };
        Request {
            method: method.to_string(),
            path: path.to_vec(),
            query: query.to_vec(),
            header_block: header_block.to_vec(),
            body: body.to_vec(),
        }
    }

    /// Every header, in order. None when the header block is not valid UTF-8.
    pub fn headers(&self) -> Vec<Header> {
        std::str::from_utf8(&self.header_block).map(parse_header_lines).unwrap_or_default()
    }
}

/// An answer, before the server frames it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Response {
    pub status: u16,
    pub content_type: String,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

/// The JSON body of an error answer.
#[derive(Serialize)]
struct ErrorBody<'a> {
    code: &'a str,
    message: &'a str,
}

impl Response {
    pub fn text(status: u16, body: &str) -> Self {
        Response {
            status,
            content_type: "text/plain; charset=utf-8".into(),
            headers: Vec::new(),
            body: body.as_bytes().to_vec(),
        }
    }

    pub fn json<T: Serialize>(status: u16, value: &T) -> Self {
        Response {
            status,
            content_type: "application/json".into(),
            headers: Vec::new(),
            body: serde_json::to_vec(value).unwrap_or_default(),
        }
    }

    /// `{"code": ..., "message": ...}` with `status`.
    pub fn error_json(status: u16, code: &str, message: &str) -> Self {
        Response::json(status, &ErrorBody { code, message })
    }

    /// A plain-text answer whose body is the status's reason phrase.
    pub fn status(status: u16) -> Self {
        Response::text(status, &format!("{}\n", reason(status)))
    }

    /// `405` naming the methods the path accepts.
    pub fn wrong_method(allow: &str) -> Self {
        Response::status(405).with_header("Allow", allow)
    }

    pub fn with_header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_string(), value.to_string()));
        self
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        if name.eq_ignore_ascii_case("content-type") {
            return Some(&self.content_type);
        }
        self.headers.iter().find(|(n, _)| n.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }

    pub fn body_text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

/// The reason phrase for the statuses the relay answers with.
pub fn reason(status: u16) -> &'static str {
    match status {
        100 => "Continue",
        200 => "OK",
        202 => "Accepted",
        400 => "Bad Request",
        401 => "Unauthorized",
        404 => "Not Found",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        413 => "Content Too Large",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        503 => "Service Unavailable",
        505 => "HTTP Version Not Supported",
        _ => "Unknown",
    }
}

/// The body of a `202 Accepted` answer to a received webhook.
#[derive(Debug, PartialEq, Eq, Serialize, serde::Deserialize)]
pub struct Accepted {
    pub id: String,
    pub stored: bool,
    pub forwarding_to: u64,
}

/// The value of the `limit` query parameter, clamped to `1..=MAX_LIST_LIMIT`, or
/// [`DEFAULT_LIST_LIMIT`] when it is missing or not a number.
pub fn list_limit(query: &str) -> usize {
    for part in query.split('&') {
        if let Some(("limit", value)) = part.split_once('=') {
            return match value.parse::<u64>() {
                Ok(n) => n.clamp(1, MAX_LIST_LIMIT as u64) as usize,
                Err(_) => DEFAULT_LIST_LIMIT,
            };
        }
    }
    DEFAULT_LIST_LIMIT
}

/// The token of an `Authorization: Bearer <token>` header. The scheme ignores case; a token
/// with spaces or control bytes in it is no token.
pub fn bearer(headers: &[Header]) -> Option<&str> {
    let value = find_header(headers, "authorization")?;
    if value.len() < 7 || !value.as_bytes()[..6].eq_ignore_ascii_case(b"bearer") || value.as_bytes()[6] != b' ' {
        return None;
    }
    let token = value[7..].trim_start_matches(' ');
    (!token.is_empty() && token.bytes().all(|b| b > b' ' && b < 127)).then_some(token)
}

/// Whether a request with `headers` may read the stored webhooks. With no token configured,
/// anyone can; otherwise the request must carry the same bearer token, compared in constant time.
pub fn authorized(headers: &[Header], token: Option<&str>) -> bool {
    let Some(want) = token else { return true };
    let Some(given) = bearer(headers) else { return false };
    ct_eq(given.as_bytes(), want.as_bytes())
}

/// A webhook ID: the receive time in milliseconds and a sequence number, so IDs sort by arrival
/// and stay unique across restarts.
pub fn webhook_id(now_ns: i64, seq: u64) -> String {
    format!("wh_{}_{seq}", now_ns / 1_000_000)
}

/// The relay's HTTP application. Received webhooks go to the job queue; the forwarding worker
/// reads them from the other end.
pub struct App {
    settings: Settings,
    jobs: Mutex<Option<SyncSender<Job>>>,
    next_seq: AtomicU64,
    clock: Arc<dyn Clock>,
    log: Log,
}

impl App {
    /// `first_seq` continues the ID sequence after a restart.
    pub fn new(settings: Settings, jobs: SyncSender<Job>, first_seq: u64, clock: Arc<dyn Clock>, log: Log) -> Self {
        App { settings, jobs: Mutex::new(Some(jobs)), next_seq: AtomicU64::new(first_seq), clock, log }
    }

    /// Stops queueing new webhooks, so the worker ends once it has forwarded the rest.
    pub fn close_queue(&self) {
        self.jobs.lock().unwrap().take();
    }

    pub fn handle(&self, req: &Request) -> Response {
        let reserved = req.path == b"/healthz" || req.path == b"/webhooks";
        match (req.method.as_str(), reserved) {
            ("GET" | "HEAD", true) if req.path == b"/healthz" => Response::text(200, "ok\n"),
            ("GET" | "HEAD", true) => self.list_response(req),
            (_, true) => Response::wrong_method("GET, HEAD"),
            ("POST", false) => self.receive(req),
            (_, false) => Response::wrong_method("POST"),
        }
    }

    /// Answers `GET /webhooks`.
    fn list_response(&self, req: &Request) -> Response {
        if !authorized(&req.headers(), self.settings.token.as_deref()) {
            return Response::error_json(401, "unauthorized", "send Authorization: Bearer <token>")
                .with_header("WWW-Authenticate", "Bearer");
        }
        let query = std::str::from_utf8(&req.query).unwrap_or("");
        match list(&self.settings.data_dir, list_limit(query)) {
            Ok(listing) => Response::json(200, &listing),
            Err(err) => {
                self.log.say(&format!(
                    "error: could not read the store in {}: {err}",
                    self.settings.data_dir.display()
                ));
                Response::error_json(500, "store", "could not read the stored webhooks")
            }
        }
    }

    /// Answers a received webhook: stores it, then queues it for forwarding.
    fn receive(&self, req: &Request) -> Response {
        let seq = self.next_seq.fetch_add(1, Ordering::SeqCst);
        let Ok(path) = std::str::from_utf8(&req.path) else {
            return Response::error_json(400, "bad_path", "the path is not valid UTF-8");
        };
        let query = std::str::from_utf8(&req.query).unwrap_or("");
        let headers = req.headers();
        let now = self.clock.now_ns();
        let id = webhook_id(now, seq);
        let record = make_webhook(
            id.clone(),
            timestamp(now),
            path.to_string(),
            query.to_string(),
            safe_to_store(&headers),
            &req.body,
        );
        if let Err(err) = save_webhook(&self.settings.data_dir, &record) {
            self.log.say(&format!("error: could not store webhook {id}: {err}"));
            return Response::error_json(500, "store", "could not store the webhook");
        }
        self.log.say(&format!("received POST {path} ({} bytes) as {id}", req.body.len()));
        if self.settings.destinations == 0 {
            return Response::json(202, &Accepted { id, stored: true, forwarding_to: 0 });
        }
        let job = Job { id: id.clone(), path: path.to_string(), headers: forwardable(&headers), body: req.body.clone() };
        let sent = match self.jobs.lock().unwrap().as_ref() {
            Some(jobs) => jobs.try_send(job),
            None => Err(TrySendError::Disconnected(job)),
        };
        match sent {
            Ok(()) => Response::json(
                202,
                &Accepted { id, stored: true, forwarding_to: self.settings.destinations as u64 },
            ),
            Err(TrySendError::Full(_)) => {
                self.log.say(&format!("error: forward queue is full; stored {id} but did not queue it"));
                Response::error_json(503, "busy", "stored, but the forward queue is full; retry later")
            }
            Err(TrySendError::Disconnected(_)) => {
                self.log.say(&format!("error: shutting down; stored {id} but did not queue it"));
                Response::error_json(503, "busy", "stored, but the relay is shutting down; retry later")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::headers::REDACTED;
    use crate::store::tests::TempDir;
    use crate::store::{load_webhooks, Listing};
    use crate::util::TestClock;
    use std::sync::mpsc::{sync_channel, Receiver};

    struct Fixture {
        app: App,
        jobs: Receiver<Job>,
        log: Log,
        dir: TempDir,
    }

    fn fixture(token: Option<&str>, destinations: usize, capacity: usize, first_seq: u64, now_ms: i64) -> Fixture {
        let dir = TempDir::new();
        let (tx, rx) = sync_channel(capacity);
        let log = Log::capture();
        let settings = Settings { data_dir: dir.0.clone(), token: token.map(String::from), destinations };
        let app = App::new(settings, tx, first_seq, Arc::new(TestClock::at_ms(now_ms)), log.clone());
        Fixture { app, jobs: rx, log, dir }
    }

    fn call(app: &App, method: &str, target: &str, headers: &str, body: &str) -> Response {
        app.handle(&Request::new(method, target.as_bytes(), headers.as_bytes(), body.as_bytes()))
    }

    #[test]
    fn a_posted_webhook_is_stored_queued_for_forwarding_and_answered_202() {
        let f = fixture(None, 2, 4, 7, 1_798_317_408_968);
        let r = call(
            &f.app,
            "POST",
            "/github/push?delivery=9",
            "Content-Type: application/json\r\nAuthorization: Bearer sender\r\nX-Hub-Signature-256: sha256=f00\r\nHost: relay.test\r\nContent-Length: 14",
            "{\"ref\":\"main\"}",
        );
        assert_eq!(r.status, 202);
        assert_eq!(r.content_type, "application/json");
        assert_eq!(r.body_text(), r#"{"id":"wh_1798317408968_7","stored":true,"forwarding_to":2}"#);

        let stored = load_webhooks(&f.dir.0).unwrap();
        assert_eq!(stored.len(), 1);
        let w = &stored[0];
        assert_eq!(w.id, "wh_1798317408968_7");
        assert_eq!(w.received_at, "2026-12-26T20:36:48.968Z");
        assert_eq!((w.path.as_str(), w.query.as_str()), ("/github/push", "delivery=9"));
        assert_eq!((w.body.as_str(), w.body_encoding.as_str()), ("{\"ref\":\"main\"}", "utf8"));
        assert_eq!(find_header(&w.headers, "content-type"), Some("application/json"));
        assert_eq!(find_header(&w.headers, "authorization"), Some(REDACTED));
        assert_eq!(find_header(&w.headers, "x-hub-signature-256"), Some(REDACTED));

        let job = f.jobs.try_recv().unwrap();
        assert_eq!(job.id, w.id);
        assert_eq!(job.path, "/github/push");
        assert_eq!(job.body, b"{\"ref\":\"main\"}");
        assert_eq!(find_header(&job.headers, "authorization"), Some("Bearer sender"));
        assert_eq!(find_header(&job.headers, "x-hub-signature-256"), Some("sha256=f00"));
        assert_eq!(find_header(&job.headers, "host"), None);
        assert_eq!(find_header(&job.headers, "content-length"), None);

        assert!(f.log.captured().contains("received POST /github/push (14 bytes) as wh_1798317408968_7\n"));
    }

    #[test]
    fn the_root_path_also_receives_and_ids_count_up() {
        let f = fixture(None, 1, 4, 1, 0);
        assert_eq!(call(&f.app, "POST", "/", "", "a").status, 202);
        assert_eq!(call(&f.app, "POST", "/x/y/z", "", "b").status, 202);
        let stored = load_webhooks(&f.dir.0).unwrap();
        assert_eq!(stored.len(), 2);
        assert_eq!((stored[0].id.as_str(), stored[0].path.as_str()), ("wh_0_1", "/"));
        assert_eq!((stored[1].id.as_str(), stored[1].path.as_str()), ("wh_0_2", "/x/y/z"));
        assert_eq!(f.jobs.try_iter().count(), 2);
    }

    #[test]
    fn with_no_destinations_a_webhook_is_stored_but_not_queued() {
        let f = fixture(None, 0, 4, 1, 0);
        let r = call(&f.app, "POST", "/hook", "", "{}");
        assert_eq!(r.status, 202);
        assert!(r.body_text().contains("\"forwarding_to\":0"));
        assert_eq!(load_webhooks(&f.dir.0).unwrap().len(), 1);
        assert_eq!(f.jobs.try_iter().count(), 0);
    }

    #[test]
    fn a_full_forward_queue_answers_503_after_storing_the_webhook() {
        let f = fixture(None, 1, 1, 1, 0);
        assert_eq!(call(&f.app, "POST", "/a", "", "1").status, 202);
        let full = call(&f.app, "POST", "/a", "", "2");
        assert_eq!(full.status, 503);
        assert_eq!(
            full.body_text(),
            r#"{"code":"busy","message":"stored, but the forward queue is full; retry later"}"#
        );
        assert_eq!(load_webhooks(&f.dir.0).unwrap().len(), 2);
        assert_eq!(f.jobs.try_iter().count(), 1);
    }

    #[test]
    fn after_the_queue_closes_webhooks_are_stored_and_answered_503() {
        let f = fixture(None, 1, 4, 1, 0);
        f.app.close_queue();
        assert_eq!(call(&f.app, "POST", "/late", "", "x").status, 503);
        assert_eq!(load_webhooks(&f.dir.0).unwrap().len(), 1);
    }

    #[test]
    fn a_path_that_is_not_utf8_is_refused() {
        let f = fixture(None, 1, 4, 1, 0);
        let r = f.app.handle(&Request::new("POST", b"/caf\xe9", b"", b"x"));
        assert_eq!(r.status, 400);
        assert_eq!(r.body_text(), r#"{"code":"bad_path","message":"the path is not valid UTF-8"}"#);
        assert_eq!(load_webhooks(&f.dir.0).unwrap().len(), 0);
    }

    #[test]
    fn listing_needs_the_bearer_token_when_one_is_set() {
        let f = fixture(Some("s3cret"), 0, 4, 1, 0);
        assert_eq!(call(&f.app, "POST", "/one", "", "1").status, 202);
        assert_eq!(call(&f.app, "POST", "/two", "", "2").status, 202);

        let missing = call(&f.app, "GET", "/webhooks", "", "");
        assert_eq!(missing.status, 401);
        assert_eq!(missing.header("WWW-Authenticate"), Some("Bearer"));
        assert_eq!(
            missing.body_text(),
            r#"{"code":"unauthorized","message":"send Authorization: Bearer <token>"}"#
        );
        assert_eq!(call(&f.app, "GET", "/webhooks", "Authorization: Bearer wrong", "").status, 401);
        assert_eq!(call(&f.app, "GET", "/webhooks", "Authorization: Bearer s3cret-but-longer", "").status, 401);
        assert_eq!(call(&f.app, "GET", "/webhooks", "Authorization: Basic s3cret", "").status, 401);

        let ok = call(&f.app, "GET", "/webhooks?limit=1", "authorization: bearer s3cret", "");
        assert_eq!(ok.status, 200);
        let l: Listing = serde_json::from_slice(&ok.body).unwrap();
        assert_eq!(l.total, 2);
        assert_eq!(l.webhooks.len(), 1);
        assert_eq!(l.webhooks[0].webhook.path, "/two");
    }

    #[test]
    fn listing_is_open_when_no_token_is_set_and_other_methods_get_405() {
        let f = fixture(None, 0, 4, 1, 0);
        assert_eq!(call(&f.app, "GET", "/webhooks", "", "").status, 200);
        let health = call(&f.app, "GET", "/healthz", "", "");
        assert_eq!((health.status, health.body_text().as_str()), (200, "ok\n"));
        let put = call(&f.app, "PUT", "/hook", "", "x");
        assert_eq!((put.status, put.header("Allow")), (405, Some("POST")));
        assert_eq!(call(&f.app, "GET", "/hook", "", "").status, 405);
        let post_list = call(&f.app, "POST", "/webhooks", "", "x");
        assert_eq!((post_list.status, post_list.header("Allow")), (405, Some("GET, HEAD")));
        assert_eq!(call(&f.app, "POST", "/healthz", "", "x").status, 405);
        // Nothing was stored by the refused requests.
        assert_eq!(load_webhooks(&f.dir.0).unwrap().len(), 0);
    }

    #[test]
    fn the_list_limit_defaults_clamps_and_ignores_junk() {
        assert_eq!(list_limit(""), DEFAULT_LIST_LIMIT);
        assert_eq!(list_limit("limit=5"), 5);
        assert_eq!(list_limit("a=1&limit=7"), 7);
        assert_eq!(list_limit("limit=0"), 1);
        assert_eq!(list_limit("limit=100000"), MAX_LIST_LIMIT);
        assert_eq!(list_limit("limit=lots"), DEFAULT_LIST_LIMIT);
        assert_eq!(list_limit("limit=-3"), DEFAULT_LIST_LIMIT);
        assert_eq!(list_limit("mylimit=3"), DEFAULT_LIST_LIMIT);
    }

    #[test]
    fn bearer_tokens_follow_the_scheme() {
        let h = |v: &str| vec![Header::new("Authorization", v)];
        assert_eq!(bearer(&h("Bearer abc")), Some("abc"));
        assert_eq!(bearer(&h("BEARER   abc")), Some("abc"));
        assert_eq!(bearer(&h("Bearer")), None);
        assert_eq!(bearer(&h("Bearer ")), None);
        assert_eq!(bearer(&h("Bearerabc")), None);
        assert_eq!(bearer(&h("Bearer a b")), None);
        assert_eq!(bearer(&h("Béarer abc")), None);
        assert_eq!(bearer(&[]), None);
    }
}
