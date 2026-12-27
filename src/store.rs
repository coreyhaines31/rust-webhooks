//! Local storage: two append-only JSON Lines files in the data directory. `webhooks.jsonl` gets
//! one line per received webhook; `deliveries.jsonl` gets one line per finished forward.

use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::Path;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::headers::Header;
use crate::util::base64;

pub const WEBHOOKS_FILE: &str = "webhooks.jsonl";
pub const DELIVERIES_FILE: &str = "deliveries.jsonl";

/// One received webhook, as stored. `body` is the body text when it is valid UTF-8
/// (`body_encoding: "utf8"`), otherwise standard base64 (`body_encoding: "base64"`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Webhook {
    pub id: String,
    pub received_at: String,
    pub path: String,
    pub query: String,
    pub headers: Vec<Header>,
    pub body: String,
    pub body_encoding: String,
    pub body_bytes: u64,
}

/// The outcome of forwarding one webhook to one destination, after any retries.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Delivery {
    pub webhook_id: String,
    pub destination: String,
    pub ok: bool,
    /// The last HTTP status the destination answered, or `0` when it never answered.
    pub status: u16,
    pub attempts: u32,
    /// Why the last attempt failed; empty when `ok`.
    pub error: String,
    pub finished_at: String,
}

/// A stored webhook with the deliveries recorded for it so far, as the list endpoint returns it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Listed {
    pub webhook: Webhook,
    pub deliveries: Vec<Delivery>,
}

/// The list endpoint's response body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Listing {
    pub total: u64,
    pub webhooks: Vec<Listed>,
}

/// Builds the stored record for a webhook body, choosing the body encoding.
pub fn make_webhook(
    id: String,
    received_at: String,
    path: String,
    query: String,
    headers: Vec<Header>,
    body: &[u8],
) -> Webhook {
    let (text, encoding) = match std::str::from_utf8(body) {
        Ok(s) => (s.to_string(), "utf8"),
        Err(_) => (base64(body), "base64"),
    };
    Webhook {
        id,
        received_at,
        path,
        query,
        headers,
        body: text,
        body_encoding: encoding.to_string(),
        body_bytes: body.len() as u64,
    }
}

/// Appends one JSON line to `path`, creating the file when it is missing. The line is written
/// with a single `write` so concurrent appenders do not interleave within a line.
pub fn append_line(path: &Path, json: &str) -> io::Result<()> {
    let mut line = String::with_capacity(json.len() + 1);
    line.push_str(json);
    line.push('\n');
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    file.write_all(line.as_bytes())
}

fn save<T: Serialize>(path: &Path, value: &T) -> io::Result<()> {
    let json = serde_json::to_string(value).map_err(io::Error::other)?;
    append_line(path, &json)
}

pub fn save_webhook(dir: &Path, w: &Webhook) -> io::Result<()> {
    save(&dir.join(WEBHOOKS_FILE), w)
}

pub fn save_delivery(dir: &Path, d: &Delivery) -> io::Result<()> {
    save(&dir.join(DELIVERIES_FILE), d)
}

/// Every record in a JSON Lines file, oldest first, or none when the file does not exist yet.
/// A line that does not decode (for example one cut short by a crash) is skipped. A file that is
/// not valid UTF-8 is an error.
fn load<T: DeserializeOwned>(path: &Path) -> io::Result<Vec<T>> {
    let text = match std::fs::read_to_string(path) {
        Ok(t) => t,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    Ok(text
        .lines()
        .filter(|l| !l.trim().is_empty())
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect())
}

pub fn load_webhooks(dir: &Path) -> io::Result<Vec<Webhook>> {
    load(&dir.join(WEBHOOKS_FILE))
}

pub fn load_deliveries(dir: &Path) -> io::Result<Vec<Delivery>> {
    load(&dir.join(DELIVERIES_FILE))
}

/// The newest `limit` webhooks, newest first, each with its deliveries.
pub fn list(dir: &Path, limit: usize) -> io::Result<Listing> {
    let all = load_webhooks(dir)?;
    let deliveries = load_deliveries(dir)?;
    let webhooks = all
        .iter()
        .rev()
        .take(limit)
        .map(|w| Listed {
            webhook: w.clone(),
            deliveries: deliveries.iter().filter(|d| d.webhook_id == w.id).cloned().collect(),
        })
        .collect();
    Ok(Listing { total: all.len() as u64, webhooks })
}

/// How many webhooks are stored; the relay continues its ID sequence from here on restart.
pub fn count_webhooks(dir: &Path) -> io::Result<u64> {
    Ok(load_webhooks(dir)?.len() as u64)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::util::timestamp;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// A fresh directory under the system temp directory, removed when dropped.
    pub(crate) struct TempDir(pub PathBuf);

    impl TempDir {
        pub(crate) fn new() -> Self {
            static N: AtomicUsize = AtomicUsize::new(0);
            let n = N.fetch_add(1, Ordering::SeqCst);
            let dir = std::env::temp_dir().join(format!("rust-webhooks-unit-{}-{n}", std::process::id()));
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

    fn sample(id: &str, body: &str) -> Webhook {
        make_webhook(id.into(), "2026-12-26T00:00:00Z".into(), "/hooks/a".into(), String::new(), vec![], body.as_bytes())
    }

    fn delivery_for(id: &str, dest: &str, ok: bool) -> Delivery {
        Delivery {
            webhook_id: id.into(),
            destination: dest.into(),
            ok,
            status: if ok { 200 } else { 503 },
            attempts: if ok { 1 } else { 4 },
            error: if ok { String::new() } else { "destination answered 503".into() },
            finished_at: "2026-12-26T00:00:01Z".into(),
        }
    }

    #[test]
    fn an_empty_data_directory_lists_nothing() {
        let d = TempDir::new();
        let l = list(&d.0, 10).unwrap();
        assert_eq!(l.total, 0);
        assert!(l.webhooks.is_empty());
        assert_eq!(count_webhooks(&d.0).unwrap(), 0);
    }

    #[test]
    fn the_list_is_newest_first_limited_and_carries_each_webhooks_deliveries() {
        let d = TempDir::new();
        save_webhook(&d.0, &sample("wh_1", "{\"n\":1}")).unwrap();
        save_webhook(&d.0, &sample("wh_2", "{\"n\":2}")).unwrap();
        save_webhook(&d.0, &sample("wh_3", "{\"n\":3}")).unwrap();
        save_delivery(&d.0, &delivery_for("wh_2", "http://a.test/x", true)).unwrap();
        save_delivery(&d.0, &delivery_for("wh_2", "http://b.test/y", false)).unwrap();
        save_delivery(&d.0, &delivery_for("wh_3", "http://a.test/x", true)).unwrap();

        let l = list(&d.0, 2).unwrap();
        assert_eq!(l.total, 3);
        assert_eq!(l.webhooks.len(), 2);
        assert_eq!(l.webhooks[0].webhook.id, "wh_3");
        assert_eq!(l.webhooks[0].deliveries.len(), 1);
        assert_eq!(l.webhooks[1].webhook.id, "wh_2");
        assert_eq!(l.webhooks[1].webhook.body, "{\"n\":2}");
        assert_eq!(l.webhooks[1].deliveries.len(), 2);
        assert!(!l.webhooks[1].deliveries[1].ok);
        assert_eq!(l.webhooks[1].deliveries[1].destination, "http://b.test/y");
        assert_eq!(count_webhooks(&d.0).unwrap(), 3);
    }

    #[test]
    fn a_body_that_is_not_utf8_is_stored_as_base64() {
        let w = make_webhook("wh_b".into(), "t".into(), "/".into(), String::new(), vec![], &[0xff, 0x00, 0x41]);
        assert_eq!(w.body_encoding, "base64");
        assert_eq!(w.body, "/wBB");
        assert_eq!(w.body_bytes, 3);
        let text = sample("wh_t", "héllo");
        assert_eq!((text.body_encoding.as_str(), text.body.as_str(), text.body_bytes), ("utf8", "héllo", 6));
    }

    #[test]
    fn a_damaged_line_is_skipped_instead_of_hiding_the_rest() {
        let d = TempDir::new();
        save_webhook(&d.0, &sample("wh_1", "a")).unwrap();
        append_line(&d.0.join(WEBHOOKS_FILE), "{\"id\":\"wh_cut").unwrap();
        save_webhook(&d.0, &sample("wh_2", "b")).unwrap();
        let l = list(&d.0, 10).unwrap();
        assert_eq!(l.total, 2);
        assert_eq!(l.webhooks[0].webhook.id, "wh_2");
        assert_eq!(l.webhooks[1].webhook.id, "wh_1");
    }

    #[test]
    fn a_store_file_that_is_not_utf8_is_an_error() {
        let d = TempDir::new();
        std::fs::write(d.0.join(WEBHOOKS_FILE), [0xff, b'\n']).unwrap();
        assert_eq!(list(&d.0, 10).unwrap_err().kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn stored_records_keep_the_time_path_query_and_headers() {
        let d = TempDir::new();
        let w = make_webhook(
            "wh_9".into(),
            timestamp(1_798_317_408_968_000_000),
            "/stripe".into(),
            "x=1".into(),
            vec![Header::new("Content-Type", "application/json")],
            b"{}",
        );
        save_webhook(&d.0, &w).unwrap();
        let back = load_webhooks(&d.0).unwrap();
        assert_eq!(back, vec![w]);
        assert_eq!(back[0].received_at, "2026-12-26T20:36:48.968Z");
        let line = std::fs::read_to_string(d.0.join(WEBHOOKS_FILE)).unwrap();
        assert_eq!(
            line,
            "{\"id\":\"wh_9\",\"received_at\":\"2026-12-26T20:36:48.968Z\",\"path\":\"/stripe\",\"query\":\"x=1\",\
             \"headers\":[{\"name\":\"Content-Type\",\"value\":\"application/json\"}],\"body\":\"{}\",\
             \"body_encoding\":\"utf8\",\"body_bytes\":2}\n"
        );
    }
}
