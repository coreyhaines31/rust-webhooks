//! Request header handling: reading the raw header lines of a request, deciding which values are
//! safe to write to disk, and which headers to pass on to destinations.

use serde::{Deserialize, Serialize};

/// One header as received, in the order it arrived.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Header {
    pub name: String,
    pub value: String,
}

impl Header {
    pub fn new(name: &str, value: &str) -> Self {
        Header { name: name.to_string(), value: value.to_string() }
    }
}

/// What the store writes in place of a sensitive header's value.
pub const REDACTED: &str = "[redacted]";

/// Header names whose values are credentials or session state. Matched case-insensitively.
const SENSITIVE_NAMES: [&str; 5] = ["cookie", "set-cookie", "x-api-key", "api-key", "apikey"];

/// Parts of a header name that mark it as carrying a secret, such as `Authorization`,
/// `X-Auth-Token`, `X-Hub-Signature-256` or `X-Client-Secret`.
const SENSITIVE_PARTS: [&str; 6] = ["auth", "token", "secret", "password", "signature", "session"];

/// Hop-by-hop and framing headers that describe the incoming connection, not the webhook.
/// The relay drops them when forwarding; the HTTP client sets its own.
const HOP_BY_HOP: [&str; 10] = [
    "host",
    "connection",
    "keep-alive",
    "proxy-connection",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "content-length",
    "expect",
];

/// Splits raw `Name: value` header lines (separated by CRLF or LF) into headers, trimming
/// whitespace around names and values. Lines without a colon or with an empty name are skipped.
pub fn parse_header_lines(text: &str) -> Vec<Header> {
    text.split('\n')
        .filter_map(|line| {
            let (name, value) = line.trim().split_once(':')?;
            let name = name.trim();
            (!name.is_empty()).then(|| Header::new(name, value.trim()))
        })
        .collect()
}

/// The first header named `name` (case-insensitive), if present.
pub fn find_header<'a>(headers: &'a [Header], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|h| h.name.eq_ignore_ascii_case(name))
        .map(|h| h.value.as_str())
}

/// Whether a header's value should be redacted before it is stored.
pub fn is_sensitive(name: &str) -> bool {
    let n = name.to_ascii_lowercase();
    SENSITIVE_NAMES.contains(&n.as_str()) || SENSITIVE_PARTS.iter().any(|p| n.contains(p))
}

/// The headers to store: every header, in order, with sensitive values replaced by [`REDACTED`]
/// so a reader of the store can still see that the header was sent.
pub fn safe_to_store(headers: &[Header]) -> Vec<Header> {
    headers
        .iter()
        .map(|h| {
            let value = if is_sensitive(&h.name) { REDACTED } else { &h.value };
            Header::new(&h.name, value)
        })
        .collect()
}

/// The headers to send to destinations: every header except hop-by-hop and framing headers.
/// Signature headers pass through unchanged so destinations can still verify the sender.
pub fn forwardable(headers: &[Header]) -> Vec<Header> {
    headers
        .iter()
        .filter(|h| !HOP_BY_HOP.iter().any(|hop| h.name.eq_ignore_ascii_case(hop)))
        .cloned()
        .collect()
}

/// Whether `name: value` can be sent as an HTTP header: the name is an RFC 9110 token and the
/// value has no control bytes other than tab.
pub fn is_valid_header(name: &str, value: &str) -> bool {
    let token = |b: u8| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b);
    !name.is_empty()
        && name.bytes().all(token)
        && value.bytes().all(|b| b == b'\t' || (b >= 0x20 && b != 0x7f))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_lines_split_on_the_first_colon_and_skip_malformed_lines() {
        let hs = parse_header_lines(
            "Host: a.test\r\nX-When: 10:30:00\r\nno colon here\r\n: empty-name\r\nContent-Type:  application/json  \r\n",
        );
        assert_eq!(
            hs,
            vec![
                Header::new("Host", "a.test"),
                Header::new("X-When", "10:30:00"),
                Header::new("Content-Type", "application/json"),
            ]
        );
        assert_eq!(parse_header_lines("A: 1\nB:2"), vec![Header::new("A", "1"), Header::new("B", "2")]);
    }

    #[test]
    fn credentials_and_signatures_are_redacted_before_storing_whatever_their_case() {
        let hs = vec![
            Header::new("AUTHORIZATION", "Bearer abc"),
            Header::new("X-Hub-Signature-256", "sha256=f00"),
            Header::new("Stripe-Signature", "t=1,v1=f00"),
            Header::new("Cookie", "session=1"),
            Header::new("X-Api-Key", "k"),
            Header::new("X-Gitlab-Token", "t"),
            Header::new("Content-Type", "application/json"),
            Header::new("X-GitHub-Event", "push"),
            Header::new("Idempotency-Key", "idem-1"),
        ];
        let stored = safe_to_store(&hs);
        assert_eq!(stored.len(), hs.len());
        for i in 0..6 {
            assert_eq!(stored[i].name, hs[i].name);
            assert_eq!(stored[i].value, REDACTED);
        }
        assert_eq!(stored[6].value, "application/json");
        assert_eq!(stored[7].value, "push");
        assert_eq!(stored[8].value, "idem-1");
        for name in ["set-cookie", "Api-Key", "APIKEY", "X-Client-Secret", "X-Password", "X-Session-Id"] {
            assert!(is_sensitive(name), "{name}");
        }
        assert!(!is_sensitive("X-Cookie-Count"));
    }

    #[test]
    fn forwarding_drops_connection_headers_but_keeps_auth_and_signatures() {
        let hs = vec![
            Header::new("Host", "relay.test"),
            Header::new("Content-Length", "2"),
            Header::new("Transfer-Encoding", "chunked"),
            Header::new("Connection", "keep-alive"),
            Header::new("Expect", "100-continue"),
            Header::new("Authorization", "Bearer abc"),
            Header::new("X-Hub-Signature-256", "sha256=f00"),
            Header::new("Content-Type", "application/json"),
        ];
        let fwd = forwardable(&hs);
        assert_eq!(
            fwd,
            vec![
                Header::new("Authorization", "Bearer abc"),
                Header::new("X-Hub-Signature-256", "sha256=f00"),
                Header::new("Content-Type", "application/json"),
            ]
        );
    }

    #[test]
    fn find_header_ignores_case() {
        let hs = vec![Header::new("Content-Type", "text/plain")];
        assert_eq!(find_header(&hs, "content-type"), Some("text/plain"));
        assert_eq!(find_header(&hs, "x-missing"), None);
    }

    #[test]
    fn header_validity_follows_rfc_9110() {
        assert!(is_valid_header("X-Good", "a\tb c"));
        assert!(!is_valid_header("X-Bad", "a\u{1}b"));
        assert!(!is_valid_header("X-Bad", "a\u{7f}"));
        assert!(!is_valid_header("Bad Name", "x"));
        assert!(!is_valid_header("", "x"));
    }
}
