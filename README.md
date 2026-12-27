# rust-webhooks

A small webhook relay written in Rust. It is one binary that receives webhooks over HTTP, keeps a copy of each one on local disk, and forwards it to one or more URLs you choose.

This is the Rust version of [blood-webhooks](https://github.com/coreyhaines31/blood-webhooks), with the same flags, routes, storage format, log lines and exit codes. There is also a Go version, [`go-webhooks`](https://github.com/coreyhaines31/go-webhooks).

## What it does

- Listens for `POST` requests on any path, such as `/stripe` or `/github/push`.
- Stores each webhook in `webhooks.jsonl`: its ID, receive time, path, query, headers and body. Credential and signature headers are stored as `[redacted]`.
- Answers the sender `202 Accepted` as soon as the webhook is on disk.
- Forwards the webhook in the background to every destination set with `--to`, in order.
- Retries a failed forward 3 times, 500 ms apart (4 attempts in all), then records the outcome in `deliveries.jsonl`.
- Lists stored webhooks with their delivery results at `GET /webhooks`. When a token is set, that endpoint requires it.
- Prints one line for each webhook it receives and for each forward that succeeds or fails.

```
sender ──POST /stripe──▶ rust-webhooks ──▶ webhooks.jsonl
                              │ 202 Accepted
                              └─(queue)─▶ forward + retry ──▶ --to URL 1, URL 2, ...
                                                         └──▶ deliveries.jsonl
```

## Build

You need Rust 1.85 or newer (`rustup` installs it). Then:

```sh
cargo build --release
./target/release/rust-webhooks --version   # rust-webhooks 0.1.0
```

The binary is `target/release/rust-webhooks`. It runs on Linux and macOS.

### Dependencies

`Cargo.lock` pins every version. The relay's own HTTP server, request parsing, flag parsing, timestamps and base64 use only the standard library. It uses four crates:

| Crate | Used for |
|---|---|
| [`ureq`](https://crates.io/crates/ureq) 2, with `rustls` and Mozilla's root certificates | The outbound `POST` to each destination, including `https://` |
| [`serde`](https://crates.io/crates/serde) and [`serde_json`](https://crates.io/crates/serde_json) | Reading and writing the JSON Lines store and JSON answers |
| [`signal-hook`](https://crates.io/crates/signal-hook) | Stopping cleanly on Ctrl-C and `SIGTERM` |

## Run

```sh
RELAY_TOKEN=change-me ./target/release/rust-webhooks \
  --port 8787 \
  --to http://127.0.0.1:9000/hooks \
  --to https://hooks.example.com/incoming
```

| Flag | Default | Meaning |
|---|---|---|
| `--port N` | `8787` | Port to listen on |
| `--listen-all` | off | Listen on every IPv4 address. By default the relay accepts connections from this machine only |
| `--to URL` | none | Destination for every webhook. Repeat it for more. With none, webhooks are stored but not forwarded |
| `--data-dir DIR` | `relay-data` | Where `webhooks.jsonl` and `deliveries.jsonl` live. It is created if missing |
| `--token T` | none | Bearer token for `GET /webhooks`. Prefer the `RELAY_TOKEN` environment variable, since other users on the machine can see command-line flags |

Flags also take `--flag=value`. `--help` and `--version` print and exit.

Stop the relay with Ctrl-C or `SIGTERM`. It stops accepting requests, forwards anything still queued, and exits. A second Ctrl-C exits at once, leaving anything still queued stored but not forwarded.

**Exit codes.** `0` after a clean stop, or for `--help` and `--version`. `1` when the relay cannot start, such as when the port is taken or the data directory cannot be created. `2` for a usage error: an unknown flag, a bad port, a destination that is not an `http://` or `https://` URL with a host, or an empty token.

### Try it locally

`examples/sink.rs` is a small destination server that prints what it receives. Pass `--fail-first 2` to make it answer `500` twice before it succeeds, so you can watch the retries.

```sh
cargo run --release --example sink -- --port 9000 --fail-first 2 &
RELAY_TOKEN=change-me ./target/release/rust-webhooks --to http://127.0.0.1:9000/in &

curl -i -X POST http://127.0.0.1:8787/stripe \
  -H 'Content-Type: application/json' \
  -d '{"type":"invoice.paid"}'
```

The relay prints:

```
received POST /stripe (23 bytes) as wh_1798334415726_1
forwarded wh_1798334415726_1 -> http://127.0.0.1:9000/in: ok 200 after 3 attempts
```

List what it stored, newest first. `limit` defaults to 50 and is capped at 500:

```sh
curl -H 'Authorization: Bearer change-me' 'http://127.0.0.1:8787/webhooks?limit=10'
```

```json
{"total":1,"webhooks":[{"webhook":{"id":"wh_1798334415726_1","received_at":"2026-12-27T01:20:15.726963611Z","path":"/stripe","query":"","headers":[{"name":"Host","value":"127.0.0.1:8787"},{"name":"User-Agent","value":"curl/8.14.1"},{"name":"Accept","value":"*/*"},{"name":"Content-Type","value":"application/json"},{"name":"Content-Length","value":"23"}],"body":"{\"type\":\"invoice.paid\"}","body_encoding":"utf8","body_bytes":23},"deliveries":[{"webhook_id":"wh_1798334415726_1","destination":"http://127.0.0.1:9000/in","ok":true,"status":200,"attempts":3,"error":"","finished_at":"2026-12-27T01:20:16.729182595Z"}]}]}
```

`GET /healthz` answers `ok` for health checks.

## Details

**Answers to senders.** `202` with `{"id", "stored", "forwarding_to"}` once the webhook is stored. `500` if it could not be written to disk. `503` if it was stored but the forward queue (1,024 webhooks) is full. `413` for bodies over 1 MiB. Errors from the relay itself have a JSON body such as `{"code":"busy","message":"..."}`; `401` from `GET /webhooks` also sends `WWW-Authenticate: Bearer`.

**Routes.** `GET /healthz` and `GET /webhooks` (also `HEAD`). A `POST` to any other path is a webhook, including `/`. Any other method on a path gets `405` with an `Allow` header.

**Stored headers.** Every header is kept, in order. Values are replaced with `[redacted]` when the name is `Cookie`, `Set-Cookie`, `X-Api-Key`, `Api-Key` or `Apikey`, or contains `auth`, `token`, `secret`, `password`, `signature` or `session`, ignoring case. That covers `Authorization`, `Stripe-Signature`, `X-Hub-Signature-256` and `X-Gitlab-Token`.

**Stored bodies.** A UTF-8 body is stored as text. Any other body is stored as base64, with `"body_encoding": "base64"`.

**Forwarded requests.** Each destination gets a `POST` with the original body and headers, so signature checks still work at the destination. The relay drops connection-level headers (`Host`, `Content-Length`, `Connection`, `Transfer-Encoding` and similar) and adds `X-Webhook-Relay-Id` and `X-Webhook-Relay-Path`, the path the sender posted to. A header sent more than once is forwarded once, with its values joined by `, ` (`; ` for `Cookie`). The destination URL is used exactly as given. The incoming path is not appended to it. Redirects are not followed.

**Retries.** A connection error, a timeout (5 seconds per attempt), or a `408`, `425`, `429` or `5xx` answer is retried. Any other `4xx` or a `3xx` is recorded as failed right away, since the destination is likely to give the same answer again.

**Incoming requests.** The relay reads bodies sent with `Content-Length` or `Transfer-Encoding: chunked`, answers `Expect: 100-continue`, and closes the connection after each answer. A client has 10 seconds to send its request.

## Tests

The tests use only local fixtures and servers on 127.0.0.1. Nothing reaches the public internet.

```sh
cargo test                     # unit tests and end-to-end tests
cargo clippy --all-targets
cargo build --release
```

The unit tests cover headers, the store, retries, HTTP request parsing and the HTTP handlers. They use a temporary directory, a test clock that makes the retry waits instant, and a stub HTTP client; one also runs the real client against a loopback server. The end-to-end tests in `tests/e2e.rs` start the built binary and three local destinations: one fails twice and then succeeds, one succeeds, and one always answers `503`. They check what was stored, what each destination received, the retry counts, the printed log, token protection, binary and chunked bodies, body limits, a restart, a `SIGTERM` that drains the queue, and the exit codes.

CI (`.github/workflows/ci.yml`) runs `cargo test`, `cargo clippy --all-targets` and `cargo build --release` on every push and pull request.

## Limits of v1

- **No replay.** The forward queue lives in memory. If the process is killed hard (crash, `kill -9`, power loss) before a webhook is forwarded, it stays on disk but is never sent. A webhook whose retries all fail is recorded as failed and not tried again. Senders' own retries are the only second chance.
- **One forwarding worker.** Webhooks and destinations are handled one at a time. A destination that times out on every attempt holds up the queue for about 20 seconds per webhook.
- **No verification of incoming webhooks.** Anyone who can reach the port can post. Keep the default loopback address, or put the relay behind a reverse proxy that checks the sender. The relay does not check signatures itself.
- **No TLS on the listener.** Terminate HTTPS in front of it. Outbound `https://` uses `rustls` and checks certificates against Mozilla's root list.
- **Credentials are forwarded.** `Authorization` and signature headers go to every destination unchanged, so configure only destinations you trust. Redaction applies only to the stored copy, and it matches on header names, not values.
- **Storage only grows.** There is no rotation or cleanup. `GET /webhooks` reads both files on each request, which is fine for thousands of webhooks, not millions.
- **Fixed settings.** 4 attempts, 500 ms apart, 5 s per attempt, 1 MiB bodies, a queue of 1,024 and 256 open connections are constants in the source.
- **POST only.** `GET /webhooks` and `GET /healthz` are reserved, so a `POST` to `/webhooks` gets `405`.
- **HTTP/1.1 only, one request per connection.** There is no keep-alive or HTTP/2 on the listener.
- **One process per data directory.** Two relays sharing a directory may produce duplicate IDs.
- **No deduplication.** A webhook sent twice is stored and forwarded twice.

## Other Rust primitives

Other small open-source tools in the same set of Rust primitives:

- [rust-analytics](https://github.com/coreyhaines31/rust-analytics): a small self-hosted collector for pageviews and custom events
- [rust-seo-crawler](https://github.com/coreyhaines31/rust-seo-crawler): crawls a site and reports SEO problems
- [rust-forms](https://github.com/coreyhaines31/rust-forms): a single-binary endpoint that stores HTML form submissions
- [rust-links](https://github.com/coreyhaines31/rust-links): a short-link and UTM redirector with click reports
- [rust-email-verifier](https://github.com/coreyhaines31/rust-email-verifier): checks whether an email address can receive mail
- [rust-sitemap](https://github.com/coreyhaines31/rust-sitemap): checks sitemaps and robots.txt, and generates sitemaps
- [rust-structured-data](https://github.com/coreyhaines31/rust-structured-data): checks a page's JSON-LD structured data
- [rust-og-image](https://github.com/coreyhaines31/rust-og-image): writes 1200x630 Open Graph PNG images
- [rust-link-preview](https://github.com/coreyhaines31/rust-link-preview): reads a page's title, description, and Open Graph and Twitter tags
- [rust-uptime](https://github.com/coreyhaines31/rust-uptime): checks a site's status, response time, and TLS certificate expiry
- [rust-invoice](https://github.com/coreyhaines31/rust-invoice): renders an invoice PDF from JSON
- [rust-email-auth](https://github.com/coreyhaines31/rust-email-auth): checks a domain's SPF, DMARC, and DKIM records
- [rust-llms-txt](https://github.com/coreyhaines31/rust-llms-txt): checks that a site's llms.txt exists and has the usual shape

## License

MIT. See [LICENSE](LICENSE).
