//! rust-webhooks: a small webhook relay. It receives webhooks over HTTP, stores each one in a
//! local JSON Lines file, forwards it to the configured destinations with a few retries, and
//! lists what it stored.

pub mod app;
pub mod cli;
pub mod forward;
pub mod headers;
pub mod relay;
pub mod server;
pub mod store;
pub mod util;
