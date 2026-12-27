//! Command-line flags.

use std::fmt;

pub const NAME: &str = "rust-webhooks";
pub const VERSION: &str = env!("CARGO_PKG_VERSION");
/// The environment variable that sets `--token`.
pub const TOKEN_ENV: &str = "RELAY_TOKEN";

pub const HELP: &str = "\
A small webhook relay: stores incoming webhooks and forwards them with retries.

Usage: rust-webhooks [OPTIONS]

Options:
      --port <N>        Port to listen on [default: 8787]
      --listen-all      Listen on every IPv4 address instead of 127.0.0.1 only
      --to <URL>        Destination URL to forward each webhook to; repeat for more
      --data-dir <DIR>  Directory for webhooks.jsonl and deliveries.jsonl [default: relay-data]
      --token <T>       Bearer token required to list stored webhooks [env: RELAY_TOKEN]
  -h, --help            Print help
  -V, --version         Print version
";

/// The relay's settings, from flags and the environment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cli {
    pub port: u16,
    pub listen_all: bool,
    pub to: Vec<String>,
    pub data_dir: String,
    pub token: Option<String>,
}

impl Default for Cli {
    fn default() -> Self {
        Cli { port: 8787, listen_all: false, to: Vec::new(), data_dir: "relay-data".into(), token: None }
    }
}

/// What parsing the command line asked for instead of a run.
#[derive(Debug, PartialEq, Eq)]
pub enum Exit {
    Help,
    Version,
    /// A usage error, with its message.
    Usage(String),
}

impl fmt::Display for Exit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Exit::Help => write!(f, "{NAME} {VERSION}\n{HELP}"),
            Exit::Version => write!(f, "{NAME} {VERSION}"),
            Exit::Usage(msg) => write!(f, "error: {msg}\n\nUsage: {NAME} [OPTIONS]\nFor more information, try '--help'."),
        }
    }
}

/// Parses the arguments after the program name. `env_token` is the value of `RELAY_TOKEN`;
/// `--token` wins over it. Flags take their value as the next argument or after `=`.
pub fn parse<I, S>(args: I, env_token: Option<String>) -> Result<Cli, Exit>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    let mut cli = Cli::default();
    let mut token_flag = None;
    let mut args = args.into_iter().map(Into::into);
    while let Some(arg) = args.next() {
        let (flag, inline) = match arg.split_once('=') {
            Some((f, v)) if f.starts_with("--") => (f.to_string(), Some(v.to_string())),
            _ => (arg.clone(), None),
        };
        let mut value = |name: &str| -> Result<String, Exit> {
            inline
                .clone()
                .or_else(|| args.next())
                .ok_or_else(|| Exit::Usage(format!("{name} needs a value")))
        };
        match flag.as_str() {
            "-h" | "--help" => return Err(Exit::Help),
            "-V" | "--version" => return Err(Exit::Version),
            "--listen-all" if inline.is_none() => cli.listen_all = true,
            "--port" => {
                let v = value("--port")?;
                cli.port = v.parse().map_err(|_| Exit::Usage(format!("--port must be a number from 0 to 65535: {v}")))?;
            }
            "--to" => cli.to.push(value("--to")?),
            "--data-dir" => cli.data_dir = value("--data-dir")?,
            "--token" => token_flag = Some(value("--token")?),
            _ => return Err(Exit::Usage(format!("unexpected argument '{arg}'"))),
        }
    }
    cli.token = token_flag.or(env_token);
    Ok(cli)
}

/// Why a destination URL was refused, or `None` when it is usable.
pub fn check_destination(url: &str) -> Option<String> {
    let rest = url.strip_prefix("http://").or_else(|| url.strip_prefix("https://"));
    match rest {
        None => Some(format!("destination must start with http:// or https://: {url}")),
        Some(rest) if rest.is_empty() || rest.starts_with('/') => Some(format!("destination has no host: {url}")),
        Some(_) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn destination_urls_need_a_scheme_and_a_host() {
        assert_eq!(check_destination("http://127.0.0.1:9000/in"), None);
        assert_eq!(check_destination("https://hooks.example.test"), None);
        assert!(check_destination("ftp://x.test").unwrap().contains("must start with http:// or https://"));
        assert!(check_destination("127.0.0.1:9000").is_some());
        assert!(check_destination("http://").unwrap().contains("has no host"));
        assert!(check_destination("https:///path").unwrap().contains("has no host"));
    }

    #[test]
    fn defaults() {
        assert_eq!(parse(Vec::<String>::new(), None).unwrap(), Cli::default());
        assert_eq!(Cli::default().port, 8787);
        assert_eq!(Cli::default().data_dir, "relay-data");
    }

    #[test]
    fn flags_take_values_after_a_space_or_an_equals_sign_and_to_repeats() {
        let cli = parse(
            ["--port", "9000", "--listen-all", "--to", "http://a.test/x", "--to=https://b.test", "--data-dir=d", "--token", "t"],
            None,
        )
        .unwrap();
        assert_eq!(
            cli,
            Cli {
                port: 9000,
                listen_all: true,
                to: vec!["http://a.test/x".into(), "https://b.test".into()],
                data_dir: "d".into(),
                token: Some("t".into()),
            }
        );
    }

    #[test]
    fn the_token_comes_from_the_environment_unless_the_flag_is_given() {
        assert_eq!(parse(Vec::<String>::new(), Some("env".into())).unwrap().token.as_deref(), Some("env"));
        assert_eq!(parse(["--token", "flag"], Some("env".into())).unwrap().token.as_deref(), Some("flag"));
        assert_eq!(parse(["--token="], None).unwrap().token.as_deref(), Some(""));
    }

    #[test]
    fn help_version_and_usage_errors() {
        assert_eq!(parse(["--help"], None), Err(Exit::Help));
        assert_eq!(parse(["-V"], None), Err(Exit::Version));
        assert_eq!(Exit::Version.to_string(), format!("rust-webhooks {VERSION}"));
        assert!(Exit::Help.to_string().contains("--data-dir <DIR>"));
        for (args, msg) in [
            (vec!["--port", "lots"], "--port must be a number"),
            (vec!["--port", "70000"], "--port must be a number"),
            (vec!["--to"], "--to needs a value"),
            (vec!["--nope"], "unexpected argument '--nope'"),
            (vec!["extra"], "unexpected argument 'extra'"),
            (vec!["--listen-all=yes"], "unexpected argument '--listen-all=yes'"),
        ] {
            match parse(args.clone(), None) {
                Err(Exit::Usage(m)) => assert!(m.contains(msg), "{args:?}: {m}"),
                other => panic!("{args:?}: {other:?}"),
            }
        }
    }
}
