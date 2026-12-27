use std::process::ExitCode;

fn main() -> ExitCode {
    let args = std::env::args_os().skip(1).map(|a| a.to_string_lossy().into_owned()).collect();
    let token = std::env::var_os(rust_webhooks::cli::TOKEN_ENV).map(|v| v.to_string_lossy().into_owned());
    ExitCode::from(rust_webhooks::relay::run(args, token))
}
