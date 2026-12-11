//! The `pg-faults` command line. The proxy itself is the library; this file
//! reads the arguments, starts it and prints its events.

mod cli;

use std::io::Write;
use std::process::ExitCode;
use std::time::Instant;

use cli::{Command, HELP};
use pg_faults::Proxy;

fn line(text: &str) {
    // A closed stderr must not panic the proxy, so errors are ignored.
    let _ = writeln!(std::io::stderr().lock(), "{text}");
}

fn usage_error(message: &str) -> ExitCode {
    line(&format!("pg-faults: {message}"));
    line("try `pg-faults --help`");
    ExitCode::from(2)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let mut args = Vec::new();
    for arg in std::env::args_os().skip(1) {
        match arg.into_string() {
            Ok(arg) => args.push(arg),
            Err(_) => return usage_error("an argument is not valid UTF-8"),
        }
    }
    let config = match cli::parse_args(args) {
        Ok(Command::Help) => {
            let _ = std::io::stdout().lock().write_all(HELP.as_bytes());
            return ExitCode::SUCCESS;
        }
        Ok(Command::Version) => {
            let _ = writeln!(
                std::io::stdout().lock(),
                "pg-faults {}",
                env!("CARGO_PKG_VERSION")
            );
            return ExitCode::SUCCESS;
        }
        Ok(Command::Run(config)) => config,
        Err(message) => return usage_error(&message),
    };

    let rule_count = config.rules.len();
    let json = config.json;
    let mut proxy = match Proxy::bind(config.listen.as_str(), config.upstream.clone()).await {
        Ok(proxy) => proxy.with_rules(config.rules),
        Err(e) => {
            line(&format!(
                "pg-faults: cannot listen on {}: {e}",
                config.listen
            ));
            return ExitCode::FAILURE;
        }
    };
    if let Some(seed) = config.seed {
        proxy = proxy.with_seed(seed);
    }
    let started = Instant::now();
    proxy = proxy.with_event_handler(move |event| {
        if let Some(text) = cli::render(&event, started.elapsed(), json) {
            line(&text);
        }
    });
    match proxy.local_addr() {
        Ok(addr) => line(&cli::render_listening(
            addr,
            &config.upstream,
            rule_count,
            proxy.seed(),
            json,
        )),
        Err(e) => {
            line(&format!(
                "pg-faults: cannot read the listening address: {e}"
            ));
            return ExitCode::FAILURE;
        }
    }
    match proxy.run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            line(&format!("pg-faults: accepting connections failed: {e}"));
            ExitCode::FAILURE
        }
    }
}
