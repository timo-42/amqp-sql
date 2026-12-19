//! `amqp-sql` command-line interface.
#![forbid(unsafe_code)]

use core::net::SocketAddr;
use std::process::ExitCode;

use amqp_sql_core::Limits;
use amqp_sql_runtime::alloc_guard::GuardedAllocator;
use amqp_sql_runtime::{ServeError, serve};

#[global_allocator]
static ALLOCATOR: GuardedAllocator = GuardedAllocator;

const USAGE: &str = "\
amqp-sql: AMQP 0-9-1 and 1.0 broker backed by PostgreSQL

USAGE:
    amqp-sql serve [--listen <ADDR>]   start the broker (default [::]:5672, dual-stack)
    amqp-sql --version
    amqp-sql --help
";

const DEFAULT_LISTEN: &str = "[::]:5672";

fn main() -> ExitCode {
    // Startup phase: argument parsing may allocate.
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("serve") => {}
        Some("--version" | "-V") => {
            println!("amqp-sql {}", env!("CARGO_PKG_VERSION"));
            return ExitCode::SUCCESS;
        }
        Some("--help" | "-h") | None => {
            print!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Some(other) => {
            eprintln!("unknown command: {other}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    }

    let mut listen = DEFAULT_LISTEN;
    #[allow(clippy::disallowed_types)]
    let rest: Vec<String> = args.collect();
    let mut rest = rest.iter();
    while let Some(arg) = rest.next() {
        if let ("--listen", Some(value)) = (arg.as_str(), rest.next()) {
            listen = value;
        } else {
            eprintln!("invalid argument: {arg}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    }
    let Ok(listen) = listen.parse::<SocketAddr>() else {
        eprintln!("invalid --listen address: {listen}");
        return ExitCode::from(2);
    };

    match serve(listen, &Limits::DEFAULT) {
        Ok(()) => ExitCode::SUCCESS,
        Err(ServeError::Limits(err)) => {
            eprintln!("invalid limits: {}", err.as_str());
            ExitCode::FAILURE
        }
        Err(ServeError::Bind(err)) => {
            eprintln!("cannot listen on {listen}: {err}");
            ExitCode::FAILURE
        }
    }
}
