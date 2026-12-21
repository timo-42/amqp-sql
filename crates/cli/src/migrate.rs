//! Offline administration only. Use libpq's standard environment and passfile
//! via psql. Neither credentials nor caller-supplied SQL appear in arguments.

use amqp_sql_runtime::MIGRATION_SQL;
use core::time::Duration;
use std::io::{self, Write};
use std::process::{Command, ExitCode, Output, Stdio};

// Feed the embedded transaction on stdin so its size is independent of
// the kernel per-argument limit. Always reap timeout, including when psql
// stops reading on an early SQL error. Preserve its SQLSTATE for retries.
pub(super) fn execute(sql: &[u8], app: &str) -> io::Result<Output> {
    invoke(sql, app, Stdio::null())
}

pub(super) fn query(sql: &[u8]) -> io::Result<Output> {
    invoke(sql, "amqp-sql-inspect", Stdio::piped())
}

fn invoke(sql: &[u8], app: &str, stdout: Stdio) -> io::Result<Output> {
    let mut child = Command::new("timeout")
        .args([
            "--signal=KILL",
            "20s",
            "psql",
            "-X",
            "-w",
            "-q",
            "-A",
            "-t",
            "-v",
            "ON_ERROR_STOP=1",
            "-v",
            "VERBOSITY=verbose",
            "-f",
            "-",
        ])
        .env("PGCONNECT_TIMEOUT", "5")
        .env("PGAPPNAME", app)
        .stdin(Stdio::piped())
        .stdout(stdout)
        .stderr(Stdio::piped())
        .spawn()?;
    let sent = child
        .stdin
        .take()
        .ok_or_else(|| io::Error::other("missing migration pipe"))
        .and_then(|mut pipe| pipe.write_all(sql));
    let output = child.wait_with_output()?;
    if output.status.success() {
        sent?;
    }
    Ok(output)
}

pub fn run() -> ExitCode {
    // Bound DNS, connection, query and process shutdown together. SIGKILL
    // drops the client without issuing a PostgreSQL CancelRequest at COMMIT.
    for attempt in 0..3 {
        let output = match execute(MIGRATION_SQL.as_bytes(), "amqp-sql-migrate") {
            Ok(output) => output,
            Err(error) => {
                eprintln!("cannot run migration with timeout and psql: {error}");
                return ExitCode::FAILURE;
            }
        };
        if output.status.success() {
            println!("amqp-sql schema is current");
            return ExitCode::SUCCESS;
        }
        #[allow(clippy::disallowed_types)] // Offline administration, before broker startup.
        let error = String::from_utf8_lossy(&output.stderr);
        // Retry lock contention only. A timeout may have raced COMMIT.
        // With ON_ERROR_STOP, psql exits with 3 for script errors.
        if attempt < 2 && output.status.code() == Some(3) && error.contains("55P03:") {
            let jitter = std::process::id() % 97;
            std::thread::sleep(Duration::from_millis((100 << attempt) + u64::from(jitter)));
            continue;
        }
        eprintln!("migration failed ({}): {error}", output.status);
        return ExitCode::FAILURE;
    }
    ExitCode::FAILURE
}
