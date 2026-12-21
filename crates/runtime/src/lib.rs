//! Thin I/O runtime (ADR 0005): the only library crate that uses `std`.
//!
//! It allocates every pool at startup, flips the allocation guard
//! ([`alloc_guard`]) and then serves connections without allocating.
//!
//! Serves AMQP 0-9-1 operations and AMQP 1.0 queue publishers and consumers.
#![allow(unsafe_code)] // only in `alloc_guard`, each block has a SAFETY comment

pub mod alloc_guard;
mod password;
pub use password::password_verifier;
mod cgroup;
mod clock;
mod database;
mod sockets;
pub use database::Database;
mod listener;
mod messages;

pub use listener::{
    Endpoint, GuestAccess, ServeError, log_diagnostic, memory_plan, serve, serve_accounts,
    serve_configured, serve_endpoint, serve_postgres, serve_process, serve_test, serve_vhost,
    startup_bytes,
};

/// Atomic, version-checked schema bootstrap for `PostgreSQL` 16 and later.
/// Execute as the schema owner before starting the broker.
pub const MIGRATION_SQL: &str = concat!(
    include_str!("../migrations/0001.sql"),
    include_str!("../migrations/0002.sql"),
    include_str!("../migrations/0003.sql"),
    include_str!("../migrations/0004.sql"),
    include_str!("../migrations/0005.sql"),
    include_str!("../migrations/0006.sql"),
    include_str!("../migrations/0007.sql"),
    include_str!("../migrations/0008.sql"),
    include_str!("../migrations/0009.sql"),
    include_str!("../migrations/0010.sql"),
    include_str!("../migrations/0011.sql"),
    include_str!("../migrations/0012.sql"),
    include_str!("../migrations/0013.sql"),
    include_str!("../migrations/0014.sql"),
    include_str!("../migrations/0015.sql"),
    include_str!("../migrations/0016.sql"),
    include_str!("../migrations/0017.sql"),
    include_str!("../migrations/0018.sql"),
    include_str!("../migrations/0019.sql"),
    include_str!("../migrations/0020.sql"),
    include_str!("../migrations/0021.sql"),
    include_str!("../migrations/0022.sql"),
    include_str!("../migrations/0023.sql"),
    include_str!("../migrations/0024.sql"),
    include_str!("../migrations/0025.sql"),
    include_str!("../migrations/0026.sql"),
    include_str!("../migrations/0027.sql"),
    include_str!("../migrations/0028.sql"),
    include_str!("../migrations/0029.sql"),
    include_str!("../migrations/0030.sql"),
    include_str!("../migrations/0031.sql"),
    include_str!("../migrations/0032.sql"),
    include_str!("../migrations/0033.sql"),
    include_str!("../migrations/0034.sql"),
    include_str!("../migrations/0035.sql"),
    include_str!("../migrations/0036.sql"),
    include_str!("../migrations/0037.sql"),
    include_str!("../migrations/0038.sql"),
    include_str!("../migrations/0039.sql"),
    include_str!("../migrations/0040.sql"),
    include_str!("../migrations/0041.sql"),
    include_str!("../migrations/0042.sql"),
    include_str!("../migrations/0043.sql"),
    include_str!("../migrations/0044.sql"),
    include_str!("../migrations/0045.sql"),
    include_str!("../migrations/0046.sql"),
    include_str!("../migrations/0047.sql"),
    include_str!("../migrations/0048.sql"),
    include_str!("../migrations/0049.sql"),
    include_str!("../migrations/0050.sql"),
    include_str!("../migrations/0051.sql"),
    include_str!("../migrations/0052.sql"),
    include_str!("../migrations/0053.sql"),
    include_str!("../migrations/0054.sql"),
    include_str!("../migrations/0055.sql"),
    include_str!("../migrations/0056.sql"),
    include_str!("../migrations/0057.sql"),
    include_str!("../migrations/0058.sql"),
    include_str!("../migrations/0059.sql"),
    include_str!("../migrations/0060.sql"),
    include_str!("../migrations/0061.sql"),
    include_str!("../migrations/0062.sql"),
    include_str!("../migrations/0063.sql"),
    include_str!("../migrations/0064.sql"),
    include_str!("../migrations/0065.sql"),
    include_str!("../migrations/0066.sql"),
    include_str!("../migrations/0067.sql"),
    include_str!("../migrations/0068.sql"),
    include_str!("../migrations/0069.sql"),
    include_str!("../migrations/0070.sql"),
    include_str!("../migrations/0071.sql"),
    include_str!("../migrations/0072.sql"),
    include_str!("../migrations/0073.sql"),
    include_str!("../migrations/0074.sql"),
    include_str!("../migrations/0075.sql"),
    include_str!("../migrations/0076.sql"),
    "COMMIT;\n"
);
