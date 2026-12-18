//! Skeleton listener: accepts connections, detects the protocol header and
//! closes. Blocking `std::net` for now; ADR 0005 replaces it with the
//! `epoll` event loop.

use core::net::SocketAddr;
use core::time::Duration;
use std::io::{Read as _, Write as _};
use std::net::{TcpListener, TcpStream};

use amqp_sql_core::Limits;
use amqp_sql_core::pool::{Slab, Slot};
use amqp_sql_protocol::{HEADER_LEN, Protocol};

use crate::alloc_guard;

/// Per-connection state. Grows as protocols are implemented.
#[derive(Debug, Clone, Copy)]
struct Connection {
    peer: SocketAddr,
}

/// Startup failures. Runtime failures never surface here.
#[derive(Debug)]
pub enum ServeError {
    /// The configured limits are inconsistent.
    Limits(amqp_sql_core::LimitError),
    /// Binding the listen address failed.
    Bind(std::io::Error),
}

const HEADER_TIMEOUT: Duration = Duration::from_secs(10);

/// Allocates all pools for `limits`, binds `listen`, completes startup and
/// serves until the process is terminated.
///
/// # Errors
///
/// Only startup errors are returned; after startup this never returns.
pub fn serve(listen: SocketAddr, limits: &Limits) -> Result<(), ServeError> {
    limits.validate().map_err(ServeError::Limits)?;

    // ---- startup: the only phase that may allocate (ADR 0002) ----
    #[allow(clippy::disallowed_types)] // startup only
    let slots: &'static mut [Slot<Connection>] = Box::leak(
        (0..limits.max_connections)
            .map(|_| Slot::empty())
            .collect::<Vec<_>>()
            .into_boxed_slice(),
    );
    let mut connections = Slab::new(slots);
    let listener = TcpListener::bind(listen).map_err(ServeError::Bind)?;
    eprintln!(
        "amqp-sql: listening on {listen} ({} connection slots); no protocol implemented yet",
        limits.max_connections
    );
    alloc_guard::mark_startup_complete();
    // ---- runtime: no allocation from here on ----

    loop {
        let Ok((stream, peer)) = listener.accept() else {
            continue;
        };
        match connections.insert(Connection { peer }) {
            Ok(handle) => {
                if let Some(connection) = connections.get(handle) {
                    handle_connection(stream, connection);
                }
                let _ = connections.remove(handle);
            }
            Err(_full) => drop(stream), // ADR 0002: refuse, never grow
        }
    }
}

fn handle_connection(mut stream: TcpStream, connection: &Connection) {
    let _ = stream.set_read_timeout(Some(HEADER_TIMEOUT));
    let mut header = [0_u8; HEADER_LEN];
    if stream.read_exact(&mut header).is_err() {
        return;
    }
    match Protocol::detect(&header) {
        Ok(protocol) => {
            eprintln!(
                "amqp-sql: {} requested {protocol:?}: not implemented, closing",
                connection.peer
            );
        }
        Err(_) => {
            let _ = stream.write_all(&Protocol::preferred_header(&header));
        }
    }
}
