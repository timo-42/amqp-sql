//! Startup-only sizing of the listener's backing arrays.
use super::{Buffers, Channel, Connection, ServeError, database};
use amqp_sql_core::{
    Limits,
    admission::Bucket,
    consumers::{Consumer, Credit},
    pool::{Handle, Slot},
};
use amqp_sql_protocol::{amqp10, amqp091::publish::Publish};
use core::{alloc::Layout, fmt};
use rustix::io::Errno;

fn bytes<T>(slots: usize, width: usize) -> Result<usize, ServeError> {
    slots
        .checked_mul(width)
        .and_then(|count| Layout::array::<T>(count).ok())
        .map(|layout| layout.size())
        .ok_or(ServeError::Pool(Errno::OVERFLOW))
}

/// Return the requested pool bytes and a JSON breakdown for startup reporting.
/// Excludes allocator overhead, stacks, kernel buffers and process overhead.
/// No database, file descriptors or heap storage are needed for the calculation.
///
/// # Errors
/// Invalid limits, unrepresentable array layouts or aggregate size overflow.
pub fn memory_plan(
    limits: &Limits,
    postgres: bool,
    passwords: bool,
    metrics: bool,
) -> Result<(usize, impl fmt::Display + use<>), ServeError> {
    limits.validate().map_err(ServeError::Limits)?;
    let connections = limits.max_connections as usize;
    let channels = usize::from(limits.max_channels_per_connection);
    let links = limits.max_links_per_session as usize;
    let consumers = limits.max_consumers as usize;
    let messages = if postgres {
        limits.message_buffers as usize
    } else {
        0
    };
    let sessions = if postgres {
        usize::from(limits.db_connections)
    } else {
        0
    };
    let db_width = database::width(limits).map_err(ServeError::Database)?;
    // Both protocol versions share the channel state and frame arrays.
    let pools = [
        ("connections", bytes::<Slot<Connection>>(connections, 1)?),
        ("buffers", bytes::<Buffers<'_>>(connections, 1)?),
        (
            "frames",
            bytes::<u8>(connections, limits.frame_max as usize)?,
        ),
        ("channels", bytes::<bool>(connections, channels)?),
        (
            "sessions",
            bytes::<amqp10::Session>(connections, usize::from(limits.max_sessions_per_connection))?,
        ),
        ("links", bytes::<Option<amqp10::Link>>(connections, links)?),
        (
            "states",
            bytes::<Channel>(connections, channels.max(links))?,
        ),
        (
            "message_slots",
            bytes::<Slot<Option<Publish>>>(messages, 1)?,
        ),
        (
            "messages",
            bytes::<u8>(messages, limits.max_message_size as usize)?,
        ),
        ("database_slots", bytes::<database::Slot<'_>>(sessions, 1)?),
        ("database_buffers", bytes::<u8>(sessions, db_width)?),
        ("consumers", bytes::<Slot<Consumer>>(consumers, 1)?),
        (
            "credits",
            bytes::<Slot<Credit>>(limits.max_unacked_total as usize, 1)?,
        ),
        ("consumer_order", bytes::<Handle>(consumers, 1)?),
        ("admission", bytes::<Bucket>(connections.max(128), 1)?),
        (
            "password",
            if passwords {
                crate::password::MEMORY_BYTES
            } else {
                0
            },
        ),
        (
            "metrics",
            if metrics {
                super::observe::MEMORY_BYTES
            } else {
                0
            },
        ),
    ];
    let total = pools
        .iter()
        .try_fold(0usize, |n, (_, size)| n.checked_add(*size))
        .filter(|n| isize::try_from(*n).is_ok())
        .ok_or(ServeError::Pool(Errno::OVERFLOW))?;
    Ok((
        total,
        fmt::from_fn(move |f| {
            write!(f, "{{\"total\":{total}")?;
            for (name, size) in pools {
                write!(f, ",\"{name}\":{size}")?;
            }
            f.write_str("}")
        }),
    ))
}

/// Owns the backing arrays while the event loop borrows fixed slices.
#[allow(clippy::disallowed_types)] // Startup only, no Vec reaches the event loop.
pub(super) struct Storage {
    pub slots: Vec<Slot<Connection>>,
    pub inputs: Vec<u8>,
    pub channels: Vec<bool>,
    pub sessions: Vec<amqp10::Session>,
    pub links: Vec<Option<amqp10::Link>>,
    pub states: Vec<Channel>,
    pub message_slots: Vec<Slot<Option<Publish>>>,
    pub message_data: Vec<u8>,
    pub db_buffers: Vec<u8>,
    pub consumers: Vec<Slot<Consumer>>,
    pub credits: Vec<Slot<Credit>>,
    pub order: Vec<Handle>,
    pub buckets: Vec<Bucket>,
}

impl Storage {
    pub fn allocate(
        budget: &mut usize,
        limits: &Limits,
        postgres: bool,
    ) -> Result<Self, ServeError> {
        use super::{byte_pool, pool};
        let count = limits.max_connections as usize;
        let width = usize::from(limits.max_channels_per_connection);
        let links = limits.max_links_per_session as usize;
        let sessions = usize::from(limits.max_sessions_per_connection);
        let messages = if postgres {
            limits.message_buffers as usize
        } else {
            0
        };
        let consumers = limits.max_consumers as usize;
        let db_count = if postgres {
            usize::from(limits.db_connections)
        } else {
            0
        };
        let db_width = database::width(limits).map_err(ServeError::Database)?;
        Ok(Self {
            slots: pool(budget, count, 1, Slot::empty)?,
            inputs: byte_pool(budget, count, limits.frame_max as usize)?,
            channels: pool(budget, count, width, || false)?,
            sessions: pool(budget, count, sessions, amqp10::Session::default)?,
            links: pool(budget, count, links, || None)?,
            states: pool(budget, count, width.max(links), Channel::default)?,
            message_slots: pool(budget, messages, 1, Slot::empty)?,
            message_data: byte_pool(budget, messages, limits.max_message_size as usize)?,
            db_buffers: byte_pool(budget, db_count, db_width)?,
            consumers: pool(budget, consumers, 1, Slot::empty)?,
            credits: pool(budget, limits.max_unacked_total as usize, 1, Slot::empty)?,
            order: pool(budget, consumers, 1, || Handle::from_token(0))?,
            buckets: pool(budget, count.max(128), 1, Bucket::default)?,
        })
    }
}

/// Estimate memory for all pools, local socket buffers and process overhead.
/// Supply the total from [`memory_plan`] with the same listener options.
///
/// # Errors
/// Returns an error on byte count overflow.
pub fn startup_bytes(
    limits: &Limits,
    pools: usize,
    postgres: bool,
    metrics: bool,
) -> Result<u64, ServeError> {
    use crate::sockets::{AMQP_BACKLOG, BUFFER_BYTES, HTTP_BACKLOG};
    // Per listener include the listening socket, the accept queue (which
    // can exceed backlog by one), and one transient accept-and-close.
    let clients = u64::from(limits.max_connections) + AMQP_BACKLOG as u64 + 3;
    let db = if postgres {
        u64::from(limits.db_connections)
    } else {
        0
    };
    let http = if metrics {
        super::observe::SIZE as u64 + HTTP_BACKLOG as u64 + 3
    } else {
        0
    };
    // Socket counts are bounded by u32 + u16 plus fixed listener budgets.
    let sockets = (clients + db + http) * (BUFFER_BYTES + 16 * 1024);
    (pools as u64)
        .checked_add(sockets + 32 * 1024 * 1024)
        .ok_or(ServeError::Pool(Errno::OVERFLOW))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn layout_boundaries_are_checked_before_allocation() -> Result<(), ServeError> {
        for limits in [
            Limits {
                max_connections: u32::MAX,
                frame_max: u32::MAX,
                ..Limits::DEFAULT
            },
            Limits {
                max_message_size: u32::MAX,
                message_buffers: u32::MAX,
                ..Limits::DEFAULT
            },
        ] {
            assert!(matches!(
                memory_plan(&limits, true, false, false),
                Err(ServeError::Pool(Errno::OVERFLOW) | ServeError::Database(Errno::OVERFLOW))
            ));
        }
        let mut budget = 65537;
        assert!(super::super::byte_pool(&mut budget, 2, 32769).is_err());
        assert_eq!(budget, 65537);
        let arena = super::super::byte_pool(&mut budget, 1, 65537)?;
        assert_eq!(arena.len(), 65537);
        assert!(arena.iter().all(|b| *b == 0));
        assert_eq!(budget, 0);
        Ok(())
    }

    #[test]
    fn allocation_matches_plan_across_protocol_widths() -> Result<(), ServeError> {
        for connections in [1, 2, 127, 128, 129] {
            for (channels, links) in [(1, 3), (3, 1), (2, 2)] {
                let limits = Limits {
                    max_connections: connections,
                    max_channels_per_connection: channels,
                    max_links_per_session: links,
                    max_sessions_per_connection: 2,
                    frame_max: 4097,
                    max_consumers: 3,
                    max_unacked_total: 7,
                    ..Limits::DEFAULT
                };
                let (mut budget, _) = memory_plan(&limits, false, false, false)?;
                let mut storage = Storage::allocate(&mut budget, &limits, false)?;
                let buffers = super::super::split_buffers(
                    &mut budget,
                    &limits,
                    &mut storage.inputs,
                    &mut storage.channels,
                    &mut storage.states,
                    &mut storage.sessions,
                    &mut storage.links,
                )?;
                assert_eq!(budget, 0);
                assert_eq!(buffers.len(), connections as usize);
                assert!(buffers.iter().all(|b| b.input.len() == 4097
                    && b.states.len() == usize::from(channels).max(links as usize)));
            }
        }
        Ok(())
    }
}
