//! Protocol-independent broker core.
//!
//! ADR 0005: this crate is `no_std` without `alloc`, so it cannot allocate.
//! Everything it manages lives in pools sized from [`Limits`] at startup.
#![no_std]
#![forbid(unsafe_code)]

pub use amqp_sql_pool as pool;
pub mod admission;
pub mod consumers;
pub mod permissions;
pub mod routing;

/// Upper bounds for every runtime-variable quantity (ADR 0002).
///
/// The total memory budget is derived from these values at startup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Connection slots, each with its own read and write buffer.
    pub max_connections: u32,
    /// Concurrent pre-open leases and time per SASL attempt.
    pub admission: admission::Policy,
    /// AMQP 0-9-1 `channel-max`.
    pub max_channels_per_connection: u16,
    /// AMQP 1.0 sessions per connection.
    pub max_sessions_per_connection: u16,
    /// AMQP 1.0 link slots shared by sessions. Handle values are independent of slot indices.
    pub max_links_per_session: u32,
    /// Advertised `frame-max` / `max-frame-size`, in bytes.
    pub frame_max: u32,
    /// Largest accepted message (properties, headers and body), in bytes.
    pub max_message_size: u32,
    /// Message buffers shared by all in-flight publishes and deliveries.
    pub message_buffers: u32,
    /// Topology tables.
    pub max_vhosts: u32,
    /// Topology tables.
    pub max_exchanges: u32,
    /// Topology tables.
    pub max_queues: u32,
    /// Topology tables.
    pub max_bindings: u32,
    /// Topology tables.
    pub max_consumers: u32,
    /// Unacknowledged deliveries across all consumers.
    pub max_unacked_total: u32,
    /// Default manual settlement deadline in milliseconds.
    pub consumer_timeout_ms: u32,
    /// Database connection slots.
    pub db_connections: u16,
}

impl Limits {
    /// Smallest `frame-max` AMQP 0-9-1 allows (`frame-min-size`).
    pub const MIN_FRAME_MAX: u32 = 4096;

    /// Defaults for development and tests. Production values are still an
    /// open question in ADR 0002.
    pub const DEFAULT: Self = Self {
        max_connections: 1024,
        admission: admission::Policy::DEFAULT,
        max_channels_per_connection: 64,
        max_sessions_per_connection: 64,
        max_links_per_session: 64,
        frame_max: 128 * 1024,
        max_message_size: 1024 * 1024,
        message_buffers: 1024,
        max_vhosts: 16,
        max_exchanges: 1024,
        max_queues: 4096,
        max_bindings: 16_384,
        max_consumers: 4096,
        max_unacked_total: 65_536,
        consumer_timeout_ms: 45_000,
        db_connections: 16,
    };

    /// Checks the limits for consistency.
    ///
    /// # Errors
    ///
    /// Returns the first violated rule.
    pub const fn validate(&self) -> Result<(), LimitError> {
        if self.frame_max < Self::MIN_FRAME_MAX {
            return Err(LimitError::FrameMaxTooSmall);
        }
        if self.max_message_size == 0 || self.message_buffers == 0 {
            return Err(LimitError::NoMessageBuffers);
        }
        if self.max_links_per_session > u16::MAX as u32 {
            return Err(LimitError::TooManyLinks);
        }
        if self.consumer_timeout_ms == 0
            || !self.admission.valid()
            || self.max_connections == 0
            || self.max_sessions_per_connection == 0
            || self.max_links_per_session == 0
            || self.db_connections == 0
            || self.max_channels_per_connection == 0
            || self.max_unacked_total == 0
            || self.max_consumers == 0
            || self.max_vhosts == 0
            || self.max_exchanges == 0
            || self.max_queues == 0
            || self.max_bindings == 0
        {
            return Err(LimitError::ZeroCapacity);
        }
        Ok(())
    }
}

impl Default for Limits {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// Reasons a [`Limits`] value is rejected at startup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitError {
    /// A one-based consumer scope must fit in the shared channel index.
    TooManyLinks,
    /// `frame_max` is below the protocol minimum.
    FrameMaxTooSmall,
    /// No room for messages.
    NoMessageBuffers,
    /// A pool that must hold at least one entry has capacity zero.
    ZeroCapacity,
}

impl LimitError {
    /// Static description, usable without formatting.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TooManyLinks => "max_links_per_session exceeds 65535",
            Self::FrameMaxTooSmall => "frame_max is below the AMQP minimum of 4096",
            Self::NoMessageBuffers => "max_message_size and message_buffers must be > 0",
            Self::ZeroCapacity => {
                "connection, admission, channel, session, link, database capacities and consumer timeout must be > 0"
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{LimitError, Limits};

    #[test]
    fn defaults_are_valid() {
        assert_eq!(Limits::DEFAULT.validate(), Ok(()));
    }

    #[test]
    fn rejects_out_of_range_link_scopes() {
        let mut limits = Limits {
            max_links_per_session: u32::from(u16::MAX),
            ..Limits::DEFAULT
        };
        assert_eq!(limits.validate(), Ok(()));
        limits.max_links_per_session += 1;
        assert_eq!(limits.validate(), Err(LimitError::TooManyLinks));
    }

    #[test]
    fn rejects_empty_amqp10_pools() {
        for limits in [
            Limits {
                max_sessions_per_connection: 0,
                ..Limits::DEFAULT
            },
            Limits {
                max_links_per_session: 0,
                ..Limits::DEFAULT
            },
        ] {
            assert_eq!(limits.validate(), Err(LimitError::ZeroCapacity));
        }
    }

    #[test]
    fn rejects_small_frame_max() {
        let limits = Limits {
            frame_max: 1024,
            ..Limits::DEFAULT
        };
        assert_eq!(limits.validate(), Err(LimitError::FrameMaxTooSmall));
    }
}
