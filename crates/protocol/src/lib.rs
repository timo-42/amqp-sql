//! AMQP 0-9-1 and AMQP 1.0 wire protocol.
//!
//! ADR 0005: `no_std` without `alloc`. Codecs read from and write into
//! caller-provided buffers.
//!
//! Protocol detection starts with the 8-byte header
//! a client sends first (ADR 0001, "Listener and protocol detection").
#![no_std]
#![forbid(unsafe_code)]

pub mod amqp091;
pub mod amqp10;
pub mod observe;
pub mod postgres;
pub mod proxy;

/// Implementations check a startup-loaded credential and permission snapshot.
/// The opaque user id is valid for this connection's lifetime.
pub trait Access {
    fn authenticate(&self, user: &[u8], password: &[u8]) -> Option<u32>;
    /// Resolve a requested authorization identity against the authenticated transport.
    fn external(&self, _identity: &[u8]) -> Option<u32> {
        None
    }
    fn authorize(&self, user: u32, vhost: &[u8]) -> bool;
}

fn valid_trace(initial: &[u8]) -> bool {
    core::str::from_utf8(initial)
        .is_ok_and(|trace| trace.chars().count() <= 255 && !trace.chars().any(char::is_control))
}

fn plain_response(response: &[u8]) -> Option<(&[u8], &[u8])> {
    let mut fields = response.splitn(4, |b| *b == 0);
    let authz = fields.next()?;
    let user = fields.next()?;
    let password = fields.next()?;
    if fields.next().is_some()
        || user.is_empty()
        || password.is_empty()
        || (!authz.is_empty() && authz != user)
    {
        return None;
    }
    core::str::from_utf8(user).ok()?;
    core::str::from_utf8(password).ok()?;
    Some((user, password))
}

/// Length of the protocol header a client sends first.
pub const HEADER_LEN: usize = 8;

/// `AMQP 0 0 9 1`
pub const AMQP_0_9_1: [u8; HEADER_LEN] = *b"AMQP\x00\x00\x09\x01";
/// `AMQP 0 1 0 0`: AMQP 1.0 without a security layer.
pub const AMQP_1_0: [u8; HEADER_LEN] = *b"AMQP\x00\x01\x00\x00";
/// `AMQP 2 1 0 0`: AMQP 1.0 TLS upgrade.
pub const AMQP_1_0_TLS: [u8; HEADER_LEN] = *b"AMQP\x02\x01\x00\x00";
/// `AMQP 3 1 0 0`: AMQP 1.0 SASL layer.
pub const AMQP_1_0_SASL: [u8; HEADER_LEN] = *b"AMQP\x03\x01\x00\x00";

/// What a client asked for in its protocol header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Protocol {
    /// AMQP 0-9-1.
    Amqp091,
    /// AMQP 1.0, no security layer.
    Amqp10,
    /// AMQP 1.0, SASL layer first.
    Amqp10Sasl,
    /// AMQP 1.0, TLS upgrade first.
    Amqp10Tls,
}

/// The header did not name a supported protocol. Both specs require the
/// server to answer with a header it supports and close the connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unsupported;

impl Protocol {
    /// Detects the protocol from the first 8 bytes of a connection.
    ///
    /// # Errors
    ///
    /// [`Unsupported`] for any other header; reply with
    /// [`Protocol::preferred_header`] and close.
    pub const fn detect(header: &[u8; HEADER_LEN]) -> Result<Self, Unsupported> {
        match *header {
            AMQP_0_9_1 => Ok(Self::Amqp091),
            AMQP_1_0 => Ok(Self::Amqp10),
            AMQP_1_0_SASL => Ok(Self::Amqp10Sasl),
            AMQP_1_0_TLS => Ok(Self::Amqp10Tls),
            _ => Err(Unsupported),
        }
    }

    /// The header to send back when rejecting an unsupported header.
    ///
    /// A client asking for some AMQP 1.x (`AMQP <id> 1 0 <rev>`) gets the
    /// 1.0 SASL header; everything else (including AMQP 0-8/0-9, which use
    /// `AMQP 1 1 <major> <minor>`) gets AMQP 0-9-1.
    #[must_use]
    pub const fn preferred_header(header: &[u8; HEADER_LEN]) -> [u8; HEADER_LEN] {
        let is_amqp =
            header[0] == b'A' && header[1] == b'M' && header[2] == b'Q' && header[3] == b'P';
        if is_amqp && header[5] == 1 && header[6] == 0 {
            AMQP_1_0_SASL
        } else {
            AMQP_0_9_1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{AMQP_0_9_1, AMQP_1_0, AMQP_1_0_SASL, AMQP_1_0_TLS, Protocol, Unsupported};

    #[test]
    fn detects_supported_headers() {
        assert_eq!(Protocol::detect(&AMQP_0_9_1), Ok(Protocol::Amqp091));
        assert_eq!(Protocol::detect(&AMQP_1_0), Ok(Protocol::Amqp10));
        assert_eq!(Protocol::detect(&AMQP_1_0_SASL), Ok(Protocol::Amqp10Sasl));
        assert_eq!(Protocol::detect(&AMQP_1_0_TLS), Ok(Protocol::Amqp10Tls));
    }

    #[test]
    fn rejects_other_headers_with_preferred_reply() {
        let amqp_0_8 = *b"AMQP\x01\x01\x08\x00";
        assert_eq!(Protocol::detect(&amqp_0_8), Err(Unsupported));
        assert_eq!(Protocol::preferred_header(&amqp_0_8), AMQP_0_9_1);

        let amqp_1_0_1 = *b"AMQP\x00\x01\x00\x01";
        assert_eq!(Protocol::detect(&amqp_1_0_1), Err(Unsupported));
        assert_eq!(Protocol::preferred_header(&amqp_1_0_1), AMQP_1_0_SASL);

        let http = *b"GET / HT";
        assert_eq!(Protocol::detect(&http), Err(Unsupported));
        assert_eq!(Protocol::preferred_header(&http), AMQP_0_9_1);
    }
}
