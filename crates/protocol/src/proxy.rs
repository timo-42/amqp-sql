//! Strict PROXY v2 TCP profile for a credential-checked local TLS terminator.
use core::net::{IpAddr, Ipv4Addr, Ipv6Addr};

/// Signature, command, address family and payload size.
pub const PREFIX: usize = 16;

/// Return the exact read target, leaving pipelined AMQP data in the socket.
#[must_use]
pub fn target(prefix: &[u8]) -> Option<usize> {
    let (signature, fields) = prefix.split_at_checked(12)?;
    let [0x21, family, hi, lo] = fields else {
        return None;
    };
    if signature != b"\r\n\r\n\0\r\nQUIT\n" {
        return None;
    }
    let addresses = match family {
        0x11 => 12,
        0x21 => 36,
        _ => return None,
    };
    let len = usize::from(u16::from_be_bytes([*hi, *lo]));
    (addresses + 8..=512 - PREFIX)
        .contains(&len)
        .then_some(PREFIX + len)
}

fn field<'a>(input: &mut &'a [u8]) -> Option<(u8, &'a [u8])> {
    let [kind, hi, lo, rest @ ..] = *input else {
        return None;
    };
    let (data, tail) = rest.split_at_checked(usize::from(u16::from_be_bytes([*hi, *lo])))?;
    *input = tail;
    Some((*kind, data))
}

/// Require exactly one SSL assertion with an allowed negotiated version.
/// The broker authenticates accounts separately. Certificate attributes
/// never grant permissions.
#[must_use]
pub fn source(header: &[u8]) -> Option<IpAddr> {
    decode::<false>(header).map(|p| p.0)
}

/// Require a verified certificate on this handshake and a single private
/// account mapping supplied by the trusted local terminator.
#[must_use]
pub fn mutual(header: &[u8]) -> Option<(IpAddr, &[u8])> {
    decode::<true>(header)
}

fn decode<const MUTUAL: bool>(header: &[u8]) -> Option<(IpAddr, &[u8])> {
    let (prefix, payload) = header.split_at_checked(PREFIX)?;
    if target(prefix)? != header.len() {
        return None;
    }
    let (ip, mut fields) = match *prefix.get(13)? {
        0x11 => (
            IpAddr::V4(Ipv4Addr::from(*payload.first_chunk::<4>()?)),
            payload.get(12..)?,
        ),
        0x21 => (
            IpAddr::V6(Ipv6Addr::from(*payload.first_chunk::<16>()?)),
            payload.get(36..)?,
        ),
        _ => return None,
    };
    let mut tls = false;
    let mut account = None;
    // Each TLV consumes at least three bytes from the same bounded header.
    while !fields.is_empty() {
        let (kind, data) = field(&mut fields)?;
        if MUTUAL && kind == 0xe0 {
            let name = data.strip_prefix(b"account:")?;
            if !(1..=255).contains(&name.len())
                || core::str::from_utf8(name)
                    .ok()?
                    .chars()
                    .any(char::is_control)
                || account.replace(name).is_some()
            {
                return None;
            }
        }
        if kind != 0x20 {
            continue;
        }
        if tls || data.first()? & 1 == 0 {
            return None;
        }
        if MUTUAL && (data.first()? & 2 == 0 || data.get(1..5)? != [0; 4]) {
            return None;
        }
        let mut attributes = data.get(5..)?;
        let mut version = false;
        while !attributes.is_empty() {
            let (tag, value) = field(&mut attributes)?;
            if tag == 0x21 {
                if version || !matches!(value, b"TLSv1.2" | b"TLSv1.3") {
                    return None;
                }
                version = true;
            }
        }
        if !version {
            return None;
        }
        tls = true;
    }
    tls.then_some((ip.to_canonical(), if MUTUAL { account? } else { &[] }))
}
