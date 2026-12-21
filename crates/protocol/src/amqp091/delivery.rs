//! Push and pull deliveries and channel-scoped consumer settlements.
use super::{Error, Frame, Kind, PRE_TUNE_MAX};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Request<'a> {
    Get {
        queue: &'a [u8],
        auto: bool,
    },
    Settle {
        tag: u64,
        multiple: bool,
        requeue: bool,
        failed: bool,
    },
}

/// # Errors
/// Returns the channel error for a malformed request or invalid delivery tag.
pub fn decode(payload: &[u8]) -> Result<Request<'_>, u16> {
    match payload {
        [0, 60, 0, 70, 0, 0, n, rest @ ..] => {
            let Some((queue, [auto @ (0 | 1)])) = rest.split_at_checked(usize::from(*n)) else {
                return Err(502);
            };
            if queue.contains(&0) || core::str::from_utf8(queue).is_err() {
                return Err(406);
            }
            Ok(Request::Get {
                queue,
                auto: *auto != 0,
            })
        }
        [0, 60, 0, 100 | 110, 1] => Ok(Request::Settle {
            tag: 0,
            multiple: true,
            requeue: true,
            failed: false,
        }),
        [0, 60, 0, 100 | 110, 0] => Err(540),
        [0, 60, 0, method @ (80 | 90 | 120), bytes @ .., flags] => {
            let tag = u64::from_be_bytes(bytes.try_into().map_err(|_| 502u16)?);
            if *flags > if *method == 120 { 3 } else { 1 } {
                return Err(502);
            }
            let multiple = *method != 90 && flags & 1 != 0;
            if tag == 0 && !multiple {
                return Err(406);
            }
            let requeue = match method {
                90 => flags & 1 != 0,
                120 => flags & 2 != 0,
                _ => false,
            };
            Ok(Request::Settle {
                tag,
                multiple,
                requeue,
                failed: *method == 90 || (*method == 120 && !requeue),
            })
        }
        _ => Err(502),
    }
}

/// # Errors
/// Returns an error if the output buffer cannot hold the method.
pub fn empty(channel: u16, out: &mut [u8]) -> Result<usize, Error> {
    Frame {
        kind: Kind::Method,
        channel,
        payload: &[0, 60, 0, 72, 0],
    }
    .encode(out, PRE_TUNE_MAX)
}

/// # Errors
/// Rejects oversized short strings and insufficient output space.
pub fn get_ok(
    channel: u16,
    tag: u64,
    redelivered: bool,
    exchange: &[u8],
    key: &[u8],
    remaining: u32,
    out: &mut [u8],
) -> Result<usize, Error> {
    let mut bytes = [0; 529];
    let (head, mut rest) = bytes
        .split_first_chunk_mut::<13>()
        .ok_or(Error::OutputFull)?;
    head.get_mut(..4)
        .ok_or(Error::OutputFull)?
        .copy_from_slice(&[0, 60, 0, 71]);
    head.get_mut(4..12)
        .ok_or(Error::OutputFull)?
        .copy_from_slice(&tag.to_be_bytes());
    *head.last_mut().ok_or(Error::OutputFull)? = u8::from(redelivered);
    for name in [exchange, key] {
        let (len, tail) = rest.split_first_mut().ok_or(Error::OutputFull)?;
        *len = u8::try_from(name.len()).map_err(|_| Error::InvalidLength)?;
        let (dst, tail) = tail
            .split_at_mut_checked(name.len())
            .ok_or(Error::OutputFull)?;
        dst.copy_from_slice(name);
        rest = tail;
    }
    rest.first_chunk_mut::<4>()
        .ok_or(Error::OutputFull)?
        .copy_from_slice(&remaining.to_be_bytes());
    let payload = bytes
        .get(..19 + exchange.len() + key.len())
        .ok_or(Error::OutputFull)?;
    Frame {
        kind: Kind::Method,
        channel,
        payload,
    }
    .encode(out, PRE_TUNE_MAX)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Subscription<'a> {
    Flow {
        active: bool,
    },
    Qos {
        count: u16,
        global: bool,
    },
    Consume {
        queue: &'a [u8],
        tag: &'a [u8],
        auto: bool,
        exclusive: bool,
        priority: i64,
        offset: Option<(&'static str, i64)>,
        no_wait: bool,
    },
    Cancel {
        tag: &'a [u8],
        no_wait: bool,
    },
}
fn short(data: &[u8]) -> Result<(&[u8], &[u8]), u16> {
    let (&n, rest) = data.split_first().ok_or(502u16)?;
    rest.split_at_checked(usize::from(n)).ok_or(502)
}
#[inline(never)]
fn offset(value: &[u8]) -> Result<(&'static str, i64), u16> {
    match value {
        [b'S', encoded @ ..] => {
            let (s, []) = super::publish::long(encoded).map_err(|_| 406u16)? else {
                return Err(406);
            };
            match s {
                b"first" => Ok(("first", 0)),
                b"last" => Ok(("last", 0)),
                b"next" => Ok(("next", 0)),
                _ => Ok(("interval", super::queue::interval_ms(s).ok_or(406u16)?)),
            }
        }
        [b'T', seconds @ ..] => {
            let n = u64::from_be_bytes(seconds.try_into().map_err(|_| 406u16)?);
            let ms = i64::try_from(n)
                .ok()
                .and_then(|v| v.checked_mul(1000))
                .filter(|n| *n <= super::publish::MAX_TTL_MS)
                .ok_or(406u16)?;
            Ok(("timestamp", ms))
        }
        _ => {
            let n = super::headers::argument_integer(value)?;
            if n < 0 {
                return Err(406);
            }
            Ok(("offset", n))
        }
    }
}

type ConsumerArgs = (i64, Option<(&'static str, i64)>);
#[inline]
fn consumer_args(args: &[u8]) -> Result<ConsumerArgs, u16> {
    let (table, []) = super::publish::long(args).map_err(|_| 406u16)? else {
        return Err(406);
    };
    if table.is_empty() {
        return Ok((0, None));
    }
    // Only one option is supported. Both value decoders require the
    // complete remaining slice, rejecting trailing and duplicate fields.
    if let Some(value) = table.strip_prefix(b"\x0ax-priority") {
        Ok((super::headers::argument_integer(value)?, None))
    } else if let Some(value) = table.strip_prefix(b"\x0fx-stream-offset") {
        Ok((0, Some(offset(value)?)))
    } else {
        Err(406)
    }
}

/// # Errors
/// Malformed methods and unsupported consumer options return a channel code.
pub fn subscription(payload: &[u8]) -> Result<Subscription<'_>, u16> {
    match payload {
        [0, 20, 0, 20, flag @ (0 | 1)] => Ok(Subscription::Flow { active: *flag == 1 }),
        [0, 60, 0, 10, 0, 0, 0, 0, hi, lo, flag @ (0 | 1)] => Ok(Subscription::Qos {
            count: u16::from_be_bytes([*hi, *lo]),
            global: *flag == 1,
        }),
        [0, 60, 0, 10, _, _, _, _, _, _, _] => Err(540),
        [0, 60, 0, 20, 0, 0, rest @ ..] => {
            let (queue, rest) = short(rest)?;
            let (tag, rest) = short(rest)?;
            let [flags, args @ ..] = rest else {
                return Err(406);
            };
            if flags & !0b1110 != 0 {
                return Err(540);
            }
            if queue.contains(&0) || core::str::from_utf8(queue).is_err() {
                return Err(406);
            }
            let (priority, offset) = consumer_args(args)?;
            Ok(Subscription::Consume {
                queue,
                tag,
                auto: flags & 2 != 0,
                exclusive: flags & 4 != 0,
                priority,
                offset,
                no_wait: flags & 8 != 0,
            })
        }
        [0, 60, 0, 30, rest @ ..] => {
            let (tag, rest) = short(rest)?;
            let [flag @ (0 | 1)] = rest else {
                return Err(502);
            };
            Ok(Subscription::Cancel {
                tag,
                no_wait: *flag == 1,
            })
        }
        _ => Err(502),
    }
}

fn put<'a>(out: &'a mut [u8], data: &[u8]) -> Result<&'a mut [u8], Error> {
    let (dst, tail) = out
        .split_at_mut_checked(data.len())
        .ok_or(Error::OutputFull)?;
    dst.copy_from_slice(data);
    Ok(tail)
}
fn put_short<'a>(out: &'a mut [u8], data: &[u8]) -> Result<&'a mut [u8], Error> {
    let len = u8::try_from(data.len()).map_err(|_| Error::InvalidLength)?;
    put(put(out, &[len])?, data)
}
/// # Errors
/// Rejects invalid reply identifiers, oversized tags and short buffers.
pub fn subscription_ok(
    channel: u16,
    method: u8,
    tag: &[u8],
    out: &mut [u8],
) -> Result<usize, Error> {
    let mut bytes = [0; 260];
    let rest = put(&mut bytes, &[0, 60, 0, method])?;
    let left = match method {
        11 => rest.len(),
        21 | 31 => put_short(rest, tag)?.len(),
        _ => return Err(Error::InvalidLength),
    };
    Frame {
        kind: Kind::Method,
        channel,
        payload: bytes.get(..260 - left).ok_or(Error::OutputFull)?,
    }
    .encode(out, PRE_TUNE_MAX)
}
/// # Errors
/// Rejects oversized short strings and insufficient output space.
pub fn deliver(
    channel: u16,
    consumer: &[u8],
    tag: u64,
    again: bool,
    exchange: &[u8],
    key: &[u8],
    out: &mut [u8],
) -> Result<usize, Error> {
    let mut bytes = [0; 781];
    let rest = put_short(put(&mut bytes, &[0, 60, 0, 60])?, consumer)?;
    let rest = put(put(rest, &tag.to_be_bytes())?, &[u8::from(again)])?;
    let left = put_short(put_short(rest, exchange)?, key)?.len();
    Frame {
        kind: Kind::Method,
        channel,
        payload: bytes.get(..781 - left).ok_or(Error::OutputFull)?,
    }
    .encode(out, PRE_TUNE_MAX)
}

/// Send Basic.Cancel with no-wait to a client advertising cancel notifications.
/// # Errors
/// Invalid consumer tag or insufficient output buffer.
pub fn cancel(channel: u16, tag: &[u8], out: &mut [u8]) -> Result<usize, Error> {
    let mut bytes = [0; 261];
    let tail = put_short(put(&mut bytes, &[0, 60, 0, 30])?, tag)?;
    let left = put(tail, &[1])?.len();
    Frame {
        kind: Kind::Method,
        channel,
        payload: bytes.get(..261 - left).ok_or(Error::OutputFull)?,
    }
    .encode(out, PRE_TUNE_MAX)
}

/// Acknowledge the new server-to-client content flow state.
/// # Errors
/// Returns an error when the output frame does not fit.
pub fn flow_ok(channel: u16, active: bool, out: &mut [u8]) -> Result<usize, Error> {
    Frame {
        kind: Kind::Method,
        channel,
        payload: &[0, 20, 0, 21, u8::from(active)],
    }
    .encode(out, PRE_TUNE_MAX)
}
