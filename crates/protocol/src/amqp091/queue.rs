//! Queue.Declare wire adapter. The caller must wait for commit before
//! encoding a successful result.
use super::{Error, Frame, Kind, PRE_TUNE_MAX};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(clippy::struct_excessive_bools)] // Independent AMQP wire flags.
pub struct Declare<'a> {
    pub name: &'a [u8],
    pub quorum: bool,
    pub stream: bool,
    pub max_age_ms: Option<i64>,
    pub explicit_type: bool,
    /// Management PUT compares the full application metadata on redeclaration.
    pub management: bool,
    /// Original table when extension fields need canonicalization for storage.
    extensions: &'a [u8],
    pub passive: bool,
    pub durable: bool,
    pub exclusive: bool,
    pub auto_delete: bool,
    pub no_wait: bool,
    pub consumer_timeout: Option<u32>,
    pub dead_exchange: Option<&'a [u8]>,
    pub dead_key: Option<&'a [u8]>,
    pub reject_dlx: bool,
    pub delivery_limit: Option<i32>,
    pub max_priority: Option<u8>,
    pub max_length: Option<i64>,
    pub max_bytes: Option<i64>,
    pub message_ttl: Option<i64>,
    pub single_active: Option<bool>,
    pub expires: Option<i64>,
    /// None means the argument was omitted, distinct from explicit drop-head.
    pub reject_publish: Option<bool>,
}

/// Parse a stream retention or relative offset interval without rounding.
#[must_use]
pub fn interval_ms(raw: &[u8]) -> Option<i64> {
    let (unit, digits) = raw.split_last()?;
    let scale = match unit {
        b's' => 1,
        b'm' => 60,
        b'h' => 3600,
        b'D' => 86400,
        b'M' => 30 * 86400,
        b'Y' => 365 * 86400,
        _ => return None,
    };
    if digits.len() > 13 {
        return None;
    }
    let mut n = 0i64;
    for &d in digits {
        if !d.is_ascii_digit() {
            return None;
        }
        n = n * 10 + i64::from(d - b'0');
    }
    let ms = n.checked_mul(scale * 1000)?;
    (1..=super::publish::MAX_TTL_MS).contains(&ms).then_some(ms)
}

fn nonnegative(value: &[u8]) -> Result<i64, u16> {
    let n = super::headers::argument_integer(value)?;
    if n < 0 {
        return Err(406);
    }
    Ok(n)
}

pub const METADATA_BYTES: usize = 256;
pub const METADATA_FIELDS: usize = 16;

pub(crate) fn extension(name: &[u8], value: &[u8]) -> bool {
    if name == b"x-queue-leader-locator" {
        return matches!(
            value,
            b"S\0\0\0\x06random" | b"S\0\0\0\x08balanced" | b"S\0\0\0\x0cclient-local"
        );
    }
    if name.is_empty()
        || name.starts_with(b"x-")
        || name.contains(&0)
        || core::str::from_utf8(name).is_err()
    {
        return false;
    }
    if let [b'A', encoded @ ..] = value {
        if value.len() > METADATA_BYTES {
            return false;
        }
        let Ok((mut rest, [])) = super::publish::long(encoded) else {
            return false;
        };
        for _ in 0..METADATA_BYTES {
            if rest.is_empty() {
                return true;
            }
            if array_item(&mut rest).is_err() {
                return false;
            }
        }
        return false;
    }
    scalar(value)
}

/// Split one validated scalar out of a bounded Basic metadata array.
pub(crate) fn array_item<'a>(rest: &mut &'a [u8]) -> Result<&'a [u8], Error> {
    let (&tag, bytes) = rest.split_first().ok_or(Error::InvalidLength)?;
    let tail = super::publish::value_tail(tag, bytes)?;
    let item = rest
        .get(..rest.len() - tail.len())
        .ok_or(Error::InvalidLength)?;
    if !scalar(item) {
        return Err(Error::InvalidLength);
    }
    *rest = tail;
    Ok(item)
}

fn scalar(value: &[u8]) -> bool {
    match value {
        [b'S', _, _, _, _, s @ ..] => core::str::from_utf8(s).is_ok(),
        [b't', 0 | 1]
        | [
            b'V' | b'B' | b'b' | b'u' | b's' | b'i' | b'I' | b'f' | b'L' | b'l' | b'd' | b'x',
            ..,
        ] => true,
        _ => false,
    }
}

impl<'a> Declare<'a> {
    /// Write only non-operational options, sorted by key for redeclaration.
    /// # Errors
    /// Malformed, duplicate or oversized extensions.
    pub fn metadata(&self, out: &mut [u8]) -> Result<usize, Error> {
        if self.extensions.is_empty() {
            return Ok(0);
        }
        let mut table = self.extensions;
        let mut fields = [0; METADATA_BYTES];
        let mut pos = 0;
        let mut count = 0;
        for _ in 0..12 + METADATA_FIELDS {
            if table.is_empty() {
                break;
            }
            let f = super::headers::field(table)?;
            if extension(f.name, f.value) {
                count += 1;
                if count > METADATA_FIELDS {
                    return Err(Error::MessageTooLarge);
                }
                let len = table.len() - f.tail.len();
                fields
                    .get_mut(pos..pos + len)
                    .ok_or(Error::MessageTooLarge)?
                    .copy_from_slice(table.get(..len).ok_or(Error::InvalidLength)?);
                pos += len;
            }
            table = f.tail;
        }
        super::headers::canonical(fields.get(..pos).ok_or(Error::InvalidLength)?, out)
    }

    fn dead_letter(&mut self, exchange: bool, encoded: &'a [u8]) -> Result<(), u16> {
        let [b'S', bytes @ ..] = encoded else {
            return Err(406);
        };
        let (value, []) = super::publish::long(bytes).map_err(|_| 406u16)? else {
            return Err(406);
        };
        if value.len() > 255 {
            return Err(406);
        }
        if exchange {
            if self.dead_exchange.replace(value).is_some()
                || value.contains(&0)
                || core::str::from_utf8(value).is_err()
            {
                return Err(406);
            }
        } else if self.dead_key.replace(value).is_some() {
            return Err(406);
        }
        Ok(())
    }

    fn arguments(&mut self, mut table: &'a [u8]) -> Result<(), u16> {
        let original = table;
        for _ in 0..12 + METADATA_FIELDS {
            if table.is_empty() {
                return Ok(());
            }
            let field = super::headers::field(table).map_err(|_| 406u16)?;
            table = field.tail;
            match field.name {
                b"x-queue-type" if !self.explicit_type => {
                    self.explicit_type = true;
                    self.quorum = match field.value {
                        b"S\0\0\0\x07classic" => false,
                        b"S\0\0\0\x06quorum" => true,
                        b"S\0\0\0\x06stream" => {
                            self.stream = true;
                            false
                        }
                        _ => return Err(406),
                    };
                }
                b"x-dead-letter-exchange" | b"x-dead-letter-routing-key" => {
                    self.dead_letter(field.name == b"x-dead-letter-exchange", field.value)?;
                }
                b"x-max-age" if self.max_age_ms.is_none() => {
                    let [b'S', data @ ..] = field.value else {
                        return Err(406);
                    };
                    let (value, _) = super::publish::long(data).map_err(|_| 406u16)?;
                    self.max_age_ms = Some(interval_ms(value).ok_or(406u16)?);
                }
                b"x-consumer-timeout" if self.consumer_timeout.is_none() => {
                    let ms = u32::try_from(nonnegative(field.value)?).map_err(|_| 406u16)?;
                    if ms == 0 {
                        return Err(406);
                    }
                    self.consumer_timeout = Some(ms);
                }
                b"x-delivery-limit" if self.delivery_limit.is_none() => {
                    let limit = i32::try_from(super::headers::argument_integer(field.value)?)
                        .map_err(|_| 406u16)?;
                    if limit < -1 {
                        return Err(406);
                    }
                    self.delivery_limit = Some(limit);
                }
                b"x-max-priority" if self.max_priority.is_none() => {
                    let level = u8::try_from(nonnegative(field.value)?).map_err(|_| 406u16)?;
                    if level == 0 {
                        return Err(406);
                    }
                    self.max_priority = Some(level);
                }
                b"x-max-length" if self.max_length.is_none() => {
                    self.max_length = Some(nonnegative(field.value)?);
                }
                b"x-max-length-bytes" if self.max_bytes.is_none() => {
                    self.max_bytes = Some(nonnegative(field.value)?);
                }
                b"x-message-ttl" if self.message_ttl.is_none() => {
                    let ms = nonnegative(field.value)?;
                    if ms > super::publish::MAX_TTL_MS {
                        return Err(406);
                    }
                    self.message_ttl = Some(ms);
                }
                b"x-expires" if self.expires.is_none() => {
                    let ms = nonnegative(field.value)?;
                    if !(1..=super::publish::MAX_TTL_MS).contains(&ms) {
                        return Err(406);
                    }
                    self.expires = Some(ms);
                }
                b"x-single-active-consumer" if self.single_active.is_none() => {
                    self.single_active = Some(match field.value {
                        [b't', bit @ 0..=1] => *bit != 0,
                        _ => return Err(406),
                    });
                }
                b"x-overflow" if self.reject_publish.is_none() => {
                    self.reject_publish = Some(match field.value {
                        b"S\0\0\0\x09drop-head" => false,
                        b"S\0\0\0\x0ereject-publish" => true,
                        b"S\0\0\0\x12reject-publish-dlx" => {
                            self.reject_dlx = true;
                            true
                        }
                        _ => return Err(406),
                    });
                }
                _ if extension(field.name, field.value) => self.extensions = original,
                _ => return Err(406),
            }
        }
        if table.is_empty() { Ok(()) } else { Err(406) }
    }
}

/// Decode a queue.declare method, including reserved fields and table length.
/// # Errors
/// Returns an AMQP reply code. Unsupported arguments are never ignored.
pub fn decode(payload: &[u8]) -> Result<Declare<'_>, u16> {
    let [0, 50, 0, 10, 0, 0, len, rest @ ..] = payload else {
        return Err(502);
    };
    let Some((name, [flags, arguments @ ..])) = rest.split_at_checked(usize::from(*len)) else {
        return Err(406);
    };
    if flags & !0x1f != 0 || name.contains(&0) || core::str::from_utf8(name).is_err() {
        return Err(406);
    }
    let passive = flags & 1 != 0;
    if !passive && name.starts_with(b"amq.") && !super::publish::direct(name) {
        return Err(403);
    }
    let (table, tail) = super::publish::long(arguments).map_err(|_| 406u16)?;
    if !tail.is_empty() {
        return Err(406);
    }
    let mut request = Declare {
        name,
        quorum: false,
        stream: false,
        max_age_ms: None,
        explicit_type: false,
        management: false,
        extensions: &[],
        passive,
        durable: flags & 2 != 0,
        exclusive: flags & 4 != 0,
        auto_delete: flags & 8 != 0,
        no_wait: flags & 16 != 0,
        consumer_timeout: None,
        dead_exchange: None,
        dead_key: None,
        reject_dlx: false,
        delivery_limit: None,
        max_priority: None,
        max_length: None,
        max_bytes: None,
        message_ttl: None,
        single_active: None,
        expires: None,
        reject_publish: None,
    };
    request.arguments(table)?;
    if !request.extensions.is_empty() {
        request
            .metadata(&mut [0; METADATA_BYTES])
            .map_err(|_| 406u16)?;
    }
    if request.stream {
        if request.max_length.is_some()
            || request.reject_publish.is_some()
            || request.message_ttl.is_some()
            || request.expires.is_some()
            || request.dead_exchange.is_some()
            || request.max_priority.is_some()
            || request.single_active.is_some()
            || request.delivery_limit.is_some()
            || request.consumer_timeout.is_some()
        {
            return Err(406);
        }
    } else if request.max_age_ms.is_some() {
        return Err(406);
    }
    if (request.quorum || request.stream)
        && !passive
        && (!request.durable
            || request.exclusive
            || request.auto_delete
            || name.is_empty()
            || super::publish::direct(name)
            || request.reject_dlx)
    {
        return Err(406);
    }
    if request.dead_exchange.is_none() && (request.dead_key.is_some() || request.reject_dlx) {
        return Err(406);
    }
    Ok(request)
}

/// # Errors
/// Invalid queue name or insufficient output buffer.
pub fn declare_ok(channel: u16, name: &[u8], ready: u32, out: &mut [u8]) -> Result<usize, Error> {
    declare_with_consumers(channel, name, ready, 0, out)
}
/// # Errors
/// Invalid queue name or insufficient output buffer.
pub fn declare_with_consumers(
    channel: u16,
    name: &[u8],
    ready: u32,
    consumers: u32,
    out: &mut [u8],
) -> Result<usize, Error> {
    let mut payload = [0; 268];
    let len = u8::try_from(name.len()).map_err(|_| Error::InvalidLength)?;
    let (header, rest) = payload
        .split_first_chunk_mut::<5>()
        .ok_or(Error::OutputFull)?;
    *header = [0, 50, 0, 11, len];
    let (dst, counts) = rest
        .split_at_mut_checked(name.len())
        .ok_or(Error::OutputFull)?;
    dst.copy_from_slice(name);
    *counts.first_chunk_mut::<4>().ok_or(Error::OutputFull)? = ready.to_be_bytes();
    counts
        .get_mut(4..8)
        .ok_or(Error::OutputFull)?
        .copy_from_slice(&consumers.to_be_bytes());
    let payload = payload.get(..13 + name.len()).ok_or(Error::OutputFull)?;
    Frame {
        kind: Kind::Method,
        channel,
        payload,
    }
    .encode(out, PRE_TUNE_MAX)
}

/// # Errors
/// Insufficient output buffer.
pub fn close(channel: u16, code: u16, failed: [u8; 4], out: &mut [u8]) -> Result<usize, Error> {
    let [hi, lo] = code.to_be_bytes();
    // Keep diagnostics independent of peer data and database error text.
    let text: &[u8] = match code {
        311 => b"CONTENT_TOO_LARGE",
        312 => b"NO_ROUTE",
        313 => b"NO_CONSUMERS",
        403 => b"ACCESS_REFUSED",
        404 => b"NOT_FOUND",
        405 => b"RESOURCE_LOCKED",
        406 => b"PRECONDITION_FAILED",
        501 => b"FRAME_ERROR",
        502 => b"SYNTAX_ERROR",
        503 => b"COMMAND_INVALID",
        504 => b"CHANNEL_ERROR",
        505 => b"UNEXPECTED_FRAME",
        506 => b"RESOURCE_ERROR",
        530 => b"NOT_ALLOWED",
        540 => b"NOT_IMPLEMENTED",
        541 => b"INTERNAL_ERROR",
        _ => b"",
    };
    let mut payload = [0; 11 + 19];
    let len = u8::try_from(text.len()).map_err(|_| Error::InvalidLength)?;
    let (header, rest) = payload
        .split_first_chunk_mut::<7>()
        .ok_or(Error::OutputFull)?;
    *header = [0, 20, 0, 40, hi, lo, len];
    let (message, rest) = rest
        .split_at_mut_checked(text.len())
        .ok_or(Error::OutputFull)?;
    message.copy_from_slice(text);
    *rest.first_chunk_mut::<4>().ok_or(Error::OutputFull)? = failed;
    Frame {
        kind: Kind::Method,
        channel,
        payload: payload.get(..11 + text.len()).ok_or(Error::OutputFull)?,
    }
    .encode(out, PRE_TUNE_MAX)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Clear<'a> {
    pub name: &'a [u8],
    pub delete: bool,
    pub flags: u8,
}
impl Clear<'_> {
    #[must_use]
    pub const fn no_wait(self) -> bool {
        self.flags & if self.delete { 4 } else { 1 } != 0
    }
}
/// # Errors
/// Returns a channel error for malformed purge or delete requests.
pub fn clear(payload: &[u8]) -> Result<Clear<'_>, u16> {
    let [0, 50, 0, method @ (30 | 40), 0, 0, n, rest @ ..] = payload else {
        return Err(502);
    };
    let Some((name, [flags])) = rest.split_at_checked(usize::from(*n)) else {
        return Err(502);
    };
    let delete = *method == 40;
    if *flags > if delete { 7 } else { 1 } {
        return Err(502);
    }
    if name.contains(&0) || core::str::from_utf8(name).is_err() {
        return Err(406);
    }
    Ok(Clear {
        name,
        delete,
        flags: *flags,
    })
}
/// # Errors
/// Insufficient output buffer.
pub fn cleared(channel: u16, delete: bool, count: u32, out: &mut [u8]) -> Result<usize, Error> {
    let [a, b, c, d] = count.to_be_bytes();
    Frame {
        kind: Kind::Method,
        channel,
        payload: &[0, 50, 0, if delete { 41 } else { 31 }, a, b, c, d],
    }
    .encode(out, PRE_TUNE_MAX)
}
