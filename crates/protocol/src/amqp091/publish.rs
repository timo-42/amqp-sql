//! AMQP 0-9-1 Basic.Publish and publisher confirms.
use super::distribution::Distribution;
use super::{Assembly, Error, Frame, Kind, Message, PRE_TUNE_MAX};

#[derive(Debug)]
pub struct Publish {
    channel: u16,
    exchange: [u8; 255],
    exchange_len: u8,
    key: [u8; 255],
    len: u8,
    pub mandatory: bool,
    /// Exchange identity pinned by an AMQP 1.0 sender link.
    pub exchange_id: Option<i64>,
    /// Original AMQP 1.0 absolute deadline in Unix milliseconds.
    pub absolute_expiry: Option<i64>,
    distribution: Distribution,
    content: Assembly,
}

impl Publish {
    /// # Errors
    /// Returns the AMQP reply code for malformed or unsupported publishes.
    pub fn decode(channel: u16, payload: &[u8]) -> Result<Self, u16> {
        let [0, 60, 0, 40, 0, 0, exchange, rest @ ..] = payload else {
            return Err(502);
        };
        let exchange_len = *exchange;
        let (source, rest) = rest
            .split_at_checked(usize::from(exchange_len))
            .ok_or(502u16)?;
        if source.contains(&0) || core::str::from_utf8(source).is_err() {
            return Err(406);
        }
        let mut exchange = [0; 255];
        exchange
            .get_mut(..source.len())
            .ok_or(502u16)?
            .copy_from_slice(source);
        let Some((&len, rest)) = rest.split_first() else {
            return Err(502);
        };
        let Some((name, [flags])) = rest.split_at_checked(usize::from(len)) else {
            return Err(502);
        };
        if flags & !1 != 0 {
            return Err(540);
        }
        let mut key = [0; 255];
        key.get_mut(..name.len())
            .ok_or(502u16)?
            .copy_from_slice(name);
        Ok(Self {
            channel,
            exchange,
            exchange_len,
            key,
            len,
            mandatory: flags & 1 != 0,
            exchange_id: None,
            absolute_expiry: None,
            distribution: Distribution::default(),
            content: Assembly::new(channel).map_err(|_| 504u16)?,
        })
    }

    pub(crate) fn converted(
        exchange: &[u8],
        key: &[u8],
        id: i64,
        absolute_expiry: Option<i64>,
        properties: &[u8],
        total: usize,
    ) -> Result<Self, Error> {
        let mut publish = Self {
            channel: 0,
            exchange: [0; 255],
            exchange_len: u8::try_from(exchange.len()).map_err(|_| Error::InvalidLength)?,
            key: [0; 255],
            len: u8::try_from(key.len()).map_err(|_| Error::InvalidLength)?,
            mandatory: false,
            exchange_id: Some(id),
            absolute_expiry,
            distribution: Distribution::read(properties)?,
            content: Assembly {
                channel: 0,
                written: total,
                properties: properties.len(),
                total: Some(total),
            },
        };
        publish
            .exchange
            .get_mut(..exchange.len())
            .ok_or(Error::InvalidLength)?
            .copy_from_slice(exchange);
        publish
            .key
            .get_mut(..key.len())
            .ok_or(Error::InvalidLength)?
            .copy_from_slice(key);
        Ok(publish)
    }

    #[must_use]
    pub fn exchange(&self) -> &[u8] {
        self.exchange
            .get(..usize::from(self.exchange_len))
            .unwrap_or_default()
    }
    #[must_use]
    pub fn key(&self) -> &[u8] {
        self.key.get(..usize::from(self.len)).unwrap_or_default()
    }
    /// # Errors
    /// Rejects invalid properties, sequence violations and oversized messages.
    pub fn push(&mut self, frame: Frame<'_>, slot: &mut [u8]) -> Result<bool, Error> {
        let done = if frame.kind == Kind::Header {
            let properties = frame.payload.get(12..).ok_or(Error::InvalidLength)?;
            let mut distribution = Distribution::read(properties)?;
            let done = self.content.push(frame, slot)?;
            distribution.hide(slot)?;
            self.distribution = distribution;
            done
        } else {
            self.content.push(frame, slot)?
        };
        if done {
            let message = self.message(slot).ok_or(Error::InvalidLength)?;
            if message
                .properties
                .get(1)
                .is_some_and(|flags| flags & 0x20 != 0)
            {
                check_body(&message)?;
            }
        }
        Ok(done)
    }
    #[must_use]
    pub fn message<'a>(&self, slot: &'a [u8]) -> Option<Message<'a>> {
        let message = self.content.message(slot)?;
        Some(Message {
            properties: self.distribution.visible(message.properties)?,
            body: message.body,
        })
    }

    /// Primary and additional routing keys from the same assembly slot.
    /// # Errors
    /// The slot is incomplete or inconsistent with the decoded offsets.
    pub fn keys<'a>(
        &'a self,
        slot: &'a [u8],
    ) -> Result<impl ExactSizeIterator<Item = &'a [u8]> + Clone, Error> {
        let message = self.content.message(slot).ok_or(Error::InvalidLength)?;
        self.distribution.keys(self.key(), message.properties)
    }

    /// # Errors
    /// Insufficient output space for Basic.Return.
    pub fn returned(&self, out: &mut [u8]) -> Result<usize, Error> {
        Self::return_method(self.channel, self.exchange(), self.key(), out)
    }

    /// Encode Basic.Return from the original transactional publish parameters.
    /// # Errors
    /// Invalid short string length or insufficient frame space.
    pub fn return_method(
        channel: u16,
        name: &[u8],
        key: &[u8],
        out: &mut [u8],
    ) -> Result<usize, Error> {
        let mut bytes = [0; 527];
        let (prefix, dst) = bytes
            .split_first_chunk_mut::<16>()
            .ok_or(Error::OutputFull)?;
        *prefix = *b"\0\x3c\0\x32\x01\x38\x08NO_ROUTE\0";
        *prefix.last_mut().ok_or(Error::OutputFull)? =
            u8::try_from(name.len()).map_err(|_| Error::InvalidLength)?;
        let (exchange, dst) = dst
            .split_at_mut_checked(name.len())
            .ok_or(Error::OutputFull)?;
        exchange.copy_from_slice(name);
        let (len, dst) = dst.split_first_mut().ok_or(Error::OutputFull)?;
        *len = u8::try_from(key.len()).map_err(|_| Error::InvalidLength)?;
        dst.get_mut(..key.len())
            .ok_or(Error::OutputFull)?
            .copy_from_slice(key);
        let payload = bytes
            .get(..17 + name.len() + key.len())
            .ok_or(Error::OutputFull)?;
        Frame {
            kind: Kind::Method,
            channel,
            payload,
        }
        .encode(out, PRE_TUNE_MAX)
    }
}

// A Basic publisher can replay the encoded body returned by an AMQP 1.0
// publisher. Check the reserved type before allowing those bytes into SQL.
fn check_body(message: &Message<'_>) -> Result<(), Error> {
    let (flags, mut rest) = message
        .properties
        .split_first_chunk::<2>()
        .ok_or(Error::InvalidLength)?;
    let flags = u16::from_be_bytes(*flags);
    for bit in (6..=15).rev() {
        if flags & (1 << bit) != 0 {
            rest = match bit {
                13 => long(rest)?.1,
                11 | 12 => rest.get(1..).ok_or(Error::InvalidLength)?,
                6 => rest.get(8..).ok_or(Error::InvalidLength)?,
                _ => short(rest)?,
            };
        }
    }
    let (&n, text) = rest.split_first().ok_or(Error::InvalidLength)?;
    if text.get(..usize::from(n)) == Some(crate::amqp10::BODY_TYPE) {
        crate::amqp10::validate_body(message.body).map_err(|_| Error::InvalidLength)?;
    }
    Ok(())
}

pub(super) fn short(data: &[u8]) -> Result<&[u8], Error> {
    let (&n, rest) = data.split_first().ok_or(Error::InvalidLength)?;
    rest.get(usize::from(n)..).ok_or(Error::InvalidLength)
}

pub(crate) fn long(data: &[u8]) -> Result<(&[u8], &[u8]), Error> {
    let (len, rest) = data.split_first_chunk::<4>().ok_or(Error::InvalidLength)?;
    rest.split_at_checked(u32::from_be_bytes(*len) as usize)
        .ok_or(Error::InvalidLength)
}

/// Skip one Basic field payload, excluding the tag.
/// # Errors
/// Unknown tag, missing length or truncated payload.
pub fn value_tail(tag: u8, rest: &[u8]) -> Result<&[u8], Error> {
    let len = match tag {
        b't' | b'b' | b'B' => 1,
        b's' | b'u' => 2,
        b'I' | b'i' | b'f' => 4,
        b'D' => 5,
        b'l' | b'L' | b'd' | b'T' => 8,
        b'V' => 0,
        b'S' | b'x' | b'A' | b'F' => return Ok(long(rest)?.1),
        _ => return Err(Error::InvalidLength),
    };
    rest.get(len..).ok_or(Error::InvalidLength)
}

#[derive(Default)]
pub(super) struct Capabilities {
    pub cancel_notify: bool,
    pub failure_close: bool,
    pub blocked: bool,
}

pub(super) fn table(data: &[u8]) -> Result<(), Error> {
    scan_table::<false>(data).map(|_| ())
}

pub(super) fn client_properties(data: &[u8]) -> Result<Capabilities, Error> {
    if data.is_empty() {
        return Ok(Capabilities::default());
    }
    scan_table::<true>(data)
}

// Fixed stack for nested field tables and arrays. Each iteration consumes
// a type byte or pops a level. The total is bounded by the encoded size.
fn scan_table<const LOGIN: bool>(mut data: &[u8]) -> Result<Capabilities, Error> {
    let mut capabilities = false;
    let mut flags = Capabilities::default();
    let mut stack = [None; 16];
    let mut depth = 0usize;
    let mut array = false;
    for _ in 0..=data.len().saturating_mul(2) {
        if data.is_empty() {
            if depth == 0 {
                return Ok(flags);
            }
            depth -= 1;
            (data, array) = stack
                .get(depth)
                .copied()
                .flatten()
                .ok_or(Error::InvalidLength)?;
            continue;
        }
        if !array {
            if LOGIN && depth == 0 {
                capabilities = data.starts_with(b"\x0ccapabilitiesF");
            }
            if LOGIN && depth == 1 && capabilities {
                flags.blocked |= data.starts_with(b"\x12connection.blockedt\x01");
                flags.cancel_notify |= data.starts_with(b"\x16consumer_cancel_notifyt\x01");
                flags.failure_close |= data.starts_with(b"\x1cauthentication_failure_closet\x01");
            }
            data = short(data)?;
        }
        let (&tag, rest) = data.split_first().ok_or(Error::InvalidLength)?;
        if matches!(tag, b'A' | b'F') {
            let (nested, tail) = long(rest)?;
            *stack.get_mut(depth).ok_or(Error::InvalidLength)? = Some((tail, array));
            depth += 1;
            array = tag == b'A';
            data = nested;
        } else {
            data = value_tail(tag, rest)?;
        }
    }
    Err(Error::InvalidLength)
}

/// Check the complete Basic property block before routing or persistence.
/// # Errors
/// Invalid flags, lengths, nested values, or trailing garbage.
pub fn validate_properties(data: &[u8]) -> Result<(), Error> {
    headers(data).map(|_| ())
}

// Exact integer milliseconds within PostgreSQL's timestamp range.
pub const MAX_TTL_MS: i64 = (1_i64 << 53) - 1;

pub(crate) fn milliseconds(text: &[u8]) -> Result<i64, Error> {
    if text.is_empty() {
        return Err(Error::InvalidExpiration);
    }
    let mut ms = 0i64;
    for &digit in text {
        if !digit.is_ascii_digit() {
            return Err(Error::InvalidExpiration);
        }
        // The intermediate fits in i64 because the previous value is < 2^53.
        ms = ms * 10 + i64::from(digit - b'0');
        if ms > MAX_TTL_MS {
            return Err(Error::InvalidExpiration);
        }
    }
    Ok(ms)
}

/// Read the optional Basic expiration in milliseconds.
/// # Errors
/// Malformed properties or invalid decimal duration.
pub fn expiration(data: &[u8]) -> Result<Option<i64>, Error> {
    scheduling(data).map(|(ttl, _)| ttl)
}

/// Validate properties and read expiration and priority in one pass.
/// # Errors
/// Malformed properties or invalid decimal duration.
pub fn scheduling(data: &[u8]) -> Result<(Option<i64>, u8), Error> {
    let mut ttl = None;
    let mut priority = 0;
    properties(data, Some(&mut ttl), &mut priority, &mut None)?;
    Ok((ttl, priority))
}

/// Extract the optional Basic user-id without interpreting application headers.
/// An explicit empty string is distinct from an absent user-id.
/// # Errors
/// Malformed properties or invalid decimal duration.
pub fn user_id(data: &[u8]) -> Result<Option<&[u8]>, Error> {
    let mut user = None;
    properties(data, Some(&mut None), &mut 0, &mut user)?;
    Ok(user)
}

pub(super) fn headers(data: &[u8]) -> Result<(usize, &[u8]), Error> {
    properties(data, Some(&mut None), &mut 0, &mut None)
}

/// Check the wire layout of a stored message without a database deadline.
/// Schema 10 and earlier accepted arbitrary short strings in expiration.
/// # Errors
/// Malformed Basic property block.
pub fn validate_legacy_properties(data: &[u8]) -> Result<(), Error> {
    properties(data, None, &mut 0, &mut None).map(|_| ())
}

fn properties<'a>(
    data: &'a [u8],
    mut ttl: Option<&mut Option<i64>>,
    priority: &mut u8,
    user: &mut Option<&'a [u8]>,
) -> Result<(usize, &'a [u8]), Error> {
    let mut headers = (0, &[][..]);
    let (flags, mut rest) = data.split_first_chunk::<2>().ok_or(Error::InvalidLength)?;
    let flags = u16::from_be_bytes(*flags);
    if flags & 3 != 0 {
        return Err(Error::InvalidLength);
    }
    for bit in (2..=15).rev() {
        if flags & (1 << bit) == 0 {
            continue;
        }
        rest = match bit {
            13 => {
                let (fields, tail) = long(rest)?;
                table(fields)?;
                headers = (data.len() - rest.len() + 4, fields);
                tail
            }
            12 => rest.get(1..).ok_or(Error::InvalidLength)?,
            11 => {
                let (&level, tail) = rest.split_first().ok_or(Error::InvalidLength)?;
                *priority = level;
                tail
            }
            8 => {
                let (&len, rest) = rest.split_first().ok_or(Error::InvalidLength)?;
                let (text, tail) = rest
                    .split_at_checked(usize::from(len))
                    .ok_or(Error::InvalidLength)?;
                if let Some(dst) = ttl.take() {
                    *dst = Some(milliseconds(text)?);
                }
                tail
            }
            6 => rest.get(8..).ok_or(Error::InvalidLength)?,
            4 => {
                let (&len, rest) = rest.split_first().ok_or(Error::InvalidLength)?;
                let (name, tail) = rest
                    .split_at_checked(usize::from(len))
                    .ok_or(Error::InvalidLength)?;
                *user = Some(name);
                tail
            }
            _ => short(rest)?,
        };
    }
    if rest.is_empty() {
        Ok(headers)
    } else {
        Err(Error::InvalidLength)
    }
}

/// # Errors
/// Output too small for a single Basic.Ack or Basic.Nack.
pub fn confirm(channel: u16, tag: u64, accepted: bool, out: &mut [u8]) -> Result<usize, Error> {
    confirmation(channel, tag, accepted, false, out)
}

/// Confirm every still outstanding publish up to and including this tag.
/// The caller must have resolved the entire prefix in channel order.
/// # Errors
/// Invalid zero tag or insufficient output space.
pub fn confirm_through(channel: u16, tag: u64, out: &mut [u8]) -> Result<usize, Error> {
    if tag == 0 {
        return Err(Error::InvalidLength);
    }
    confirmation(channel, tag, true, true, out)
}

fn confirmation(
    channel: u16,
    tag: u64,
    accepted: bool,
    multiple: bool,
    out: &mut [u8],
) -> Result<usize, Error> {
    let mut bytes = [
        0,
        60,
        0,
        if accepted { 80 } else { 120 },
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        0,
        u8::from(multiple),
    ];
    bytes
        .get_mut(4..12)
        .ok_or(Error::OutputFull)?
        .copy_from_slice(&tag.to_be_bytes());
    Frame {
        kind: Kind::Method,
        channel,
        payload: &bytes,
    }
    .encode(out, PRE_TUNE_MAX)
}

// Copy the original property block directly into the frame, replacing
// untrusted publisher counters. Two long-long fields plus a table length
// require at most 56 extra bytes, reserved before the claim commits.
fn counted_properties<const STREAM: bool>(
    data: &[u8],
    out: &mut [u8],
    prior: u32,
    failed: u32,
    offset: i64,
) -> Result<usize, Error> {
    let (flags, mut rest) = data.split_first_chunk::<2>().ok_or(Error::InvalidLength)?;
    if flags[0] & 128 != 0 {
        rest = short(rest)?;
    }
    if flags[0] & 64 != 0 {
        rest = short(rest)?;
    }
    let prefix = data.len() - rest.len();
    let (mut table, tail) = if flags[0] & 32 != 0 {
        long(rest)?
    } else {
        (&[][..], rest)
    };
    let mut pos = 0usize;
    let mut append = |bytes: &[u8]| -> Result<(), Error> {
        let end = pos.checked_add(bytes.len()).ok_or(Error::OutputFull)?;
        out.get_mut(pos..end)
            .ok_or(Error::OutputFull)?
            .copy_from_slice(bytes);
        pos = end;
        Ok(())
    };
    append(data.get(..prefix).ok_or(Error::InvalidLength)?)?;
    append(&[0; 4])?;
    for _ in 0..table.len() {
        if table.is_empty() {
            break;
        }
        let field = super::headers::field(table)?;
        let replace = if STREAM {
            field.name == b"x-stream-offset"
        } else {
            matches!(field.name, b"x-delivery-count" | b"x-acquired-count")
        };
        if !replace {
            append(
                table
                    .get(..table.len() - field.tail.len())
                    .ok_or(Error::InvalidLength)?,
            )?;
        }
        table = field.tail;
    }
    if STREAM {
        append(b"\x0fx-stream-offsetl")?;
        append(&offset.to_be_bytes())?;
    } else {
        let mut counters =
            *b"\x10x-delivery-countl\0\0\0\0\0\0\0\0\x10x-acquired-countl\0\0\0\0\0\0\0\0";
        counters
            .get_mut(22..26)
            .ok_or(Error::OutputFull)?
            .copy_from_slice(&failed.to_be_bytes());
        counters
            .get_mut(48..52)
            .ok_or(Error::OutputFull)?
            .copy_from_slice(&prior.to_be_bytes());
        append(&counters)?;
    }
    append(tail)?;
    let len = u32::try_from(pos - tail.len() - prefix - 4).map_err(|_| Error::FrameTooLarge)?;
    out.get_mut(prefix..prefix + 4)
        .ok_or(Error::OutputFull)?
        .copy_from_slice(&len.to_be_bytes());
    *out.first_mut().ok_or(Error::OutputFull)? |= 32;
    Ok(pos)
}

// The RabbitMQ Java and Go decoders expect lower-case l for long-long.
// Pika interprets it as unsigned. Nonnegative signed values have identical
// bytes in both dialects. Keep negative values and the stored types intact.
fn wire_longs(properties: &mut [u8]) -> Result<(), Error> {
    let (flags, mut rest) = properties
        .split_first_chunk::<2>()
        .ok_or(Error::InvalidLength)?;
    for mask in [128, 64] {
        if flags[0] & mask != 0 {
            rest = short(rest)?;
        }
    }
    let (table, _) = long(rest)?;
    let start = properties.len() - rest.len() + 4;
    let mut fields = properties
        .get_mut(start..start + table.len())
        .ok_or(Error::InvalidLength)?;
    for _ in 0..fields.len() {
        if fields.is_empty() {
            break;
        }
        let field = super::headers::field(fields)?;
        let offset = 1 + field.name.len();
        let size = fields.len() - field.tail.len();
        if matches!(field.value, [b'L', 0..=127, ..]) {
            *fields.get_mut(offset).ok_or(Error::InvalidLength)? = b'l';
        } else if field.name == b"x-death" && field.value.first() == Some(&b'A') {
            wire_death_counts(
                fields
                    .get_mut(offset + 5..size)
                    .ok_or(Error::InvalidLength)?,
            )?;
        }
        fields = fields.get_mut(size..).ok_or(Error::InvalidLength)?;
    }
    Ok(())
}

// Java clients decode the count in each death table as a signed 'l'.
// Walk only direct table entries, skipping unrelated values by encoded size.
fn wire_death_counts(mut items: &mut [u8]) -> Result<(), Error> {
    for _ in 0..items.len() {
        let Some((&tag, rest)) = items.split_first() else {
            break;
        };
        let size = items.len() - value_tail(tag, rest)?.len();
        let (entry, tail) = items
            .split_at_mut_checked(size)
            .ok_or(Error::InvalidLength)?;
        items = tail;
        if tag != b'F' {
            continue;
        }
        let mut fields = entry.get_mut(5..).ok_or(Error::InvalidLength)?;
        for _ in 0..fields.len() {
            if fields.is_empty() {
                break;
            }
            let field = super::headers::field(fields)?;
            let len = fields.len() - field.tail.len();
            if field.name == b"count" && matches!(field.value, [b'L', 0..=127, ..]) {
                let offset = 1 + field.name.len();
                *fields.get_mut(offset).ok_or(Error::InvalidLength)? = b'l';
            }
            fields = fields.get_mut(len..).ok_or(Error::InvalidLength)?;
        }
    }
    Ok(())
}

impl Message<'_> {
    /// Encode a Basic content header for a return or delivery.
    /// # Errors
    /// Header does not fit the negotiated frame or destination.
    #[inline]
    pub fn header(&self, channel: u16, out: &mut [u8], max: u32) -> Result<usize, Error> {
        self.finish_header(channel, out, max, self.properties.len(), true)
    }

    /// Build a delivery header with optional (prior returns, failed attempts).
    /// # Errors
    /// Malformed properties, inconsistent counters or insufficient frame space.
    pub fn delivery_header(
        &self,
        channel: u16,
        out: &mut [u8],
        max: u32,
        counts: Option<(u32, u32)>,
    ) -> Result<usize, Error> {
        let size = if let Some((prior, failed)) = counts {
            if failed > prior {
                return Err(Error::InvalidLength);
            }
            counted_properties::<false>(
                self.properties,
                out.get_mut(19..).ok_or(Error::OutputFull)?,
                prior,
                failed,
                0,
            )?
        } else {
            self.properties.len()
        };
        self.finish_header(channel, out, max, size, counts.is_none())
    }

    /// Build a delivery header, replacing any user-supplied stream position.
    /// # Errors
    /// Invalid position or property encoding, or insufficient space.
    pub fn stream_header(
        &self,
        channel: u16,
        out: &mut [u8],
        max: u32,
        offset: i64,
    ) -> Result<usize, Error> {
        if offset < 0 {
            return Err(Error::InvalidLength);
        }
        let size = counted_properties::<true>(
            self.properties,
            out.get_mut(19..).ok_or(Error::OutputFull)?,
            0,
            0,
            offset,
        )?;
        self.finish_header(channel, out, max, size, false)
    }

    #[inline]
    fn finish_header(
        &self,
        channel: u16,
        out: &mut [u8],
        max: u32,
        size: usize,
        copy: bool,
    ) -> Result<usize, Error> {
        let len = size.checked_add(12).ok_or(Error::FrameTooLarge)?;
        let total = super::size(Kind::Header, channel, len, max)?;
        let dst = out.get_mut(..total).ok_or(Error::OutputFull)?;
        let (prefix, rest) = dst.split_first_chunk_mut::<19>().ok_or(Error::OutputFull)?;
        let [hi, lo] = channel.to_be_bytes();
        let [a, b, c, d] = u32::try_from(len)
            .map_err(|_| Error::FrameTooLarge)?
            .to_be_bytes();
        *prefix = [2, hi, lo, a, b, c, d, 0, 60, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        prefix
            .get_mut(11..)
            .ok_or(Error::OutputFull)?
            .copy_from_slice(&(self.body.len() as u64).to_be_bytes());
        let (end, properties) = rest.split_last_mut().ok_or(Error::OutputFull)?;
        if copy {
            properties.copy_from_slice(self.properties);
        }
        // Added fields already use the wire spelling. Scan only original
        // headers for signed long tags, excluding the generated counters.
        if self.properties.first().is_some_and(|b| b & 32 != 0) && self.properties.contains(&b'L') {
            wire_longs(properties)?;
        }
        *end = super::END;
        Ok(total)
    }
}
/// The default exchange routes replies to a generated address.
pub const DIRECT: &[u8] = b"amq.rabbitmq.reply-to";
pub const DIRECT_PREFIX: &[u8] = b"amq.rabbitmq.reply-to.";
pub const DIRECT_SIZE: usize = DIRECT_PREFIX.len() + 36;

#[must_use]
pub fn direct(name: &[u8]) -> bool {
    name == DIRECT || name.starts_with(DIRECT_PREFIX)
}

impl Publish {
    /// Expand the pseudo-queue immediately after accepting the header.
    /// All header-table offsets precede reply-to, including hidden BCC.
    /// # Errors
    /// Malformed properties, missing consumer or insufficient message space.
    pub fn expand_reply(
        &mut self,
        slot: &mut [u8],
        address: Option<&[u8; DIRECT_SIZE]>,
    ) -> Result<(), u16> {
        let content = &mut self.content;
        if content.written != content.properties {
            return Err(505);
        }
        let data = self
            .distribution
            .visible(slot.get(..content.properties).ok_or(505u16)?)
            .ok_or(505u16)?;
        let (flags, mut rest) = data.split_first_chunk::<2>().ok_or(505u16)?;
        if flags[0] & 2 == 0 {
            return Ok(());
        }
        for mask in [128, 64] {
            if flags[0] & mask != 0 {
                rest = short(rest).map_err(|_| 505u16)?;
            }
        }
        if flags[0] & 32 != 0 {
            rest = long(rest).map_err(|_| 505u16)?.1;
        }
        rest = rest
            .get((flags[0] & 0x18).count_ones() as usize..)
            .ok_or(505u16)?;
        if flags[0] & 4 != 0 {
            rest = short(rest).map_err(|_| 505u16)?;
        }
        let (&len, tail) = rest.split_first().ok_or(505u16)?;
        if tail.get(..usize::from(len)) != Some(DIRECT) {
            return Ok(());
        }
        let address = address
            .filter(|s| s.starts_with(DIRECT_PREFIX))
            .ok_or(406u16)?;
        let extra = DIRECT_SIZE - DIRECT.len();
        let total = content
            .total
            .and_then(|n| n.checked_add(extra))
            .filter(|n| *n <= slot.len())
            .ok_or(311u16)?;
        let start = content.properties - rest.len();
        let after = start + 1 + DIRECT.len();
        let new_end = after + extra;
        slot.copy_within(after..content.properties, new_end);
        *slot.get_mut(start).ok_or(505u16)? = u8::try_from(DIRECT_SIZE).map_err(|_| 505u16)?;
        slot.get_mut(start + 1..new_end)
            .ok_or(505u16)?
            .copy_from_slice(address);
        content.properties += extra;
        content.written += extra;
        content.total = Some(total);
        Ok(())
    }
}
