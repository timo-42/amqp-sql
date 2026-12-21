//! Convert Basic properties into ordered AMQP 1.0 sections.
use super::super::{Error, copy};
use crate::amqp091::{headers, publish};

fn take<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8], Error> {
    let (value, rest) = input.split_at_checked(n).ok_or(Error::Encoding)?;
    *input = rest;
    Ok(value)
}
fn short<'a>(input: &mut &'a [u8]) -> Result<&'a [u8], Error> {
    let (&len, rest) = input.split_first().ok_or(Error::Encoding)?;
    *input = rest;
    take(input, usize::from(len))
}

pub(super) fn put(out: &mut [u8], pos: &mut usize, data: &[u8]) -> Result<(), Error> {
    *pos += copy(out.get_mut(*pos..).ok_or(Error::Capacity)?, data)?;
    Ok(())
}

pub(super) fn string(
    out: &mut [u8],
    pos: &mut usize,
    kind: u8,
    value: Option<&[u8]>,
) -> Result<(), Error> {
    let Some(value) = value else {
        return put(out, pos, &[0x40]);
    };
    if (kind == 0xa1 && core::str::from_utf8(value).is_err()) || (kind == 0xa3 && !value.is_ascii())
    {
        return Err(Error::Encoding);
    }
    put(
        out,
        pos,
        &[
            kind,
            u8::try_from(value.len()).map_err(|_| Error::Capacity)?,
        ],
    )?;
    put(out, pos, value)
}

fn address(out: &mut [u8], pos: &mut usize, value: Option<&[u8]>) -> Result<(), Error> {
    let Some(value) = value else {
        return put(out, pos, &[0x40]);
    };
    let start = *pos;
    put(out, pos, b"\xb1\0\0\0\0/queues/")?;
    escape(out, pos, value, false)?;
    let size = u32::try_from(*pos - start - 5).map_err(|_| Error::Capacity)?;
    copy(
        out.get_mut(start + 1..).ok_or(Error::Capacity)?,
        &size.to_be_bytes(),
    )?;
    Ok(())
}

pub(super) fn escape(
    out: &mut [u8],
    pos: &mut usize,
    value: &[u8],
    hex_only: bool,
) -> Result<(), Error> {
    let hex = b"0123456789ABCDEF";
    for &byte in value {
        if !hex_only && (byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~'))
        {
            put(out, pos, &[byte])?;
        } else {
            let high = hex.get(usize::from(byte >> 4)).ok_or(Error::Encoding)?;
            let low = hex.get(usize::from(byte & 15)).ok_or(Error::Encoding)?;
            if !hex_only {
                put(out, pos, b"%")?;
            }
            put(out, pos, &[*high, *low])?;
        }
    }
    Ok(())
}

fn header(
    out: &mut [u8],
    durable: u8,
    priority: Option<u8>,
    again: u32,
    ttl: Option<u32>,
    acquired: bool,
) -> Result<usize, Error> {
    let mut pos = 0;
    let first = if acquired && again == 0 { 0x41 } else { 0x40 };
    if durable != 0x40 || priority.is_some() || again != 0 || ttl.is_some() || acquired {
        put(
            out,
            &mut pos,
            &[
                0,
                0x53,
                0x70,
                0xc0,
                (if ttl.is_some() { 12 } else { 8 }) + if again > 255 { 3 } else { 0 },
                5,
                durable,
                0x50,
                priority.unwrap_or(4),
            ],
        )?;
        if let Some(ms) = ttl {
            put(out, &mut pos, &[0x70])?;
            put(out, &mut pos, &ms.to_be_bytes())?;
        } else {
            put(out, &mut pos, &[0x40])?;
        }
        if let Ok(count) = u8::try_from(again) {
            put(out, &mut pos, &[first, 0x52, count])?;
        } else {
            put(out, &mut pos, &[first, 0x70])?;
            put(out, &mut pos, &again.to_be_bytes())?;
        }
    }
    Ok(pos)
}

fn strings(out: &mut [u8], pos: &mut usize, value: &[u8], limit: usize) -> Result<(), Error> {
    let [b'A', bytes @ ..] = value else {
        return Err(Error::Encoding);
    };
    let (mut items, []) = publish::long(bytes).map_err(|_| Error::Encoding)? else {
        return Err(Error::Encoding);
    };

    put(out, pos, &[0xd0])?;
    let start = *pos;
    put(out, pos, &[0; 8])?;
    let mut count = 0u32;
    for _ in 0..limit {
        if items.is_empty() {
            break;
        }
        let [b'S', bytes @ ..] = items else {
            return Err(Error::Encoding);
        };
        let (key, tail) = publish::long(bytes).map_err(|_| Error::Encoding)?;
        items = tail;
        string(out, pos, 0xa1, Some(key))?;
        count += 1;
    }
    if !items.is_empty() {
        return Err(Error::Encoding);
    }
    finish_collection(out, start, *pos, count)
}

fn finish_collection(out: &mut [u8], start: usize, pos: usize, count: u32) -> Result<(), Error> {
    let size = u32::try_from(pos - start - 4).map_err(|_| Error::Capacity)?;
    let mut offset = start;
    put(out, &mut offset, &size.to_be_bytes())?;
    put(out, &mut offset, &count.to_be_bytes())
}

fn death_map(out: &mut [u8], pos: &mut usize, mut data: &[u8]) -> Result<(), Error> {
    put(out, pos, &[0xd1])?;
    let start = *pos;
    put(out, pos, &[0; 8])?;
    let mut count = 0;
    for _ in 0..8 {
        if data.is_empty() {
            break;
        }
        let f = headers::field(data).map_err(|_| Error::Encoding)?;
        data = f.tail;
        let key: &[u8] = match f.name {
            b"time" => b"first-time",
            b"original-expiration" => b"ttl",
            name => name,
        };
        let (&kind, bytes) = f.value.split_first().ok_or(Error::Encoding)?;
        match (key, kind) {
            (b"routing-keys", b'A') => {
                string(out, pos, 0xa3, Some(key))?;
                strings(out, pos, f.value, crate::amqp091::distribution::EXTRA + 1)?;
            }
            (b"count", b'L') => {
                string(out, pos, 0xa3, Some(key))?;
                put(out, pos, &[0x80])?;
                put(out, pos, bytes)?;
            }
            (b"first-time" | b"last-time", b'T') => {
                let seconds = i64::from_be_bytes(bytes.try_into().map_err(|_| Error::Encoding)?);
                let millis = seconds.checked_mul(1000).ok_or(Error::Encoding)?;
                string(out, pos, 0xa3, Some(key))?;
                put(out, pos, &[0x83])?;
                put(out, pos, &millis.to_be_bytes())?;
            }
            (b"queue" | b"exchange" | b"reason" | b"ttl", b'S') => {
                let (value, []) = publish::long(bytes).map_err(|_| Error::Encoding)? else {
                    return Err(Error::Encoding);
                };
                if key == b"ttl" {
                    let ttl = core::str::from_utf8(value)
                        .map_err(|_| Error::Encoding)?
                        .parse::<u64>()
                        .map_err(|_| Error::Encoding)?;
                    let Ok(ms) = u32::try_from(ttl) else {
                        continue;
                    };
                    string(out, pos, 0xa3, Some(key))?;
                    put(out, pos, &[0x70])?;
                    put(out, pos, &ms.to_be_bytes())?;
                } else {
                    string(out, pos, 0xa3, Some(key))?;
                    string(
                        out,
                        pos,
                        if key == b"reason" { 0xa3 } else { 0xa1 },
                        Some(value),
                    )?;
                }
            }
            _ => return Err(Error::Encoding),
        }
        count += 2;
    }
    if !data.is_empty() {
        return Err(Error::Encoding);
    }
    finish_collection(out, start, *pos, count)
}

fn deaths(out: &mut [u8], pos: &mut usize, value: &[u8]) -> Result<(), Error> {
    let [b'A', bytes @ ..] = value else {
        return Err(Error::Encoding);
    };
    let (mut entries, []) = publish::long(bytes).map_err(|_| Error::Encoding)? else {
        return Err(Error::Encoding);
    };
    string(out, pos, 0xa3, Some(b"x-opt-deaths"))?;
    put(out, pos, &[0xd0])?;
    let start = *pos;
    put(out, pos, &[0; 8])?;
    let mut count = 0;
    for _ in 0..crate::amqp091::death::HISTORY {
        if entries.is_empty() {
            break;
        }
        let [b'F', rest @ ..] = entries else {
            return Err(Error::Encoding);
        };
        let (entry, tail) = publish::long(rest).map_err(|_| Error::Encoding)?;
        entries = tail;
        death_map(out, pos, entry)?;
        count += 1;
    }
    if !entries.is_empty() {
        return Err(Error::Encoding);
    }
    finish_collection(out, start, *pos, count)
}

fn map<'a>(
    out: &mut [u8],
    pos: &mut usize,
    mut data: &'a [u8],
    annotations: bool,
    stream_offset: Option<i64>,
    extra: &mut [Option<&'a [u8]>; 6],
) -> Result<(), Error> {
    let start = *pos;
    let mut count = 0u32;
    if let Some(offset) = stream_offset {
        put(
            out,
            pos,
            b"\0S\x72\xd1\0\0\0\0\0\0\0\0\xa3\x0fx-stream-offset\x81",
        )?;
        put(out, pos, &offset.to_be_bytes())?;
        count = 2;
    }
    for _ in 0..256 {
        if data.is_empty() {
            break;
        }
        let field = headers::field(data).map_err(|_| Error::Encoding)?;
        data = field.tail;
        if matches!(field.name, b"BCC" | b"x-cc" | b"x-opt-deaths") {
            return Err(Error::Encoding);
        }
        if (field.name.starts_with(b"x-") || field.name == b"CC") != annotations {
            continue;
        }
        if matches!(field.name, super::FIRST_ACQUIRER | super::BINARY_VALUE)
            || (stream_offset.is_some() && field.name == b"x-stream-offset")
        {
            continue;
        }
        if annotations && let Some(index) = super::extension(field.name) {
            *extra.get_mut(index).ok_or(Error::Encoding)? = Some(field.value);
            continue;
        }
        if count == 0 {
            let code = if annotations { 0x72 } else { 0x74 };
            put(out, pos, &[0, 0x53, code, 0xd1, 0, 0, 0, 0, 0, 0, 0, 0])?;
        }
        count += 2;
        if field.name == b"CC" {
            string(out, pos, 0xa3, Some(b"x-cc"))?;
            strings(out, pos, field.value, crate::amqp091::distribution::EXTRA)?;
            continue;
        }
        if field.name == b"x-death" {
            deaths(out, pos, field.value)?;
            continue;
        }
        string(
            out,
            pos,
            if annotations { 0xa3 } else { 0xa1 },
            Some(field.name),
        )?;
        scalar(out, pos, field.value)?;
    }
    if !data.is_empty() {
        return Err(Error::Capacity);
    }
    if count != 0 {
        let size = u32::try_from(*pos - start - 8).map_err(|_| Error::Capacity)?;
        let mut offset = start + 4;
        put(out, &mut offset, &size.to_be_bytes())?;
        put(out, &mut offset, &count.to_be_bytes())?;
    }
    Ok(())
}

pub(super) fn scalar(out: &mut [u8], pos: &mut usize, value: &[u8]) -> Result<(), Error> {
    let (&tag, bytes) = value.split_first().ok_or(Error::Encoding)?;
    let kind = match tag {
        b'V' => 0x40,
        b't' if matches!(bytes, [0 | 1]) => 0x56,
        b'B' => 0x50,
        b'b' => 0x51,
        b'u' => 0x60,
        b's' => 0x61,
        b'i' => 0x70,
        b'I' => 0x71,
        b'f' => 0x72,
        b'L' => 0x81,
        b'l' => 0x80,
        b'd' => 0x82,
        b'S' if bytes
            .get(4..)
            .is_some_and(|s| core::str::from_utf8(s).is_ok()) =>
        {
            0xb1
        }
        b'x' => 0xb0,
        _ => return Err(Error::Encoding),
    };
    put(out, pos, &[kind])?;
    put(out, pos, bytes)?;
    Ok(())
}

fn timestamp_ms(data: &mut &[u8]) -> Result<i64, Error> {
    let seconds = u64::from_be_bytes(take(data, 8)?.try_into().map_err(|_| Error::Encoding)?);
    i64::try_from(seconds)
        .ok()
        .and_then(|n| n.checked_mul(1000))
        .ok_or(Error::Encoding)
}

// A Basic client may change or clear the timestamp while copying headers.
// Ignore a stale precision header in that case. Match schema 76's selector.
fn creation_time(timestamp: Option<i64>, precise: Option<&[u8]>) -> Option<i64> {
    if let Some(ms) = precise
        .and_then(headers::integer)
        .and_then(|n| i64::try_from(n).ok())
        && ((ms < 0 && timestamp.is_none()) || (ms >= 0 && timestamp == Some(ms / 1000 * 1000)))
    {
        return Some(ms);
    }
    timestamp
}

fn body_type(data: &mut &[u8], body: &[u8], first: bool) -> Result<(), Error> {
    if short(data)? != crate::amqp10::BODY_TYPE {
        return Err(Error::Encoding);
    }
    if first {
        super::validate_body(body)?;
    }
    Ok(())
}

fn text_field(out: &mut [u8], pos: &mut usize, value: Option<&[u8]>) -> Result<(), Error> {
    match value {
        Some(v @ [b'S', ..]) => scalar(out, pos, v),
        Some(_) => Err(Error::Encoding),
        None => put(out, pos, &[0x40]),
    }
}

fn markers(properties: &[u8]) -> Result<(bool, bool), Error> {
    let mut index = headers::Index::default();
    index.prepare(properties).map_err(|_| Error::Encoding)?;
    let lookup = |name: &[u8]| index.lookup(properties, name).map_err(|_| Error::Encoding);
    let acquired = match lookup(super::FIRST_ACQUIRER)? {
        None | Some([b't', 0]) => false,
        Some([b't', 1]) => true,
        _ => return Err(Error::Encoding),
    };
    // Older Basic messages may have used this name for unrelated metadata.
    let binary = matches!(lookup(super::BINARY_VALUE)?, Some([b't', 1]));
    Ok((acquired, binary))
}

pub(super) fn prefix(
    message: &crate::amqp091::Message<'_>,
    again: u32,
    first: bool,
    mut ttl: Option<u32>,
    absolute: Option<i64>,
    stream_offset: Option<i64>,
    out: &mut [u8],
) -> Result<usize, Error> {
    let mut data = message.properties;
    let original = data;
    let mut fields = &[][..];
    let flags = u16::from_be_bytes(
        take(&mut data, 2)?
            .try_into()
            .map_err(|_| Error::Encoding)?,
    );
    let mut content = None;
    let mut encoding = None;
    let (mut acquired, mut binary_value) = (false, false);
    let mut durable = 0x40;
    let mut priority = None;
    let mut correlation = None;
    let mut reply = None;
    let mut id = None;
    let mut user = None;
    let mut timestamp = None;
    let mut group = None;
    for bit in (0..16).rev() {
        if flags & (1 << bit) == 0 {
            continue;
        }
        match bit {
            15 => content = Some(short(&mut data)?),
            14 => encoding = Some(short(&mut data)?),
            13 => {
                if original.len() > 8192 {
                    return Err(Error::Capacity);
                }
                (acquired, binary_value) = markers(original)?;
                (fields, data) = publish::long(data).map_err(|_| Error::Encoding)?;
            }
            12 => {
                durable = match take(&mut data, 1)? {
                    [1] => 0x42,
                    [2] => 0x41,
                    _ => return Err(Error::Encoding),
                }
            }
            11 => priority = Some(*take(&mut data, 1)?.first().ok_or(Error::Encoding)?),
            10 => correlation = Some(short(&mut data)?),
            9 => reply = Some(short(&mut data)?),
            8 => {
                let ms = publish::milliseconds(short(&mut data)?).map_err(|_| Error::Encoding)?;
                ttl = Some(
                    ttl.unwrap_or(u32::MAX)
                        .min(u32::try_from(ms).unwrap_or(u32::MAX)),
                );
            }
            7 => id = Some(short(&mut data)?),
            6 => timestamp = Some(timestamp_ms(&mut data)?),
            5 => body_type(&mut data, message.body, first)?,
            4 => user = Some(short(&mut data)?),
            3 => group = Some(short(&mut data)?),
            _ => return Err(Error::Encoding),
        }
    }
    if !data.is_empty() {
        return Err(Error::Encoding);
    }
    let mut pos = header(out, durable, priority, again, ttl, acquired)?;
    let mut extra = [None; 6];
    map(out, &mut pos, fields, true, stream_offset, &mut extra)?;
    if flags & !0x3920 != 0 || absolute.is_some() || extra.iter().any(Option::is_some) {
        pos = write_properties(
            out,
            pos,
            [id, user, reply, correlation, content, encoding, group],
            [absolute, timestamp],
            extra,
        )?;
    }
    map(out, &mut pos, fields, false, None, &mut extra)?;
    if flags & (1 << 5) == 0 {
        let body_len = u32::try_from(message.body.len()).map_err(|_| Error::Capacity)?;
        let section = if binary_value { 0x77 } else { 0x75 };
        put(out, &mut pos, &[0, 0x53, section, 0xb0])?;
        put(out, &mut pos, &body_len.to_be_bytes())?;
    } else if message.body.is_empty() {
        put(out, &mut pos, b"\0Sw\x40")?;
    }
    Ok(pos)
}

fn write_properties(
    out: &mut [u8],
    mut pos: usize,
    [id, user, reply, correlation, content, encoding, group]: [Option<&[u8]>; 7],
    [absolute, timestamp]: [Option<i64>; 2],
    [to, subject, raw_reply, sequence, reply_group, precise]: [Option<&[u8]>; 6],
) -> Result<usize, Error> {
    let start = pos;
    let count = if reply_group.is_some() {
        13
    } else if sequence.is_some() {
        12
    } else {
        11
    };
    put(
        out,
        &mut pos,
        &[0, 0x53, 0x73, 0xd0, 0, 0, 0, 0, 0, 0, 0, count],
    )?;
    super::identifier::wire(out, &mut pos, id)?;
    string(out, &mut pos, 0xa0, user)?;
    text_field(out, &mut pos, to)?;
    text_field(out, &mut pos, subject)?;
    if raw_reply.is_some() {
        if reply.is_some() {
            return Err(Error::Encoding);
        }
        text_field(out, &mut pos, raw_reply)?;
    } else {
        address(out, &mut pos, reply)?;
    }
    super::identifier::wire(out, &mut pos, correlation)?;
    string(out, &mut pos, 0xa3, content)?;
    string(out, &mut pos, 0xa3, encoding)?;
    for time in [absolute, creation_time(timestamp, precise)] {
        if let Some(ms) = time {
            put(out, &mut pos, &[0x83])?;
            put(out, &mut pos, &ms.to_be_bytes())?;
        } else {
            put(out, &mut pos, &[0x40])?;
        }
    }
    string(out, &mut pos, 0xa1, group)?;
    if let Some(value) = sequence {
        let n = headers::integer(value)
            .and_then(|v| u32::try_from(v).ok())
            .ok_or(Error::Encoding)?;
        put(out, &mut pos, &[0x70])?;
        put(out, &mut pos, &n.to_be_bytes())?;
    } else if count == 13 {
        put(out, &mut pos, &[0x40])?;
    }
    if count == 13 {
        text_field(out, &mut pos, reply_group)?;
    }
    let size = u32::try_from(pos - start - 8).map_err(|_| Error::Capacity)?;
    copy(
        out.get_mut(start + 4..).ok_or(Error::Capacity)?,
        &size.to_be_bytes(),
    )?;
    Ok(pos)
}
