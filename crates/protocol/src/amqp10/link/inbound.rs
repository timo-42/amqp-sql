//! Translate ordered AMQP sections directly into a Basic content header.
use super::{EXTENSIONS, Error, Fields, Value, properties::put, types, unescape};
use crate::amqp091::headers::Index;

pub(super) fn short(out: &mut [u8], pos: &mut usize, bytes: &[u8]) -> Result<(), Error> {
    put(
        out,
        pos,
        &[u8::try_from(bytes.len()).map_err(|_| Error::Capacity)?],
    )?;
    put(out, pos, bytes)
}

pub(super) fn scalar(out: &mut [u8], pos: &mut usize, v: Value<'_>) -> Result<(), Error> {
    let tag = match v.tag {
        0x40 => b'V',
        0x41 | 0x42 | 0x56 => return put(out, pos, &[b't', u8::from(v.boolean()?)]),
        0x50 => b'B',
        0x51 => b'b',
        0x60 => b'u',
        0x61 => b's',
        0x43 | 0x52 | 0x70 => {
            put(out, pos, b"i")?;
            return put(out, pos, &v.uint()?.to_be_bytes());
        }
        0x54 | 0x55 => {
            let n = i8::from_be_bytes(v.data.try_into().map_err(|_| Error::Encoding)?);
            if v.tag == 0x54 {
                put(out, pos, b"I")?;
                return put(out, pos, &i32::from(n).to_be_bytes());
            }
            put(out, pos, b"L")?;
            return put(out, pos, &i64::from(n).to_be_bytes());
        }
        0x71 => b'I',
        0x72 => b'f',
        0x81 => b'L',
        0x44 | 0x53 | 0x80 => {
            put(out, pos, b"l")?;
            return put(out, pos, &v.ulong()?.to_be_bytes());
        }
        0x82 => b'd',
        0xa0 | 0xb0 | 0xa1 | 0xb1 => {
            let tag = if matches!(v.tag, 0xa0 | 0xb0) {
                b'x'
            } else {
                b'S'
            };
            put(out, pos, &[tag])?;
            put(
                out,
                pos,
                &u32::try_from(v.data.len())
                    .map_err(|_| Error::Capacity)?
                    .to_be_bytes(),
            )?;
            return put(out, pos, v.data);
        }
        _ => return Err(Error::Encoding),
    };
    put(out, pos, &[tag])?;
    put(out, pos, v.data)
}

fn cc(out: &mut [u8], pos: &mut usize, value: Value<'_>) -> Result<(), Error> {
    let mut list = Fields::list(value)?;
    put(out, pos, b"\x02CCA")?;
    let start = *pos;
    put(out, pos, &[0; 4])?;
    for _ in 0..crate::amqp091::distribution::EXTRA {
        if list.is_empty() {
            break;
        }
        let item = list.required()?;
        if item.string()?.len() > 255 {
            return Err(Error::Encoding);
        }
        scalar(out, pos, item)?;
    }
    list.finish()?;
    let len = u32::try_from(*pos - start - 4).map_err(|_| Error::Capacity)?;
    put(out, &mut { start }, &len.to_be_bytes())
}

fn table(
    out: &mut [u8],
    pos: &mut usize,
    maps: [Option<Value<'_>>; 2],
    extra: &[Option<Value<'_>>; EXTENSIONS.len()],
    modified: bool,
) -> Result<(), Error> {
    let start = *pos;
    put(out, pos, &[0; 4])?;
    let mut budget = 256;
    for (name, item) in EXTENSIONS.iter().zip(extra) {
        if let Some(value) = item {
            short(out, pos, name)?;
            scalar(out, pos, *value)?;
            budget -= 1;
        }
    }
    for (i, map) in maps.into_iter().enumerate() {
        let Some(map) = map else { continue };
        if !matches!(map.tag, 0xc1 | 0xd1) {
            return Err(Error::Encoding);
        }
        let mut rest = map.data;
        let count = types::number(&mut rest, map.tag == 0xd1)?;
        if count % 2 != 0 {
            return Err(Error::Encoding);
        }
        if count / 2 > budget {
            return Err(if modified {
                Error::Capacity
            } else {
                Error::Encoding
            });
        }
        budget -= count / 2;
        for _ in 0..count / 2 {
            let key = types::value(&mut rest)?;
            let name = if i == 0 { key.symbol()? } else { key.string()? };
            if name.starts_with(b"x-") != (i == 0) || super::extension(name).is_some() {
                return Err(Error::Encoding);
            }
            if (modified && name == b"x-cc")
                || matches!(
                    name,
                    b"x-death" | b"x-opt-deaths" | b"x-delivery-count" | b"x-acquired-count"
                )
                || name.starts_with(b"x-first-death-")
                || name.starts_with(b"x-last-death-")
            {
                return Err(Error::Encoding);
            }
            if name == b"x-cc" {
                cc(out, pos, types::value(&mut rest)?)?;
                continue;
            }
            // Application properties must never introduce hidden routing keys.
            if matches!(name, b"CC" | b"BCC") {
                return Err(Error::Encoding);
            }
            short(out, pos, name)?;
            scalar(out, pos, types::value(&mut rest)?)?;
        }
        if !rest.is_empty() {
            return Err(Error::Encoding);
        }
    }
    let len = u32::try_from(*pos - start - 4).map_err(|_| Error::Capacity)?;
    put(out, &mut { start }, &len.to_be_bytes())
}

// Reuse the publish mapping and its duplicate-key index. Only headers
// are present in this Basic property block, never routing metadata.
pub(super) fn modifications(map: Value<'_>, out: &mut [u8]) -> Result<u16, Error> {
    let len = out.len().min(4076);
    let out = out.get_mut(..len).ok_or(Error::Capacity)?;
    let mut pos = 0;
    put(out, &mut pos, b"\x20\0")?;
    table(
        out,
        &mut pos,
        [Some(map), None],
        &[None; EXTENSIONS.len()],
        true,
    )?;
    if pos == 6 {
        return Ok(0);
    }
    Index::default()
        .prepare(out.get(..pos).ok_or(Error::Capacity)?)
        .map_err(|_| Error::Encoding)?;
    u16::try_from(pos).map_err(|_| Error::Capacity)
}

/// Returns the length of the stored body suffix and of the Basic properties
/// written to `out`. Reserve 20 bytes in a minimum-sized Basic header frame.
/// Use [`decode_with_expiry`] for messages carrying an absolute timestamp.
/// # Errors
/// Invalid or unsupported sections, ambiguous keys or insufficient space.
pub fn decode_message(data: &[u8], out: &mut [u8]) -> Result<(usize, usize), Error> {
    let (body, properties, absolute) = decode_with_expiry(data, out)?;
    if absolute.is_some() {
        return Err(Error::Encoding);
    }
    Ok((body, properties))
}

/// Decode a message, retaining the absolute deadline separately
/// because Basic properties cannot represent it.
/// # Errors
/// Invalid or unsupported sections, timestamp out of range or insufficient space.
pub fn decode_with_expiry(
    data: &[u8],
    out: &mut [u8],
) -> Result<(usize, usize, Option<i64>), Error> {
    let mut absolute = None;
    let (body, properties, _) = decode(data, out, &mut absolute)?;
    Ok((body, properties, absolute))
}

fn properties<'a>(
    v: Value<'a>,
    fields: &mut [Option<Value<'a>>; 16],
    extra: &mut [Option<Value<'a>>; EXTENSIONS.len()],
    absolute: &mut Option<i64>,
) -> Result<Addresses<'a>, Error> {
    let mut addresses = Addresses::default();
    let mut p = Fields::list(v)?;
    // Slot 2 is reserved here for the absolute timestamp, which has
    // no corresponding field in the Basic block.
    for bit in [7, 4, 0, 1, 9, 10, 15, 14, 2, 6, 3] {
        let value = p.next()?;
        if bit == 2 {
            if let Some(v) = value {
                if v.tag != 0x83 {
                    return Err(Error::Encoding);
                }
                let ms = i64::from_be_bytes(v.data.try_into().map_err(|_| Error::Encoding)?);
                if ms > crate::amqp091::publish::MAX_TTL_MS {
                    return Err(Error::Encoding);
                }
                // All pre-epoch deadlines are already due.
                *absolute = Some(ms.max(0));
            }
            continue;
        }
        if bit <= 1 {
            let text = value.map(Value::string).transpose()?;
            if bit == 1 {
                addresses.subject = text.unwrap_or_default();
            } else {
                addresses.to = text.unwrap_or_default();
            }
            *extra.get_mut(bit).ok_or(Error::Encoding)? = value;
            continue;
        }
        if bit == 6
            && let Some(v) = value
        {
            if v.tag != 0x83 {
                return Err(Error::Encoding);
            }
            let ms = i64::from_be_bytes(v.data.try_into().map_err(|_| Error::Encoding)?);
            // Basic timestamps are unsigned seconds. Keep the original signed
            // milliseconds only if that representation would lose information.
            if ms < 0 || ms % 1000 != 0 {
                extra[5] = Some(Value {
                    tag: 0x81,
                    data: v.data,
                });
            }
            if ms < 0 {
                continue;
            }
        }
        if bit == 9
            && let Some(reply) = value
            && !reply.string()?.starts_with(b"/queues/")
        {
            extra[2] = Some(reply);
            continue;
        }
        *fields.get_mut(bit).ok_or(Error::Encoding)? = value;
    }
    // Proton emits a default group-sequence with group-id.
    if let Some(sequence) = p.next()?
        && sequence.uint()? != 0
    {
        extra[3] = Some(sequence);
    }
    if let Some(reply_group) = p.next()? {
        reply_group.string()?;
        extra[4] = Some(reply_group);
    }
    p.finish()?;
    Ok(addresses)
}

fn expiration(out: &mut [u8], pos: &mut usize, mut ms: u32) -> Result<(), Error> {
    let mut digits = [0; 10];
    let mut used = 0;
    for digit in digits.iter_mut().rev() {
        *digit = b'0' + u8::try_from(ms % 10).map_err(|_| Error::Encoding)?;
        used += 1;
        ms /= 10;
        if ms == 0 {
            break;
        }
    }
    short(out, pos, digits.get(10 - used..).ok_or(Error::Capacity)?)
}

#[derive(Default)]
pub(super) struct Addresses<'a> {
    pub to: &'a [u8],
    pub subject: &'a [u8],
}

// Only strip the section wrapper when no footer or additional section follows.
fn single_binary(code: u8, mut data: &[u8]) -> Result<Option<usize>, Error> {
    if !matches!(code, 0x75 | 0x77) || !matches!(data.first(), Some(0xa0 | 0xb0)) {
        return Ok(None);
    }
    let binary = types::value(&mut data)?;
    Ok(data.is_empty().then_some(binary.data.len()))
}

const TYPED_BODY: Option<Value<'static>> = Some(Value {
    tag: 0xa1,
    data: crate::amqp10::BODY_TYPE,
});

pub(super) fn decode<'a>(
    mut data: &'a [u8],
    out: &mut [u8],
    absolute: &mut Option<i64>,
) -> Result<(usize, usize, Addresses<'a>), Error> {
    let mut addresses = Addresses::default();
    *absolute = None;
    let cap = out.len().min(4096 - 20);
    let out = out.get_mut(..cap).ok_or(Error::Capacity)?;
    let mut previous = 0;
    let mut fields = [None; 16];
    let mut extra = [None; EXTENSIONS.len()];
    let mut annotations = None;
    let mut application = None;
    let mut length = None;
    for _ in 0..6 {
        // Proton omits the body for a null message. A zero-length typed
        // suffix is distinct from an empty Data section (unmarked).
        if data.is_empty() && previous != 0 {
            fields[5] = TYPED_BODY;
            length = Some(0);
            break;
        }
        let section = data;
        let code = Fields::descriptor(&mut data)?;
        if code <= previous {
            return Err(Error::Encoding);
        }
        previous = code;
        if code >= 0x75 {
            if let Some(size) = single_binary(code, data)? {
                if code == 0x77 {
                    extra[7] = Some(Value {
                        tag: 0x41,
                        data: &[],
                    });
                }
                length = Some(size);
                break;
            }
            super::body::sections(code, data)?;
            fields[5] = TYPED_BODY;
            length = Some(section.len());
            break;
        }
        let v = types::value(&mut data)?;
        match code {
            0x70 => extra[6] = header(v, &mut fields)?,
            0x71 => delivery_annotations(v)?,
            0x72 => annotations = Some(v),
            0x73 => addresses = properties(v, &mut fields, &mut extra, absolute)?,
            0x74 => application = Some(v),
            _ => return Err(Error::Encoding),
        }
    }
    let length = length.ok_or(Error::Encoding)?;
    let mut flags = 0u16;
    let mut pos = 2;
    for (bit, item) in fields.into_iter().enumerate().rev() {
        if bit == 13
            && (annotations.is_some() || application.is_some() || extra.iter().any(Option::is_some))
        {
            flags |= 1 << 13;
            table(out, &mut pos, [annotations, application], &extra, false)?;
        }
        let Some(v) = item else { continue };
        flags |= 1 << bit;
        match bit {
            15 | 14 => short(out, &mut pos, v.symbol()?)?,
            12 => put(out, &mut pos, &[1 + u8::from(v.boolean()?)])?,
            11 => put(out, &mut pos, &[v.byte()?])?,
            9 => {
                let raw = v
                    .string()?
                    .strip_prefix(b"/queues/")
                    .ok_or(Error::Encoding)?;
                let mut queue = [0; 255];
                let n = unescape(raw, &mut queue)?;
                short(
                    out,
                    &mut pos,
                    queue.get(..usize::from(n)).ok_or(Error::Encoding)?,
                )?;
            }
            8 => expiration(out, &mut pos, v.uint()?)?,
            6 if v.tag == 0x83 => {
                let ms = i64::from_be_bytes(v.data.try_into().map_err(|_| Error::Encoding)?);
                let seconds = u64::try_from(ms).map_err(|_| Error::Encoding)? / 1000;
                put(out, &mut pos, &seconds.to_be_bytes())?;
            }
            4 => short(out, &mut pos, v.binary()?)?,
            7 | 10 => super::identifier::basic(out, &mut pos, v)?,
            3 | 5 => short(out, &mut pos, v.string()?)?,
            _ => return Err(Error::Encoding),
        }
    }
    put(out, &mut 0, &flags.to_be_bytes())?;
    let block = out.get(..pos).ok_or(Error::Capacity)?;
    if flags & (1 << 13) != 0 {
        Index::default()
            .prepare(block)
            .map_err(|_| Error::Encoding)?;
    }
    Ok((length, pos, addresses))
}

fn header<'a>(
    v: Value<'a>,
    fields: &mut [Option<Value<'a>>; 16],
) -> Result<Option<Value<'a>>, Error> {
    let mut h = Fields::list(v)?;
    fields[12] = h.next()?;
    fields[11] = h.next()?;
    fields[8] = h.next()?;
    let first = h.next()?;
    let acquired = first.map(Value::boolean).transpose()?.unwrap_or(false);
    if h.next()?.map(Value::uint).transpose()?.unwrap_or(0) != 0 {
        return Err(Error::Encoding);
    }
    h.finish()?;
    Ok(if acquired { first } else { None })
}

// Delivery annotations apply to the incoming link. Validate the entire
// map, but keep it out of message headers and routing decisions.
fn delivery_annotations(map: Value<'_>) -> Result<(), Error> {
    if !matches!(map.tag, 0xc1 | 0xd1) {
        return Err(Error::Encoding);
    }
    let mut data = map.data;
    let count = types::number(&mut data, map.tag == 0xd1)?;
    if count > 512 || !count.is_multiple_of(2) {
        return Err(Error::Encoding);
    }
    let mut rejected = false;
    for _ in 0..count / 2 {
        let key = types::value(&mut data)?;
        if matches!(key.tag, 0x44 | 0x53 | 0x80) {
            key.ulong()?;
        } else if key.symbol()? == b"rejected" {
            if rejected {
                return Err(Error::Encoding);
            }
            rejected = true;
            let (0x1d, fields) = Fields::read(&mut data)? else {
                return Err(Error::Encoding);
            };
            fields.error_fields()?;
            continue;
        }
        types::body_value(&mut data, 0x77)?;
    }
    if data.is_empty() {
        Ok(())
    } else {
        Err(Error::Encoding)
    }
}
