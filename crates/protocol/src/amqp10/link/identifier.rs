//! Reversible textual Basic short strings for both AMQP message-id fields.
use super::{
    Error, Value,
    inbound::short,
    properties::{escape, put, string},
};

const UUID: &[u8] = b"AMQP_UUID:";
const BINARY: &[u8] = b"AMQP_BINARY:";
const ULONG: &[u8] = b"AMQP_ULONG:";
const TEXT: &[u8] = b"AMQP_STRING:";

fn reserved(data: &[u8]) -> bool {
    data.starts_with(b"AMQP_")
        && [UUID, BINARY, ULONG, TEXT]
            .iter()
            .any(|prefix| data.starts_with(prefix))
}

pub(super) fn basic(out: &mut [u8], pos: &mut usize, v: Value<'_>) -> Result<(), Error> {
    if matches!(v.tag, 0xa1 | 0xb1) && !reserved(v.data) {
        return short(out, pos, v.data);
    }
    let start = *pos;
    put(out, pos, &[0])?;
    match v.tag {
        0xa1 | 0xb1 => {
            put(out, pos, TEXT)?;
            put(out, pos, v.data)?;
        }
        0x98 => {
            put(out, pos, UUID)?;
            for (i, pair) in v.data.chunks_exact(2).enumerate() {
                if matches!(i, 2..=5) {
                    put(out, pos, b"-")?;
                }
                escape(out, pos, pair, true)?;
            }
        }
        0xa0 | 0xb0 => {
            if v.data.len() > (255 - BINARY.len()) / 2 {
                return Err(Error::Capacity);
            }
            put(out, pos, BINARY)?;
            escape(out, pos, v.data, true)?;
        }
        _ => {
            let mut n = v.ulong()?;
            put(out, pos, ULONG)?;
            let mut digits = [0; 20];
            let mut used = 0;
            for digit in digits.iter_mut().rev() {
                *digit = b'0' + u8::try_from(n % 10).map_err(|_| Error::Encoding)?;
                used += 1;
                n /= 10;
                if n == 0 {
                    break;
                }
            }
            put(out, pos, digits.get(20 - used..).ok_or(Error::Capacity)?)?;
        }
    }
    *out.get_mut(start).ok_or(Error::Capacity)? =
        u8::try_from(*pos - start - 1).map_err(|_| Error::Capacity)?;
    Ok(())
}

fn hex(mut text: &[u8], uuid: bool, bytes: &mut [u8]) -> Option<usize> {
    let n = if uuid { 16 } else { text.len() / 2 };
    for (i, byte) in bytes.get_mut(..n)?.iter_mut().enumerate() {
        if uuid && matches!(i, 4 | 6 | 8 | 10) {
            text = text.strip_prefix(b"-")?;
        }
        let ([a, b], rest) = text.split_first_chunk::<2>()?;
        *byte =
            u8::try_from(char::from(*a).to_digit(16)? * 16 + char::from(*b).to_digit(16)?).ok()?;
        text = rest;
    }
    text.is_empty().then_some(n)
}

pub(super) fn wire(out: &mut [u8], pos: &mut usize, value: Option<&[u8]>) -> Result<(), Error> {
    let Some(raw) = value.filter(|s| s.starts_with(b"AMQP_")) else {
        return string(out, pos, 0xa1, value);
    };
    if let Some(text) = raw.strip_prefix(TEXT).filter(|s| reserved(s)) {
        return string(out, pos, 0xa1, Some(text));
    }
    if let Some(digits) = raw.strip_prefix(ULONG)
        && digits.first().is_some_and(u8::is_ascii_digit)
        && (digits.len() == 1 || !digits.starts_with(b"0"))
        && let Some(n) = core::str::from_utf8(digits)
            .ok()
            .and_then(|d| d.parse::<u64>().ok())
    {
        put(out, pos, &[0x80])?;
        return put(out, pos, &n.to_be_bytes());
    }
    for (prefix, uuid) in [(BINARY, false), (UUID, true)] {
        let mut bytes = [0; 121];
        if let Some(text) = raw.strip_prefix(prefix)
            && let Some(n) = hex(text, uuid, &mut bytes)
        {
            let data = bytes.get(..n).ok_or(Error::Capacity)?;
            if uuid {
                put(out, pos, &[0x98])?;
                return put(out, pos, data);
            }
            return string(out, pos, 0xa0, Some(data));
        }
    }
    // A non-matching Basic ID is an ordinary text identifier.
    string(out, pos, 0xa1, value)
}
