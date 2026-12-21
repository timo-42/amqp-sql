//! Translate management maps and locations through the shared method decoder.
use super::super::properties::{escape, scalar};
use super::{Error, Operation, Value, arguments, map, patch, put, string, types, unescape};
use crate::amqp091::{headers, topology};

fn short(out: &mut [u8], p: &mut usize, s: &[u8]) -> Result<(), Error> {
    if s.contains(&0) {
        return Err(Error::Encoding);
    }
    put(
        out,
        p,
        &[u8::try_from(s.len()).map_err(|_| Error::Capacity)?],
    )?;
    put(out, p, s)
}

fn component(out: &mut [u8], p: &mut usize, raw: &[u8]) -> Result<(), Error> {
    let mut name = [0; 255];
    let len = unescape(raw, &mut name)?;
    short(out, p, name.get(..usize::from(len)).ok_or(Error::Encoding)?)
}

fn table(out: &mut [u8], p: &mut usize, args: Option<Value<'_>>) -> Result<(), Error> {
    let at = *p;
    put(out, p, &[0; 4])?;
    if let Some(v) = args {
        arguments::<false>(v, 256, out, p)?;
    }
    patch(out, at, *p)
}

fn exchange(
    raw: &[u8],
    body: Option<Value<'_>>,
    out: &mut [u8],
    p: &mut usize,
) -> Result<(), Error> {
    let method = if body.is_some() { 10 } else { 20 };
    put(out, p, &[0, 40, 0, method, 0, 0])?;
    component(out, p, raw)?;
    let Some(v) = body else {
        return put(out, p, &[0]);
    };
    let (n, mut rest) = map(v, 5)?;
    let mut seen = 0;
    let mut flags = 2;
    let mut kind = b"direct".as_slice();
    let mut args = None;
    for _ in 0..n {
        let bit = match types::value(&mut rest)?.string()? {
            b"type" => 1,
            b"durable" => 2,
            b"auto_delete" => 4,
            b"internal" => 8,
            b"arguments" => 16,
            _ => return Err(Error::Encoding),
        };
        if seen & bit != 0 {
            return Err(Error::Encoding);
        }
        seen |= bit;
        let v = types::value(&mut rest)?;
        match bit {
            1 => kind = v.string()?,
            16 => args = Some(v),
            _ if v.boolean()? => flags |= bit,
            _ => flags &= !bit,
        }
    }
    if !rest.is_empty() {
        return Err(Error::Encoding);
    }
    short(out, p, kind)?;
    put(out, p, &[flags])?;
    table(out, p, args)
}

fn bind(v: Value<'_>, out: &mut [u8], p: &mut usize) -> Result<(), Error> {
    let (n, mut rest) = map(v, 4)?;
    let (mut src, mut dst, mut key, mut args) = (None, None, None, None);
    for _ in 0..n {
        let k = types::value(&mut rest)?.string()?;
        let v = types::value(&mut rest)?;
        match k {
            b"source" if src.is_none() => src = Some(v.string()?),
            b"destination_queue" | b"destination_exchange" if dst.is_none() => {
                dst = Some((k == b"destination_queue", v.string()?));
            }
            b"binding_key" if key.is_none() => key = Some(v.string()?),
            b"arguments" if args.is_none() => args = Some(v),
            _ => return Err(Error::Encoding),
        }
    }
    let (Some(src), Some((queue, dst)), Some(key), []) = (src, dst, key, rest) else {
        return Err(Error::Encoding);
    };
    if dst.is_empty() {
        return Err(Error::Encoding);
    }
    put(
        out,
        p,
        if queue {
            &[0, 50, 0, 20, 0, 0]
        } else {
            &[0, 40, 0, 30, 0, 0]
        },
    )?;
    short(out, p, dst)?;
    short(out, p, src)?;
    short(out, p, key)?;
    put(out, p, &[0])?;
    table(out, p, args)
}

fn location(raw: &[u8], lookup: bool, out: &mut [u8], p: &mut usize) -> Result<(), Error> {
    let sep = if lookup { b'&' } else { b';' };
    let (mut src, mut dst, mut key, mut args) = (None, None, None, None);
    let mut fields = raw.split(|&b| b == sep);
    for field in fields.by_ref().take(4) {
        if let Some(s) = field.strip_prefix(b"src=")
            && src.is_none()
        {
            src = Some(s);
        } else if let Some(s) = field.strip_prefix(b"dstq=")
            && dst.is_none()
        {
            dst = Some((true, s));
        } else if let Some(s) = field.strip_prefix(b"dste=")
            && dst.is_none()
        {
            dst = Some((false, s));
        } else if let Some(s) = field.strip_prefix(b"key=")
            && key.is_none()
        {
            key = Some(s);
        } else if let Some(s) = field.strip_prefix(b"args=")
            && args.is_none()
        {
            args = Some(s);
        } else {
            return Err(Error::Encoding);
        }
    }
    let (Some(src), Some((queue, dst)), Some(key), None) = (src, dst, key, fields.next()) else {
        return Err(Error::Encoding);
    };
    if lookup == args.is_some() {
        return Err(Error::Encoding);
    }
    put(
        out,
        p,
        if queue {
            &[0, 50, 0, 50, 0, 0]
        } else {
            &[0, 40, 0, 40, 0, 0]
        },
    )?;
    component(out, p, dst)?;
    component(out, p, src)?;
    if key.is_empty() {
        put(out, p, &[0])?;
    } else {
        component(out, p, key)?;
    }
    if !queue {
        put(out, p, &[0])?;
    }
    // Locations carry the complete canonical table in hex. No hash collision
    // can remove a different binding with the same source, destination and key.
    let encoded = args.unwrap_or_default();
    if encoded.len() > 2 * headers::MAX_ARGUMENTS || encoded.len() % 2 != 0 {
        return Err(Error::Encoding);
    }
    let at = *p;
    put(out, p, &[0; 4])?;
    for &[a, b] in encoded.as_chunks::<2>().0 {
        let digit = |c| char::from(c).to_digit(16).ok_or(Error::Encoding);
        let byte = u8::try_from(16 * digit(a)? + digit(b)?).map_err(|_| Error::Encoding)?;
        put(out, p, &[byte])?;
    }
    patch(out, at, *p)
}

pub(super) fn decode<'a>(
    path: &[u8],
    verb: &[u8],
    body: Option<Value<'_>>,
    out: &'a mut [u8],
) -> Result<Operation<'a>, Error> {
    let mut p = 0;
    let lookup = verb == b"GET";
    if let Some(raw) = path.strip_prefix(b"/exchanges/") {
        if !matches!((verb, body), (b"PUT", Some(_)) | (b"DELETE", None)) {
            return Err(Error::Encoding);
        }
        exchange(raw, body, out, &mut p)?;
    } else if path == b"/bindings" && verb == b"POST" {
        bind(body.ok_or(Error::Encoding)?, out, &mut p)?;
    } else if lookup
        && body.is_none()
        && let Some(raw) = path.strip_prefix(b"/bindings?")
    {
        location(raw, true, out, &mut p)?;
    } else if verb == b"DELETE"
        && body.is_none()
        && let Some(raw) = path.strip_prefix(b"/bindings/")
    {
        location(raw, false, out, &mut p)?;
    } else {
        return Ok(Operation::Error(404));
    }
    Ok(
        match topology::decode(out.get(..p).ok_or(Error::Encoding)?) {
            Ok(r) if lookup => Operation::Bindings(r),
            Ok(r) => Operation::Topology(r),
            Err(403) => Operation::Error(403),
            Err(_) => Operation::Error(400),
        },
    )
}

fn argument_map(mut data: &[u8], out: &mut [u8], p: &mut usize) -> Result<(), Error> {
    put(out, p, &[0xd1])?;
    let at = *p;
    put(out, p, &[0; 8])?;
    let mut count = 0u32;
    let mut previous = None;
    for _ in 0..256 {
        if data.is_empty() {
            break;
        }
        let f = headers::field(data).map_err(|_| Error::Encoding)?;
        if previous.is_some_and(|k| k >= f.name) {
            return Err(Error::Encoding);
        }
        previous = Some(f.name);
        core::str::from_utf8(f.name).map_err(|_| Error::Encoding)?;
        string(out, p, f.name)?;
        scalar(out, p, f.value)?;
        data = f.tail;
        count += 2;
    }
    if !data.is_empty() {
        return Err(Error::Capacity);
    }
    patch(out, at, *p)?;
    put(out, &mut (at + 4), &count.to_be_bytes())
}

pub(super) fn list(
    r: topology::Request<'_>,
    mut rows: &[u8],
    out: &mut [u8],
    p: &mut usize,
) -> Result<(), Error> {
    let queue = matches!(r.reply, [0, 50, 0, 51]);
    put(out, p, &[0xd0])?;
    let start = *p;
    put(out, p, &[0; 8])?;
    let mut count = 0u32;
    for _ in 0..16 {
        if rows.is_empty() {
            break;
        }
        let (size, rest) = rows.split_first_chunk::<2>().ok_or(Error::Encoding)?;
        let (args, tail) = rest
            .split_at_checked(usize::from(u16::from_be_bytes(*size)))
            .ok_or(Error::Encoding)?;
        if args.len() > headers::MAX_ARGUMENTS {
            return Err(Error::Capacity);
        }
        rows = tail;
        put(out, p, &[0xd1])?;
        let at = *p;
        put(out, p, &[0, 0, 0, 0, 0, 0, 0, 10])?;
        string(out, p, b"source")?;
        string(out, p, r.exchange)?;
        string(
            out,
            p,
            if queue {
                b"destination_queue"
            } else {
                b"destination_exchange"
            },
        )?;
        string(out, p, r.queue)?;
        string(out, p, b"binding_key")?;
        string(out, p, r.key)?;
        string(out, p, b"arguments")?;
        argument_map(args, out, p)?;
        string(out, p, b"location")?;
        put(out, p, &[0xb1])?;
        let uri = *p;
        put(out, p, b"\0\0\0\0/bindings/src=")?;
        escape(out, p, r.exchange, false)?;
        put(out, p, if queue { b";dstq=" } else { b";dste=" })?;
        escape(out, p, r.queue, false)?;
        put(out, p, b";key=")?;
        escape(out, p, r.key, false)?;
        put(out, p, b";args=")?;
        escape(out, p, args, true)?;
        patch(out, uri, *p)?;
        patch(out, at, *p)?;
        count += 1;
    }
    if !rows.is_empty() {
        return Err(Error::Capacity);
    }
    patch(out, start, *p)?;
    put(out, &mut (start + 4), &count.to_be_bytes())
}
