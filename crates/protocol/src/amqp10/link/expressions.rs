//! Compile AMQP filter maps into the same bounded postfix program as selectors.
//! Never splice peer-provided keys or literals into selector text.
use super::{
    Error, STREAM_DESCRIPTOR, Value, inbound::short, properties::put, stream_position, types,
};

// Keep the outer entries in a stable order for durable configuration
// equality. Preserve each typed value and filter name exactly as sent.
pub(super) struct Maps<'a> {
    entries: [&'a [u8]; 3],
    values: [Option<Value<'a>>; 2],
    pub offset: Option<(&'static str, i64)>,
}

impl Maps<'_> {
    pub fn store(&self, out: &mut [u8; 255]) -> Result<u8, Error> {
        let mut pos = 1;
        let mut count = 0u8;
        for entry in self.entries.into_iter().filter(|v| !v.is_empty()) {
            put(out, &mut pos, entry)?;
            count += 2;
        }
        *out.first_mut().ok_or(Error::Capacity)? = count;
        u8::try_from(pos).map_err(|_| Error::Capacity)
    }

    pub fn compile<'a>(&self, out: &'a mut [u8; 255]) -> Result<&'a [u8], Error> {
        let mut pos = 0;
        put(out, &mut pos, b"\xffJMS\x02")?;
        for (index, value) in self.values.iter().enumerate() {
            if let Some(map) = value {
                fields(*map, index == 0, out, &mut pos)?;
            }
        }
        if pos == 5 {
            put(out, &mut pos, b"T")?;
        }
        out.get(..pos).ok_or(Error::Capacity)
    }
}

// Input includes the map count. We retain only map8 after negotiation.
pub(super) fn parse(mut data: &[u8]) -> Result<Maps<'_>, Error> {
    if data.len() > 255 {
        return Err(Error::Capacity);
    }
    let map32 = data.first() == Some(&0);
    let count = types::number(&mut data, map32)?;
    if !matches!(count, 2 | 4 | 6) {
        return Err(Error::Encoding);
    }
    let mut names = [None; 3];
    let mut maps = Maps {
        entries: [&[]; 3],
        values: [None; 2],
        offset: None,
    };
    for name_slot in 0..count / 2 {
        let start = data;
        let name = types::value(&mut data)?.symbol()?;
        if name.len() > 64 || names.contains(&Some(name)) {
            return Err(Error::Encoding);
        }
        *names.get_mut(name_slot as usize).ok_or(Error::Encoding)? = Some(name);
        data = data.strip_prefix(&[0]).ok_or(Error::Encoding)?;
        let descriptor = types::value(&mut data)?;
        let raw = data;
        let v = types::value(&mut data)?;
        let kind = match (descriptor.ulong(), descriptor.symbol()) {
            (Ok(0x173), _) | (_, Ok(b"amqp:properties-filter")) => 0,
            (Ok(0x174), _) | (_, Ok(b"amqp:application-properties-filter")) => 1,
            (_, Ok(STREAM_DESCRIPTOR)) => 2,
            _ => return Err(Error::Encoding),
        };
        let entry = maps.entries.get_mut(kind).ok_or(Error::Encoding)?;
        if !entry.is_empty() {
            return Err(Error::Encoding);
        }
        *entry = start
            .get(..start.len() - data.len())
            .ok_or(Error::Encoding)?;
        if let Some(value) = maps.values.get_mut(kind) {
            *value = Some(v);
        } else {
            let wire = raw.get(..raw.len() - data.len()).ok_or(Error::Encoding)?;
            maps.offset = Some(stream_position(wire).ok_or(Error::Encoding)?);
        }
    }
    if !data.is_empty() || maps.values.iter().all(Option::is_none) {
        return Err(Error::Encoding);
    }
    Ok(maps)
}

fn fields(map: Value<'_>, standard: bool, out: &mut [u8], pos: &mut usize) -> Result<(), Error> {
    if !matches!(map.tag, 0xc1 | 0xd1) {
        return Err(Error::Encoding);
    }
    let mut data = map.data;
    let count = types::number(&mut data, map.tag == 0xd1)?;
    // Even the shortest nonempty name and a null require four bytes.
    if count % 2 != 0 || count > 126 {
        return Err(Error::Encoding);
    }
    let mut keys = [None; 63];
    for index in 0..count / 2 {
        let k = types::value(&mut data)?;
        let key = if standard {
            match k.symbol()? {
                b"subject" => b"x-amqp-subject".as_slice(),
                b"to" => b"x-amqp-to",
                b"reply-to-group-id" => b"x-amqp-reply-to-group-id",
                _ => return Err(Error::Encoding),
            }
        } else {
            let name = k.string()?;
            if name.is_empty()
                || name.starts_with(b"x-")
                || name.starts_with(b"JMS")
                || matches!(name, b"CC" | b"BCC")
            {
                return Err(Error::Encoding);
            }
            name
        };
        if keys.contains(&Some(key)) {
            return Err(Error::Encoding);
        }
        *keys.get_mut(index as usize).ok_or(Error::Encoding)? = Some(key);
        let value = types::value(&mut data)?;
        if value.tag == 0x40 {
            continue;
        }
        let and = *pos > 5;
        let opcode = *pos;
        put(out, pos, b"S")?;
        short(out, pos, key)?;
        let code = match value.tag {
            0xa1 | 0xb1 | 0xa3 | 0xb3 => text(value, out, pos)?,
            _ if standard => return Err(Error::Encoding),
            0x41 | 0x42 | 0x56 => {
                if value.boolean()? {
                    b't'
                } else {
                    b'f'
                }
            }
            0x72 | 0x82 => {
                let number = if value.tag == 0x72 {
                    f64::from(f32::from_be_bytes(
                        value.data.try_into().map_err(|_| Error::Encoding)?,
                    ))
                } else {
                    f64::from_be_bytes(value.data.try_into().map_err(|_| Error::Encoding)?)
                };
                if !number.is_finite() {
                    return Err(Error::Encoding);
                }
                put(out, pos, b"X")?;
                put(out, pos, &number.to_be_bytes())?;
                put(out, pos, b"q")?;
                b'D'
            }
            _ => {
                put(out, pos, &value.integer()?.to_be_bytes())?;
                b'='
            }
        };
        *out.get_mut(opcode).ok_or(Error::Capacity)? = code;
        if and {
            put(out, pos, b"&")?;
        }
    }
    if !data.is_empty() {
        return Err(Error::Encoding);
    }
    Ok(())
}

fn text(v: Value<'_>, out: &mut [u8], pos: &mut usize) -> Result<u8, Error> {
    let s = v.data;
    if v.string().is_ok() {
        if let [b'&', op @ (b'p' | b's'), b':', rest @ ..] = s {
            let n = u8::try_from(rest.len() + 1).map_err(|_| Error::Capacity)?;
            put(out, pos, &[n])?;
            if *op == b's' {
                put(out, pos, &[0xff])?;
            }
            put(out, pos, rest)?;
            if *op == b'p' {
                put(out, pos, &[0xff])?;
            }
            return Ok(b'W');
        }
        if s.starts_with(b"&&") {
            short(out, pos, s.get(1..).ok_or(Error::Encoding)?)?;
            return Ok(b'S');
        }
        if s.starts_with(b"&") {
            return Err(Error::Encoding);
        }
    }
    short(out, pos, s)?;
    Ok(b'S')
}
