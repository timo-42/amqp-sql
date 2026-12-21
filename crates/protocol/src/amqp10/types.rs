//! Borrowed AMQP primitive values and bounded composite fields.
use super::Error;

fn take<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8], Error> {
    let (bytes, tail) = input.split_at_checked(n).ok_or(Error::Encoding)?;
    *input = tail;
    Ok(bytes)
}

pub(super) fn number(input: &mut &[u8], wide: bool) -> Result<u32, Error> {
    if wide {
        Ok(u32::from_be_bytes(
            take(input, 4)?.try_into().map_err(|_| Error::Encoding)?,
        ))
    } else {
        Ok(u32::from(*take(input, 1)?.first().ok_or(Error::Encoding)?))
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Value<'a> {
    pub(super) tag: u8,
    pub(super) data: &'a [u8],
}

fn valid_tag(tag: u8) -> bool {
    matches!(tag,0x40..=0x45|0x50..=0x56|0x60|0x61|0x70..=0x74|0x80..=0x84|0x94|0x98|0xa0|0xa1|0xa3|0xb0|0xb1|0xb3|0xc0|0xc1|0xd0|0xd1|0xe0|0xf0)
}

fn primitive<'a>(tag: u8, input: &mut &'a [u8]) -> Result<Value<'a>, Error> {
    let n = match tag {
        0x40..=0x45 => 0,
        0x50..=0x56 => 1,
        0x60 | 0x61 => 2,
        0x70..=0x74 => 4,
        0x80..=0x84 => 8,
        0x94 | 0x98 => 16,
        0xa0 | 0xa1 | 0xa3 | 0xc0 | 0xc1 | 0xe0 => number(input, false)? as usize,
        0xb0 | 0xb1 | 0xb3 | 0xd0 | 0xd1 | 0xf0 => number(input, true)? as usize,
        _ => return Err(Error::Encoding),
    };
    let data = take(input, n)?;
    match tag {
        // Most link names, management paths and short strings are ASCII.
        // Limit the fast check so long Unicode values need only one scan.
        0xa1 | 0xb1 if data.len() > 64 || !data.is_ascii() => {
            core::str::from_utf8(data).map_err(|_| Error::Encoding)?;
        }
        0xa3 | 0xb3 if !data.is_ascii() => return Err(Error::Encoding),
        0x56 if !matches!(data, [0 | 1]) => return Err(Error::Encoding),
        0x73 => {
            let code = u32::from_be_bytes(data.try_into().map_err(|_| Error::Encoding)?);
            char::from_u32(code).ok_or(Error::Encoding)?;
        }
        _ => {}
    }
    Ok(Value { tag, data })
}

pub(super) fn value<'a>(input: &mut &'a [u8]) -> Result<Value<'a>, Error> {
    let tag = *take(input, 1)?.first().ok_or(Error::Encoding)?;
    primitive(tag, input)
}

impl<'a> Value<'a> {
    pub fn string(self) -> Result<&'a [u8], Error> {
        if !matches!(self.tag, 0xa1 | 0xb1) {
            return Err(Error::Encoding);
        }
        Ok(self.data)
    }
    pub fn symbol(self) -> Result<&'a [u8], Error> {
        if !matches!(self.tag, 0xa3 | 0xb3) {
            return Err(Error::Encoding);
        }
        Ok(self.data)
    }
    pub fn binary(self) -> Result<&'a [u8], Error> {
        if !matches!(self.tag, 0xa0 | 0xb0) {
            return Err(Error::Encoding);
        }
        Ok(self.data)
    }
    pub(super) fn integer(self) -> Result<i64, Error> {
        Ok(match self.tag {
            0x43 | 0x52 | 0x70 => i64::from(self.uint()?),
            0x44 | 0x53 | 0x80 => i64::try_from(self.ulong()?).map_err(|_| Error::Encoding)?,
            0x50 => i64::from(self.byte()?),
            0x60 => i64::from(self.ushort()?),
            0x51 | 0x54 | 0x55 => i64::from(i8::from_be_bytes(
                self.data.try_into().map_err(|_| Error::Encoding)?,
            )),
            0x61 => i64::from(i16::from_be_bytes(
                self.data.try_into().map_err(|_| Error::Encoding)?,
            )),
            0x71 => i64::from(i32::from_be_bytes(
                self.data.try_into().map_err(|_| Error::Encoding)?,
            )),
            0x81 => i64::from_be_bytes(self.data.try_into().map_err(|_| Error::Encoding)?),
            _ => return Err(Error::Encoding),
        })
    }
    pub fn boolean(self) -> Result<bool, Error> {
        match (self.tag, self.data) {
            (0x41, _) | (0x56, [1]) => Ok(true),
            (0x42, _) | (0x56, [0]) => Ok(false),
            _ => Err(Error::Encoding),
        }
    }
    pub fn byte(self) -> Result<u8, Error> {
        match (self.tag, self.data) {
            (0x50, [n]) => Ok(*n),
            _ => Err(Error::Encoding),
        }
    }
    pub fn ulong(self) -> Result<u64, Error> {
        match (self.tag, self.data) {
            (0x44, _) => Ok(0),
            (0x53, [n]) => Ok(u64::from(*n)),
            (0x80, data) => Ok(u64::from_be_bytes(
                data.try_into().map_err(|_| Error::Encoding)?,
            )),
            _ => Err(Error::Encoding),
        }
    }
    pub fn uint(self) -> Result<u32, Error> {
        match self.tag {
            0x43 => Ok(0),
            0x52 | 0x70 => number(&mut &*self.data, self.tag == 0x70),
            _ => Err(Error::Encoding),
        }
    }
    pub fn ushort(self) -> Result<u16, Error> {
        if self.tag != 0x60 {
            return Err(Error::Encoding);
        }
        Ok(u16::from_be_bytes(
            self.data.try_into().map_err(|_| Error::Encoding)?,
        ))
    }

    pub fn symbols(self) -> Result<(), Error> {
        self.has_symbol(b"").map(|_| ())
    }

    pub fn only_symbol(self, expected: &[u8]) -> Result<bool, Error> {
        self.match_symbols::<true>(expected)
    }

    pub fn has_symbol(self, expected: &[u8]) -> Result<bool, Error> {
        self.match_symbols::<false>(expected)
    }

    // AMQP 1.0 §1.4 permits one bare element in a multiple field.
    // A requested set of node modes must be nonempty and supported in full.
    fn match_symbols<const ALL: bool>(self, expected: &[u8]) -> Result<bool, Error> {
        if !matches!(self.tag, 0xe0 | 0xf0) {
            return Ok(self.symbol()? == expected);
        }
        let mut data = self.data;
        let count = number(&mut data, self.tag == 0xf0)? as usize;
        let (&tag, mut rest) = data.split_first().ok_or(Error::Encoding)?;
        if !matches!(tag, 0xa3 | 0xb3) || (ALL && count == 0) || count > rest.len() {
            return Err(Error::Encoding);
        }
        let mut found = ALL;
        for _ in 0..count {
            let matches = primitive(tag, &mut rest)?.symbol()? == expected;
            if ALL {
                found &= matches;
            } else {
                found |= matches;
            }
        }
        if !rest.is_empty() {
            return Err(Error::Encoding);
        }
        Ok(found)
    }

    pub fn paired(self) -> Result<bool, Error> {
        let mut rest = self.data;
        let n = number(&mut rest, self.tag == 0xd1)?;
        let mut paired = None;
        for _ in 0..n / 2 {
            if value(&mut rest)?.symbol()? == b"paired" {
                if paired.replace(value(&mut rest)?.boolean()?).is_some() {
                    return Err(Error::Encoding);
                }
            } else {
                let tag = constructor(&mut rest)?;
                primitive(tag, &mut rest)?;
            }
        }
        Ok(paired.unwrap_or(false))
    }

    /// Read a top-level symbol after validating the complete fields map.
    pub fn flow_transaction(self) -> Result<Option<Value<'a>>, Error> {
        self.properties()?;
        let mut data = self.data;
        let count = number(&mut data, self.tag == 0xd1)?;
        let mut id = None;
        for _ in 0..count / 2 {
            if value(&mut data)?.symbol()? == b"txn-id" {
                if id.replace(value(&mut data)?).is_some() {
                    return Err(Error::Encoding);
                }
            } else {
                let tag = constructor(&mut data)?;
                primitive(tag, &mut data)?;
            }
        }
        Ok(id)
    }

    /// Extract only the top-level receiver priority from a validated
    /// Attach properties map. Described extension values are skipped whole.
    pub fn consumer_priority(self) -> Result<i32, Error> {
        let mut data = self.data;
        let count = number(&mut data, self.tag == 0xd1)? as usize;
        if count > data.len() || !count.is_multiple_of(2) {
            return Err(Error::Encoding);
        }
        let mut priority = None;
        for _ in 0..count / 2 {
            if value(&mut data)?.symbol()? != b"rabbitmq:priority" {
                let tag = constructor(&mut data)?;
                primitive(tag, &mut data)?;
                continue;
            }
            if priority.is_some() {
                return Err(Error::Encoding);
            }
            let v = value(&mut data)?;
            priority = Some(match v.tag {
                0x54 => i32::from(i8::from_be_bytes(
                    v.data.try_into().map_err(|_| Error::Encoding)?,
                )),
                0x71 => i32::from_be_bytes(v.data.try_into().map_err(|_| Error::Encoding)?),
                _ => return Err(Error::Encoding),
            });
        }
        Ok(priority.unwrap_or(0))
    }

    /// Check symbol keys and validate nested metadata without recursion.
    pub fn properties(self) -> Result<(), Error> {
        if !matches!(self.tag, 0xc1 | 0xd1) {
            return Err(Error::Encoding);
        }
        self.compound(Keys::Symbol)
    }

    /// Check string keys and validate nested metadata without recursion.
    pub fn application_properties(self) -> Result<(), Error> {
        if !matches!(self.tag, 0xc1 | 0xd1) {
            return Err(Error::Encoding);
        }
        self.compound(Keys::String)
    }

    fn compound(self, keys: Keys) -> Result<(), Error> {
        let mut current = Items::new(self)?;
        let mut stack = [current; 16];
        let mut depth = 0usize;
        // Each step consumes at least one byte or pops a compound.
        for _ in 0..=self.data.len().saturating_mul(2) {
            if current.remaining == 0 {
                if !current.data.is_empty() {
                    return Err(Error::Encoding);
                }
                if depth == 0 {
                    return Ok(());
                }
                depth -= 1;
                current = *stack.get(depth).ok_or(Error::Encoding)?;
                continue;
            }
            let key = current.map && current.remaining.is_multiple_of(2);
            let tag = match current.element {
                Some(t) => t,
                None if key && depth == 0 && !matches!(keys, Keys::Any) => {
                    let k = value(&mut current.data)?;
                    match keys {
                        Keys::String => {
                            k.string()?;
                        }
                        Keys::Footer if matches!(k.tag, 0x44 | 0x53 | 0x80) => {
                            k.ulong()?;
                        }
                        Keys::Symbol | Keys::Footer | Keys::Any => {
                            k.symbol()?;
                        }
                    }
                    current.remaining -= 1;
                    continue;
                }
                None => constructor(&mut current.data)?,
            };
            if key && tag == 0x40 {
                return Err(Error::Encoding);
            }
            let item = primitive(tag, &mut current.data)?;
            current.remaining -= 1;
            if matches!(tag, 0xc0 | 0xc1 | 0xd0 | 0xd1 | 0xe0 | 0xf0) {
                *stack.get_mut(depth).ok_or(Error::Encoding)? = current;
                depth += 1;
                current = Items::new(item)?;
            }
        }
        Err(Error::Encoding)
    }
}

#[derive(Clone, Copy)]
enum Keys {
    Any,
    Symbol,
    String,
    Footer,
}

/// Consume one complete body value. Sequence and footer sections have
/// mandatory constructors, while an amqp-value may itself be described.
pub(super) fn body_value(input: &mut &[u8], code: u8) -> Result<(), Error> {
    let v = match code {
        0x76 => {
            let v = value(input)?;
            if !matches!(v.tag, 0x45 | 0xc0 | 0xd0) {
                return Err(Error::Encoding);
            }
            v
        }
        0x77 => primitive(constructor(input)?, input)?,
        0x78 => {
            let v = value(input)?;
            if !matches!(v.tag, 0xc1 | 0xd1) {
                return Err(Error::Encoding);
            }
            return v.compound(Keys::Footer);
        }
        _ => return Err(Error::Encoding),
    };
    if matches!(v.tag, 0xc0 | 0xc1 | 0xd0 | 0xd1 | 0xe0 | 0xf0) {
        v.compound(Keys::Any)?;
    }
    Ok(())
}

fn constructor(input: &mut &[u8]) -> Result<u8, Error> {
    if input.first() == Some(&0) {
        take(input, 1)?;
        if !matches!(value(input)?.tag, 0x44 | 0x53 | 0x80 | 0xa3 | 0xb3) {
            return Err(Error::Encoding);
        }
    }
    take(input, 1)?.first().copied().ok_or(Error::Encoding)
}

#[derive(Clone, Copy)]
struct Items<'a> {
    data: &'a [u8],
    remaining: usize,
    map: bool,
    element: Option<u8>,
}

impl<'a> Items<'a> {
    fn new(item: Value<'a>) -> Result<Self, Error> {
        let mut data = item.data;
        let mut remaining = number(&mut data, matches!(item.tag, 0xd0 | 0xd1 | 0xf0))? as usize;
        let map = matches!(item.tag, 0xc1 | 0xd1);
        let element = if matches!(item.tag, 0xe0 | 0xf0) {
            let t = constructor(&mut data)?;
            // Constant constructors carry no bytes per element. Do not
            // iterate over a peer-supplied count of zero-width values.
            if t == 0x40 || !valid_tag(t) {
                return Err(Error::Encoding);
            }
            if t <= 0x45 {
                remaining = 0;
            }
            Some(t)
        } else {
            None
        };
        if remaining > data.len() || (map && !remaining.is_multiple_of(2)) {
            return Err(Error::Encoding);
        }
        Ok(Self {
            data,
            remaining,
            map,
            element,
        })
    }
}

pub(super) struct Fields<'a> {
    data: &'a [u8],
    count: usize,
}

impl<'a> Fields<'a> {
    pub fn decode(mut body: &'a [u8]) -> Result<(u8, Self), Error> {
        let result = Self::read(&mut body)?;
        if !body.is_empty() {
            return Err(Error::Encoding);
        }
        Ok(result)
    }
    pub fn optional_described(&mut self) -> Result<Option<(u8, Self)>, Error> {
        if self.count == 0 || self.data.first() == Some(&0x40) {
            self.next()?;
            return Ok(None);
        }
        self.described().map(Some)
    }
    pub fn composite(&mut self, expected: u8) -> Result<Option<Self>, Error> {
        if self.count == 0 || self.data.first() == Some(&0x40) {
            self.next()?;
            return Ok(None);
        }
        self.count -= 1;
        let (code, fields) = Self::read(&mut self.data)?;
        if code != expected {
            return Err(Error::Encoding);
        }
        Ok(Some(fields))
    }
    pub fn described(&mut self) -> Result<(u8, Self), Error> {
        self.count = self.count.checked_sub(1).ok_or(Error::Encoding)?;
        Self::read(&mut self.data)
    }
    pub fn read(body: &mut &'a [u8]) -> Result<(u8, Self), Error> {
        let code = Self::descriptor(body)?;
        Ok((code, Self::list(value(body)?)?))
    }
    pub fn descriptor(body: &mut &'a [u8]) -> Result<u8, Error> {
        if take(body, 1)? != [0] {
            return Err(Error::Encoding);
        }
        let descriptor = value(body)?;
        let code = match (descriptor.tag, descriptor.data) {
            (0x53, [n]) | (0x80, [0, 0, 0, 0, 0, 0, 0, n]) => *n,
            (0xa3 | 0xb3, b"amqp:open:list") => 0x10,
            (0xa3 | 0xb3, b"amqp:begin:list") => 0x11,
            (0xa3 | 0xb3, b"amqp:attach:list") => 0x12,
            (0xa3 | 0xb3, b"amqp:flow:list") => 0x13,
            (0xa3 | 0xb3, b"amqp:transfer:list") => 0x14,
            (0xa3 | 0xb3, b"amqp:disposition:list") => 0x15,
            (0xa3 | 0xb3, b"amqp:received:list") => 0x23,
            (0xa3 | 0xb3, b"amqp:accepted:list") => 0x24,
            (0xa3 | 0xb3, b"amqp:rejected:list") => 0x25,
            (0xa3 | 0xb3, b"amqp:released:list") => 0x26,
            (0xa3 | 0xb3, b"amqp:modified:list") => 0x27,
            (0xa3 | 0xb3, b"amqp:detach:list") => 0x16,
            (0xa3 | 0xb3, b"amqp:source:list") => 0x28,
            (0xa3 | 0xb3, b"amqp:coordinator:list") => 0x30,
            (0xa3 | 0xb3, b"amqp:declare:list") => 0x31,
            (0xa3 | 0xb3, b"amqp:discharge:list") => 0x32,
            (0xa3 | 0xb3, b"amqp:declared:list") => 0x33,
            (0xa3 | 0xb3, b"amqp:transactional-state:list") => 0x34,
            (0xa3 | 0xb3, b"amqp:delete-on-close:list") => 0x2b,
            (0xa3 | 0xb3, b"amqp:delete-on-no-links:list") => 44,
            (0xa3 | 0xb3, b"amqp:delete-on-no-messages:list") => 45,
            (0xa3 | 0xb3, b"amqp:delete-on-no-links-or-messages:list") => 46,
            (0xa3 | 0xb3, b"amqp:target:list") => 0x29,
            (0xa3 | 0xb3, b"amqp:header:list") => 0x70,
            (0xa3 | 0xb3, b"amqp:delivery-annotations:map") => 0x71,
            (0xa3 | 0xb3, b"amqp:message-annotations:map") => 0x72,
            (0xa3 | 0xb3, b"amqp:application-properties:map") => 0x74,
            (0xa3 | 0xb3, b"amqp:data:binary") => 0x75,
            (0xa3 | 0xb3, b"amqp:amqp-sequence:list") => 0x76,
            (0xa3 | 0xb3, b"amqp:footer:map") => 0x78,
            (0xa3 | 0xb3, b"amqp:amqp-value:*") => 0x77,
            (0xa3 | 0xb3, b"amqp:properties:list") => 0x73,
            (0xa3 | 0xb3, b"amqp:end:list") => 0x17,
            (0xa3 | 0xb3, b"amqp:close:list") => 0x18,
            (0xa3 | 0xb3, b"amqp:error:list") => 0x1d,
            (0xa3 | 0xb3, b"amqp:sasl-init:list") => 0x41,
            _ => return Err(Error::Encoding),
        };
        Ok(code)
    }
    pub fn list(list: Value<'a>) -> Result<Self, Error> {
        let mut data = list.data;
        let count = match list.tag {
            0x45 => 0,
            0xc0 | 0xd0 => number(&mut data, list.tag == 0xd0)? as usize,
            _ => return Err(Error::Encoding),
        };
        if count > data.len() {
            return Err(Error::Encoding);
        }
        Ok(Self { data, count })
    }
    pub const fn is_empty(&self) -> bool {
        self.count == 0
    }
    pub fn next(&mut self) -> Result<Option<Value<'a>>, Error> {
        if self.count == 0 {
            return Ok(None);
        }
        self.count -= 1;
        let v = value(&mut self.data)?;
        Ok((v.tag != 0x40).then_some(v))
    }
    pub fn required(&mut self) -> Result<Value<'a>, Error> {
        self.next()?.ok_or(Error::Encoding)
    }
    pub fn finish(self) -> Result<(), Error> {
        if self.count == 0 && self.data.is_empty() {
            Ok(())
        } else {
            Err(Error::Encoding)
        }
    }
    pub fn error_fields(mut self) -> Result<(), Error> {
        self.required()?.symbol()?;
        if let Some(v) = self.next()? {
            v.string()?;
        }
        if let Some(v) = self.next()? {
            v.properties()?;
        }
        self.finish()
    }

    pub fn error(mut self) -> Result<(), Error> {
        if self.count == 1 && self.data.first() == Some(&0) {
            let (0x1d, fields) = Self::decode(self.data)? else {
                return Err(Error::Encoding);
            };
            fields.error_fields()
        } else {
            if self.next()?.is_some() {
                return Err(Error::Encoding);
            }
            self.finish()
        }
    }
}
