//! Header exchange binding tables. Index top-level fields without rewriting
//! the message. Values include their wire tag and any length prefix.
use super::{Error, publish};
use core::cmp::Ordering;

pub const MAX_ARGUMENTS: usize = 2048;
const FIELDS: usize = 256;
const INVALID: Error = Error::InvalidLength;

pub(crate) struct Field<'a> {
    pub(crate) name: &'a [u8],
    pub(crate) value: &'a [u8],
    pub(crate) tail: &'a [u8],
}

pub(crate) fn field(data: &[u8]) -> Result<Field<'_>, Error> {
    let (&n, rest) = data.split_first().ok_or(INVALID)?;
    let (name, value) = rest.split_at_checked(usize::from(n)).ok_or(INVALID)?;
    let (&tag, rest) = value.split_first().ok_or(INVALID)?;
    let tail = publish::value_tail(tag, rest)?;
    let value = value.get(..value.len() - tail.len()).ok_or(INVALID)?;
    Ok(Field { name, value, tail })
}

// Called with the exact field value returned by field(), including
// the type byte. Unsigned 64-bit values must fit the storage domain.
pub(super) fn argument_integer(value: &[u8]) -> Result<i64, u16> {
    i64::try_from(integer(value).ok_or(406u16)?).map_err(|_| 406)
}

/// Sorted offsets into a single immutable Basic property block.
#[derive(Debug)]
pub struct Index {
    offsets: [u32; FIELDS],
    count: usize,
}

impl Default for Index {
    fn default() -> Self {
        Self {
            offsets: [0; FIELDS],
            count: 0,
        }
    }
}
impl Index {
    fn at<'a>(&self, data: &'a [u8], i: usize) -> Result<Field<'a>, Error> {
        let offset = *self.offsets.get(i).ok_or(INVALID)? as usize;
        field(data.get(offset..).ok_or(INVALID)?)
    }

    fn locate(&self, data: &[u8], name: &[u8]) -> Result<(usize, bool), Error> {
        let (mut lo, mut hi) = (0, self.count);
        for _ in 0..=FIELDS.ilog2() {
            if lo >= hi {
                break;
            }
            let mid = lo + (hi - lo) / 2;
            match self.at(data, mid)?.name.cmp(name) {
                Ordering::Less => lo = mid + 1,
                Ordering::Greater => hi = mid,
                Ordering::Equal => return Ok((mid, true)),
            }
        }
        Ok((lo, false))
    }

    fn build(&mut self, data: &[u8], (start, mut rest): (usize, &[u8])) -> Result<(), Error> {
        self.count = 0;
        let end = start.checked_add(rest.len()).ok_or(INVALID)?;
        for _ in 0..FIELDS {
            if rest.is_empty() {
                return Ok(());
            }
            let f = field(rest)?;
            let (i, found) = self.locate(data, f.name)?;
            if found {
                return Err(INVALID);
            }
            let range = self.offsets.get_mut(i..=self.count).ok_or(INVALID)?;
            range.rotate_right(1);
            *range.first_mut().ok_or(INVALID)? =
                u32::try_from(end - rest.len()).map_err(|_| INVALID)?;
            self.count += 1;
            rest = f.tail;
        }
        if rest.is_empty() {
            Ok(())
        } else {
            Err(Error::MessageTooLarge)
        }
    }

    pub(crate) fn lookup<'a>(
        &self,
        properties: &'a [u8],
        name: &[u8],
    ) -> Result<Option<&'a [u8]>, Error> {
        let (i, found) = self.locate(properties, name)?;
        if found {
            Ok(Some(self.at(properties, i)?.value))
        } else {
            Ok(None)
        }
    }

    /// # Errors
    /// Invalid properties, duplicate field names or exhausted index.
    pub fn prepare(&mut self, properties: &[u8]) -> Result<(), Error> {
        self.build(properties, publish::headers(properties)?)
    }

    /// Use the same properties passed to prepare. Binding fields must be
    /// in canonical order, including when loaded from storage.
    /// # Errors
    /// Invalid table, unsupported match mode, or inconsistent offsets.
    pub fn matches(&self, properties: &[u8], mut args: &[u8]) -> Result<bool, Error> {
        if args.len() > MAX_ARGUMENTS {
            return Err(INVALID);
        }
        publish::table(args)?;
        let mut previous = None;
        let (mut any, mut include_x) = (false, false);
        let mut ordinary = (true, false);
        let mut extensions = (true, false);
        for _ in 0..FIELDS {
            if args.is_empty() {
                break;
            }
            let f = field(args)?;
            args = f.tail;
            if previous.is_some_and(|p| p >= f.name) {
                return Err(INVALID);
            }
            previous = Some(f.name);
            if f.name == b"x-match" {
                (any, include_x) = mode(f.value)?;
                continue;
            }
            let result = if f.name.starts_with(b"x-") {
                &mut extensions
            } else {
                &mut ordinary
            };
            let (i, found) = self.locate(properties, f.name)?;
            let hit = found && (f.value == b"V" || equal(f.value, self.at(properties, i)?.value));
            result.0 &= hit;
            result.1 |= hit;
        }
        if !args.is_empty() {
            return Err(INVALID);
        }
        Ok(if any {
            ordinary.1 || (include_x && extensions.1)
        } else {
            ordinary.0 && (!include_x || extensions.0)
        })
    }
}

fn mode(value: &[u8]) -> Result<(bool, bool), Error> {
    let [b'S', rest @ ..] = value else {
        return Err(INVALID);
    };
    match publish::long(rest)?.0 {
        b"all" => Ok((false, false)),
        b"any" => Ok((true, false)),
        b"all-with-x" => Ok((false, true)),
        b"any-with-x" => Ok((true, true)),
        _ => Err(INVALID),
    }
}

pub(crate) fn integer(value: &[u8]) -> Option<i128> {
    let (&tag, bytes) = value.split_first()?;
    Some(match tag {
        b'b' => i128::from(i8::from_be_bytes(bytes.try_into().ok()?)),
        b'B' => i128::from(u8::from_be_bytes(bytes.try_into().ok()?)),
        b's' => i128::from(i16::from_be_bytes(bytes.try_into().ok()?)),
        b'u' => i128::from(u16::from_be_bytes(bytes.try_into().ok()?)),
        b'I' => i128::from(i32::from_be_bytes(bytes.try_into().ok()?)),
        b'i' => i128::from(u32::from_be_bytes(bytes.try_into().ok()?)),
        b'l' => i128::from(u64::from_be_bytes(bytes.try_into().ok()?)),
        b'L' => i128::from(i64::from_be_bytes(bytes.try_into().ok()?)),
        _ => return None,
    })
}

fn equal(a: &[u8], b: &[u8]) -> bool {
    a == b || integer(a).is_some_and(|n| integer(b) == Some(n))
}

/// Validate and sort binding arguments for idempotent bind and unbind.
/// # Errors
/// Invalid or oversized table, duplicate key, bad x-match or short output.
pub fn canonical(args: &[u8], out: &mut [u8]) -> Result<usize, Error> {
    sorted(args, out, false)
}

/// Validate all fields and retain only sorted x-prefixed exchange extensions.
/// # Errors
/// Invalid or oversized table, duplicate key or short output.
pub fn exchange_metadata(args: &[u8], out: &mut [u8]) -> Result<usize, Error> {
    sorted(args, out, true)
}

fn sorted(args: &[u8], out: &mut [u8], exchange: bool) -> Result<usize, Error> {
    if args.len() > MAX_ARGUMENTS {
        return Err(Error::MessageTooLarge);
    }
    publish::table(args)?;
    let mut index = Index::default();
    index.build(args, (0, args))?;
    let mut pos = 0;
    for i in 0..index.count {
        let f = index.at(args, i)?;
        if exchange && !f.name.starts_with(b"x-") {
            continue;
        }
        if !exchange && f.name == b"x-match" {
            mode(f.value)?;
        }
        let size = 1 + f.name.len() + f.value.len();
        let start = args.len() - f.tail.len() - size;
        out.get_mut(pos..pos + size)
            .ok_or(Error::OutputFull)?
            .copy_from_slice(args.get(start..start + size).ok_or(INVALID)?);
        pos += size;
    }
    Ok(pos)
}
