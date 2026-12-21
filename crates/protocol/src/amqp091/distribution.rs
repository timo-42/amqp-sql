//! Sender-selected distribution. Keep private keys in the assembly slot,
//! outside the property slice used for delivery, matching and persistence.
use super::{Error, headers, publish};
const INVALID: Error = Error::InvalidDistribution;
pub const EXTRA: usize = 16;

#[derive(Debug, Default)]
pub(super) struct Distribution {
    // Offset of the low length byte of each bounded longstr.
    offsets: [u32; EXTRA],
    count: usize,
    hidden: usize,
    end: usize,
    table: usize,
    visible: u32,
}

impl Distribution {
    pub(super) fn read(data: &[u8]) -> Result<Self, Error> {
        let (table, mut rest) = publish::headers(data)?;
        let mut d = Self::default();
        let mut cc = false;
        let end = table + rest.len();
        // Each top-level field consumes at least a name length and a tag.
        for _ in 0..rest.len() / 2 {
            if rest.is_empty() {
                break;
            }
            let start = end - rest.len();
            let field = headers::field(rest)?;
            rest = field.tail;
            match field.name {
                b"CC" if !cc => cc = true,
                b"BCC" if d.hidden == 0 => {
                    d.end = end - rest.len();
                    d.hidden = d.end - start;
                    d.table = table;
                    d.visible = u32::try_from(end - table - d.hidden).map_err(|_| INVALID)?;
                }
                b"CC" | b"BCC" => return Err(INVALID),
                _ => continue,
            }
            let [b'A', bytes @ ..] = field.value else {
                return Err(INVALID);
            };
            let (mut items, []) = publish::long(bytes)? else {
                return Err(INVALID);
            };
            let limit = end - rest.len();
            for _ in 0..EXTRA {
                if items.is_empty() {
                    break;
                }
                let [b'S', bytes @ ..] = items else {
                    return Err(INVALID);
                };
                let (key, tail) = publish::long(bytes)?;
                if key.len() > 255 {
                    return Err(INVALID);
                }
                *d.offsets.get_mut(d.count).ok_or(INVALID)? =
                    u32::try_from(limit - tail.len() - key.len() - 1).map_err(|_| INVALID)?;
                d.count += 1;
                items = tail;
            }
            if !items.is_empty() {
                return Err(INVALID);
            }
        }
        if !rest.is_empty() {
            return Err(INVALID);
        }
        Ok(d)
    }

    pub(super) fn hide(&mut self, data: &mut [u8]) -> Result<(), Error> {
        if self.hidden == 0 {
            return Ok(());
        }
        let prefix = data.get_mut(..self.end).ok_or(INVALID)?;
        prefix
            .get_mut(self.table - 4..self.table)
            .ok_or(INVALID)?
            .copy_from_slice(&self.visible.to_be_bytes());
        // Rotate only the header prefix. Body bytes keep their original offset.
        prefix.rotate_right(self.hidden);
        let start = self.end - self.hidden;
        for offset in self.offsets.iter_mut().take(self.count) {
            let pos = *offset as usize;
            if pos < self.end {
                *offset = u32::try_from(if pos < start {
                    pos + self.hidden
                } else {
                    pos - start
                })
                .map_err(|_| INVALID)?;
            }
        }
        Ok(())
    }

    pub(super) fn visible<'a>(&self, data: &'a [u8]) -> Option<&'a [u8]> {
        data.get(self.hidden..)
    }

    pub(super) fn keys<'a>(
        &self,
        primary: &'a [u8],
        data: &'a [u8],
    ) -> Result<impl ExactSizeIterator<Item = &'a [u8]> + Clone + use<'a>, Error> {
        let mut keys = [primary; EXTRA + 1];
        for (dst, offset) in keys
            .iter_mut()
            .skip(1)
            .zip(self.offsets.iter().take(self.count))
        {
            let (&len, tail) = data
                .get(*offset as usize..)
                .and_then(<[u8]>::split_first)
                .ok_or(INVALID)?;
            *dst = tail.get(..usize::from(len)).ok_or(INVALID)?;
        }
        Ok(keys.into_iter().take(self.count + 1))
    }
}

/// Queue-addressed AMQP 1.0 transfers use an already converted Basic block.
/// # Errors
/// Malformed arrays, too many keys or unexpected hidden recipients.
pub fn visible_keys<'a>(
    primary: &'a [u8],
    properties: &'a [u8],
) -> Result<impl ExactSizeIterator<Item = &'a [u8]> + Clone, Error> {
    let d = Distribution::read(properties)?;
    if d.hidden != 0 {
        return Err(INVALID);
    }
    d.keys(primary, properties)
}
