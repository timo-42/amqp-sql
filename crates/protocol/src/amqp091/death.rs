//! Bounded Basic metadata for an internal dead-letter publication.
mod legacy;

use super::{
    Error, distribution, headers,
    publish::{self, Publish},
};
const BAD: Error = Error::InvalidLength;
pub const HISTORY: usize = 16;

#[derive(Debug)]
pub struct Death<'a> {
    pub source: &'a [u8],
    pub reason: &'a [u8],
    pub time: u64,
    pub exchange: &'a [u8],
    pub key: &'a [u8],
    pub target: &'a [u8],
    pub override_key: Option<&'a [u8]>,
    /// Set only for messages previously forwarded by the database.
    pub trusted: bool,
}

struct Writer<'a> {
    out: &'a mut [u8],
    pos: usize,
}
impl Writer<'_> {
    fn put(&mut self, bytes: &[u8]) -> Result<(), Error> {
        let end = self.pos.checked_add(bytes.len()).ok_or(BAD)?;
        self.out
            .get_mut(self.pos..end)
            .ok_or(Error::OutputFull)?
            .copy_from_slice(bytes);
        self.pos = end;
        Ok(())
    }
    fn begin(&mut self, kind: &[u8]) -> Result<usize, Error> {
        self.put(kind)?;
        self.put(&[0; 4])?;
        Ok(self.pos)
    }
    fn end(&mut self, start: usize) -> Result<(), Error> {
        let size = u32::try_from(self.pos.checked_sub(start).ok_or(BAD)?).map_err(|_| BAD)?;
        self.out
            .get_mut(start.checked_sub(4).ok_or(BAD)?..start)
            .ok_or(BAD)?
            .copy_from_slice(&size.to_be_bytes());
        Ok(())
    }
    fn string(&mut self, key: &[u8], value: &[u8]) -> Result<(), Error> {
        self.put(&[u8::try_from(key.len()).map_err(|_| BAD)?])?;
        self.put(key)?;
        self.text(value)
    }
    fn text(&mut self, value: &[u8]) -> Result<(), Error> {
        let start = self.begin(b"S")?;
        self.put(value)?;
        self.end(start)
    }
}

fn string(value: &[u8]) -> Result<&[u8], Error> {
    let [b'S', rest @ ..] = value else {
        return Err(BAD);
    };
    let (s, []) = publish::long(rest)? else {
        return Err(BAD);
    };
    Ok(s)
}

fn valid_reason(reason: &[u8]) -> bool {
    matches!(
        reason,
        b"expired" | b"rejected" | b"delivery_limit" | b"maxlen"
    )
}

impl Death<'_> {
    fn entry(
        &self,
        w: &mut Writer<'_>,
        props: &[u8],
        ttl: Option<&[u8]>,
        count: i64,
    ) -> Result<(), Error> {
        let start = w.begin(b"F")?;
        w.string(b"queue", self.source)?;
        w.string(b"reason", self.reason)?;
        w.put(b"\x05countL")?;
        w.put(&count.to_be_bytes())?;
        w.put(b"\x09last-timeT")?;
        w.put(&self.time.to_be_bytes())?;
        w.put(b"\x04timeT")?;
        w.put(&self.time.to_be_bytes())?;
        w.string(b"exchange", self.exchange)?;
        let keys = w.begin(b"\x0crouting-keysA")?;
        for key in distribution::visible_keys(self.key, props)? {
            w.text(key)?;
        }
        w.end(keys)?;
        if let Some(value) = ttl {
            w.string(b"original-expiration", value)?;
        }
        w.end(start)
    }

    fn history(
        &self,
        w: &mut Writer<'_>,
        props: &[u8],
        ttl: Option<&[u8]>,
        mut old: &[u8],
    ) -> Result<(), Error> {
        let start = w.begin(b"\x07x-deathA")?;
        if !self.trusted && !old.is_empty() {
            legacy::write(self, w, props, ttl, old)?;
            return w.end(start);
        }
        let mut previous = [&[][..]; HISTORY];
        let mut found = false;
        for slot in &mut previous {
            if old.is_empty() {
                break;
            }
            let [b'F', rest @ ..] = old else {
                return Err(BAD);
            };
            let (entry, tail) = publish::long(rest)?;
            let raw = old.get(..old.len() - tail.len()).ok_or(BAD)?;
            old = tail;
            let queue = headers::field(entry)?;
            let reason = headers::field(queue.tail)?;
            let count = headers::field(reason.tail)?;
            if queue.name != b"queue" || reason.name != b"reason" || count.name != b"count" {
                return Err(BAD);
            }
            if string(queue.value)? == self.source && string(reason.value)? == self.reason {
                if found {
                    return Err(BAD);
                }
                found = true;
                let [b'L', bytes @ ..] = count.value else {
                    return Err(BAD);
                };
                let n = i64::from_be_bytes(bytes.try_into().map_err(|_| BAD)?);
                if n <= 0 {
                    return Err(BAD);
                }
                let last = headers::field(count.tail)?;
                if last.name == b"exchange" {
                    // Older clients may omit both timestamps. The first
                    // broker-observed repeat can now supply them.
                    self.entry(w, props, ttl, n.saturating_add(1))?;
                    continue;
                }
                let prefix = raw.len().checked_sub(count.tail.len() + 8).ok_or(BAD)?;
                w.put(raw.get(..prefix).ok_or(BAD)?)?;
                w.put(&n.saturating_add(1).to_be_bytes())?;
                if last.name != b"last-time" || last.value.first() != Some(&b'T') {
                    return Err(BAD);
                }
                w.put(b"\x09last-timeT")?;
                w.put(&self.time.to_be_bytes())?;
                w.put(last.tail)?;
            } else {
                *slot = raw;
            }
        }
        if !old.is_empty() {
            return Err(BAD);
        }
        if !found {
            self.entry(w, props, ttl, 1)?;
        }
        for raw in previous
            .into_iter()
            .filter(|v| !v.is_empty())
            .take(HISTORY - 1)
        {
            w.put(raw)?;
        }
        w.end(start)
    }

    fn table(
        &self,
        w: &mut Writer<'_>,
        props: &[u8],
        mut table: &[u8],
        ttl: Option<&[u8]>,
    ) -> Result<(), Error> {
        let start = w.begin(b"")?;
        let mut old = &[][..];
        let mut seen = false;
        let added = if self.trusted { 4usize } else { 7usize };
        let mut kept = 0usize;
        for _ in 0..table.len() / 2 {
            if table.is_empty() {
                break;
            }
            let f = headers::field(table)?;
            let raw = table.get(..table.len() - f.tail.len()).ok_or(BAD)?;
            table = f.tail;
            match f.name {
                b"x-death" => {
                    if seen && !self.trusted {
                        old = &[];
                        continue;
                    }
                    seen = true;
                    if let [b'A', rest @ ..] = f.value {
                        let (v, []) = publish::long(rest)? else {
                            return Err(BAD);
                        };
                        old = v;
                    } else if self.trusted {
                        return Err(BAD);
                    }
                }
                b"x-opt-deaths" | b"BCC" | b"x-delivery-count" | b"x-acquired-count" => {}
                b"CC" if self.override_key.is_some() => {}
                k if k.starts_with(b"x-last-death-")
                    || (!self.trusted && k.starts_with(b"x-first-death-")) => {}
                _ => {
                    kept += 1;
                    if kept + added > 256 {
                        return Err(Error::MessageTooLarge);
                    }
                    w.put(raw)?;
                }
            }
        }
        if !table.is_empty() {
            return Err(BAD);
        }
        if !self.trusted {
            w.string(b"x-first-death-queue", self.source)?;
            w.string(b"x-first-death-reason", self.reason)?;
            w.string(b"x-first-death-exchange", self.exchange)?;
        }
        w.string(b"x-last-death-queue", self.source)?;
        w.string(b"x-last-death-reason", self.reason)?;
        w.string(b"x-last-death-exchange", self.exchange)?;
        self.history(w, props, ttl, old)?;
        w.end(start)
    }

    /// Write new properties into the shared slot. The database retains the body.
    /// # Errors
    /// Malformed properties, invalid routing metadata or insufficient capacity.
    pub fn prepare(&self, props: &[u8], out: &mut [u8]) -> Result<Publish, Error> {
        for name in [self.source, self.exchange, self.target] {
            if name.len() > 255 || name.contains(&0) || core::str::from_utf8(name).is_err() {
                return Err(BAD);
            }
        }
        if self.source.is_empty() || self.key.len() > 255 || !valid_reason(self.reason) {
            return Err(BAD);
        }
        let (_, table) = publish::headers(props)?;
        let (flags, mut rest) = props.split_first_chunk::<2>().ok_or(BAD)?;
        let mut w = Writer { out, pos: 0 };
        w.put(&[(flags[0] | 32) & !1, flags[1]])?;
        for mask in [128, 64] {
            if flags[0] & mask != 0 {
                let next = publish::short(rest)?;
                w.put(rest.get(..rest.len() - next.len()).ok_or(BAD)?)?;
                rest = next;
            }
        }
        if flags[0] & 32 != 0 {
            rest = publish::long(rest)?.1;
        }
        let mut tail = rest
            .get((flags[0] & 0x18).count_ones() as usize..)
            .ok_or(BAD)?;
        for mask in [4, 2] {
            if flags[0] & mask != 0 {
                tail = publish::short(tail)?;
            }
        }
        let prefix = rest.get(..rest.len() - tail.len()).ok_or(BAD)?;
        let mut ttl = None;
        if flags[0] & 1 != 0 {
            let (&n, bytes) = tail.split_first().ok_or(BAD)?;
            let (value, next) = bytes.split_at_checked(usize::from(n)).ok_or(BAD)?;
            ttl = Some(value);
            tail = next;
        }
        self.table(&mut w, props, table, ttl)?;
        w.put(prefix)?;
        w.put(tail)?;
        let mut p = Publish::converted(
            self.target,
            self.override_key.unwrap_or(self.key),
            0,
            None,
            w.out.get(..w.pos).ok_or(BAD)?,
            w.pos,
        )?;
        p.exchange_id = None;
        Ok(p)
    }
}
