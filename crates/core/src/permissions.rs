//! Validated, byte-class DFAs compiled by the offline account CLI.
pub const MAX_TOPICS: usize = 16;
pub const MAX_TOPICS_BYTES: usize = 16384;
pub const MAX_PROGRAM: usize = 4096;
pub const MAX_POLICY: usize = 3 * (2 + MAX_PROGRAM);
pub const ALL: &[u8] = &[0, 1, 1, 0, 1, 1, 0, 1, 1];
pub const ACCEPT: u8 = 255;

#[derive(Debug, Clone, Copy)]
pub enum Right {
    Configure,
    Write,
    Read,
}

#[derive(Debug, Clone)]
pub struct Permissions {
    data: [u8; MAX_POLICY],
    ends: [usize; 3],
    topics: [u8; MAX_TOPICS_BYTES],
    offsets: [[usize; 4]; MAX_TOPICS],
    count: usize,
}

impl Permissions {
    pub const FULL: Self = Self {
        data: [0; MAX_POLICY],
        ends: [0; 3],
        topics: [0; MAX_TOPICS_BYTES],
        offsets: [[0; 4]; MAX_TOPICS],
        count: 0,
    };
    /// Atomically validate the resource and routing-key programs for one grant.
    pub fn load_grant(&mut self, resources: &[u8], topics: &[u8]) -> Option<()> {
        if topics.len() > MAX_TOPICS_BYTES {
            return None;
        }
        let (size, mut tail) = topics.split_first_chunk::<2>()?;
        let count = usize::from(u16::from_be_bytes(*size));
        let mut offsets = [[0; 4]; MAX_TOPICS];
        let mut previous = &[][..];
        for entry in offsets.get_mut(..count)? {
            let start = topics.len() - tail.len();
            let (name, rest) = field(tail)?;
            if name <= previous
                || name.len() > 255
                || name.contains(&0)
                || core::str::from_utf8(name).is_err()
            {
                return None;
            }
            previous = name;
            let (write, rest) = field(rest)?;
            let (read, rest) = field(rest)?;
            validate(write)?;
            validate(read)?;
            tail = rest;
            let end = topics.len() - tail.len();
            *entry = [start + 2, start + 2 + name.len(), end - read.len(), end];
        }
        if !tail.is_empty() {
            return None;
        }
        self.load(resources)?;
        self.topics.get_mut(..topics.len())?.copy_from_slice(topics);
        self.offsets = offsets;
        self.count = count;
        Some(())
    }

    #[must_use]
    pub const fn has_topics(&self) -> bool {
        self.count != 0
    }

    /// Check the exact source exchange and every primary or distribution key.
    /// # Errors
    /// Returns 403 on a denied key.
    pub fn topic<'a>(
        &self,
        right: Right,
        exchange: &[u8],
        keys: impl ExactSizeIterator<Item = &'a [u8]>,
    ) -> Result<(), u16> {
        if self.count == 0 {
            return Ok(());
        }
        if exchange.len() > 255 || !(1..=17).contains(&keys.len()) {
            return Err(403);
        }
        for &[start, end, read, last] in self.offsets.iter().take(self.count) {
            if self.topics.get(start..end) != Some(exchange) {
                continue;
            }
            let table = match right {
                Right::Write => self.topics.get(end + 2..read - 2),
                Right::Read => self.topics.get(read..last),
                Right::Configure => None,
            }
            .ok_or(403u16)?;
            let expected = keys.len();
            let mut seen = 0;
            for key in keys.take(18) {
                if key.len() > 255 || run(table, key) != Some(true) {
                    return Err(403);
                }
                seen += 1;
            }
            return if seen == expected { Ok(()) } else { Err(403) };
        }
        Ok(())
    }
    /// Replace the policy only after validating every transition.
    pub fn load(&mut self, bytes: &[u8]) -> Option<()> {
        let mut rest = bytes;
        let mut ends = [0; 3];
        for end in &mut ends {
            let (n, tail) = rest.split_first_chunk::<2>()?;
            let (table, left) = tail.split_at_checked(usize::from(u16::from_be_bytes(*n)))?;
            validate(table)?;
            rest = left;
            *end = bytes.len() - rest.len();
        }
        if !rest.is_empty() {
            return None;
        }
        self.data.get_mut(..bytes.len())?.copy_from_slice(bytes);
        self.ends = ends;
        self.count = 0;
        Some(())
    }
    #[must_use]
    pub fn allows(&self, right: Right, name: &[u8]) -> bool {
        let [a, b, c] = self.ends;
        if c == 0 {
            return true;
        }
        let (start, end) = match right {
            Right::Configure => (0, a),
            Right::Write => (a, b),
            Right::Read => (b, c),
        };
        name.len() <= 255
            && self
                .data
                .get(start + 2..end)
                .is_some_and(|t| run(t, name) == Some(true))
    }
    /// # Errors
    /// Returns AMQP `ACCESS_REFUSED` if the name does not match.
    pub fn require(&self, right: Right, name: &[u8]) -> Result<(), u16> {
        if self.allows(right, name) {
            Ok(())
        } else {
            Err(403)
        }
    }
    /// The unnamed exchange has a stable permission name.
    #[must_use]
    pub fn exchange(name: &[u8]) -> &[u8] {
        if name.is_empty() {
            b"amq.default"
        } else {
            name
        }
    }
}

fn field(data: &[u8]) -> Option<(&[u8], &[u8])> {
    let (n, tail) = data.split_first_chunk::<2>()?;
    tail.split_at_checked(usize::from(u16::from_be_bytes(*n)))
}

// Tag 0/1 is a constant. Tag 2 has a class count, a 256-byte map and
// one row per state. Each row begins with its end-of-input result.
fn validate(t: &[u8]) -> Option<()> {
    if matches!(t, [0 | 1]) {
        return Some(());
    }
    if t.len() > MAX_PROGRAM {
        return None;
    }
    let [2, n, rest @ ..] = t else { return None };
    let (classes, rows) = rest.split_first_chunk::<256>()?;
    let stride = usize::from(*n) + 1;
    let states = rows.len() / stride;
    if !(1..=255).contains(&states)
        || !rows.len().is_multiple_of(stride)
        || classes.iter().any(|c| c >= n)
    {
        return None;
    }
    for row in rows.chunks_exact(stride) {
        let (eoi, next) = row.split_first()?;
        if *eoi > 1
            || next
                .iter()
                .any(|&s| s != ACCEPT && usize::from(s) >= states)
        {
            return None;
        }
    }
    Some(())
}
fn run(t: &[u8], name: &[u8]) -> Option<bool> {
    if let [v] = t {
        return Some(*v == 1);
    }
    let [2, n, rest @ ..] = t else { return None };
    let (classes, rows) = rest.split_first_chunk::<256>()?;
    let stride = usize::from(*n) + 1;
    let mut offset = 0;
    for &byte in name {
        let col = usize::from(*classes.get(usize::from(byte))?);
        let state = *rows.get(offset + 1 + col)?;
        if state == ACCEPT {
            return Some(true);
        }
        offset = usize::from(state) * stride;
    }
    Some(*rows.get(offset)? == 1)
}
