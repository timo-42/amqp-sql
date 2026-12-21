//! `PostgreSQL` protocol 3.0. All buffers are provided by the caller.
//! A single query or a batch ends with Sync, which commits the implicit
//! transaction. A `DataRow` or `CommandComplete` alone never means success.

mod modulus;
pub use modulus::modulus_target;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Capacity,
    Invalid,
}

struct Writer<'a> {
    out: &'a mut [u8],
    pos: usize,
}
impl Writer<'_> {
    fn put(&mut self, bytes: &[u8]) -> Result<(), Error> {
        let end = self.pos.checked_add(bytes.len()).ok_or(Error::Capacity)?;
        self.out
            .get_mut(self.pos..end)
            .ok_or(Error::Capacity)?
            .copy_from_slice(bytes);
        self.pos = end;
        Ok(())
    }
    fn string(&mut self, bytes: &[u8]) -> Result<(), Error> {
        if bytes.contains(&0) {
            return Err(Error::Invalid);
        }
        self.put(bytes)?;
        self.put(&[0])
    }
    fn start(&mut self, tag: u8) -> Result<usize, Error> {
        if tag != 0 {
            self.put(&[tag])?;
        }
        let start = self.pos;
        self.put(&[0; 4])?;
        Ok(start)
    }
    fn finish(&mut self, start: usize) -> Result<(), Error> {
        let size = self.pos.checked_sub(start).ok_or(Error::Invalid)?;
        let bytes = i32::try_from(size)
            .map_err(|_| Error::Capacity)?
            .to_be_bytes();
        *self
            .out
            .get_mut(start..)
            .and_then(<[u8]>::first_chunk_mut::<4>)
            .ok_or(Error::Capacity)? = bytes;
        Ok(())
    }
}

/// # Errors
/// Invalid startup string or insufficient space.
pub fn startup(user: &[u8], database: &[u8], out: &mut [u8]) -> Result<usize, Error> {
    let mut w = Writer { out, pos: 0 };
    let mark = w.start(0)?;
    w.put(&[0, 3, 0, 0])?;
    w.put(b"user\0")?;
    w.string(user)?;
    w.put(b"database\0")?;
    w.string(database)?;
    w.put(b"application_name\0amqp-sql\0client_encoding\0UTF8\0options\0-c statement_timeout=5000 -c lock_timeout=500 -c idle_in_transaction_session_timeout=5000 -c search_path=pg_catalog\0\0")?;
    w.finish(mark)?;
    Ok(w.pos)
}

/// Encode an unnamed Parse/Bind/Execute/Sync. The statement is static.
/// Every argument is a length-prefixed binary value, never SQL text.
/// # Errors
/// Invalid statement, parameter count, length or insufficient output.
pub fn query(statement: &'static str, params: &[&[u8]], out: &mut [u8]) -> Result<usize, Error> {
    let mut w = Writer { out, pos: 0 };
    parse_statement(&mut w, statement)?;
    bind_execute(w, params)
}

/// Encode fresh parameters for a previously parsed, validated statement.
/// The returned range starts at Bind after space for both a replacement
/// Parse and the initial response. A zero start denotes a complete query
/// when the extra response space would exceed the caller's buffer.
/// # Errors
/// Invalid parameters or insufficient space even for a complete query.
pub fn repeated_query(
    statement: &'static str,
    params: &[&[u8]],
    response_space: usize,
    out: &mut [u8],
) -> Result<core::ops::Range<usize>, Error> {
    let parse = statement.len().checked_add(9).ok_or(Error::Capacity)?;
    let start = response_space.max(parse);
    if let Some(suffix) = out.get_mut(start..) {
        match rebind(params, suffix) {
            Ok(n) => return Ok(start..start + n),
            Err(Error::Capacity) => {}
            Err(e) => return Err(e),
        }
    }
    query(statement, params, out).map(|n| 0..n)
}

/// Prepend an unnamed Parse immediately before a retained Bind packet.
/// Returns the start offset within the supplied prefix.
/// # Errors
/// Invalid statement or insufficient prefix space.
pub fn prepend_parse(statement: &'static str, prefix: &mut [u8]) -> Result<usize, Error> {
    // Tag, length, unnamed destination, SQL terminator and zero type count.
    let pos = prefix
        .len()
        .checked_sub(9)
        .and_then(|n| n.checked_sub(statement.len()))
        .ok_or(Error::Capacity)?;
    parse_statement(&mut Writer { out: prefix, pos }, statement)?;
    Ok(pos)
}

#[inline]
fn parse_statement(w: &mut Writer<'_>, statement: &'static str) -> Result<(), Error> {
    let parse = w.start(b'P')?;
    w.put(&[0])?;
    w.string(statement.as_bytes())?;
    w.put(&[0, 0])?;
    w.finish(parse)
}

/// Bind fresh binary values to the session's last unnamed Parse and execute
/// with its own Sync. Start the response decoder at [`Response::Bind`].
/// # Errors
/// Invalid parameter count, length or insufficient output.
pub fn rebind(params: &[&[u8]], out: &mut [u8]) -> Result<usize, Error> {
    bind_execute(Writer { out, pos: 0 }, params)
}

#[inline]
fn bind_execute(mut w: Writer<'_>, params: &[&[u8]]) -> Result<usize, Error> {
    let bind = w.start(b'B')?;
    w.put(&[0, 0, 0, 1, 0, 1])?;
    w.put(
        &i16::try_from(params.len())
            .map_err(|_| Error::Capacity)?
            .to_be_bytes(),
    )?;
    for param in params {
        w.put(
            &i32::try_from(param.len())
                .map_err(|_| Error::Capacity)?
                .to_be_bytes(),
        )?;
        w.put(param)?;
    }
    w.put(&[0, 1, 0, 1])?;
    w.finish(bind)?;
    w.put(b"E\0\0\0\x09\0\0\0\0\0S\0\0\0\x04")?;
    Ok(w.pos)
}

/// # Errors
/// Invalid packet size, including lengths above the receive slot.
pub fn packet_size(header: &[u8], capacity: usize) -> Result<usize, Error> {
    let [_, a, b, c, d] = *header.first_chunk::<5>().ok_or(Error::Invalid)?;
    let size = usize::try_from(i32::from_be_bytes([a, b, c, d])).map_err(|_| Error::Invalid)?;
    if size < 4 || size >= capacity {
        return Err(Error::Capacity);
    }
    Ok(size + 1)
}

/// Decode exactly N non-null binary result fields.
/// # Errors
/// Unexpected count, nulls, invalid lengths or trailing data.
pub fn fields<const N: usize>(data: &[u8]) -> Result<[&[u8]; N], Error> {
    let (count, mut rest) = data.split_first_chunk::<2>().ok_or(Error::Invalid)?;
    if usize::from(u16::from_be_bytes(*count)) != N {
        return Err(Error::Invalid);
    }
    let mut result = [&[][..]; N];
    for field in &mut result {
        let (size, bytes) = rest.split_first_chunk::<4>().ok_or(Error::Invalid)?;
        let n = usize::try_from(i32::from_be_bytes(*size)).map_err(|_| Error::Invalid)?;
        (*field, rest) = bytes.split_at_checked(n).ok_or(Error::Invalid)?;
    }
    if !rest.is_empty() {
        return Err(Error::Invalid);
    }
    Ok(result)
}

/// One bounded storage observation from a single `PostgreSQL` snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageSample {
    pub storage: [u64; 7],
    pub durable: Option<[u64; 3]>,
}

/// Decode ten nonnegative int8 columns. An extra source is a truncation
/// sentinel when another broker uses a larger registration budget.
/// # Errors
/// Malformed row, inconsistent totals or exceeded query bounds.
pub fn storage_sample(data: &[u8], queues: u32, sources: u32) -> Result<StorageSample, Error> {
    let mut row = [0; 10];
    for (dst, field) in row.iter_mut().zip(fields::<10>(data)?) {
        let n = i64::from_be_bytes(field.try_into().map_err(|_| Error::Invalid)?);
        *dst = u64::try_from(n).map_err(|_| Error::Invalid)?;
    }
    let [
        total,
        ready,
        leased,
        age,
        dead,
        pending,
        oldest,
        count,
        parked,
        bytes,
    ] = row;
    let limit = u64::from(sources);
    if total > u64::from(queues)
        || count > limit + 1
        || parked > count * crate::amqp10::Link::MAX_UNSETTLED as u64
        || (parked == 0 && bytes != 0)
    {
        return Err(Error::Invalid);
    }
    Ok(StorageSample {
        storage: [total, ready, leased, age, dead, pending, oldest],
        durable: (count <= limit).then_some([count, parked, bytes]),
    })
}

/// Decode a full `PostgreSQL` transaction identifier from a target lease.
/// # Errors
/// Wrong binary width or a reserved identifier.
fn target_generation(xid: &[u8]) -> Result<u64, Error> {
    let generation = u64::from_be_bytes(xid.try_into().map_err(|_| Error::Invalid)?);
    if generation < 3 {
        return Err(Error::Invalid);
    }
    Ok(generation)
}

/// Read an exchange snapshot with a lease generation only for a guarded root.
/// # Errors
/// Invalid row width, missing columns or invalid acquisition transaction ID.
pub fn target_snapshot(data: &[u8], guarded: bool) -> Result<([&[u8]; 6], Option<u64>), Error> {
    if guarded {
        let [id, revision, kind, internal, alternate, rows, xid] = fields(data)?;
        Ok((
            [id, revision, kind, internal, alternate, rows],
            Some(target_generation(xid)?),
        ))
    } else {
        Ok((fields(data)?, None))
    }
}

/// Validate a default-exchange transaction lookup before retaining the
/// binary bigint array for discharge. A durable publisher also returns
/// its acquisition xid8 and must include the pinned queue in the result.
/// # Errors
/// Invalid row, array, queue order, identity or lease generation.
pub fn transaction_targets(
    data: &[u8],
    pinned: Option<i64>,
) -> Result<(&[u8], bool, Option<u64>), Error> {
    let (targets, direct, generation) = if pinned.is_some() {
        let [targets, direct, xid] = fields(data)?;
        let generation = target_generation(xid)?;
        (targets, direct, Some(generation))
    } else {
        let [targets, direct] = fields(data)?;
        (targets, direct, None)
    };
    if !matches!(direct, [0 | 1]) {
        return Err(Error::Invalid);
    }
    let (header, rest) = targets.split_first_chunk::<12>().ok_or(Error::Invalid)?;
    let mut found = pinned.is_none();
    match header {
        [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 20] if rest.is_empty() => {}
        [0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 20] => {
            let (shape, items) = rest.split_first_chunk::<8>().ok_or(Error::Invalid)?;
            let [0, 0, 0, count, 0, 0, 0, 1] = *shape else {
                return Err(Error::Invalid);
            };
            let n = usize::from(count);
            if !(1..=1 + crate::amqp091::distribution::EXTRA).contains(&n) || items.len() != n * 12
            {
                return Err(Error::Invalid);
            }
            let mut last = 0;
            for entry in items.chunks_exact(12) {
                let bytes = entry.strip_prefix(&[0, 0, 0, 8]).ok_or(Error::Invalid)?;
                let id = i64::from_be_bytes(bytes.try_into().map_err(|_| Error::Invalid)?);
                if id <= last {
                    return Err(Error::Invalid);
                }
                found |= Some(id) == pinned;
                last = id;
            }
        }
        _ => return Err(Error::Invalid),
    }
    if !found {
        return Err(Error::Invalid);
    }
    Ok((targets, direct == [1], generation))
}

pub type AccountRow<'a> = (u32, [u8; 16], [u8; 32], i64, &'a [u8], &'a [u8]);

/// Decode a password lookup row. Zero denotes the missing-account row.
/// # Errors
/// Invalid account number, lengths, nulls or extra data.
pub fn account(body: &[u8]) -> Result<AccountRow<'_>, Error> {
    let [id, salt, verifier, revision, policy, topics] = fields(body)?;
    if !(2..=16384).contains(&topics.len()) || (id == [0; 8] && topics != [0, 0]) {
        return Err(Error::Invalid);
    }
    if policy.len() < 9 || (id == [0; 8] && policy != [0, 1, 1, 0, 1, 1, 0, 1, 1]) {
        return Err(Error::Invalid);
    }
    let revision = i64::from_be_bytes(revision.try_into().map_err(|_| Error::Invalid)?);
    let id = i64::from_be_bytes(id.try_into().map_err(|_| Error::Invalid)?);
    let id = u32::try_from(id).map_err(|_| Error::Invalid)?;
    if revision < 0 || (id == 0) != (revision == 0) {
        return Err(Error::Invalid);
    }
    if id == 0 && (salt != [0; 16] || verifier != [0; 32]) {
        return Err(Error::Invalid);
    }
    Ok((
        id,
        salt.try_into().map_err(|_| Error::Invalid)?,
        verifier.try_into().map_err(|_| Error::Invalid)?,
        revision,
        policy,
        topics,
    ))
}

/// Positive bits of a signed bigint are used in result order.
pub const GRANT_WIDTH: u32 = i64::BITS - 1;
pub const GRANT_BATCH: usize = GRANT_WIDTH as usize;

/// Encode the broker ID and an int8 array of connection tokens and grant
/// revisions. Tokens preserve all generation bits, including the sign bit.
/// # Errors
/// Invalid count, non-positive owner or revisions, or insufficient output.
pub fn grant_query(owner: i64, revisions: &[(u64, i64)], out: &mut [u8]) -> Result<usize, Error> {
    if owner <= 0 || revisions.is_empty() || revisions.len() > GRANT_BATCH {
        return Err(Error::Invalid);
    }
    let mut array = [0; 20 + 24 * GRANT_BATCH];
    let mut w = Writer {
        out: &mut array,
        pos: 0,
    };
    for field in [
        1i32,
        0,
        20,
        i32::try_from(revisions.len() * 2).map_err(|_| Error::Invalid)?,
        1,
    ] {
        w.put(&field.to_be_bytes())?;
    }
    for &(token, revision) in revisions {
        if revision <= 0 {
            return Err(Error::Invalid);
        }
        w.put(&8i32.to_be_bytes())?;
        w.put(&token.to_be_bytes())?;
        w.put(&8i32.to_be_bytes())?;
        w.put(&revision.to_be_bytes())?;
    }
    let bytes = w.out.get(..w.pos).ok_or(Error::Invalid)?;
    query(
        "SELECT amqp.review_connections($2::bigint,$1::bigint[])",
        &[bytes, &owner.to_be_bytes()],
        out,
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Response {
    Parse,
    Bind,
    Rows,
    Complete,
    DoneCommand,
    Failed,
    Done,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Event<'a> {
    More,
    Row(&'a [u8]),
    Committed,
    Aborted,
}

impl Response {
    /// A batch expects one row per query. The caller decrements the number
    /// of pending rows only after validating the entire row.
    /// # Errors
    /// Rejects premature Sync responses and extra queries.
    pub fn accept_batch<'a>(
        &mut self,
        packet: &'a [u8],
        pending: usize,
    ) -> Result<Event<'a>, Error> {
        if pending > MAX_BATCH {
            return Err(Error::Capacity);
        }
        if *self == Self::DoneCommand && pending > 0 {
            *self = Self::Parse;
        }
        self.accept(packet)
    }

    /// Consume one complete backend packet. A late `ErrorResponse` overrides
    /// any provisional row, including errors raised by deferred triggers.
    /// # Errors
    /// Any framing or ordering violation invalidates this database session.
    pub fn accept<'a>(&mut self, packet: &'a [u8]) -> Result<Event<'a>, Error> {
        if packet_size(packet, packet.len())? != packet.len() || *self == Self::Done {
            return Err(Error::Invalid);
        }
        let (&[tag, ..], body) = packet.split_first_chunk::<5>().ok_or(Error::Invalid)?;
        match (*self, tag, body) {
            (_, b'E', _) => *self = Self::Failed,
            (_, b'N' | b'S', _) => {}
            (Self::Parse, b'1', []) => *self = Self::Bind,
            (Self::Bind, b'2', []) => *self = Self::Rows,
            (Self::Rows, b'D', _) => {
                *self = Self::Complete;
                return Ok(Event::Row(body));
            }
            (Self::Complete, b'C', b"SELECT 1\0") => *self = Self::DoneCommand,
            (Self::DoneCommand, b'Z', b"I") => {
                *self = Self::Done;
                return Ok(Event::Committed);
            }
            (Self::Failed, b'Z', b"I") => {
                *self = Self::Done;
                return Ok(Event::Aborted);
            }
            _ => return Err(Error::Invalid),
        }
        Ok(Event::More)
    }
}

/// Incrementally select queue ids from sorted (int8send queue, int2send
/// length, binding key) records. The same row and output must be used for
/// every call until completion. Discard both on error.
#[derive(Default, Debug)]
pub struct Targets {
    consumed: usize,
    written: usize,
    seen: u32,
    count: i32,
    previous: i64,
    selected: i64,
    extra_keys: usize,
}
impl Targets {
    /// Returns the binary bigint[] length on completion. Process at most
    /// eight bindings before yielding to the other sockets.
    /// # Errors
    /// Rejects invalid ids, ordering, lengths and exhausted capacity.
    pub fn step(
        &mut self,
        input: &[u8],
        limit: u32,
        out: &mut [u8],
        mut matches: impl FnMut(&[u8]) -> bool,
    ) -> Result<Option<usize>, Error> {
        self.scan(
            input,
            limit,
            out,
            255,
            |key| Ok(matches(key)),
            |_| Err(Error::Invalid),
        )
    }

    fn scan(
        &mut self,
        input: &[u8],
        limit: u32,
        out: &mut [u8],
        max: usize,
        mut matches: impl FnMut(&[u8]) -> Result<bool, Error>,
        mut link: impl FnMut(i64) -> Result<(), Error>,
    ) -> Result<Option<usize>, Error> {
        let mut rows = input.get(self.consumed..).ok_or(Error::Invalid)?;
        let mut w = Writer {
            out,
            pos: self.written,
        };
        if self.written == 0 {
            // One dimension, no nulls, int8 OID 20, count filled below, lower bound 1.
            for field in [1i32, 0, 20, 0, 1] {
                w.put(&field.to_be_bytes())?;
            }
        }
        // Yield sooner when a topic predicate needs several matches.
        let budget = (8 / self.extra_keys.saturating_add(1)).max(1);
        for _ in 0..budget {
            if rows.is_empty() {
                break;
            }
            if self.seen >= limit {
                return Err(Error::Capacity);
            }
            self.seen += 1;
            let (id, rest) = rows.split_first_chunk::<8>().ok_or(Error::Invalid)?;
            let queue = i64::from_be_bytes(*id);
            let (length, rest) = rest.split_first_chunk::<2>().ok_or(Error::Invalid)?;
            let n = usize::from(u16::from_be_bytes(*length));
            if queue == 0 || queue == i64::MIN || queue < self.previous || n > max {
                return Err(Error::Invalid);
            }
            let (key, tail) = rest.split_at_checked(n).ok_or(Error::Invalid)?;
            rows = tail;
            self.previous = queue;
            if queue != self.selected && matches(key)? {
                if queue < 0 {
                    link(queue.checked_neg().ok_or(Error::Invalid)?)?;
                } else {
                    w.put(&8i32.to_be_bytes())?;
                    w.put(id)?;
                    self.count = self.count.checked_add(1).ok_or(Error::Capacity)?;
                }
                self.selected = queue;
            }
        }
        self.written = w.pos;
        self.consumed = input.len() - rows.len();
        if !rows.is_empty() {
            return Ok(None);
        }
        w.out
            .get_mut(12..16)
            .ok_or(Error::Capacity)?
            .copy_from_slice(&self.count.to_be_bytes());
        Ok(Some(w.pos))
    }
}

/// A publish visits one exchange per snapshot query. Its FIFO is also the
/// visited set and the binary bigint[] of (id, revision) pairs sent at commit.
#[derive(Default, Debug)]
pub struct Graph {
    targets: Targets,
    alternate: i64,
    current: usize,
    end: usize,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Progress {
    More,
    Lookup(i64),
    Done { queues: usize, versions: usize },
}

fn enqueue(fifo: &mut [u8], end: &mut usize, id: i64) -> Result<(), Error> {
    let used = fifo.get(20..*end).ok_or(Error::Capacity)?;
    let bytes = id.to_be_bytes();
    if used.chunks_exact(24).any(|p| p.get(4..12) == Some(&bytes)) {
        return Ok(());
    }
    let mut w = Writer {
        out: fifo,
        pos: *end,
    };
    w.put(&8i32.to_be_bytes())?;
    w.put(&bytes)?;
    w.put(&8i32.to_be_bytes())?;
    w.put(&0i64.to_be_bytes())?;
    *end = w.pos;
    Ok(())
}

impl Graph {
    /// Set the fallback for this snapshot (zero means absent or unresolved).
    /// # Errors
    /// Negative identities and inconsistent continuations are invalid.
    pub fn alternate(&mut self, id: i64) -> Result<(), Error> {
        if id < 0 || (self.targets.consumed != 0 && id != self.alternate) {
            return Err(Error::Invalid);
        }
        self.alternate = id;
        Ok(())
    }

    /// Scale the next scan to the number of candidate keys per predicate.
    pub fn key_count(&mut self, count: usize) {
        self.targets.extra_keys = count.saturating_sub(1);
    }

    /// Each row contains signed destination ids (negative for exchanges),
    /// two-byte lengths and short binding keys, sorted by signed id.
    /// Keep both scratch slices unchanged between calls. Repeat the same
    /// snapshot on More. On Lookup supply the requested exchange next.
    /// # Errors
    /// Invalid snapshots or capacity exhaustion invalidate both outputs.
    pub fn step(
        &mut self,
        source: (i64, i64),
        rows: &[u8],
        limit: u32,
        queues: &mut [u8],
        fifo: &mut [u8],
        mut matches: impl FnMut(&[u8]) -> bool,
    ) -> Result<Progress, Error> {
        self.try_step(source, rows, limit, queues, fifo, |key| {
            if key.len() > 255 {
                return Err(Error::Invalid);
            }
            Ok(matches(key))
        })
    }

    /// Like step, with a fallible matcher for typed header predicates.
    /// # Errors
    /// Malformed rows or a failed predicate invalidate the complete snapshot.
    pub fn try_step(
        &mut self,
        source: (i64, i64),
        rows: &[u8],
        limit: u32,
        queues: &mut [u8],
        fifo: &mut [u8],
        matches: impl FnMut(&[u8]) -> Result<bool, Error>,
    ) -> Result<Progress, Error> {
        let (id, revision) = source;
        if id <= 0 || revision <= 0 {
            return Err(Error::Invalid);
        }
        if self.end == 0 {
            let mut w = Writer { out: fifo, pos: 0 };
            for field in [1i32, 0, 20, 0, 1] {
                w.put(&field.to_be_bytes())?;
            }
            self.current = w.pos;
            self.end = w.pos;
            enqueue(fifo, &mut self.end, id)?;
            self.targets.previous = i64::MIN;
        }
        let pair = fifo
            .get_mut(self.current..)
            .and_then(|b| b.first_chunk_mut::<24>())
            .ok_or(Error::Capacity)?;
        if pair.get(4..12) != Some(&id.to_be_bytes()[..]) {
            return Err(Error::Invalid);
        }
        let version = pair.get_mut(16..).ok_or(Error::Invalid)?;
        if self.targets.consumed != 0 && version != revision.to_be_bytes() {
            return Err(Error::Invalid);
        }
        version.copy_from_slice(&revision.to_be_bytes());
        let Some(n) = self.targets.scan(
            rows,
            limit,
            queues,
            crate::amqp091::headers::MAX_ARGUMENTS,
            matches,
            |dest| enqueue(fifo, &mut self.end, dest),
        )?
        else {
            return Ok(Progress::More);
        };
        // A matching edge counts even when it points back to a visited
        // exchange. Only an empty local match set triggers the alternate.
        if self.targets.selected == 0 && self.alternate != 0 {
            enqueue(fifo, &mut self.end, self.alternate)?;
        }
        self.alternate = 0;
        self.current = self.current.checked_add(24).ok_or(Error::Capacity)?;
        if self.current < self.end {
            self.targets.consumed = 0;
            self.targets.previous = i64::MIN;
            self.targets.selected = 0;
            let bytes = fifo
                .get(self.current..)
                .and_then(|p| p.get(4..12))
                .ok_or(Error::Invalid)?;
            return Ok(Progress::Lookup(i64::from_be_bytes(
                bytes.try_into().map_err(|_| Error::Invalid)?,
            )));
        }
        let count = i32::try_from((self.end - 20) / 12).map_err(|_| Error::Capacity)?;
        fifo.get_mut(12..16)
            .ok_or(Error::Capacity)?
            .copy_from_slice(&count.to_be_bytes());
        Ok(Progress::Done {
            queues: n,
            versions: self.end,
        })
    }
}

/// Array header and at most one short string per routing key.
pub const KEY_BYTES: usize = 20 + (1 + crate::amqp091::distribution::EXTRA) * 259;

/// Encode a binary text[] of queue names or bytea[] of direct binding keys.
/// A binary key that cannot name a queue uses the impossible empty name.
/// # Errors
/// Missing primary key, oversized key, too many keys or insufficient space.
pub fn routing_keys<'a>(
    keys: impl Iterator<Item = &'a [u8]>,
    names: bool,
    out: &mut [u8],
) -> Result<&[u8], Error> {
    let mut w = Writer { out, pos: 0 };
    for word in [1i32, 0, if names { 25 } else { 17 }, 0, 1] {
        w.put(&word.to_be_bytes())?;
    }
    let mut count = 0usize;
    for key in keys.take(crate::amqp091::distribution::EXTRA + 2) {
        if key.len() > 255 || count > crate::amqp091::distribution::EXTRA {
            return Err(Error::Invalid);
        }
        let bytes = if names && (key.contains(&0) || core::str::from_utf8(key).is_err()) {
            &[][..]
        } else {
            key
        };
        w.put(
            &i32::try_from(bytes.len())
                .map_err(|_| Error::Invalid)?
                .to_be_bytes(),
        )?;
        w.put(bytes)?;
        count += 1;
    }
    if count == 0 {
        return Err(Error::Invalid);
    }
    w.out
        .get_mut(12..16)
        .ok_or(Error::Capacity)?
        .copy_from_slice(
            &i32::try_from(count)
                .map_err(|_| Error::Capacity)?
                .to_be_bytes(),
        );
    w.out.get(..w.pos).ok_or(Error::Capacity)
}

/// Maximum number of extended queries sharing a single implicit transaction.
pub const MAX_BATCH: usize = 32;

/// Validate an ordered batch of reserved dead-letter sequences.
/// # Errors
/// Truncated, oversized, nonpositive or non-increasing sequence numbers.
pub fn letter_ids(bytes: &[u8]) -> Result<(), Error> {
    let (ids, tail) = bytes.as_chunks::<8>();
    if !tail.is_empty() || ids.len() > MAX_BATCH {
        return Err(Error::Invalid);
    }
    let mut previous = 0;
    for id in ids {
        let next = i64::from_be_bytes(*id);
        if next <= previous {
            return Err(Error::Invalid);
        }
        previous = next;
    }
    Ok(())
}

/// Cursor into a caller-owned buffer. Only the last query retains its Sync.
#[derive(Clone, Copy, Default, Debug)]
pub struct Batch {
    bytes: usize,
    count: usize,
    // Basic delivery reservations grow backwards from the end of the arena.
    // They never form part of the bytes submitted to PostgreSQL.
    reserved: usize,
}

impl Batch {
    /// Borrow the binary parameters of a staged query without copying payloads.
    /// # Errors
    /// Missing command, malformed packet boundaries or unexpected Bind layout.
    pub fn parameters<'a, const N: usize>(
        &self,
        arena: &'a [u8],
        index: usize,
    ) -> Result<[&'a [u8]; N], Error> {
        let (params, _) = self.bind_fields(arena, index)?;
        fields(params)
    }

    /// Replace the fixed-width final binary parameter without moving any
    /// later command or changing the single Sync boundary.
    /// # Errors
    /// Malformed batch, parameter count or replacement width mismatch.
    pub fn replace_last<const N: usize>(
        &self,
        arena: &mut [u8],
        index: usize,
        value: &[u8],
    ) -> Result<(), Error> {
        let (params, trailing) = self.bind_fields(arena, index)?;
        let parsed = fields::<N>(params)?;
        if parsed.last().is_none_or(|last| last.len() != value.len()) {
            return Err(Error::Invalid);
        }
        let end = self.bytes.checked_sub(trailing).ok_or(Error::Invalid)?;
        let start = end.checked_sub(value.len()).ok_or(Error::Invalid)?;
        arena
            .get_mut(start..end)
            .ok_or(Error::Invalid)?
            .copy_from_slice(value);
        Ok(())
    }

    #[inline]
    fn bind_fields<'a>(&self, arena: &'a [u8], index: usize) -> Result<(&'a [u8], usize), Error> {
        fn take<'a>(rest: &mut &'a [u8], kind: u8) -> Result<&'a [u8], Error> {
            if rest.first_chunk::<5>().is_none_or(|&[tag, ..]| tag != kind) {
                return Err(Error::Invalid);
            }
            let size = packet_size(rest, rest.len())?;
            let packet;
            (packet, *rest) = rest.split_at_checked(size).ok_or(Error::Invalid)?;
            Ok(packet)
        }

        if index >= self.count {
            return Err(Error::Invalid);
        }
        let mut rest = arena.get(..self.bytes).ok_or(Error::Invalid)?;
        for _ in 0..index {
            for kind in *b"PBE" {
                take(&mut rest, kind)?;
            }
        }
        take(&mut rest, b'P')?;
        let params = take(&mut rest, b'B')?
            .get(5..)
            .and_then(|b| b.strip_prefix(&[0, 0, 0, 1, 0, 1]))
            .and_then(|b| b.strip_suffix(&[0, 1, 0, 1]))
            .ok_or(Error::Invalid)?;
        // The four result format bytes and all subsequent packets follow the fields.
        Ok((params, rest.len() + 4))
    }

    /// Append one complete query generated by this module.
    /// # Errors
    /// Invalid terminator, full batch or insufficient space. Preserves prior bytes.
    pub fn append(&mut self, out: &mut [u8], encoded: &[u8]) -> Result<(), Error> {
        const SYNC: &[u8] = b"S\0\0\0\x04";
        if !encoded.ends_with(SYNC) || encoded.first() != Some(&b'P') {
            return Err(Error::Invalid);
        }
        if self.count >= MAX_BATCH {
            return Err(Error::Capacity);
        }
        let start = self.bytes.saturating_sub(SYNC.len());
        let end = start.checked_add(encoded.len()).ok_or(Error::Capacity)?;
        if end > out.len().saturating_sub(self.reserved) {
            return Err(Error::Capacity);
        }
        out.get_mut(start..end)
            .ok_or(Error::Capacity)?
            .copy_from_slice(encoded);
        self.bytes = end;
        self.count += 1;
        Ok(())
    }

    /// Signed delivery boundaries held through the next commit or rollback.
    #[must_use]
    pub fn reservations<'a>(&self, arena: &'a [u8]) -> Option<&'a [[u8; 8]]> {
        let start = arena.len().checked_sub(self.reserved)?;
        Some(arena.get(start..)?.as_chunks::<8>().0)
    }

    /// Encode the bounded reservation list as a `PostgreSQL` bigint array.
    /// # Errors
    /// Too many reservations or insufficient space.
    pub fn held_array(held: &[[u8; 8]], out: &mut [u8]) -> Result<usize, Error> {
        if held.len() > MAX_BATCH {
            return Err(Error::Capacity);
        }
        let mut w = Writer { out, pos: 0 };
        for field in [
            1i32,
            0,
            20,
            i32::try_from(held.len()).map_err(|_| Error::Capacity)?,
            1,
        ] {
            w.put(&field.to_be_bytes())?;
        }
        for tag in held {
            w.put(&8i32.to_be_bytes())?;
            w.put(tag)?;
        }
        Ok(w.pos)
    }

    /// Append a settlement on a single AMQP 0-9-1 channel. A negative
    /// reservation covers all deliveries through its absolute value.
    /// Tag zero snapshots the current delivery ceiling, and is repeatable.
    /// Use the same arena for the lifetime of the batch.
    /// # Errors
    /// Invalid or already reserved delivery tag, invalid query or full arena.
    pub fn append_delivery(
        &mut self,
        out: &mut [u8],
        encoded: &[u8],
        tag: i64,
        multiple: bool,
        ceiling: i64,
    ) -> Result<(), Error> {
        if tag < 0 || tag > ceiling || ceiling <= 0 || (tag == 0 && !multiple) {
            return Err(Error::Invalid);
        }
        let start = out
            .len()
            .checked_sub(self.reserved)
            .ok_or(Error::Capacity)?;
        let prior = out.get(start..).ok_or(Error::Capacity)?;
        if tag != 0 {
            for bytes in prior.as_chunks::<8>().0 {
                let previous = i64::from_be_bytes(*bytes);
                if previous == tag || previous <= -tag {
                    return Err(Error::Invalid);
                }
            }
        }
        let boundary = if tag == 0 {
            -ceiling
        } else if multiple {
            -tag
        } else {
            tag
        };
        let (space, slot) = out
            .get_mut(..start)
            .and_then(<[u8]>::split_last_chunk_mut::<8>)
            .ok_or(Error::Capacity)?;
        let mut next = Self {
            reserved: 0,
            ..*self
        };
        next.append(space, encoded)?;
        slot.copy_from_slice(&boundary.to_be_bytes());
        next.reserved = self.reserved + 8;
        *self = next;
        Ok(())
    }

    #[must_use]
    pub const fn bytes(self) -> usize {
        self.bytes
    }
    #[must_use]
    pub const fn count(self) -> usize {
        self.count
    }
}
