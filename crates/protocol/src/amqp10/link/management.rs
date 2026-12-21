//! `RabbitMQ` AMQP 1.0 management requests. Borrow the message until commit.
mod topology;
use super::{Error, Fields, Value, inbound, properties::put, types, unescape};
use crate::amqp091::{publish, queue};

#[derive(Debug)]
pub enum Operation<'a> {
    Declare(queue::Declare<'a>),
    Clear(queue::Clear<'a>),
    Topology(crate::amqp091::topology::Request<'a>),
    Bindings(crate::amqp091::topology::Request<'a>),
    Error(u16),
}

#[derive(Debug)]
pub struct Request<'a> {
    id: Value<'a>,
    /// Persistent logical node identity from the validated database handshake.
    pub broker_id: [u8; 16],
    pub operation: Operation<'a>,
    arguments: &'a [u8],
}

fn map(v: Value<'_>, limit: u32) -> Result<(u32, &[u8]), Error> {
    if !matches!(v.tag, 0xc1 | 0xd1) {
        return Err(Error::Encoding);
    }
    let mut rest = v.data;
    let count = types::number(&mut rest, v.tag == 0xd1)?;
    if count % 2 != 0 || count / 2 > limit {
        return Err(Error::Encoding);
    }
    Ok((count / 2, rest))
}

fn arguments<const QUEUE: bool>(
    v: Value<'_>,
    limit: u32,
    out: &mut [u8],
    pos: &mut usize,
) -> Result<(), Error> {
    let (n, mut rest) = map(v, limit)?;
    for _ in 0..n {
        let key = types::value(&mut rest)?.string()?;
        put(
            out,
            pos,
            &[u8::try_from(key.len()).map_err(|_| Error::Capacity)?],
        )?;
        put(out, pos, key)?;
        let value = types::value(&mut rest)?;
        if QUEUE && matches!(value.tag, 0x45 | 0xc0 | 0xd0) {
            let mut list = Fields::list(value)?;
            put(out, pos, b"A")?;
            let at = *pos;
            put(out, pos, &[0; 4])?;
            for _ in 0..queue::METADATA_BYTES {
                if list.is_empty() {
                    break;
                }
                if let Some(item) = list.next()? {
                    inbound::scalar(out, pos, item)?;
                } else {
                    put(out, pos, b"V")?;
                }
                if *pos - at > queue::METADATA_BYTES {
                    return Err(Error::Capacity);
                }
            }
            list.finish()?;
            patch(out, at, *pos)?;
        } else {
            inbound::scalar(out, pos, value)?;
        }
    }
    if !rest.is_empty() {
        return Err(Error::Encoding);
    }
    Ok(())
}

fn declaration<'a>(v: Value<'a>, out: &mut [u8], start: usize) -> Result<&'a [u8], Error> {
    let (n, mut rest) = map(v, 4)?;
    let mut seen = 0;
    let mut flags = 2;
    let mut pos = start;
    let mut raw = &b"\xc1\x01\0"[..];
    put(out, &mut pos, &[0; 5])?;
    for _ in 0..n {
        let bit = match types::value(&mut rest)?.string()? {
            b"arguments" => 1,
            b"durable" => 2,
            b"exclusive" => 4,
            b"auto_delete" => 8,
            _ => return Err(Error::Encoding),
        };
        if seen & bit != 0 {
            return Err(Error::Encoding);
        }
        seen |= bit;
        let before = rest;
        let value = types::value(&mut rest)?;
        if bit == 1 {
            arguments::<true>(value, 28, out, &mut pos)?;
            raw = before
                .get(..before.len() - rest.len())
                .ok_or(Error::Encoding)?;
        } else if value.boolean()? {
            flags |= bit;
        } else {
            flags &= !bit;
        }
    }
    if !rest.is_empty() {
        return Err(Error::Encoding);
    }
    let len = u32::try_from(pos - start - 5).map_err(|_| Error::Capacity)?;
    let mut cursor = start;
    put(out, &mut cursor, &[flags])?;
    put(out, &mut cursor, &len.to_be_bytes())?;
    Ok(raw)
}

fn properties<'a>(input: &mut &'a [u8]) -> Result<(Value<'a>, &'a [u8], &'a [u8]), Error> {
    let (mut code, mut fields) = Fields::read(input)?;
    if code == 0x70 {
        fields.next()?.map(Value::boolean).transpose()?;
        fields.next()?.map(Value::byte).transpose()?;
        fields.next()?.map(Value::uint).transpose()?;
        fields.next()?.map(Value::boolean).transpose()?;
        fields.next()?.map(Value::uint).transpose()?;
        fields.finish()?;
        (code, fields) = Fields::read(input)?;
    }
    if code != 0x73 {
        return Err(Error::Encoding);
    }
    let id = fields.required()?;
    match id.tag {
        0x44 | 0x53 | 0x80 | 0x98 | 0xa0 | 0xb0 => {}
        0xa1 | 0xb1 => {
            core::str::from_utf8(id.data).map_err(|_| Error::Encoding)?;
        }
        _ => return Err(Error::Encoding),
    }
    if id.data.len() > 255 {
        return Err(Error::Capacity);
    }
    fields.next()?.map(Value::binary).transpose()?;
    let path = fields.required()?.string()?;
    let verb = fields.required()?.string()?;
    if fields.required()?.string()? != b"$me" {
        return Err(Error::Encoding);
    }
    for _ in 5..13 {
        if fields.next()?.is_some() {
            return Err(Error::Encoding);
        }
    }
    fields.finish()?;
    Ok((id, path, verb))
}

/// Translate a request into the broker's shared topology and queue operations.
/// # Errors
/// Invalid envelope, missing correlation ID or insufficient scratch space.
pub fn decode<'a>(mut data: &'a [u8], scratch: &'a mut [u8]) -> Result<Request<'a>, Error> {
    let (id, path, verb) = properties(&mut data)?;
    let mut request = Request {
        id,
        broker_id: [0; 16],
        operation: Operation::Error(400),
        arguments: &[],
    };
    let body = if data.is_empty() {
        None
    } else {
        if Fields::descriptor(&mut data)? != 0x77 {
            return Ok(request);
        }
        let value = types::value(&mut data)?;
        if !data.is_empty() {
            return Ok(request);
        }
        (value.tag != 0x40).then_some(value)
    };
    let Some(raw) = path.strip_prefix(b"/queues/") else {
        request.operation =
            topology::decode(path, verb, body, scratch).unwrap_or(Operation::Error(400));
        return Ok(request);
    };
    let purge = raw.strip_suffix(b"/messages");
    let mut name = [0; 255];
    let Ok(len) = unescape(purge.unwrap_or(raw), &mut name) else {
        return Ok(request);
    };
    let name = name.get(..usize::from(len)).ok_or(Error::Capacity)?;
    if publish::direct(name) {
        return Ok(request);
    }
    let mut pos = 0;
    put(scratch, &mut pos, &[0, 50, 0, 10, 0, 0, len])?;
    put(scratch, &mut pos, name)?;
    match (verb, purge.is_some(), body) {
        (b"DELETE", _, None) => {
            request.operation = Operation::Clear(queue::Clear {
                name: scratch.get(7..pos).ok_or(Error::Capacity)?,
                delete: purge.is_none(),
                flags: 0,
            });
            return Ok(request);
        }
        (b"GET", false, None) => put(scratch, &mut pos, &[1, 0, 0, 0, 0])?,
        (b"PUT", false, Some(v)) => {
            let Ok(args) = declaration(v, scratch, pos) else {
                return Ok(request);
            };
            request.arguments = args;
            let len = scratch.get(pos + 1..pos + 5).ok_or(Error::Capacity)?;
            pos += 5 + u32::from_be_bytes(len.try_into().map_err(|_| Error::Capacity)?) as usize;
        }
        _ => return Ok(request),
    }
    if let Ok(mut d) = queue::decode(scratch.get(..pos).ok_or(Error::Capacity)?) {
        d.management = true;
        request.operation = Operation::Declare(d);
    }
    Ok(request)
}

fn string(out: &mut [u8], pos: &mut usize, s: &[u8]) -> Result<(), Error> {
    put(
        out,
        pos,
        &[0xa1, u8::try_from(s.len()).map_err(|_| Error::Capacity)?],
    )?;
    put(out, pos, s)
}

impl<'a> Request<'a> {
    /// Supply length-prefixed field tables for a binding lookup. The response
    /// encoder checks each table before exposing it on the wire.
    /// # Errors
    /// Called for another operation.
    pub fn bindings(&mut self, data: &'a [u8]) -> Result<(), Error> {
        if !matches!(self.operation, Operation::Bindings(_)) {
            return Err(Error::Sequence);
        }
        self.arguments = data;
        Ok(())
    }

    /// Set the validated argument map from a passive queue inspection.
    /// # Errors
    /// Malformed map or an operation other than GET.
    pub fn inspected(&mut self, encoded: &'a [u8]) -> Result<(), Error> {
        if !matches!(self.operation,Operation::Declare(d) if d.passive) {
            return Err(Error::Sequence);
        }
        let mut rest = encoded;
        let v = types::value(&mut rest)?;
        if !rest.is_empty() {
            return Err(Error::Encoding);
        }
        arguments::<true>(v, 28, &mut [0; 1536], &mut 0)?;
        self.arguments = encoded;
        Ok(())
    }

    /// Encode the correlated properties and AMQP value of a completed operation.
    /// # Errors
    /// Invalid status or output buffer too small.
    pub fn response(
        &self,
        status: u16,
        ready: u32,
        consumers: u32,
        flags: u8,
        out: &mut [u8],
    ) -> Result<usize, Error> {
        let flags = match self.operation {
            Operation::Declare(d) if !d.passive => {
                u8::from(d.quorum)
                    | u8::from(d.stream) << 4
                    | u8::from(d.durable) << 1
                    | u8::from(d.exclusive) << 2
                    | u8::from(d.auto_delete) << 3
            }
            _ => flags,
        };
        let mut p = 0;
        let status = if status == 200 && matches!(self.operation, Operation::Topology(_)) {
            204
        } else {
            status
        };
        let text = match status {
            204 => b"204",
            200 => b"200",
            400 => b"400",
            403 => b"403",
            404 => b"404",
            409 => b"409",
            413 => b"413",
            503 => b"503",
            _ => return Err(Error::Encoding),
        };
        put(out, &mut p, b"\0\x53\x73\xd0\0\0\0\0\0\0\0\x06\x40\x40\x40")?;
        string(out, &mut p, text)?;
        put(out, &mut p, &[0x40, self.id.tag])?;
        let len = u8::try_from(self.id.data.len()).map_err(|_| Error::Capacity)?;
        match self.id.tag {
            0xa0 | 0xa1 => put(out, &mut p, &[len])?,
            0xb0 | 0xb1 => put(out, &mut p, &u32::from(len).to_be_bytes())?,
            _ => {}
        }
        put(out, &mut p, self.id.data)?;
        patch(out, 4, p)?;
        put(out, &mut p, b"\0\x53\x77")?;
        if status != 200 {
            put(out, &mut p, b"\x40")?;
            return Ok(p);
        }
        if let Operation::Bindings(r) = self.operation {
            topology::list(r, self.arguments, out, &mut p)?;
            return Ok(p);
        }
        put(out, &mut p, b"\xd1")?;
        let at = p;
        let count = if matches!(self.operation, Operation::Declare(_)) {
            20u32
        } else {
            2
        };
        put(out, &mut p, &[0; 4])?;
        put(out, &mut p, &count.to_be_bytes())?;
        string(out, &mut p, b"message_count")?;
        put(out, &mut p, b"\x80")?;
        put(out, &mut p, &u64::from(ready).to_be_bytes())?;
        if let Operation::Declare(d) = self.operation {
            string(out, &mut p, b"name")?;
            string(out, &mut p, d.name)?;
            string(out, &mut p, b"type")?;
            string(
                out,
                &mut p,
                if flags & 16 != 0 {
                    b"stream"
                } else if flags & 1 != 0 {
                    b"quorum"
                } else {
                    b"classic"
                },
            )?;
            for (key, bit) in [
                (b"durable".as_slice(), 2),
                (b"exclusive", 4),
                (b"auto_delete", 8),
            ] {
                string(out, &mut p, key)?;
                put(out, &mut p, &[if flags & bit != 0 { 0x41 } else { 0x42 }])?;
            }
            string(out, &mut p, b"consumer_count")?;
            put(out, &mut p, b"\x70")?;
            put(out, &mut p, &consumers.to_be_bytes())?;
            members(out, &mut p, &self.broker_id)?;
            string(out, &mut p, b"arguments")?;
            if d.explicit_type || (d.passive && !self.arguments.is_empty()) {
                put(out, &mut p, self.arguments)?;
            } else {
                classic_arguments(self.arguments, out, &mut p)?;
            }
        }
        patch(out, at, p)?;
        Ok(p)
    }
}

fn members(out: &mut [u8], p: &mut usize, id: &[u8; 16]) -> Result<(), Error> {
    let mut name = *b"rabbit@amqp-sql-00000000000000000000000000000000";
    let (_, suffix) = name.split_last_chunk_mut::<32>().ok_or(Error::Capacity)?;
    let digit = |n: u8| if n < 10 { b'0' + n } else { b'A' + (n - 10) };
    for (&byte, pair) in id.iter().zip(suffix.as_chunks_mut::<2>().0) {
        *pair = [digit(byte >> 4), digit(byte & 15)];
    }
    let node = &name;
    string(out, p, b"leader")?;
    string(out, p, node)?;
    string(out, p, b"replicas")?;
    let len = u8::try_from(node.len()).map_err(|_| Error::Capacity)?;
    put(
        out,
        p,
        &[
            0xe0,
            len.checked_add(3).ok_or(Error::Capacity)?,
            1,
            0xa1,
            len,
        ],
    )?;
    put(out, p, node)?;
    Ok(())
}

// A nonempty string-keyed map also lets clients infer the map key type.
fn classic_arguments(raw: &[u8], out: &mut [u8], p: &mut usize) -> Result<(), Error> {
    let (n, entries) = if raw.is_empty() {
        (0, &[][..])
    } else {
        let mut input = raw;
        map(types::value(&mut input)?, 27)?
    };
    put(out, p, &[0xd1])?;
    let at = *p;
    put(out, p, &[0; 4])?;
    put(out, p, &(n * 2 + 2).to_be_bytes())?;
    string(out, p, b"x-queue-type")?;
    string(out, p, b"classic")?;
    put(out, p, entries)?;
    patch(out, at, *p)
}

fn patch(out: &mut [u8], at: usize, end: usize) -> Result<(), Error> {
    let n = u32::try_from(end - at - 4).map_err(|_| Error::Capacity)?;
    put(out, &mut { at }, &n.to_be_bytes())
}

use super::{Link, Payloads, Session, Target, encode, number};
impl Link {
    #[must_use]
    pub fn management(&self) -> bool {
        matches!(
            self.target,
            Target::Management(_) | Target::PendingResponse(_)
        )
    }
    #[must_use]
    pub fn pending_response(&self) -> bool {
        !self.closing && matches!(self.target, Target::PendingResponse(_))
    }

    fn paired_with(&self, peer: &Self) -> bool {
        self.management()
            && peer.management()
            && !peer.closing
            && self.channel == peer.channel
            && self.name == peer.name
            && self.name_len == peer.name_len
            && self.endpoint.sender().is_some() != peer.endpoint.sender().is_some()
    }
}

// A management sender has no queue to probe. Only a response that has
// already committed can spend the credit before it is returned.
pub(super) fn drain(
    index: usize,
    links: &mut [Option<Link>],
    session: &Session,
    echo: bool,
    out: &mut [u8],
) -> Result<usize, Error> {
    let ready = links.iter().flatten().any(|request| {
        !request.closing
            && matches!(request.target, Target::PendingResponse(other) if other == index)
    });
    let link = links
        .get_mut(index)
        .and_then(Option::as_mut)
        .ok_or(Error::Sequence)?;
    let sender = link.endpoint.sender().ok_or(Error::Sequence)?;
    if sender.pending.is_none() && (!ready || sender.credit == 0) {
        return link.finish_drain(session, out);
    }
    if echo { link.flow(session, out) } else { Ok(0) }
}

pub(super) fn disconnect(
    link: &Link,
    links: &mut [Option<Link>],
    pool: &mut impl Payloads,
    out: &mut [u8],
) -> Result<usize, Error> {
    if link.management()
        && let Some(other) = links.iter_mut().flatten().find(|other| {
            link.paired_with(other)
                && (other.partial.is_some()
                    || other.endpoint.sender().is_some_and(|s| s.pending.is_some()))
        })
    {
        other.discard(pool);
        return other.cancel(b"amqp:link:detach-forced", out);
    }
    Ok(0)
}

/// Response size bound, including the peer's maximum message size.
/// # Errors
/// Missing paired response link or invalid handle.
pub fn capacity(links: &[Option<Link>], index: usize, frame: u32) -> Result<usize, Error> {
    let request = links
        .get(index)
        .and_then(Option::as_ref)
        .ok_or(Error::Sequence)?;
    let sender = links
        .iter()
        .flatten()
        .find(|l| request.paired_with(l))
        .and_then(|l| l.endpoint.sender())
        .ok_or(Error::Sequence)?;
    let max = if sender.maximum == 0 {
        usize::MAX
    } else {
        usize::try_from(sender.maximum).unwrap_or(usize::MAX)
    };
    if frame < 512 || sender.pending.is_some() {
        return Err(Error::Sequence);
    }
    Ok(max.min(3800))
}

/// Replace the retained request with its committed response and try to send it.
/// # Errors
/// Missing pool reservation, invalid link or short output.
pub fn complete(
    index: usize,
    response: &[u8],
    links: &mut [Option<Link>],
    sessions: &mut [Session],
    pool: &mut impl Payloads,
    out: &mut [u8],
) -> Result<usize, Error> {
    let request = links
        .get(index)
        .and_then(Option::as_ref)
        .ok_or(Error::Sequence)?;
    let other = links
        .iter()
        .position(|l| l.as_ref().is_some_and(|l| request.paired_with(l)))
        .ok_or(Error::Sequence)?;
    let link = links
        .get_mut(index)
        .and_then(Option::as_mut)
        .ok_or(Error::Sequence)?;
    if response.len() > 3800 {
        return Err(Error::Capacity);
    }
    let part = link.partial.as_mut().ok_or(Error::Sequence)?;
    part.used = super::super::copy(
        pool.bytes(part.reservation()?).ok_or(Error::Capacity)?,
        response,
    )?;
    link.target = Target::PendingResponse(other);
    let channel = link.channel;
    let n = flush(channel, links, sessions, pool, out)?;
    if n == 0 {
        return sessions
            .get(usize::from(channel))
            .ok_or(Error::Sequence)?
            .window(channel, out);
    }
    Ok(n)
}

/// Flush one pending management response after a Flow opens its window.
/// # Errors
/// Invalid pair, missing payload, or insufficient output.
pub fn flush(
    channel: u16,
    links: &mut [Option<Link>],
    sessions: &mut [Session],
    pool: &mut impl Payloads,
    out: &mut [u8],
) -> Result<usize, Error> {
    flush_one(Some(channel), 0, links, sessions, pool, out).map(|(n, _)| n)
}

/// After a write, drain one more writable pair, preserving the original
/// write deadline. Start at zero and pass back the returned cursor after
/// each successful write. Stop on zero bytes until a later write. A missing
/// cursor means no responses are waiting.
/// # Errors
/// Invalid pair, missing payload, or insufficient output.
pub fn resume(
    start: usize,
    links: &mut [Option<Link>],
    sessions: &mut [Session],
    pool: &mut impl Payloads,
    out: &mut [u8],
) -> Result<(usize, Option<usize>), Error> {
    flush_one(None, start, links, sessions, pool, out)
}

fn flush_one(
    channel: Option<u16>,
    start: usize,
    links: &mut [Option<Link>],
    sessions: &mut [Session],
    pool: &mut impl Payloads,
    out: &mut [u8],
) -> Result<(usize, Option<usize>), Error> {
    // Earlier pairs may have stalled on link credit or a closed window.
    let mut pending = start != 0;
    // A stalled pair cannot occupy the window of another pair. Detach
    // invalidates its pending partner before either slot can be reused.
    let Some((index, request, other)) = links.iter().enumerate().skip(start).find_map(|(i, l)| {
        let request = l.as_ref()?;
        let Target::PendingResponse(other) = request.target else {
            return None;
        };
        if request.closing || channel.is_some_and(|c| request.channel != c) {
            return None;
        }
        pending = true;
        let peer = links.get(other)?.as_ref()?;
        (request.paired_with(peer) && peer.writable(sessions)).then_some((i, request, other))
    }) else {
        return Ok((0, pending.then_some(0)));
    };
    let channel = request.channel;
    let part = request.partial.ok_or(Error::Sequence)?;
    let link = links
        .get_mut(other)
        .and_then(Option::as_mut)
        .ok_or(Error::Sequence)?;
    let session = sessions
        .get_mut(usize::from(channel))
        .ok_or(Error::Sequence)?;
    let Target::Management(frame) = link.target else {
        return Err(Error::Sequence);
    };
    let payload = pool
        .bytes(part.reservation()?)
        .and_then(|b| b.get(..part.used))
        .ok_or(Error::Capacity)?;
    let mut n = 0;
    // At the minimum frame size the first frame carries 479 bytes and
    // continuations carry 488. Eight frames cover the 3800-byte budget.
    for _ in 0..8 {
        if session.incoming_window == 0 {
            return Ok((n, Some(index + 1)));
        }
        let dst = out.get_mut(n..).ok_or(Error::Capacity)?;
        let limit = dst.len().min(frame as usize);
        let (size, done) = link.send_parts(
            session,
            &[],
            payload,
            dst.get_mut(..limit).ok_or(Error::Capacity)?,
        )?;
        n += size;
        if done {
            break;
        }
    }
    if link.endpoint.sender().is_none_or(|s| s.pending.is_some()) {
        return Err(Error::Capacity);
    }
    n += link.finish_drain(session, out.get_mut(n..).ok_or(Error::Capacity)?)?;
    let request = links
        .get_mut(index)
        .and_then(Option::as_mut)
        .ok_or(Error::Sequence)?;
    request.discard(pool);
    request.target = Target::Management(frame);
    Ok((
        n + request.flow(session, out.get_mut(n..).ok_or(Error::Capacity)?)?,
        Some(index + 1),
    ))
}

impl Link {
    pub(super) fn attach_management(
        &mut self,
        frame: u32,
        sessions: &[Session],
        out: &mut [u8],
    ) -> Result<usize, Error> {
        self.target = Target::Management(frame);
        self.address_len = u8::try_from(super::super::copy(&mut self.address, b"/management")?)
            .map_err(|_| Error::Capacity)?;
        if self.endpoint.sender().is_some() {
            self.subscribed(None, out)
        } else {
            self.target_id = 1;
            self.respond(sessions, b"", out)
        }
    }
}

pub(super) fn detach(
    mut fields: Fields<'_>,
    index: usize,
    links: &mut [Option<Link>],
    pool: &mut impl Payloads,
    out: &mut [u8],
) -> Result<(usize, bool), Error> {
    let closed = fields
        .next()?
        .map(Value::boolean)
        .transpose()?
        .unwrap_or(false);
    let error = fields.composite(0x1d)?;
    let clean = error.is_none();
    if let Some(error) = error {
        error.error_fields()?;
    }
    fields.finish()?;
    if !closed
        && clean
        && let Some(link) = links.get_mut(index).and_then(Option::as_mut)
        && link.suspend()
    {
        return encode(out, link.channel, 0x16, 2, &[&number(link.handle), &[0x42]])
            .map(|n| (n, false));
    }
    let mut link = links
        .get_mut(index)
        .and_then(Option::take)
        .ok_or(Error::Sequence)?;
    let forget = closed && !link.closing && (link.durable_source() || link.durable_target());
    link.discard(pool);
    let n = if link.closing {
        0
    } else {
        encode(out, link.channel, 0x16, 2, &[&number(link.handle), &[0x41]])?
    };
    let extra = disconnect(&link, links, pool, out.get_mut(n..).ok_or(Error::Capacity)?)?;
    Ok((n + extra, forget))
}

/// Convert stored queue declarations into a bounded AMQP argument map.
/// Streams use a 17-byte block. For work queues the low three length bits
/// identify the optional 1, 2 and 4 byte suffixes.
/// # Errors
/// Invalid stored configuration or insufficient output.
pub fn stored_arguments(
    data: &[u8],
    quorum: bool,
    timeout: u32,
    dlx: Option<&[u8]>,
    key: Option<&[u8]>,
    out: &mut [u8],
) -> Result<usize, Error> {
    let mut pos = 0;
    put(out, &mut pos, &[0xd1, 0, 0, 0, 0, 0, 0, 0, 0])?;
    let mut count = 0u32;
    let mut entry = |name: &[u8], tag: u8, bytes: &[u8]| -> Result<(), Error> {
        string(out, &mut pos, name)?;
        if tag == 0xa1 {
            // visit_arguments validates external strings before emitting them.
            string(out, &mut pos, bytes)?;
        } else {
            put(out, &mut pos, &[tag])?;
            put(out, &mut pos, bytes)?;
        }
        count += 2;
        Ok(())
    };
    visit_arguments(data, quorum, timeout, dlx, key, &mut entry)?;
    patch(out, 1, pos)?;
    put(out, &mut 5, &count.to_be_bytes())?;
    Ok(pos)
}

fn visit_stream(
    spec: &[u8],
    entry: &mut impl FnMut(&[u8], u8, &[u8]) -> Result<(), Error>,
) -> Result<(), Error> {
    let (size, time) = spec.split_at_checked(8).ok_or(Error::Encoding)?;
    let bytes = i64::from_be_bytes(size.try_into().map_err(|_| Error::Encoding)?);
    let ms = i64::from_be_bytes(time.try_into().map_err(|_| Error::Encoding)?);
    if bytes < -1 || (ms != -1 && (!(1..=publish::MAX_TTL_MS).contains(&ms) || ms % 1000 != 0)) {
        return Err(Error::Encoding);
    }
    entry(b"x-queue-type", 0xa1, b"stream")?;
    if bytes >= 0 {
        entry(b"x-max-length-bytes", 0x81, size)?;
    }
    if ms > 0 {
        let mut seconds = ms / 1000;
        let mut out = [b's'; 14];
        let mut pos = 13;
        for digit in out.get_mut(..13).ok_or(Error::Capacity)?.iter_mut().rev() {
            *digit = b'0' + u8::try_from(seconds % 10).map_err(|_| Error::Encoding)?;
            pos -= 1;
            seconds /= 10;
            if seconds == 0 {
                break;
            }
        }
        entry(b"x-max-age", 0xa1, out.get(pos..).ok_or(Error::Capacity)?)?;
    }
    Ok(())
}

/// Visit validated stored queue options, shared by management and offline export.
/// String and numeric values exclude their AMQP type tag.
/// # Errors
/// Invalid stored configuration or a rejected option.
pub fn visit_arguments(
    data: &[u8],
    quorum: bool,
    timeout: u32,
    dlx: Option<&[u8]>,
    key: Option<&[u8]>,
    entry: &mut impl FnMut(&[u8], u8, &[u8]) -> Result<(), Error>,
) -> Result<(), Error> {
    if let [b'S', spec @ ..] = data
        && data.len() == 17
    {
        if quorum || timeout != 0 || dlx.is_some() || key.is_some() {
            return Err(Error::Encoding);
        }
        return visit_stream(spec, entry);
    }
    let suffix = data.len() % 8;
    let (base, mut tail) = data
        .split_at_checked(data.len() - suffix)
        .ok_or(Error::Encoding)?;
    if !matches!(base.len(), 0 | 24 | 32 | 40)
        || (key.is_some() && dlx.is_none())
        || (quorum && suffix & 2 == 0)
    {
        return Err(Error::Encoding);
    }
    entry(
        b"x-queue-type",
        0xa1,
        if quorum { b"quorum" } else { b"classic" },
    )?;
    if timeout > 0 {
        entry(b"x-consumer-timeout", 0x70, &timeout.to_be_bytes())?;
    }
    if let Some(value) = dlx {
        if value.contains(&0) || core::str::from_utf8(value).is_err() {
            return Err(Error::Encoding);
        }
        entry(b"x-dead-letter-exchange", 0xa1, value)?;
    }
    if let Some(value) = key {
        if core::str::from_utf8(value).is_ok() {
            entry(b"x-dead-letter-routing-key", 0xa1, value)?;
        } else {
            let len = u8::try_from(value.len()).map_err(|_| Error::Encoding)?;
            let mut binary = [0; 256];
            let mut n = 0;
            put(&mut binary, &mut n, &[len])?;
            put(&mut binary, &mut n, value)?;
            entry(
                b"x-dead-letter-routing-key",
                0xa0,
                binary.get(..n).ok_or(Error::Capacity)?,
            )?;
        }
    }
    limits(base, !quorum && dlx.is_some(), entry)?;
    if suffix & 1 != 0 {
        let [1, rest @ ..] = tail else {
            return Err(Error::Encoding);
        };
        tail = rest;
        entry(b"x-single-active-consumer", 0x41, &[])?;
    }
    if suffix & 2 != 0 {
        let [0, priority @ 1..=255, rest @ ..] = tail else {
            return Err(Error::Encoding);
        };
        tail = rest;
        if !quorum {
            entry(b"x-max-priority", 0x81, &i64::from(*priority).to_be_bytes())?;
        } else if *priority != 31 {
            return Err(Error::Encoding);
        }
    }
    if suffix & 4 != 0 {
        if i32::from_be_bytes(tail.try_into().map_err(|_| Error::Encoding)?) < -1 {
            return Err(Error::Encoding);
        }
        entry(b"x-delivery-limit", 0x71, tail)?;
    }
    Ok(())
}

/// Append a canonical extension table to a freshly encoded queue argument map.
/// # Errors
/// Invalid map, invalid extension, unsorted keys or insufficient output.
pub fn append_metadata(out: &mut [u8], mut pos: usize, mut table: &[u8]) -> Result<usize, Error> {
    if table.len() > queue::METADATA_BYTES {
        return Err(Error::Capacity);
    }
    let mut raw = out.get(..pos).ok_or(Error::Encoding)?;
    let v = types::value(&mut raw)?;
    if v.tag != 0xd1 || !raw.is_empty() {
        return Err(Error::Encoding);
    }
    let (pairs, _) = map(v, 12)?;
    let mut count = pairs * 2;
    let mut prev = None;
    for _ in 0..queue::METADATA_FIELDS {
        if table.is_empty() {
            break;
        }
        let f = crate::amqp091::headers::field(table).map_err(|_| Error::Encoding)?;
        if !queue::extension(f.name, f.value) || prev.is_some_and(|k| k >= f.name) {
            return Err(Error::Encoding);
        }
        prev = Some(f.name);
        string(out, &mut pos, f.name)?;
        if let [b'A', _, _, _, _, data @ ..] = f.value {
            let mut items = data;
            put(out, &mut pos, &[0xd0])?;
            let at = pos;
            put(out, &mut pos, &[0; 8])?;
            let mut elements = 0u32;
            for _ in 0..queue::METADATA_BYTES {
                if items.is_empty() {
                    break;
                }
                let item = queue::array_item(&mut items).map_err(|_| Error::Encoding)?;
                super::properties::scalar(out, &mut pos, item)?;
                elements += 1;
            }
            if !items.is_empty() {
                return Err(Error::Capacity);
            }
            patch(out, at, pos)?;
            put(out, &mut { at + 4 }, &elements.to_be_bytes())?;
        } else {
            super::properties::scalar(out, &mut pos, f.value)?;
        }
        count += 2;
        table = f.tail;
    }
    if !table.is_empty() {
        return Err(Error::Capacity);
    }
    patch(out, 1, pos)?;
    put(out, &mut 5, &count.to_be_bytes())?;
    Ok(pos)
}

fn limits(
    base: &[u8],
    reject_dlx: bool,
    entry: &mut impl FnMut(&[u8], u8, &[u8]) -> Result<(), Error>,
) -> Result<(), Error> {
    let names = [
        b"x-max-length".as_slice(),
        b"x-max-length-bytes",
        b"x-overflow",
        b"x-message-ttl",
        b"x-expires",
    ];
    for (name, bytes) in names.into_iter().zip(base.chunks_exact(8)) {
        let value = i64::from_be_bytes(bytes.try_into().map_err(|_| Error::Encoding)?);
        if value == -1 && name != b"x-expires" {
            continue;
        }
        if value < 0 {
            return Err(Error::Encoding);
        }
        if name == b"x-overflow" {
            let policy: &[u8] = match value {
                0 => b"drop-head",
                1 => b"reject-publish",
                2 if reject_dlx => b"reject-publish-dlx",
                _ => return Err(Error::Encoding),
            };
            entry(name, 0xa1, policy)?;
        } else {
            if (name == b"x-expires" && value == 0)
                || (matches!(name, b"x-expires" | b"x-message-ttl") && value > publish::MAX_TTL_MS)
            {
                return Err(Error::Encoding);
            }
            entry(name, 0x81, bytes)?;
        }
    }
    Ok(())
}
