//! Queue and exchange publishers and queue consumers. A connection processes one
//! database operation at a time, keeping the input frame until completion.
mod body;
mod dynamic;
mod expressions;
pub use body::validate_body;
mod identifier;
mod inbound;
pub mod management;
mod transactions;
pub use inbound::{decode_message, decode_with_expiry};
pub use transactions::{Command, command};
mod outbound;
mod properties;
mod publisher;
pub use publisher::PublisherCredit;
mod selector;
use super::{Connection, Error, Fields, Phase, Session, Value, encode, types};
pub use selector::compile_selector;

// Basic headers carrying AMQP properties without a Basic counterpart.
const FIRST_ACQUIRER: &[u8] = b"x-amqp-first-acquirer";
const BINARY_VALUE: &[u8] = b"x-amqp-binary-value";
const EXTENSIONS: [&[u8]; 8] = [
    b"x-amqp-to",
    b"x-amqp-subject",
    b"x-amqp-reply-to",
    b"x-amqp-group-sequence",
    b"x-amqp-reply-to-group-id",
    b"x-amqp-creation-time",
    FIRST_ACQUIRER,
    BINARY_VALUE,
];

fn extension(name: &[u8]) -> Option<usize> {
    if !name.starts_with(b"x-amqp-") {
        return None;
    }
    EXTENSIONS.iter().position(|&key| key == name)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Accepted,
    Released,
    Deleted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Reply(usize),
    /// Check the requested Flow transaction before using the credit.
    Acquire {
        index: usize,
        id: u64,
        echo: bool,
    },
    Forget {
        index: usize,
        length: usize,
    },
    MoreCredit {
        length: usize,
        cursor: PublisherCredit,
    },
    /// Arm the End deadline and release the session quota before replying.
    End {
        channel: u16,
        length: usize,
    },
    Control {
        index: usize,
        command: Command,
    },
    Manage {
        index: usize,
        length: usize,
    },
    Lookup(usize),
    Subscribe(usize),
    /// Reject a Modified patch before submitting any settlement.
    AnnotationLimit(usize),
    Settle {
        transaction: Option<u64>,
        index: usize,
        requeue: bool,
        failed: bool,
        undeliverable: bool,
        /// Length of the Basic annotation updates in the output scratch buffer.
        annotations: u16,
        reply: bool,
        first: u32,
        last: u32,
    },
    Publish {
        index: usize,
        length: usize,
        /// Basic property bytes written at the start of the response buffer.
        properties: usize,
    },
}

#[derive(Debug)]
enum Target {
    Relay {
        exchange: bool,
        reject: bool,
        tag_len: u8,
    },
    Fixed {
        exchange: bool,
        expiry: outbound::Expiry,
        suspended: bool,
    },
    Dynamic {
        policy: u8,
        expiry: outbound::Expiry,
        suspended: bool,
    },
    Coordinator {
        reject: bool,
    },
    AwaitingCoordinatorDetach,
    Management(u32),
    PendingResponse(usize),
}

// Only one direction is active. Share the slot between the outgoing
// delivery state and the incoming publisher's settlement window.
#[derive(Debug)]
enum Endpoint {
    Sender {
        state: outbound::Sender,
        filter_name: [u8; 64],
    },
    First,
    Second(publisher::Window),
}

impl Endpoint {
    const fn sender(&self) -> Option<&outbound::Sender> {
        if let Self::Sender { state, .. } = self {
            Some(state)
        } else {
            None
        }
    }

    fn sender_mut(&mut self) -> Option<&mut outbound::Sender> {
        if let Self::Sender { state, .. } = self {
            Some(state)
        } else {
            None
        }
    }

    const fn publisher(&self) -> Option<&publisher::Window> {
        if let Self::Second(state) = self {
            Some(state)
        } else {
            None
        }
    }

    fn publisher_mut(&mut self) -> Option<&mut publisher::Window> {
        if let Self::Second(state) = self {
            Some(state)
        } else {
            None
        }
    }
}

#[derive(Debug)]
pub struct Link {
    endpoint: Endpoint,
    target: Target,
    transaction: Option<u64>,
    channel: u16,
    remote_handle: u32,
    handle: u32,
    name: [u8; 255],
    name_len: u8,
    address: [u8; 255],
    address_len: u8,
    node: [u8; 255],
    node_len: u8,
    target_id: i64,
    absolute_expiry: Option<i64>,
    use_subject: bool,
    key: [u8; 255],
    key_len: u8,
    filter: Option<(u8, FilterKind, u8)>,
    maximum: u64,
    mode: u8,
    count: u32,
    delivery: Option<u32>,
    partial: Option<Partial>,
    pressure_until: u64,
    closing: bool,
    deadline: Option<u64>,
}

fn serial(bytes: &[u8; 5]) -> &[u8] {
    if *bytes == number(0) { b"\x43" } else { bytes }
}
fn number(value: u32) -> [u8; 5] {
    let [a, b, c, d] = value.to_be_bytes();
    [0x70, a, b, c, d]
}

fn unescape(raw: &[u8], out: &mut [u8]) -> Result<u8, Error> {
    let mut rest = raw;
    let mut len = 0u8;
    for dst in out.iter_mut() {
        let Some((&first, tail)) = rest.split_first() else {
            break;
        };
        rest = tail;
        *dst = match first {
            b'%' => {
                let ([a, b], tail) = rest.split_first_chunk::<2>().ok_or(Error::Encoding)?;
                rest = tail;
                let hex = |c: u8| char::from(c).to_digit(16).ok_or(Error::Encoding);
                u8::try_from(hex(*a)? * 16 + hex(*b)?).map_err(|_| Error::Encoding)?
            }
            b'/' => return Err(Error::Encoding),
            c => c,
        };
        if *dst == 0 {
            return Err(Error::Encoding);
        }
        len = len.checked_add(1).ok_or(Error::Capacity)?;
    }
    if len == 0 || !rest.is_empty() {
        return Err(Error::Encoding);
    }
    core::str::from_utf8(out.get(..usize::from(len)).ok_or(Error::Capacity)?)
        .map_err(|_| Error::Encoding)?;
    Ok(len)
}

const SELECTOR: u64 = 0x0000_468c_0000_0004;
const EXACT: u64 = 0x0000_468c_0000_0000;
const TOPIC: u64 = 0x0000_468c_0000_0001;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FilterKind {
    Exact,
    Topic,
    Selector,
    Expressions,
    Stream,
}

impl FilterKind {
    fn descriptor(self) -> Option<u64> {
        match self {
            Self::Exact => Some(EXACT),
            Self::Topic => Some(TOPIC),
            Self::Selector => Some(SELECTOR),
            Self::Stream | Self::Expressions => None,
        }
    }
}
type Entry<'a> = (FilterKind, &'a [u8], &'a [u8]);
type Filter<'a> = (Entry<'a>, &'a [u8]);

const STREAM_DESCRIPTOR: &[u8] = b"rabbitmq:stream-offset-spec";

// Keep the validated value encoding for the Attach echo and resume check.
// No variable-size state is needed beyond the existing filter key.
fn stream_position(mut wire: &[u8]) -> Option<(&'static str, i64)> {
    let v = types::value(&mut wire).ok()?;
    if !wire.is_empty() {
        return None;
    }
    let n = match v.tag {
        0xa1 | 0xb1 | 0xa3 | 0xb3 => {
            return Some(match v.data {
                b"first" => ("first", 0),
                b"last" => ("last", 0),
                b"next" => ("next", 0),
                raw => ("interval", crate::amqp091::queue::interval_ms(raw)?),
            });
        }
        0x83 => {
            let ms = i64::from_be_bytes(v.data.try_into().ok()?);
            return (0..=crate::amqp091::publish::MAX_TTL_MS)
                .contains(&ms)
                .then_some(("timestamp", ms));
        }
        _ => v.integer().ok()?,
    };
    (n >= 0).then_some(("offset", n))
}

fn source_filter(map: Value<'_>) -> Result<Option<Filter<'_>>, Error> {
    map.properties()?;
    let mut data = map.data;
    let count = types::number(&mut data, map.tag == 0xd1)?;
    // Retain the complete map payload for typed expressions. Unlike the
    // legacy string filters, these may combine two maps and a stream offset.
    let expressions = || {
        let wire = map.data;
        Ok(expressions::parse(wire)
            .and_then(|maps| maps.compile(&mut [0; 255]).map(|_| ()))
            .ok()
            .map(|()| ((FilterKind::Expressions, &[][..], wire), &[][..])))
    };
    if count == 6 {
        return expressions();
    }
    if !matches!(count, 2 | 4) {
        return Ok(None);
    }
    let start = data;
    let Some(first) = filter_entry(&mut data)? else {
        return expressions();
    };
    if count == 2 {
        return Ok(data.is_empty().then_some((first, &[][..])));
    }
    // Normalize order. Save the validated offset entry verbatim after the
    // predicate, within the same 255-byte link buffer.
    let second_wire = data;
    let Some(second) = filter_entry(&mut data)? else {
        return expressions();
    };
    if !data.is_empty() || first.1 == second.1 {
        return Ok(None);
    }
    let (predicate, offset) = match (first.0, second.0) {
        (FilterKind::Stream, FilterKind::Stream) => return Ok(None),
        (FilterKind::Stream, _) => (
            second,
            start
                .get(..start.len() - second_wire.len())
                .ok_or(Error::Encoding)?,
        ),
        (_, FilterKind::Stream) => (first, second_wire),
        _ => return Ok(None),
    };
    Ok((predicate.2.len() + offset.len() <= 255).then_some((predicate, offset)))
}

fn filter_entry<'a>(data: &mut &'a [u8]) -> Result<Option<Entry<'a>>, Error> {
    let name = types::value(data)?.symbol()?;
    let Some(mut rest) = data.strip_prefix(&[0]) else {
        return Ok(None);
    };
    let desc = types::value(&mut rest)?;
    let raw = rest;
    let value = types::value(&mut rest)?;
    *data = rest;
    if desc.symbol() == Ok(STREAM_DESCRIPTOR) {
        let wire = raw.get(..raw.len() - rest.len()).ok_or(Error::Encoding)?;
        return Ok(
            (name.len() <= 64 && wire.len() <= 255 && stream_position(wire).is_some()).then_some((
                FilterKind::Stream,
                name,
                wire,
            )),
        );
    }
    let kind = match (desc.ulong(), desc.symbol()) {
        (Ok(SELECTOR), _)
        | (
            _,
            Ok(b"apache.org:selector-filter:string" | b"apache.org:jms-selector-filter:string"),
        ) => FilterKind::Selector,
        (Ok(EXACT), _) | (_, Ok(b"apache.org:legacy-amqp-direct-binding:string")) => {
            FilterKind::Exact
        }
        (Ok(TOPIC), _) | (_, Ok(b"apache.org:legacy-amqp-topic-binding:string")) => {
            FilterKind::Topic
        }
        _ => return Ok(None),
    };
    if let Ok(key) = value.string()
        && name.len() <= 64
        && key.len() <= 255
        && (kind != FilterKind::Selector || compile_selector(key, &mut [0; 255]).is_ok())
    {
        return Ok(Some((kind, name, key)));
    }
    Ok(None)
}

// A malformed property takes precedence over an unsupported capability
// when the two termini disagree.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Support {
    Valid,
    Unsupported,
    Invalid,
}

impl Support {
    fn restrict(self, unsupported: bool) -> Self {
        if unsupported {
            self.max(Self::Unsupported)
        } else {
            self
        }
    }
}

#[derive(Clone, Copy)]
struct Terminus<'a> {
    policy: u8,
    persistent: bool,
    outcomes: bool,
    expiry: Option<&'a [u8]>,
    address: Option<&'a [u8]>,
    support: Support,
    reject: bool,
}

impl Terminus<'_> {
    fn suspendable(self) -> bool {
        matches!(
            self.expiry,
            None | Some(b"session-end" | b"connection-close" | b"never")
        )
    }
}

fn source_expiry(source: Option<Terminus<'_>>, address: &[u8]) -> outbound::Expiry {
    match source {
        Some(t) if t.suspendable() && address != b"/management" => {
            if t.outcomes {
                outbound::Expiry::Outcomes
            } else if t.persistent {
                outbound::Expiry::Durable
            } else if t.expiry == Some(b"connection-close") {
                outbound::Expiry::Connection
            } else {
                outbound::Expiry::Session
            }
        }
        _ => outbound::Expiry::Detach,
    }
}

fn terminus<'a>(
    mut fields: Fields<'a>,
    source: bool,
    receiver: bool,
    filter: &mut Option<Filter<'a>>,
) -> Result<Terminus<'a>, Error> {
    let address = fields.next()?.map(Value::string).transpose()?;
    let addr = address.unwrap_or_default();
    let durable = fields.next()?.map(Value::uint).transpose()?.unwrap_or(0);
    let expiry = fields.next()?.map(Value::symbol).transpose()?;
    let timeout = fields.next()?.map(Value::uint).transpose()?.unwrap_or(0);
    let dynamic = fields
        .next()?
        .map(Value::boolean)
        .transpose()?
        .unwrap_or(false);
    let (policy, mut support) = dynamic::request(dynamic, fields.next()?)?;
    let mut unsupported = false;
    let mut reject = true;
    if source {
        unsupported = fields
            .next()?
            .map(Value::symbol)
            .transpose()?
            .is_some_and(|mode| mode != b"move");
        if let Some(v) = fields.next()? {
            *filter = source_filter(v)?;
            if !receiver && filter.take().is_some() {
                support = Support::Invalid;
            }
            unsupported |= filter.is_none() && !matches!(v.data, [0] | [0, 0, 0, 0]);
        }
        // The sending endpoint supplies the actual default on Attach.
        if let Some((code, outcome)) = fields.optional_described()? {
            let default = outbound::terminal(code, outcome, None)?;
            unsupported |= !receiver || default.undeliverable;
        }
        if let Some(v) = fields.next()? {
            reject = v.has_symbol(b"amqp:rejected:list")?;
        }
    }
    let volatile = fields
        .next()?
        .map(|v| v.has_symbol(b"rabbitmq:volatile-queue"))
        .transpose()?
        .unwrap_or(false);
    fields.finish()?;
    if source
        && volatile
        && dynamic
        && addr.is_empty()
        && expiry == Some(b"link-detach")
        && timeout == 0
    {
        return Ok(Terminus {
            policy: 0,
            persistent: false,
            outcomes: false,
            expiry,
            address: Some(b"/queues/amq.rabbitmq.reply-to"),
            support: support.restrict(unsupported || durable != 0),
            reject,
        });
    }
    Ok(Terminus {
        policy,
        outcomes: durable == 2,
        persistent: durable == 1 && expiry == Some(b"never") && timeout == 0 && !dynamic,
        expiry,
        address: if !source && !dynamic && durable == 0 {
            address
        } else {
            Some(addr)
        },
        reject,
        support: support.restrict(
            unsupported
                || (dynamic
                    && (!addr.is_empty() || durable != 0 || timeout != 0 || filter.is_some()))
                || durable > 2
                || (durable == 2
                    && (source != receiver || expiry != Some(b"never") || timeout != 0))
                || (source && (volatile || addr == b"/queues/amq.rabbitmq.reply-to")),
        ),
    })
}

impl Link {
    fn decline(
        &mut self,
        receiver: bool,
        sessions: &[Session],
        condition: &[u8],
        out: &mut [u8],
    ) -> Result<usize, Error> {
        if receiver {
            self.decline_receiver(condition, out)
        } else {
            self.respond(sessions, condition, out)
        }
    }

    fn invalid_terminus(&self, container: &[u8], address: &[u8]) -> bool {
        let receiver = self.endpoint.sender().is_some();
        let direct = address == b"/queues/amq.rabbitmq.reply-to";
        ((self.durable_source() || self.durable_target())
            && (container.is_empty() || self.name_len == 0))
            || (self.filter.is_some() && (address == b"/management" || direct))
            || (self.coordinator() && (receiver || self.mode == 1))
            || (receiver && direct && self.mode != 1)
    }

    fn unknown_deliveries(&mut self, unsettled: Option<Value<'_>>) -> bool {
        if self.stream_recovery() {
            return self.mode == 1
                || self
                    .endpoint
                    .sender_mut()
                    .is_none_or(|s| !matches!(s.matches_tags::<true>(unsettled), Ok(true)));
        }
        if self.durable_outcomes() {
            return self.mode == 1
                || self
                    .endpoint
                    .publisher_mut()
                    .is_none_or(|w| w.capture(unsettled).is_err());
        }
        unsettled.is_some_and(|v| {
            !(self.durable_source() || self.durable_target())
                || !matches!((v.tag, v.data), (0xc1, [0]) | (0xd1, [0, 0, 0, 0]))
        })
    }

    fn set_modes(
        &mut self,
        receiver: bool,
        rcv: u8,
        expiry: outbound::Expiry,
        priority: i32,
        maximum: u64,
    ) {
        self.endpoint = if receiver {
            Endpoint::Sender {
                filter_name: [0; 64],
                state: outbound::Sender {
                    receiver_mode: rcv,
                    expiry,
                    priority,
                    maximum,
                    ..Default::default()
                },
            }
        } else if rcv == 1 {
            Endpoint::Second(publisher::Window::default())
        } else {
            Endpoint::First
        };
    }

    fn new(
        name: &[u8],
        handle: u32,
        channel: u16,
        mode: u8,
        count: u32,
        limit: usize,
        target: Target,
    ) -> Result<Self, Error> {
        let mut link = Link {
            target,
            transaction: None,
            endpoint: Endpoint::First,
            channel,
            remote_handle: handle,
            handle,
            name: [0; 255],
            name_len: u8::try_from(name.len()).map_err(|_| Error::Capacity)?,
            address: [0; 255],
            address_len: 0,
            node: [0; 255],
            node_len: 0,
            target_id: 0,
            absolute_expiry: None,

            use_subject: false,
            key: [0; 255],
            key_len: 0,
            filter: None,
            maximum: u64::try_from(limit).map_err(|_| Error::Capacity)?,
            mode,
            count,
            delivery: None,
            partial: None,
            pressure_until: 0,
            closing: false,
            deadline: None,
        };
        super::copy(&mut link.name, name)?;
        Ok(link)
    }

    /// Partial messages and error Detach handshakes have absolute deadlines.
    pub fn arm(&mut self, now: u64) {
        if let Some(window) = self.endpoint.publisher_mut() {
            window.arm(now);
        }
        if self.deadline.is_none() {
            if self.closing {
                self.deadline = Some(now.saturating_add(10_000_000_000));
            } else if self.partial.is_some() || self.suspended() {
                self.deadline = Some(now.saturating_add(30_000_000_000));
            }
        }
    }
    #[must_use]
    pub fn expired(&self, now: u64) -> bool {
        (self.pressure_until != 0 && now >= self.pressure_until)
            || self.deadline.is_some_and(|end| now >= end)
            || (!self.closing && self.endpoint.publisher().is_some_and(|w| w.expired(now)))
    }

    /// Abandon a stalled delivery, keeping the session available to other
    /// links. A peer that also missed the Detach deadline cannot recover.
    /// # Errors
    /// Expired Detach handshake, invalid state or insufficient output.
    pub fn timeout(
        &mut self,
        now: u64,
        pool: &mut impl Payloads,
        out: &mut [u8],
    ) -> Result<usize, Error> {
        if !self.expired(now) || self.closing || self.suspended() {
            return Err(Error::Sequence);
        }
        self.discard(pool);
        let n = self.detach(b"amqp:resource-limit-exceeded", out)?;
        self.arm(now);
        Ok(n)
    }

    fn decline_receiver(&mut self, condition: &[u8], out: &mut [u8]) -> Result<usize, Error> {
        let name = self
            .name
            .get(..usize::from(self.name_len))
            .ok_or(Error::Capacity)?;
        // A sender declining the peer's source must return a null source.
        let n = encode(
            out,
            self.channel,
            0x12,
            10,
            &[
                &[0xa1, self.name_len],
                name,
                &number(self.handle),
                &[0x42, 0x50, self.mode, 0x50, 0, 0x40, 0x40, 0x40, 0x40, 0x43],
            ],
        )?;
        let total = n + self.detach(condition, out.get_mut(n..).ok_or(Error::Capacity)?)?;
        // A receiver may pipeline its first grant before seeing a null
        // Source. It cannot issue deliveries or extend the Detach deadline.
        if self.count == 0
            && let Some(sender) = self.endpoint.sender_mut()
            && sender.unsettled.iter().all(Option::is_none)
        {
            sender.activity = outbound::Activity::Declined;
        }
        Ok(total)
    }

    fn apply_credit(
        &mut self,
        count: Option<u32>,
        credit: Option<u32>,
        drain: Option<bool>,
    ) -> Result<(), Error> {
        if let Some(sender) = self.endpoint.sender_mut() {
            let used = self
                .count
                .wrapping_sub(count.unwrap_or(sender.initial_count));
            sender.credit = credit.unwrap_or(0).saturating_sub(used);
            if sender.credit > 0 && sender.activity == outbound::Activity::NoCredit {
                sender.activity = outbound::Activity::Initial;
            }
            sender.drain = drain.unwrap_or(false);
        } else if count != Some(self.count) {
            return Err(Error::Sequence);
        }
        Ok(())
    }

    #[must_use]
    pub const fn is_exchange(&self) -> bool {
        matches!(
            self.target,
            Target::Fixed { exchange: true, .. } | Target::Relay { exchange: true, .. }
        )
    }
    #[must_use]
    pub fn fixed_routing_key(&self) -> Option<&[u8]> {
        (self.is_exchange() && !self.use_subject).then(|| self.routing_key())
    }
    #[must_use]
    pub fn routing_key(&self) -> &[u8] {
        self.key
            .get(..usize::from(self.key_len))
            .unwrap_or_default()
    }

    fn filter_name(&self) -> &[u8] {
        match &self.endpoint {
            Endpoint::Sender { filter_name, .. } => filter_name,
            _ => &[],
        }
    }

    fn install_filter(&mut self, filter: Option<Filter<'_>>) -> Result<usize, Error> {
        let Some(((kind, name, key), offset)) = filter else {
            return Ok(0);
        };
        let Endpoint::Sender { filter_name, .. } = &mut self.endpoint else {
            return Err(Error::Sequence);
        };
        self.filter = Some((
            u8::try_from(super::copy(filter_name, name)?).map_err(|_| Error::Capacity)?,
            kind,
            u8::try_from(offset.len()).map_err(|_| Error::Capacity)?,
        ));
        if kind == FilterKind::Expressions {
            self.key_len = expressions::parse(key)?.store(&mut self.key)?;
            return Ok(8 + usize::from(self.key_len));
        }
        self.key_len =
            u8::try_from(super::copy(&mut self.key, key)?).map_err(|_| Error::Capacity)?;
        super::copy(
            self.key.get_mut(key.len()..).ok_or(Error::Capacity)?,
            offset,
        )?;
        let overhead = if kind == FilterKind::Stream {
            17 + STREAM_DESCRIPTOR.len() + 3
        } else {
            29
        };
        Ok(overhead + name.len() + key.len() + offset.len())
    }

    fn offset_entry(&self) -> &[u8] {
        let start = usize::from(self.key_len);
        let len = self.filter.map_or(0, |(_, _, n)| usize::from(n));
        self.key.get(start..start + len).unwrap_or_default()
    }

    fn oversized_config(&self) -> bool {
        self.durable_source()
            && self.filter.is_some_and(|(len, _, extra)| {
                21 + usize::from(len)
                    + usize::from(self.key_len)
                    + usize::from(extra)
                    + usize::from(extra != 0)
                    > 336
            })
    }

    /// The empty string is distinct from an unfiltered receiver.
    #[must_use]
    pub fn subject_filter(&self) -> Option<&[u8]> {
        self.source_filter()
            .and_then(|(kind, key)| (kind != FilterKind::Stream).then_some(key))
    }

    #[must_use]
    pub fn source_filter(&self) -> Option<(FilterKind, &[u8])> {
        self.filter.map(|(_, kind, _)| (kind, self.routing_key()))
    }

    /// Translate the negotiated filter into a bounded database predicate.
    /// # Errors
    /// Invalid retained expression or an insufficient program budget.
    pub fn predicate<'a>(
        &'a self,
        out: &'a mut [u8; 255],
    ) -> Result<Option<(FilterKind, &'a [u8])>, Error> {
        Ok(match self.source_filter() {
            Some((FilterKind::Expressions, wire)) => {
                Some((FilterKind::Topic, expressions::parse(wire)?.compile(out)?))
            }
            Some((FilterKind::Selector, expression)) => {
                Some((FilterKind::Topic, compile_selector(expression, out)?))
            }
            Some((FilterKind::Stream, _)) => None,
            other => other,
        })
    }

    /// The negotiated stream position, independent of subject matching.
    /// # Errors
    /// The stored filter no longer contains a valid position.
    pub fn stream_position(&self) -> Result<Option<(&'static str, i64)>, Error> {
        if let Some((FilterKind::Expressions, wire)) = self.source_filter() {
            return Ok(expressions::parse(wire)?.offset);
        }
        let mut extra = self.offset_entry();
        if !extra.is_empty() {
            let Some((FilterKind::Stream, _, wire)) = filter_entry(&mut extra)? else {
                return Err(Error::Encoding);
            };
            return stream_position(wire).map(Some).ok_or(Error::Encoding);
        }
        if let Some((FilterKind::Stream, wire)) = self.source_filter() {
            return stream_position(wire).map(Some).ok_or(Error::Encoding);
        }
        Ok(None)
    }

    fn set_node(&mut self, address: &[u8], receiver: bool) -> Result<(), Error> {
        if let Some(raw) = address.strip_prefix(b"/queues/") {
            self.node_len = unescape(raw, &mut self.node)?;
            if receiver && self.node() == crate::amqp091::publish::DIRECT && raw != self.node() {
                return Err(Error::Encoding);
            }
        } else if !receiver && let Some(raw) = address.strip_prefix(b"/exchanges/") {
            let mut parts = raw.splitn(2, |b| *b == b'/');
            self.node_len = unescape(parts.next().ok_or(Error::Encoding)?, &mut self.node)?;
            let (Target::Fixed { exchange, .. } | Target::Relay { exchange, .. }) =
                &mut self.target
            else {
                return Err(Error::Sequence);
            };
            *exchange = true;
            if let Some(key) = parts.next() {
                if !key.is_empty() {
                    self.key_len = unescape(key, &mut self.key)?;
                }
            } else {
                self.use_subject = true;
            }
        } else if !address.is_empty()
            && !address.contains(&b'/')
            && !address.contains(&0)
            && !address.starts_with(b"amq.")
            && core::str::from_utf8(address).is_ok()
        {
            self.node_len =
                u8::try_from(super::copy(&mut self.node, address)?).map_err(|_| Error::Capacity)?;
        } else {
            return Err(Error::Encoding);
        }
        Ok(())
    }

    /// An anonymous target selects a new node for every delivery.
    #[must_use]
    pub const fn relay(&self) -> bool {
        matches!(self.target, Target::Relay { .. })
    }

    /// Pin the resolved node only for the current delivery.
    /// # Errors
    /// Missing delivery or invalid database identity.
    pub fn resolve_relay(&mut self, id: i64) -> Result<(), Error> {
        if !self.relay() || self.partial.is_none() || id <= 0 || self.node_len == 0 {
            return Err(Error::Sequence);
        }
        self.target_id = id;
        Ok(())
    }

    /// A plain name is literal, unlike an escaped /queues/ path.
    #[must_use]
    pub fn plain_queue(&self) -> bool {
        matches!(
            self.target,
            Target::Fixed {
                exchange: false,
                ..
            }
        ) && self.address_len != 0
            && self.address.first() != Some(&b'/')
    }

    #[must_use]
    pub fn node(&self) -> &[u8] {
        self.node
            .get(..usize::from(self.node_len))
            .unwrap_or_default()
    }
    #[must_use]
    pub const fn absolute_expiry(&self) -> Option<i64> {
        self.absolute_expiry
    }
    #[must_use]
    pub const fn target_id(&self) -> i64 {
        self.target_id
    }
    /// Local session slot, or `u16::MAX` for a suspended terminus after End.
    #[must_use]
    pub const fn channel(&self) -> u16 {
        self.channel
    }

    fn detach(&mut self, condition: &[u8], out: &mut [u8]) -> Result<usize, Error> {
        self.pressure_until = 0;
        self.closing = true;
        // Preserve delivery IDs until the matching Detach so a late
        // Disposition cannot accidentally settle a different link.
        self.deadline = None;
        let n = u8::try_from(condition.len()).map_err(|_| Error::Capacity)?;
        let size = n.checked_add(3).ok_or(Error::Capacity)?;
        encode(
            out,
            self.channel,
            0x16,
            3,
            &[
                &number(self.handle),
                &[0x41, 0, 0x53, 0x1d, 0xc0, size, 1, 0xa3, n],
                condition,
            ],
        )
    }

    // A failed transfer still consumed a session window slot. Restore it
    // independently so an unrelated link on this session can keep sending.
    fn stop(
        &mut self,
        session: &Session,
        condition: &[u8],
        out: &mut [u8],
    ) -> Result<usize, Error> {
        let n = self.detach(condition, out)?;
        Ok(n + session.window(self.channel, out.get_mut(n..).ok_or(Error::Capacity)?)?)
    }

    fn sender_flow(
        &self,
        sender: &outbound::Sender,
        session: &Session,
        active: Option<bool>,
        out: &mut [u8],
    ) -> Result<usize, Error> {
        let mut storage;
        let props: &[u8] = if sender.acquisition.is_some() {
            storage = [0; 40];
            sender.flow_properties(active, &mut storage)?
        } else {
            match active {
                None => b"",
                Some(true) => b"\x40\xc1\x13\x02\xa3\x0frabbitmq:active\x41",
                Some(false) => b"\x40\xc1\x13\x02\xa3\x0frabbitmq:active\x42",
            }
        };
        encode(
            out,
            self.channel,
            0x13,
            if props.is_empty() { 9 } else { 11 },
            &[
                &number(session.next_incoming),
                &[0x52, super::INCOMING_WINDOW],
                serial(&number(session.next_outgoing)),
                b"\x52\x01",
                [
                    number(self.handle),
                    number(self.count),
                    number(sender.credit),
                ]
                .as_flattened(),
                &[0x40, if sender.drain { 0x41 } else { 0x42 }],
                props,
            ],
        )
    }

    fn terminus_overhead(&self) -> usize {
        if self.endpoint.sender().is_none() {
            let (expiry, tail) = self.publisher_tail();
            return expiry.len() + tail.len();
        }
        let (_, padding, default) = self.source_default();
        let expiry = if let Some(policy) = self.expiry_encoding() {
            policy.len()
                - if self.filter.is_some() || self.dynamic() {
                    2
                } else {
                    0
                }
        } else {
            0
        };
        padding.len() + default.len() + expiry
    }
    fn flow(&self, session: &Session, out: &mut [u8]) -> Result<usize, Error> {
        if let Some(sender) = self.endpoint.sender() {
            return self.sender_flow(sender, session, None, out);
        }
        // A delivery spends one credit on its first frame. The session
        // charges every frame, including continuations, against its window.
        let grant = if self.management() || self.coordinator() {
            1
        } else {
            super::INCOMING_WINDOW
        };
        let credit = grant
            .checked_sub(
                u8::from(self.partial.is_some())
                    + self.endpoint.publisher().map_or(0, publisher::Window::held),
            )
            .ok_or(Error::Sequence)?;
        encode(
            out,
            self.channel,
            0x13,
            7,
            &[
                &number(session.next_incoming),
                &[0x52, super::INCOMING_WINDOW],
                serial(&number(session.next_outgoing)),
                b"\x52\x01",
                &number(self.handle),
                &number(self.count),
                &[0x52, if self.pressure_until == 0 { credit } else { 0 }],
            ],
        )
    }

    /// Update publisher credit without stopping the session window. A peer
    /// may still have transfers in flight against previously granted credit.
    /// # Errors
    /// Invalid session or insufficient output. Retry with a larger buffer.
    pub fn pressure(
        &mut self,
        sessions: &[Session],
        high: bool,
        now: u64,
        out: &mut [u8],
    ) -> Result<usize, Error> {
        if high == (self.pressure_until != 0)
            || self.endpoint.sender().is_some()
            || self.closing
            || (self.target_id <= 0 && !self.relay())
            || self.management()
            || self.coordinator()
        {
            return Ok(0);
        }
        let previous = self.pressure_until;
        self.pressure_until = if high {
            now.saturating_add(30_000_000_000)
        } else {
            0
        };
        // A suspended publisher may have no session until reattachment.
        if self.suspended() {
            return Ok(0);
        }
        sessions
            .get(usize::from(self.channel))
            .ok_or(Error::Sequence)
            .and_then(|session| self.flow(session, out))
            .inspect_err(|_| self.pressure_until = previous)
    }

    /// Finalize node lookup. None denotes unavailable storage, zero a missing node.
    /// # Errors
    /// Invalid slot, database result or insufficient output.
    pub fn attached(
        &mut self,
        sessions: &[Session],
        id: Option<i64>,
        out: &mut [u8],
    ) -> Result<usize, Error> {
        self.attached_with_pressure(sessions, id, None, out)
    }

    /// During a buffer alarm, start a new publisher at zero credit.
    /// Supply the current monotonic time in nanoseconds when under pressure.
    /// # Errors
    /// Invalid session, database result or insufficient output.
    pub fn attached_with_pressure(
        &mut self,
        sessions: &[Session],
        id: Option<i64>,
        pressure_since: Option<u64>,
        out: &mut [u8],
    ) -> Result<usize, Error> {
        self.pressure_until = pressure_since.map_or(0, |now| now.saturating_add(30_000_000_000));
        if self.relay() {
            return self.respond(sessions, b"", out);
        }
        let condition: &[u8] = match id {
            Some(-403) if self.durable_target() => b"amqp:unauthorized-access",
            Some(-405) if self.durable_target() => b"amqp:resource-locked",
            Some(-406) if self.durable_target() => b"amqp:precondition-failed",
            Some(0) => b"amqp:not-found",
            Some(_) if self.dynamic() && self.node_len == 0 => return Err(Error::Sequence),
            // A level-two attachment must reconcile its database row first.
            Some(n) if n > 0 && self.durable_outcomes() => return Err(Error::Sequence),
            Some(n) if n > 0 => {
                self.target_id = n;
                b""
            }
            Some(-506) | None => b"amqp:resource-limit-exceeded",
            _ => return Err(Error::Encoding),
        };
        self.respond(sessions, condition, out)
    }

    /// Refuse a sender before granting credit or revealing node existence.
    /// # Errors
    /// Invalid session or insufficient output capacity.
    pub fn unauthorized(&mut self, sessions: &[Session], out: &mut [u8]) -> Result<usize, Error> {
        self.respond(sessions, b"amqp:unauthorized-access", out)
    }

    /// Configuration durability for a publisher on a fixed queue or exchange.
    #[must_use]
    pub fn durable_target(&self) -> bool {
        matches!(
            self.target,
            Target::Fixed {
                expiry: outbound::Expiry::Durable | outbound::Expiry::Outcomes,
                ..
            }
        ) && self.endpoint.sender().is_none()
    }

    /// The database also checks the node identity and authenticated account.
    #[must_use]
    pub fn target_config(&self) -> [u8; 3] {
        [
            if self.durable_outcomes() { 2 } else { 1 },
            self.mode,
            u8::from(self.endpoint.publisher().is_some()),
        ]
    }

    /// Serialize a durable target, distinguishing subject routing from a fixed empty key.
    /// # Errors
    /// The caller did not reserve space for the settings and routing key.
    pub fn target_settings<'a>(&self, out: &'a mut [u8]) -> Result<&'a [u8], Error> {
        let mut n = super::copy(out, &self.target_config())?;
        if self.is_exchange() {
            let key = self.fixed_routing_key();
            *out.get_mut(n).ok_or(Error::Capacity)? = u8::from(key.is_some());
            n += 1;
            n += super::copy(
                out.get_mut(n..).ok_or(Error::Capacity)?,
                key.unwrap_or_default(),
            )?;
        }
        out.get(..n).ok_or(Error::Capacity)
    }

    /// A closing link must release its lease before the Detach is sent.
    #[must_use]
    pub fn owns_target(&self) -> bool {
        self.durable_target() && !self.closing
    }

    fn target_expiry(&self) -> Option<outbound::Expiry> {
        match self.target {
            Target::Fixed { expiry, .. } | Target::Dynamic { expiry, .. } => Some(expiry),
            _ => None,
        }
    }

    fn publisher_tail(&self) -> (&'static [u8], &'static [u8]) {
        let expiry: &[u8] = match self.target_expiry() {
            Some(outbound::Expiry::Outcomes) => b"\x52\x02\xa3\x05never",
            Some(outbound::Expiry::Durable) => b"\x52\x01\xa3\x05never",
            Some(outbound::Expiry::Connection) => outbound::CONNECTION_EXPIRY,
            Some(outbound::Expiry::Detach) => b"@\xa3\x0blink-detach",
            _ => b"",
        };
        // Dynamic node fields already include null durability and expiry.
        let tail = dynamic::tail(self.lifetime());
        (
            expiry,
            if expiry.is_empty() {
                tail
            } else {
                tail.strip_prefix(b"@@").unwrap_or(tail)
            },
        )
    }

    fn respond(
        &mut self,
        sessions: &[Session],
        condition: &[u8],
        out: &mut [u8],
    ) -> Result<usize, Error> {
        self.publisher_reply(sessions, condition, b"@", out)
    }

    fn publisher_reply(
        &mut self,
        sessions: &[Session],
        condition: &[u8],
        unsettled: &[u8],
        out: &mut [u8],
    ) -> Result<usize, Error> {
        let session = sessions
            .get(usize::from(self.channel))
            .ok_or(Error::Sequence)?;
        let name = self
            .name
            .get(..usize::from(self.name_len))
            .ok_or(Error::Capacity)?;
        let address = self
            .address
            .get(..usize::from(self.address_len))
            .ok_or(Error::Capacity)?;
        let mut target = [0; 288];
        let target = if self.coordinator() && condition.is_empty() {
            transactions::COORDINATOR
        } else if self.relay() && condition.is_empty() {
            b"\0\x53\x29\x45"
        } else if condition.is_empty() {
            let (expiry, tail) = self.publisher_tail();
            let size = (u32::from(self.address_len)
                + 6
                + u32::try_from(expiry.len() + tail.len()).map_err(|_| Error::Capacity)?)
            .to_be_bytes();
            super::copy(&mut target, &[0, 0x53, 0x29, 0xd0])?;
            super::copy(target.get_mut(4..).ok_or(Error::Capacity)?, &size)?;
            super::copy(
                target.get_mut(8..).ok_or(Error::Capacity)?,
                &[
                    0,
                    0,
                    0,
                    if self.dynamic() {
                        6
                    } else if expiry.is_empty() {
                        1
                    } else {
                        3
                    },
                    0xa1,
                    self.address_len,
                ],
            )?;
            super::copy(target.get_mut(14..).ok_or(Error::Capacity)?, address)?;
            let start = 14 + address.len();
            super::copy(target.get_mut(start..).ok_or(Error::Capacity)?, expiry)?;
            let end = start + expiry.len();
            super::copy(target.get_mut(end..).ok_or(Error::Capacity)?, tail)?;
            target.get(..end + tail.len()).ok_or(Error::Capacity)?
        } else {
            &[0x40][..]
        };
        let n = encode(
            out,
            self.channel,
            0x12,
            11,
            &[
                &[0xa1, self.name_len],
                name,
                &number(self.handle),
                &[
                    0x41,
                    0x50,
                    self.mode,
                    0x50,
                    u8::from(self.endpoint.publisher().is_some()),
                    0,
                    0x53,
                    0x28,
                    0x45,
                ],
                target,
                unsettled,
                b"@@\x80",
                &self.maximum.to_be_bytes(),
            ],
        )?;
        let tail = out.get_mut(n..).ok_or(Error::Capacity)?;
        Ok(n + if condition.is_empty() {
            self.flow(session, tail)?
        } else {
            self.detach(condition, tail)?
        })
    }

    /// Refuse a completed delivery and restore the shared session window.
    /// # Errors
    /// Missing session or short output.
    pub fn deny_transfer(&mut self, sessions: &[Session], out: &mut [u8]) -> Result<usize, Error> {
        let session = sessions
            .get(usize::from(self.channel))
            .ok_or(Error::Sequence)?;
        if self.relay() {
            let condition: &[u8] = if self.node_len == 0 {
                b"amqp:invalid-field"
            } else {
                b"amqp:unauthorized-access"
            };
            return self.relay_error(session, condition, out);
        }
        self.stop(session, b"amqp:unauthorized-access", out)
    }

    /// An unsettled posting rejected before enlistment can be reported
    /// individually without aborting other work on the coordinator.
    #[must_use]
    pub const fn relay_rejectable(&self) -> bool {
        matches!(self.target, Target::Relay { reject: true, .. }) && self.delivery.is_some()
    }

    fn relay_error(
        &mut self,
        session: &Session,
        condition: &[u8],
        out: &mut [u8],
    ) -> Result<usize, Error> {
        let Target::Relay {
            reject, tag_len, ..
        } = self.target
        else {
            return Err(Error::Sequence);
        };
        let transaction = self.transaction.take();
        let delivery = self.delivery.take();
        if transaction.is_some() && delivery.is_none() {
            // The coordinator reports the rollback at discharge.
            return self.flow(session, out);
        }
        let len = u8::try_from(condition.len()).map_err(|_| Error::Capacity)?;
        let tag = self
            .address
            .get(..usize::from(tag_len))
            .ok_or(Error::Capacity)?;
        let map = tag_len.checked_add(17).ok_or(Error::Capacity)?;
        let size = map
            .checked_add(6)
            .and_then(|n| n.checked_add(len))
            .ok_or(Error::Capacity)?;
        let header = [0, 0x53, 0x1d, 0xc0, size, 3, 0xa3, len];
        let info = [0x40, 0xc1, map, 2, 0xa3, 12];
        let binary = [0xa0, tag_len];
        let n = if let Some(id) = delivery.filter(|_| reject) {
            let settled = if let Some(w) = self.endpoint.publisher_mut().filter(|w| w.current) {
                w.record(id, if transaction.is_some() { 0x34 } else { 0x25 })?;
                0x42
            } else {
                0x41
            };
            let rejected_size = size.checked_add(6).ok_or(Error::Capacity)?;
            let mut wrap = [0; 16];
            let tx: &[u8] = if let Some(token) = transaction {
                let length = rejected_size.checked_add(16).ok_or(Error::Capacity)?;
                super::copy(&mut wrap, &[0, 0x53, 0x34, 0xc0, length, 2, 0xa0, 8])?;
                super::copy(
                    wrap.get_mut(8..).ok_or(Error::Capacity)?,
                    &token.to_be_bytes(),
                )?;
                &wrap
            } else {
                b""
            };
            let rejected = [0, 0x53, 0x25, 0xc0, rejected_size, 1];
            encode(
                out,
                self.channel,
                0x15,
                5,
                &[
                    &[0x41],
                    &number(id),
                    &[0x40, settled],
                    tx,
                    &rejected,
                    &header,
                    condition,
                    &info,
                    b"delivery-tag",
                    &binary,
                    tag,
                ],
            )?
        } else {
            self.pressure_until = 0;
            self.closing = true;
            self.deadline = None;
            // Restore session credit before the terminal link frame. The
            // next response may belong to a different link (e.g. Discharge).
            let n = session.window(self.channel, out)?;
            return Ok(n + encode(
                out.get_mut(n..).ok_or(Error::Capacity)?,
                self.channel,
                0x16,
                3,
                &[
                    &number(self.handle),
                    &[0x41],
                    &header,
                    condition,
                    &info,
                    b"delivery-tag",
                    &binary,
                    tag,
                ],
            )?);
        };
        Ok(n + if self.refresh_due(session) {
            self.flow(session, out.get_mut(n..).ok_or(Error::Capacity)?)?
        } else {
            0
        })
    }

    /// Settle only after the backend has determined the publish outcome.
    /// # Errors
    /// Missing session or short output.
    pub fn published(
        &mut self,
        sessions: &[Session],
        outcome: Outcome,
        out: &mut [u8],
    ) -> Result<usize, Error> {
        let session = sessions
            .get(usize::from(self.channel))
            .ok_or(Error::Sequence)?;
        if self.relay() && outcome == Outcome::Deleted {
            return self.relay_error(session, b"amqp:not-found", out);
        }
        self.publish_reply(session, outcome, out)
    }

    fn publish_reply(
        &mut self,
        session: &Session,
        outcome: Outcome,
        out: &mut [u8],
    ) -> Result<usize, Error> {
        let transaction = self.transaction.take();
        let n = if let Some(id) = self.delivery.take() {
            let state = if outcome == Outcome::Accepted {
                0x24
            } else {
                0x26
            };
            let settled = if let Some(w) = self.endpoint.publisher_mut().filter(|w| w.current) {
                w.record(id, if transaction.is_some() { 0x34 } else { state })?;
                0x42
            } else {
                0x41
            };
            if let Some(tx) = transaction {
                encode(
                    out,
                    self.channel,
                    0x15,
                    5,
                    &[
                        &[0x41],
                        &number(id),
                        &[0x40, settled, 0, 0x53, 0x34, 0xc0, 15, 2, 0xa0, 8],
                        &tx.to_be_bytes(),
                        &[0, 0x53, state, 0x45],
                    ],
                )?
            } else {
                encode(
                    out,
                    self.channel,
                    0x15,
                    5,
                    &[&[0x41], &number(id), &[0x40, settled, 0, 0x53, state, 0x45]],
                )?
            }
        } else {
            0
        };
        let tail = out.get_mut(n..).ok_or(Error::Capacity)?;
        Ok(n + if outcome == Outcome::Deleted {
            self.stop(session, b"amqp:resource-deleted", tail)?
        } else if self.refresh_due(session)
            || (n == 0 && (transaction.is_some() || outcome != Outcome::Accepted))
        {
            self.flow(session, tail)?
        } else {
            0
        })
    }

    // Refresh on both serial clocks. Interleaved links share the session
    // window, while a fragmented delivery spends just one link credit.
    // The interval divides 2^32, so wrap cannot delay a refresh.
    fn refresh_due(&self, session: &Session) -> bool {
        const INTERVAL: u32 = (super::INCOMING_WINDOW / 2) as u32;
        self.count.is_multiple_of(INTERVAL) || session.next_incoming.is_multiple_of(INTERVAL)
    }
}

/// Startup-allocated storage shared between active links. Tokens are local
/// to the caller, never supplied by a peer.
pub trait Payloads {
    fn limit(&self) -> usize;
    fn acquire(&mut self) -> Option<u64>;
    fn bytes(&mut self, token: u64) -> Option<&mut [u8]>;
    fn release(&mut self, token: u64);
}

#[derive(Clone, Copy, Debug)]
struct Partial {
    // Replayed transfers count bytes without retaining payloads.
    token: Option<u64>,
    used: usize,
    id: u32,
    tag: [u8; 32],
    tag_len: u8,
}

struct Transfer<'a> {
    receiver_mode: Option<u8>,
    transaction: Option<u64>,
    id: Option<u32>,
    tag: Option<&'a [u8]>,
    format: Option<u32>,
    settled: Option<bool>,
    more: bool,
    aborted: bool,
    resume: bool,
    terminal: Option<u8>,
}

impl<'a> Transfer<'a> {
    fn read(mut fields: Fields<'a>) -> Result<Self, Error> {
        let id = fields.next()?.map(Value::uint).transpose()?;
        let tag = fields.next()?.map(Value::binary).transpose()?;
        let format = fields.next()?.map(Value::uint).transpose()?;
        let settled = fields.next()?.map(Value::boolean).transpose()?;
        let more = fields
            .next()?
            .map(Value::boolean)
            .transpose()?
            .unwrap_or(false);
        let receiver_mode = fields.next()?.map(Value::byte).transpose()?;
        let mut terminal = None;
        let transaction = if let Some((code, mut state)) = fields.optional_described()? {
            if code == 0x34 {
                let id = transactions::id(state.required()?)?;
                if state.next()?.is_some() {
                    return Err(Error::Encoding);
                }
                state.finish()?;
                Some(id)
            } else {
                outbound::terminal(code, state, None)?;
                terminal = Some(code);
                None
            }
        } else {
            None
        };
        let resume = fields
            .next()?
            .map(Value::boolean)
            .transpose()?
            .unwrap_or(false);
        let aborted = fields
            .next()?
            .map(Value::boolean)
            .transpose()?
            .unwrap_or(false);
        fields.next()?.map(Value::boolean).transpose()?;
        fields.finish()?;
        Ok(Self {
            receiver_mode,
            transaction,
            id,
            tag,
            format,
            settled,
            more,
            aborted,
            resume,
            terminal,
        })
    }
}

impl Link {
    /// Release any message reservation after copying the completed publish
    /// into a database request, or when dropping this link.
    pub fn discard(&mut self, pool: &mut impl Payloads) {
        if let Some(part) = self.partial.take() {
            if let Some(token) = part.token {
                pool.release(token);
            }
            self.deadline = None;
        }
    }

    /// Move the completed exchange delivery into Basic storage layout.
    /// Ownership of the reservation passes to the caller on success.
    /// # Errors
    /// Invalid reservation or inconsistent lengths.
    pub fn take_exchange(
        &mut self,
        pool: &mut impl Payloads,
        length: usize,
        properties: &[u8],
    ) -> Result<(u64, crate::amqp091::publish::Publish), Error> {
        if (!self.is_exchange() && self.transaction.is_none()) || self.target_id <= 0 {
            return Err(Error::Sequence);
        }
        let part = self.partial.ok_or(Error::Sequence)?;
        let src = part.used.checked_sub(length).ok_or(Error::Capacity)?;
        let total = properties
            .len()
            .checked_add(length)
            .ok_or(Error::Capacity)?;
        let token = part.reservation()?;
        let bytes = pool.bytes(token).ok_or(Error::Capacity)?;
        if part.used > bytes.len() || total > bytes.len() {
            return Err(Error::Capacity);
        }
        let publish = crate::amqp091::publish::Publish::converted(
            if self.is_exchange() { self.node() } else { &[] },
            if self.is_exchange() {
                self.routing_key()
            } else {
                self.node()
            },
            self.target_id,
            self.absolute_expiry,
            properties,
            total,
        )
        .map_err(|_| Error::Capacity)?;
        bytes.copy_within(src..part.used, properties.len());
        super::copy(bytes, properties)?;
        self.partial = None;
        self.deadline = None;
        Ok((token, publish))
    }

    /// Borrow the stored body from the final frame or the assembly slot.
    /// # Errors
    /// Inconsistent length or reservation.
    pub fn payload<'a>(
        &self,
        pool: &'a mut impl Payloads,
        frame: &'a [u8],
        length: usize,
    ) -> Result<&'a [u8], Error> {
        let data = if let Some(part) = self.partial {
            pool.bytes(part.reservation()?)
                .ok_or(Error::Capacity)?
                .get(..part.used)
                .ok_or(Error::Capacity)?
        } else {
            frame
        };
        let start = data.len().checked_sub(length).ok_or(Error::Capacity)?;
        data.get(start..).ok_or(Error::Capacity)
    }

    fn fail(
        &mut self,
        pool: &mut impl Payloads,
        session: &Session,
        condition: &[u8],
        out: &mut [u8],
    ) -> Result<Action, Error> {
        self.discard(pool);
        self.stop(session, condition, out).map(Action::Reply)
    }

    fn control_command(
        &mut self,
        decoded: Result<Command, Error>,
        index: usize,
        pool: &mut impl Payloads,
        session: &Session,
        out: &mut [u8],
    ) -> Result<Action, Error> {
        if self.delivery.is_none() || self.transaction.is_some() {
            return self.fail(pool, session, b"amqp:invalid-field", out);
        }
        let Ok(command) = decoded else {
            return self.fail(pool, session, b"amqp:decode-error", out);
        };
        self.discard(pool);
        Ok(Action::Control { index, command })
    }

    fn failed_range(&self, channel: u16, receiver: bool, first: u32, last: u32) -> bool {
        if !self.closing || self.channel != channel {
            return false;
        }
        if receiver {
            return self.matching(first, last).next().is_some();
        }
        let contains = |id: u32| id.wrapping_sub(first) <= last.wrapping_sub(first);
        self.delivery.is_some_and(contains)
            || self
                .endpoint
                .publisher()
                .is_some_and(|w| w.intersects(first, last))
    }

    fn refuse_transfer(
        &mut self,
        session: &mut Session,
        mut fields: Fields<'_>,
        pool: &mut impl Payloads,
        out: &mut [u8],
    ) -> Result<Action, Error> {
        // The rejected delivery still consumes its session delivery ID.
        if let Some(id) = fields.next()?.map(Value::uint).transpose()?
            && session.next_delivery.is_none_or(|next| next == id)
        {
            session.next_delivery = Some(id.wrapping_add(1));
        }
        if self.endpoint.sender().is_some() {
            return self.fail(pool, session, b"amqp:illegal-state", out);
        }
        self.discard(pool);
        self.cancel(b"amqp:link:transfer-limit-exceeded", out)
            .map(Action::Reply)
    }

    fn prepare_transfer(
        &mut self,
        session: &mut Session,
        t: &Transfer<'_>,
        pool: &mut impl Payloads,
        out: &mut [u8],
    ) -> Result<Option<Action>, Error> {
        let starting = self.partial.is_none();
        if let Some(part) = &self.partial {
            if (t.transaction.is_some() && self.transaction != t.transaction)
                || t.id.is_some_and(|id| id != part.id)
                || t.tag
                    .is_some_and(|tag| Some(tag) != part.tag.get(..usize::from(part.tag_len)))
                || (self.delivery.is_none() && t.settled == Some(false))
            {
                return self
                    .fail(pool, session, b"amqp:invalid-field", out)
                    .map(Some);
            }
            if t.settled == Some(true) {
                self.delivery = None;
            }
        } else {
            let Some(id) =
                t.id.filter(|id| session.next_delivery.is_none_or(|next| next == *id))
            else {
                return session
                    .end_error(self.channel, b"amqp:invalid-field", out)
                    .map(Some);
            };
            session.next_delivery = Some(id.wrapping_add(1));
            self.count = self.count.wrapping_add(1);
            self.delivery = (!t.settled.unwrap_or(false)).then_some(id);
            let Some(tag) = t.tag.filter(|tag| tag.len() <= 32) else {
                return self
                    .fail(pool, session, b"amqp:invalid-field", out)
                    .map(Some);
            };
            if t.resume {
                let Some(window) = self.endpoint.publisher_mut().filter(|_| {
                    matches!(self.target, Target::Fixed { .. } | Target::Dynamic { .. })
                        && t.transaction.is_none()
                }) else {
                    return self
                        .fail(pool, session, b"amqp:not-implemented", out)
                        .map(Some);
                };
                if let Some(condition) = window.resume_transfer(id, tag) {
                    return self.fail(pool, session, condition, out).map(Some);
                }
            } else if let Some(window) = self.endpoint.publisher_mut()
                && let Some(condition) = window.prepare(id, tag)?
            {
                return self.fail(pool, session, condition, out).map(Some);
            }
            if let Target::Relay { tag_len, .. } = &mut self.target {
                // A relay has no fixed address. Retain the delivery tag here
                // until settlement, including after releasing the payload.
                *tag_len = u8::try_from(super::copy(&mut self.address, tag)?)
                    .map_err(|_| Error::Capacity)?;
            }
            self.transaction = t.transaction;
            if (t.more
                || self.management()
                || (!t.resume && (self.is_exchange() || self.relay()))
                || self.transaction.is_some())
                && !t.aborted
            {
                if t.more && t.format.is_none() {
                    return self
                        .fail(pool, session, b"amqp:invalid-field", out)
                        .map(Some);
                }
                let mut part = Partial::new(id, tag)?;
                if !t.resume {
                    let Some(token) = pool.acquire() else {
                        return self
                            .fail(pool, session, b"amqp:resource-limit-exceeded", out)
                            .map(Some);
                    };
                    part.token = Some(token);
                }
                self.partial = Some(part);
            }
        }
        if t.aborted {
            self.transaction = None;
            self.discard(pool);
            self.delivery = None;
            return self.flow(session, out).map(Action::Reply).map(Some);
        }
        if !self.receiver_mode(t.receiver_mode, starting) {
            return self
                .fail(pool, session, b"amqp:invalid-field", out)
                .map(Some);
        }
        let replay = self.endpoint.publisher().filter(|w| w.replay);
        if t.format.unwrap_or(0)!=0
            || (t.resume && replay.is_none())
            || t.terminal.is_some_and(|code| replay.is_none_or(|w| !w.matches_outcome(code)))
            // An earlier sender Disposition may have settled a fragment.
            || (self.mode == 0 && t.settled == Some(true) && replay.is_none())
            || (self.mode == 1 && !t.more && self.delivery.is_some())
        {
            return self
                .fail(pool, session, b"amqp:not-implemented", out)
                .map(Some);
        }
        Ok(None)
    }

    fn transfer(
        &mut self,
        index: usize,
        session: &mut Session,
        t: &Transfer<'_>,
        body: &[u8],
        pool: &mut impl Payloads,
        out: &mut [u8],
    ) -> Result<Action, Error> {
        if let Some(action) = self.prepare_transfer(session, t, pool, out)? {
            return Ok(action);
        }
        let limit = pool.limit();
        let start = self.partial.as_ref().map_or(0, |part| part.used);
        let Some(end) = start.checked_add(body.len()).filter(|&n| n <= limit) else {
            return self.fail(pool, session, b"amqp:link:message-size-exceeded", out);
        };
        if let Some(window) = self.endpoint.publisher_mut().filter(|w| w.replay) {
            // The tag already identifies the outcome. Replays must not
            // compete with new deliveries for shared message slots.
            if t.more {
                self.partial.as_mut().ok_or(Error::Sequence)?.used = end;
                return session.window(self.channel, out).map(Action::Reply);
            }
            let outcome = window.replay_outcome(self.delivery.is_none())?;
            self.discard(pool);
            let Some(outcome) = outcome else {
                self.delivery = None;
                return self.flow(session, out).map(Action::Reply);
            };
            return self.publish_reply(session, outcome, out).map(Action::Reply);
        }
        let data = if let Some(part) = &mut self.partial {
            let slot = pool.bytes(part.reservation()?).ok_or(Error::Capacity)?;
            slot.get_mut(part.used..end)
                .ok_or(Error::Capacity)?
                .copy_from_slice(body);
            part.used = end;
            if t.more {
                // Reopen only the session window. This message still owns
                // its link credit until abort or database completion.
                return session.window(self.channel, out).map(Action::Reply);
            }
            slot.get(..end).ok_or(Error::Capacity)?
        } else {
            body
        };
        if self.management() {
            if self.transaction.is_some() || management::decode(data, out).is_err() {
                return self.fail(pool, session, b"amqp:invalid-field", out);
            }
            return Ok(Action::Manage {
                index,
                length: data.len(),
            });
        }
        if self.coordinator() {
            let decoded = command(data);
            return self.control_command(decoded, index, pool, session, out);
        }
        match inbound::decode(data, out, &mut self.absolute_expiry) {
            Ok((length, properties, inbound::Addresses { subject, to }))
                if length.saturating_add(properties) <= limit =>
            {
                if let Target::Relay { exchange, .. } = &mut self.target {
                    *exchange = false;
                    self.use_subject = false;
                    self.key_len = 0;
                    self.node_len = 0;
                    self.target_id = 0;
                    if to.len() > 255
                        || self.set_node(to, false).is_err()
                        || (self.use_subject && subject.len() > 255)
                    {
                        // Let the runtime mark a transaction rollback-only.
                        self.node_len = 0;
                        self.use_subject = false;
                    }
                }
                if self.use_subject {
                    let Ok(len) = u8::try_from(subject.len()) else {
                        return self.fail(pool, session, b"amqp:invalid-field", out);
                    };
                    super::copy(&mut self.key, subject)?;
                    self.key_len = len;
                }
                Ok(Action::Publish {
                    index,
                    length,
                    properties,
                })
            }
            Ok(_) | Err(Error::Capacity) => {
                self.fail(pool, session, b"amqp:link:message-size-exceeded", out)
            }
            Err(_) => self.fail(pool, session, b"amqp:not-implemented", out),
        }
    }
}

impl Session {
    fn window(&self, channel: u16, out: &mut [u8]) -> Result<usize, Error> {
        self.window_state(channel, false, out)
    }

    fn window_state(&self, channel: u16, request: bool, out: &mut [u8]) -> Result<usize, Error> {
        encode(
            out,
            channel,
            0x13,
            if request { 10 } else { 4 },
            &[
                &number(self.next_incoming),
                &[0x52, super::INCOMING_WINDOW],
                serial(&number(self.next_outgoing)),
                b"\x52\x01",
                if request { b"@@@@@A" } else { b"" },
            ],
        )
    }

    fn end_error(
        &mut self,
        channel: u16,
        condition: &[u8],
        out: &mut [u8],
    ) -> Result<Action, Error> {
        let length = super::error_frame(out, channel, 0x17, condition)?;
        // Expired until the runtime arms the deadline before writing End.
        self.ending = Some(0);
        Ok(Action::End { channel, length })
    }

    fn peer_flow(
        &mut self,
        channel: u16,
        mut fields: Fields<'_>,
        links: &mut [Option<Link>],
        out: &mut [u8],
    ) -> Result<Action, Error> {
        let incoming = fields.next()?.map(Value::uint).transpose()?.unwrap_or(0);
        let incoming_window = fields.required()?.uint()?;
        let outgoing = fields.required()?.uint()?;
        let outgoing_window = fields.required()?.uint()?;
        let handle = fields.next()?.map(Value::uint).transpose()?;
        let count = fields.next()?.map(Value::uint).transpose()?;
        let credit = fields.next()?.map(Value::uint).transpose()?;
        let available = fields.next()?.map(Value::uint).transpose()?;
        let drain = fields.next()?.map(Value::boolean).transpose()?;
        let echo = fields
            .next()?
            .map(Value::boolean)
            .transpose()?
            .unwrap_or(false);
        let acquisition = fields
            .next()?
            .map(Value::flow_transaction)
            .transpose()?
            .flatten();
        fields.finish()?;
        // Flow reports the peer's transfer sequence (AMQP 2.5.6).
        // Reject rewinds and the ambiguous half-range in serial arithmetic.
        // The outstanding span fits in one uint window. Measure from the
        // previous report so a valid advance can cross zero, but never
        // acknowledge an unsent frame or rewind the peer's receive cursor.
        let pending = self.next_outgoing.wrapping_sub(self.peer_next_incoming);
        let advance = incoming.wrapping_sub(self.peer_next_incoming);
        if outgoing.wrapping_sub(self.next_incoming) >= 1 << 31 || advance > pending {
            return self.end_error(channel, b"amqp:session:window-violation", out);
        }
        let link = if let Some(handle) = handle {
            let Some((index, link)) = links
                .iter_mut()
                .enumerate()
                .filter_map(|(i, l)| l.as_mut().map(|l| (i, l)))
                .find(|(_, l)| l.channel == channel && l.remote_handle == handle && !l.suspended())
            else {
                return self.end_error(channel, b"amqp:session:unattached-handle", out);
            };
            if link.closing {
                let Some(sender) = link.endpoint.sender_mut().filter(|s| {
                    s.activity == outbound::Activity::Declined
                        && count == Some(0)
                        && credit.is_some()
                        && available.is_none()
                        && drain != Some(true)
                        && !echo
                        && acquisition.is_none()
                }) else {
                    return self.end_error(channel, b"amqp:session:errant-link", out);
                };
                // Apply only session windows. Further handle traffic is errant.
                sender.activity = outbound::Activity::Complete;
                None
            } else if link.apply_credit(count, credit, drain).is_err() {
                return self.end_error(channel, b"amqp:illegal-state", out);
            } else {
                Some((index, link))
            }
        } else {
            if acquisition.is_some()
                || count.is_some()
                || credit.is_some()
                || available.is_some()
                || drain.is_some()
            {
                return Err(Error::Encoding);
            }
            None
        };
        self.peer_next_incoming = incoming;
        self.incoming_window = incoming_window.saturating_sub(pending - advance);
        if self.incoming_window != 0 {
            self.window_requested = false;
        }
        self.next_incoming = outgoing;
        self.outgoing_window = outgoing_window;
        let n = match link {
            Some((index, link)) if acquisition.is_some() => {
                if !link.subscribed_link() || link.presettled() {
                    link.detach(b"amqp:not-implemented", out)?
                } else if let Ok(id) = transactions::id(acquisition.ok_or(Error::Encoding)?) {
                    return Ok(Action::Acquire { index, id, echo });
                } else {
                    link.detach(b"amqp:invalid-field", out)?
                }
            }
            Some((index, link))
                if drain == Some(true) && link.management() && link.subscribed_link() =>
            {
                management::drain(index, links, self, echo, out)?
            }
            _ if !echo => 0,
            Some((_, link)) => link.flow(self, out)?,
            None => self.window(channel, out)?,
        };
        Ok(Action::Reply(n))
    }
}

fn end_links(channel: u16, links: &mut [Option<Link>], pool: &mut impl Payloads, clean: bool) {
    for slot in links.iter_mut() {
        if let Some(link) = slot.as_mut()
            && link.channel == channel
            && !(clean && link.retain_terminus())
        {
            link.discard(pool);
            *slot = None;
        }
    }
}

fn session_for(sessions: &mut [Session], remote: u16) -> Result<(u16, &mut Session), Error> {
    let (index, session) = sessions
        .iter_mut()
        .enumerate()
        .find(|(_, s)| s.remote == Some(remote))
        .ok_or(Error::Sequence)?;
    let channel = u16::try_from(index).map_err(|_| Error::Capacity)?;
    Ok((channel, session))
}

enum Attachment {
    Link(usize, u32, bool),
    End(&'static [u8]),
}

impl Connection {
    /// Handle link frames before passing other frames to receive. Slots are
    /// scoped to this connection. Idle connection-scoped sources may survive End.
    /// # Errors
    /// Invalid framing, session, handle, field types or exhausted capacity.
    pub fn link(
        &self,
        input: &[u8],
        sessions: &mut [Session],
        links: &mut [Option<Link>],
        pool: &mut impl Payloads,
        out: &mut [u8],
    ) -> Result<Option<Action>, Error> {
        if self.phase != Phase::Ready {
            return Ok(None);
        }
        if self.input_size(input)? != input.len() {
            return Err(Error::Frame);
        }
        let &[_, _, _, _, offset, _, hi, lo] = input.first_chunk::<8>().ok_or(Error::Frame)?;
        let remote = u16::from_be_bytes([hi, lo]);
        if remote > self.channel_max {
            // Connection::receive sends Close before any session state changes.
            return Ok(None);
        }
        let mut body = input.get(usize::from(offset) * 4..).ok_or(Error::Frame)?;
        if body.is_empty() {
            return Ok(None);
        }
        let (code, mut fields) = Fields::read(&mut body)?;
        if !matches!(code, 0x12..=0x17) {
            return Ok(None);
        }
        if code != 0x14 && !body.is_empty() {
            return Err(Error::Encoding);
        }
        let (channel, session) = session_for(sessions, remote)?;
        if session.ending.is_some() && code != 0x17 {
            // Discard pipelined link traffic until the End handshake completes.
            return Ok(Some(Action::Reply(0)));
        }
        if code == 0x17 {
            let clean = session.ending.is_none() && fields.composite(0x1d)?.is_none();
            end_links(channel, links, pool, clean);
            return Ok(None);
        }
        if code == 0x15 {
            let receiver = fields.required()?.boolean()?;
            let first = fields.required()?.uint()?;
            let last = fields
                .next()?
                .map(Value::uint)
                .transpose()?
                .unwrap_or(first);
            // Validate both ends before matching a claim or restoring credit.
            let condition: &[u8] = if last.wrapping_sub(first) > i32::MAX as u32 {
                b"amqp:invalid-field"
            } else if links
                .iter()
                .flatten()
                .any(|link| link.failed_range(channel, receiver, first, last))
            {
                b"amqp:session:errant-link"
            } else if receiver {
                match outbound::disposition(channel, (first, last), fields, session, links, out) {
                    // Settled Received or premature settlement in second mode.
                    Err(Error::Sequence) => b"amqp:illegal-state",
                    action => return action.map(Some),
                }
            } else {
                return publisher::disposition(
                    channel,
                    (first, last),
                    fields,
                    sessions,
                    links,
                    out,
                )
                .map(Some);
            };
            let end = session.end_error(channel, condition, out)?;
            end_links(channel, links, pool, false);
            return Ok(Some(end));
        }
        if code == 0x13 {
            let n = match session.peer_flow(channel, fields, links, out)? {
                Action::Reply(n) => n,
                acquire @ Action::Acquire { .. } => return Ok(Some(acquire)),
                end @ Action::End { .. } => {
                    end_links(channel, links, pool, false);
                    return Ok(Some(end));
                }
                _ => return Err(Error::Sequence),
            };
            return management::flush(
                channel,
                links,
                sessions,
                pool,
                out.get_mut(n..).ok_or(Error::Capacity)?,
            )
            .map(|extra| Some(Action::Reply(n + extra)));
        }
        if code == 0x12 {
            return self
                .attach(channel, fields, sessions, links, pool, out)
                .map(Some);
        }
        let action = Self::handle_frame(channel, session, (code, fields, body), links, pool, out)?;
        if matches!(action, Action::End { .. }) {
            end_links(channel, links, pool, false);
        }
        Ok(Some(action))
    }

    fn handle_frame(
        channel: u16,
        session: &mut Session,
        (code, mut fields, body): (u8, Fields<'_>, &[u8]),
        links: &mut [Option<Link>],
        pool: &mut impl Payloads,
        out: &mut [u8],
    ) -> Result<Action, Error> {
        let handle = fields.required()?.uint()?;
        let Some((index, slot)) = links.iter_mut().enumerate().find(|(_, s)| {
            s.as_ref().is_some_and(|l| {
                l.channel == channel && l.remote_handle == handle && !l.suspended()
            })
        }) else {
            return session.end_error(channel, b"amqp:session:unattached-handle", out);
        };
        let link = slot.as_mut().ok_or(Error::Sequence)?;
        if code == 0x16 {
            let restore = matches!(link.target, Target::AwaitingCoordinatorDetach);
            let (mut n, forget) = management::detach(fields, index, links, pool, out)?;
            if forget {
                return Ok(Action::Forget { index, length: n });
            }
            if restore {
                n += session.window(channel, out.get_mut(n..).ok_or(Error::Capacity)?)?;
            }
            return Ok(Action::Reply(n));
        }
        if link.closing {
            return session.end_error(channel, b"amqp:session:errant-link", out);
        }
        // The link may reject the delivery after consuming a session slot.
        session.next_incoming = session.next_incoming.wrapping_add(1);
        session.outgoing_window = session.outgoing_window.saturating_sub(1);
        if link.endpoint.sender().is_some() || matches!(link.target, Target::PendingResponse(_)) {
            return link.refuse_transfer(session, fields, pool, out);
        }
        if link.target_id <= 0 && !link.relay() {
            return Err(Error::Sequence);
        }
        link.transfer(index, session, &Transfer::read(fields)?, body, pool, out)
    }

    fn attachment_slot(
        &self,
        channel: u16,
        sessions: &[Session],
        links: &[Option<Link>],
        name: &[u8],
        handle: u32,
        receiver: bool,
    ) -> Result<Attachment, Error> {
        let session = sessions.get(usize::from(channel)).ok_or(Error::Sequence)?;
        let links = links.get(..self.link_limit as usize).unwrap_or(links);
        let mut remap = handle > session.peer_handle_max;
        let mut vacant = None;
        let mut conflict = false;
        let mut suspended = None;
        for (index, slot) in links.iter().enumerate() {
            let Some(link) = slot else {
                if vacant.is_none() {
                    vacant = Some(index);
                }
                continue;
            };
            // Handles belong to a session, directional names to the connection.
            let local = link.channel == channel;
            let detached = link.suspended();
            remap |= local && !detached && link.handle == handle;
            if local && !detached && link.remote_handle == handle {
                return Ok(Attachment::End(if link.closing {
                    b"amqp:session:errant-link"
                } else {
                    b"amqp:session:handle-in-use"
                }));
            }
            if link.closing
                || link.endpoint.sender().is_some() != receiver
                || link.name.get(..usize::from(link.name_len)) != Some(name)
            {
                continue;
            }
            // Outstanding delivery IDs must stay on their original session.
            // Suspended publisher tags have no session delivery IDs.
            if detached
                && (local
                    || link
                        .endpoint
                        .sender()
                        .is_none_or(|s| s.unsettled.iter().all(Option::is_none)))
            {
                suspended = Some(index);
            } else {
                // Keep scanning. An occupied handle takes precedence.
                conflict = true;
            }
        }
        let Some(index) = suspended.or(vacant) else {
            return Ok(Attachment::End(b"amqp:resource-limit-exceeded"));
        };
        let local = if remap {
            let limit = session.peer_handle_max;
            let available = if limit < 64 || links.len() <= 64 {
                Self::free_handle::<1>(channel, limit, links)
            } else {
                Self::free_handle::<1024>(channel, limit, links)
            };
            let Some(free) = available else {
                return Ok(Attachment::End(b"amqp:resource-limit-exceeded"));
            };
            free
        } else {
            handle
        };
        Ok(Attachment::Link(index, local, conflict))
    }

    // Only needed when mirroring would exceed the peer's limit or collide
    // with an earlier remapping. The configured pool has at most 65535 links.
    #[inline(never)]
    fn free_handle<const WORDS: usize>(
        channel: u16,
        maximum: u32,
        links: &[Option<Link>],
    ) -> Option<u32> {
        let mut used = [0u64; WORDS];
        for link in links.iter().flatten() {
            if link.channel == channel
                && !link.suspended()
                && let Some(word) = used.get_mut((link.handle / 64) as usize)
            {
                *word |= 1u64 << (link.handle % 64);
            }
        }
        let index = used.iter().position(|&word| word != u64::MAX)?;
        let handle = u32::try_from(index).ok()? * 64 + used.get(index)?.trailing_ones();
        (handle <= maximum).then_some(handle)
    }

    fn capabilities(mut fields: Fields<'_>) -> Result<Option<Value<'_>>, Error> {
        for _ in 0..2 {
            if let Some(v) = fields.next()? {
                v.symbols()?;
            }
        }
        let properties = fields.next()?;
        if let Some(v) = properties {
            v.properties()?;
        }
        fields.finish()?;
        Ok(properties)
    }

    fn attach(
        &self,
        channel: u16,
        mut fields: Fields<'_>,
        sessions: &mut [Session],
        links: &mut [Option<Link>],
        pool: &mut impl Payloads,
        out: &mut [u8],
    ) -> Result<Action, Error> {
        let name = fields.required()?.string()?;
        let handle = fields.required()?.uint()?;
        let receiver = fields.required()?.boolean()?;
        let (index, local, conflict) =
            match self.attachment_slot(channel, sessions, links, name, handle, receiver)? {
                Attachment::Link(index, local, conflict) => (index, local, conflict),
                Attachment::End(condition) => {
                    end_links(channel, links, pool, false);
                    return sessions
                        .get_mut(usize::from(channel))
                        .ok_or(Error::Sequence)?
                        .end_error(channel, condition, out);
                }
            };
        let slot = links.get_mut(index).ok_or(Error::Sequence)?;
        let mode = fields.next()?.map(Value::byte).transpose()?.unwrap_or(2);
        let rcv = fields.next()?.map(Value::byte).transpose()?.unwrap_or(0);
        let mut filter = None;
        let (source, address, support, target) = termini(&mut fields, &mut filter, receiver)?;
        let coordinator = matches!(target, Target::Coordinator { .. });
        let unsettled = fields.next()?;
        let incomplete = fields.next()?.map(Value::boolean).transpose()? == Some(true);
        let count = fields.next()?.map(Value::uint).transpose()?;
        let maximum = fields.next()?.map(Value::ulong).transpose()?.unwrap_or(0);
        let properties = Self::capabilities(fields)?;
        let priority = properties
            .filter(|_| receiver)
            .map_or(Ok(0), Value::consumer_priority);
        if mode > 2 || rcv > 1 || (!receiver && count.is_none()) {
            return Err(Error::Encoding);
        }
        let mut link = Link::new(
            name,
            handle,
            channel,
            mode,
            if receiver { 0 } else { count.unwrap_or(0) },
            pool.limit(),
            target,
        )?;
        link.handle = local;
        link.set_modes(
            receiver,
            rcv,
            source_expiry(source, address),
            priority.unwrap_or_default(),
            maximum,
        );
        let filter_size = link.install_filter(filter)?;
        let default_size = link.terminus_overhead() + if link.stream_recovery() { 91 } else { 0 };
        if let Some(previous) = slot {
            let valid =
                !incomplete && support == Support::Valid && !coordinator && priority.is_ok();
            let request = valid.then_some(address);
            return previous
                .reattach(
                    &link,
                    request,
                    unsettled,
                    sessions,
                    self.peer_frame as usize,
                    out,
                )
                .map(Action::Reply);
        }
        let condition: &[u8] = if conflict {
            b"amqp:resource-locked"
        } else if support == Support::Invalid
            || priority.is_err()
            || link.invalid_terminus(self.container_id(), address)
        {
            b"amqp:invalid-field"
        } else if (link.durable_target() && address == b"/management")
            || support == Support::Unsupported
            || link.unknown_deliveries(unsettled)
            || incomplete
            || (coordinator && rcv != 0)
        {
            b"amqp:not-implemented"
        } else if address.len() > 255
            || link.oversized_config()
            || address.len() + name.len() + 62 + filter_size + default_size
                > self.peer_frame as usize
        {
            b"amqp:resource-limit-exceeded"
        } else if address == b"/management"
            && !coordinator
            && (mode != 1
                || rcv != 0
                || !properties.map(Value::paired).transpose()?.unwrap_or(false))
        {
            b"amqp:invalid-field"
        } else {
            let action = link.activate(index, address, self.peer_frame, sessions, out)?;
            *slot = Some(link);
            return Ok(action);
        };
        let n = link.decline(receiver, sessions, condition, out)?;
        *slot = Some(link);
        Ok(Action::Reply(n))
    }
}

impl Partial {
    fn reservation(&self) -> Result<u64, Error> {
        self.token.ok_or(Error::Sequence)
    }

    fn new(id: u32, tag: &[u8]) -> Result<Self, Error> {
        let mut saved = [0; 32];
        let tag_len = u8::try_from(super::copy(&mut saved, tag)?).map_err(|_| Error::Capacity)?;
        Ok(Self {
            token: None,
            used: 0,
            id,
            tag: saved,
            tag_len,
        })
    }
}

impl Link {
    fn activate(
        &mut self,
        index: usize,
        address: &[u8],
        frame: u32,
        sessions: &[Session],
        out: &mut [u8],
    ) -> Result<Action, Error> {
        if self.coordinator() {
            self.target_id = 1;
            return self.respond(sessions, b"", out).map(Action::Reply);
        }
        if self.relay() {
            return Ok(Action::Lookup(index));
        }
        if address == b"/management" {
            return self
                .attach_management(frame, sessions, out)
                .map(Action::Reply);
        }
        let receiver = self.endpoint.sender().is_some();
        if !self.dynamic() && self.set_node(address, receiver).is_err() {
            return if receiver {
                self.decline_receiver(b"amqp:invalid-field", out)
            } else {
                self.respond(sessions, b"amqp:invalid-field", out)
            }
            .map(Action::Reply);
        }
        if self.durable_target()
            && !self.is_exchange()
            && (self.node().starts_with(b"amq.dyn-")
                || self
                    .node()
                    .starts_with(crate::amqp091::publish::DIRECT_PREFIX))
        {
            return self
                .respond(sessions, b"amqp:not-implemented", out)
                .map(Action::Reply);
        }
        if let Target::Fixed {
            exchange: false,
            expiry,
            ..
        } = self.target
            && self.node().starts_with(b"amq.dyn-")
        {
            self.target = Target::Dynamic {
                policy: 0,
                expiry,
                suspended: false,
            };
        }
        self.address_len =
            u8::try_from(super::copy(&mut self.address, address)?).map_err(|_| Error::Capacity)?;
        Ok(if receiver {
            Action::Subscribe(index)
        } else {
            Action::Lookup(index)
        })
    }
}

type Termini<'a> = (Option<Terminus<'a>>, &'a [u8], Support, Target);
fn termini<'a>(
    fields: &mut Fields<'a>,
    filter: &mut Option<Filter<'a>>,
    receiver: bool,
) -> Result<Termini<'a>, Error> {
    let source = fields
        .composite(0x28)?
        .map(|f| terminus(f, true, receiver, filter))
        .transpose()?;
    let (target, coordinator) = transactions::target(fields)?;
    let target = target
        .map(|f| terminus(f, false, receiver, &mut None))
        .transpose()?;
    let requested = if receiver { source } else { target };
    let support = target
        .map_or(Support::Valid, |t| {
            t.support.restrict(receiver && t.policy != 0)
        })
        .max(source.map_or(Support::Valid, |s| {
            s.support.restrict(!receiver && s.policy != 0)
        }));
    let expiry = match requested {
        Some(t) if !receiver && t.outcomes => outbound::Expiry::Outcomes,
        Some(t) if !receiver && t.persistent => outbound::Expiry::Durable,
        Some(t) if t.expiry == Some(b"connection-close") => outbound::Expiry::Connection,
        Some(t) if t.suspendable() => outbound::Expiry::Session,
        _ => outbound::Expiry::Detach,
    };
    let kind = if coordinator {
        Target::Coordinator {
            reject: source.is_none_or(|s| s.reject),
        }
    } else if !receiver && target.is_some_and(|t| t.address.is_none()) {
        Target::Relay {
            exchange: false,
            reject: source.is_none_or(|s| s.reject),
            tag_len: 0,
        }
    } else if let Some(node) = requested.filter(|t| t.policy != 0) {
        Target::Dynamic {
            policy: node.policy,
            suspended: false,
            expiry,
        }
    } else {
        Target::Fixed {
            exchange: false,
            suspended: false,
            expiry,
        }
    };
    Ok((
        source,
        requested.and_then(|t| t.address).unwrap_or_default(),
        support,
        kind,
    ))
}
