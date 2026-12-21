//! Queue sources. Bounded unsettled deliveries with independent
//! session transfer numbers and delivery IDs.
use super::super::copy;
use super::{Action, Error, Fields, Link, Session, Value, encode, number};
use crate::amqp091::Message;

// Single-active queues retain the oldest live registration for its
// lifetime. Only a standby needs more probes after its first report.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) enum Activity {
    #[default]
    NoCredit,
    Initial,
    Standby,
    Complete,
    Declined,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum Expiry {
    #[default]
    Detach,
    Session,
    Connection,
    Durable,
    Outcomes,
}

pub(super) const CONNECTION_EXPIRY: &[u8] = b"@\xa3\x10connection-close";

#[derive(Debug, Default)]
pub(super) struct Sender {
    pub(super) receiver_mode: u8,
    pub(super) expiry: Expiry,
    pub(super) suspended: bool,
    pub(super) priority: i32,
    pub(super) ttl: Option<u32>,
    pub(super) absolute: Option<i64>,
    pub(super) stream_offset: Option<i64>,
    pub(super) work_window: bool,
    pub(super) maximum: u64,
    pub(super) credit: u32,
    // Baseline for pipelined Flow before the peer sees our Attach.
    pub(super) initial_count: u32,
    pub(super) activity: Activity,
    pub(super) drain: bool,
    pub(super) prefix_len: usize,
    pub(super) offset: usize,
    pub(super) pending: Option<u32>,
    pub(super) acquisition: Option<u64>,
    // A resumed delivery has a fresh session ID but keeps its initial tag.
    pub(super) tags: [u64; Link::MAX_UNSETTLED],
    // Pending state by slot. Zero means attached, one replays a known tag,
    // two resends an offset the peer did not see before a disconnect.
    // Modified uses 0x28..=0x2b to retain both boolean fields.
    pub(super) resumed: [u8; Link::MAX_UNSETTLED],
    pub(super) unsettled: [Option<u32>; Link::MAX_UNSETTLED],
}

fn transfer_start(
    channel: u16,
    handle: u32,
    id: u32,
    settled: bool,
    more: u8,
    tx: Option<u64>,
    out: &mut [u8],
) -> Result<usize, Error> {
    let tx_bytes = tx.unwrap_or_default().to_be_bytes();
    encode(
        out,
        channel,
        0x14,
        if tx.is_some() { 8 } else { 6 },
        &[
            &number(handle),
            &number(id),
            &[0xa0, 4],
            &id.to_be_bytes(),
            &[0x43, if settled { 0x41 } else { 0x42 }, more],
            if tx.is_some() {
                b"@\0S4\xc0\x0b\x01\xa0\x08"
            } else {
                b""
            },
            if tx.is_some() { &tx_bytes } else { b"" },
        ],
    )
}

fn recovered_start(
    channel: u16,
    handle: u32,
    id: u32,
    tag: (u64, bool),
    resume: bool,
    flags: (u8, Option<u64>),
    out: &mut [u8],
) -> Result<usize, Error> {
    let (more, tx) = flags;
    let (tag, durable) = tag;
    let tx_bytes = tx.unwrap_or_default().to_be_bytes();
    let width = if durable { 8u8 } else { 4 };
    encode(
        out,
        channel,
        0x14,
        9,
        &[
            &number(handle),
            &number(id),
            &[0xa0, width],
            tag.to_be_bytes()
                .get(8 - usize::from(width)..)
                .ok_or(Error::Sequence)?,
            &[0x43, 0x42, more, 0x40],
            if tx.is_some() {
                b"\0S4\xc0\x0b\x01\xa0\x08"
            } else {
                b"@"
            },
            if tx.is_some() { &tx_bytes } else { b"" },
            &[if resume { 0x41 } else { 0x42 }],
        ],
    )
}

impl Sender {
    // A disposition can race later fragments. Install the fresh ID just
    // once, after encoding the first frame, keeping the original tag.
    fn record(&mut self, id: u32, tag: u64, replay: Option<usize>) -> Result<(), Error> {
        let slot = if let Some(slot) = replay {
            *self.resumed.get_mut(slot).ok_or(Error::Sequence)? = 0;
            slot
        } else {
            let slot = self
                .unsettled
                .iter()
                .position(Option::is_none)
                .ok_or(Error::Capacity)?;
            *self.tags.get_mut(slot).ok_or(Error::Sequence)? = tag;
            slot
        };
        *self.unsettled.get_mut(slot).ok_or(Error::Sequence)? = Some(id);
        Ok(())
    }

    fn replay(&self) -> Option<usize> {
        if self.pending.is_some() || self.resumed == [0; Link::MAX_UNSETTLED] {
            return None;
        }
        self.resumed.iter().position(|v| matches!(*v, 1 | 2))
    }

    #[inline(never)]
    pub(super) fn flow_properties<'a>(
        &self,
        active: Option<bool>,
        out: &'a mut [u8],
    ) -> Result<&'a [u8], Error> {
        let mut pos = 0;
        let (size, count) = if active.is_some() { (37, 4) } else { (19, 2) };
        super::properties::put(out, &mut pos, &[0x40, 0xc1, size, count])?;
        super::properties::put(out, &mut pos, b"\xa3\x06txn-id\xa0\x08")?;
        super::properties::put(
            out,
            &mut pos,
            &self.acquisition.ok_or(Error::Sequence)?.to_be_bytes(),
        )?;
        if let Some(active) = active {
            super::properties::put(out, &mut pos, b"\xa3\x0frabbitmq:active")?;
            super::properties::put(out, &mut pos, &[if active { 0x41 } else { 0x42 }])?;
        }
        out.get(..pos).ok_or(Error::Capacity)
    }

    // Resume only when both sides agree on all outstanding delivery tags.
    // Durable stream tags encode the immutable offset. Never trust a map count
    // as a loop bound without checking it against the fixed slot array.
    pub(super) fn matches_tags<const CAPTURE: bool>(
        &mut self,
        map: Option<Value<'_>>,
    ) -> Result<bool, Error> {
        let mut remaining = self.unsettled.map(|v| v.is_some());
        let mut states = [0; Link::MAX_UNSETTLED];
        if let Some(value) = map {
            if !matches!(value.tag, 0xc1 | 0xd1) {
                return Err(Error::Encoding);
            }
            let mut data = value.data;
            let count = super::types::number(&mut data, value.tag == 0xd1)? as usize;
            if !count.is_multiple_of(2) || count / 2 > remaining.len() {
                return Ok(false);
            }
            for index in 0..count / 2 {
                let tag = super::types::value(&mut data)?.binary()?;
                let id = match (self.expiry, tag) {
                    (Expiry::Outcomes, tag) => {
                        let Ok(bytes) = tag.try_into() else {
                            return Ok(false);
                        };
                        let Ok(n) = u64::try_from(i64::from_be_bytes(bytes)) else {
                            return Ok(false);
                        };
                        n
                    }
                    (_, tag) => {
                        let Ok(bytes) = tag.try_into() else {
                            return Ok(false);
                        };
                        u64::from(u32::from_be_bytes(bytes))
                    }
                };
                let i = if CAPTURE {
                    if self.tags.get(..index).ok_or(Error::Sequence)?.contains(&id) {
                        return Ok(false);
                    }
                    *self.tags.get_mut(index).ok_or(Error::Sequence)? = id;
                    index
                } else {
                    let Some(slot) = remaining
                        .iter()
                        .zip(self.tags.iter())
                        .position(|(active, tag)| *active && *tag == id)
                    else {
                        return Ok(false);
                    };
                    *remaining.get_mut(slot).ok_or(Error::Sequence)? = false;
                    slot
                };
                let state = if let Some(rest) = data.strip_prefix(&[0x40]) {
                    data = rest;
                    1
                } else {
                    let Ok((code, fields)) = Fields::read(&mut data) else {
                        return Ok(false);
                    };
                    let Ok(state) = recovery_state(code, fields) else {
                        return Ok(false);
                    };
                    state
                };
                if self
                    .resumed
                    .get(i)
                    .is_some_and(|old| *old > 2 && *old != state)
                {
                    return Ok(false);
                }
                *states.get_mut(i).ok_or(Error::Sequence)? = state;
            }
            if !data.is_empty() {
                return Err(Error::Encoding);
            }
        }
        if remaining.contains(&true) {
            return Ok(false);
        }
        self.resumed = states;
        Ok(true)
    }

    fn tags<'a>(&self, storage: &'a mut [u8]) -> Result<&'a [u8], Error> {
        let count =
            u8::try_from(self.unsettled.iter().flatten().count()).map_err(|_| Error::Capacity)?;
        let mut pos = 0;
        let width = if self.expiry == Expiry::Outcomes {
            8u8
        } else {
            4
        };
        super::properties::put(
            storage,
            &mut pos,
            &[0xc1, 1 + (3 + width) * count, 2 * count],
        )?;
        for (slot, id) in self.unsettled.iter().zip(self.tags.iter()) {
            if slot.is_none() {
                continue;
            }
            super::properties::put(storage, &mut pos, &[0xa0, width])?;
            super::properties::put(
                storage,
                &mut pos,
                id.to_be_bytes()
                    .get(8 - usize::from(width)..)
                    .ok_or(Error::Sequence)?,
            )?;
            super::properties::put(storage, &mut pos, &[0x40])?;
        }
        storage.get(..pos).ok_or(Error::Capacity)
    }

    fn prefix(
        &self,
        message: &Message<'_>,
        again: u32,
        storage: &mut [u8],
    ) -> Result<usize, Error> {
        let n = super::properties::prefix(
            message,
            again,
            self.offset == 0,
            self.ttl,
            self.absolute,
            self.stream_offset.filter(|_| !self.work_window),
            storage,
        )?;
        let total = n.checked_add(message.body.len()).ok_or(Error::Capacity)?;
        if self.maximum != 0 && total as u64 > self.maximum {
            return Err(Error::Capacity);
        }
        Ok(n)
    }
}

impl Link {
    /// Transaction for the next acquisition. Delivery claims retain their
    /// association separately until the coordinator discharges it.
    #[must_use]
    pub fn acquisition(&self) -> Option<u64> {
        self.endpoint.sender()?.acquisition
    }

    pub fn clear_acquisition(&mut self) {
        if let Some(sender) = self.endpoint.sender_mut() {
            sender.acquisition = None;
        }
    }

    /// Apply validated transactional credit and optionally echo Flow.
    /// # Errors
    /// No active receiver or insufficient output.
    pub fn acquire(
        &mut self,
        id: u64,
        echo: bool,
        sessions: &[Session],
        out: &mut [u8],
    ) -> Result<usize, Error> {
        if !self.subscribed_link() || self.presettled() {
            return Err(Error::Sequence);
        }
        let sender = self.endpoint.sender_mut().ok_or(Error::Sequence)?;
        sender.acquisition = Some(id);
        if !echo {
            return Ok(0);
        }
        self.flow(
            sessions
                .get(usize::from(self.channel))
                .ok_or(Error::Sequence)?,
            out,
        )
    }

    /// Each configured link owns this many settlement slots.
    pub const MAX_UNSETTLED: usize = 8;

    /// Claim slot to reserve when the next frame starts a delivery.
    /// Continuations and pre-settled transfers need no new slot.
    #[must_use]
    pub fn starting_claim(&self) -> Option<usize> {
        if self.presettled() || self.endpoint.sender()?.pending.is_some() || self.pending_resumes()
        {
            return None;
        }
        self.vacant()
    }

    /// First unused unsettled slot, independent of the current fragment.
    #[must_use]
    pub fn vacant(&self) -> Option<usize> {
        self.endpoint
            .sender()?
            .unsettled
            .iter()
            .position(Option::is_none)
    }

    /// Slots matching a serial delivery range, in local slot order.
    pub fn matching(&self, first: u32, last: u32) -> impl Iterator<Item = usize> + '_ {
        self.endpoint
            .sender()
            .into_iter()
            .flat_map(|s| s.unsettled.iter().zip(s.resumed.iter()).enumerate())
            .filter_map(move |(i, (id, state))| {
                if *state != 0 {
                    return None;
                }
                id.filter(|n| n.wrapping_sub(first) <= last.wrapping_sub(first))
                    .map(|_| i)
            })
    }

    #[must_use]
    pub fn consumer_priority(&self) -> i32 {
        self.endpoint.sender().map_or(0, |s| s.priority)
    }

    /// Mixed links use unsettled transfers. Only an explicit settled
    /// request permits removing a claim before transmission.
    #[must_use]
    pub fn presettled(&self) -> bool {
        self.endpoint.sender().is_some() && self.mode == 1
    }

    /// Freeze the database lifetime at claim for every fragment.
    /// # Errors
    /// Invalid link or a delivery is already being transmitted.
    pub fn delivery_expiry(
        &mut self,
        ttl: Option<u32>,
        absolute: Option<i64>,
    ) -> Result<(), Error> {
        self.delivery_metadata(ttl, absolute, None)
    }

    /// Install metadata once for every fragment of a committed delivery.
    /// # Errors
    /// Missing sender, negative offset or transfer already in progress.
    pub fn delivery_metadata(
        &mut self,
        ttl: Option<u32>,
        absolute: Option<i64>,
        offset: Option<i64>,
    ) -> Result<(), Error> {
        let sender = self.endpoint.sender_mut().ok_or(Error::Sequence)?;
        if sender.pending.is_some()
            || offset.is_some_and(|n| n < 0)
            || (sender.work_window && offset.is_none_or(|n| n == 0 || n == i64::MAX))
        {
            return Err(Error::Sequence);
        }
        sender.ttl = ttl;
        sender.absolute = absolute;
        sender.stream_offset = offset;
        Ok(())
    }

    /// Check representability without consuming session numbers or credit.
    /// # Errors
    /// Invalid metadata, receiver size limit or missing sender.
    pub fn check_message(&self, message: &Message<'_>, again: impl Into<u32>) -> Result<(), Error> {
        self.endpoint.sender().ok_or(Error::Sequence)?.prefix(
            message,
            again.into(),
            &mut [0; 8192],
        )?;
        Ok(())
    }

    #[must_use]
    pub fn direct_reply(&self) -> bool {
        self.endpoint.sender().is_some() && self.node() == crate::amqp091::publish::DIRECT
    }

    /// Set the dynamic Source address returned by the committed registration.
    /// # Errors
    /// Invalid address or settlement mode.
    pub fn reply_address(&mut self, value: &[u8]) -> Result<(), Error> {
        if !self.direct_reply()
            || !self.presettled()
            || !value.starts_with(crate::amqp091::publish::DIRECT_PREFIX)
            || value.len() != crate::amqp091::publish::DIRECT_SIZE
        {
            return Err(Error::Sequence);
        }
        let start = copy(&mut self.address, b"/queues/")?;
        let size = copy(self.address.get_mut(start..).ok_or(Error::Capacity)?, value)?;
        self.address_len = u8::try_from(start + size).map_err(|_| Error::Capacity)?;
        Ok(())
    }

    /// A suspended link has no handle but retains its session state.
    #[must_use]
    pub fn suspended(&self) -> bool {
        matches!(
            self.target,
            super::Target::Fixed {
                suspended: true,
                ..
            } | super::Target::Dynamic {
                suspended: true,
                ..
            }
        ) || self.endpoint.sender().is_some_and(|s| s.suspended)
    }

    pub(super) fn retain_terminus(&mut self) -> bool {
        let retain = match self.endpoint.sender() {
            Some(s) => {
                matches!(
                    s.expiry,
                    Expiry::Connection | Expiry::Durable | Expiry::Outcomes
                ) && s.unsettled.iter().all(Option::is_none)
            }
            None => matches!(
                self.target_expiry(),
                Some(Expiry::Connection | Expiry::Durable | Expiry::Outcomes)
            ),
        };
        if retain && self.suspend() {
            // No session slot can have this index. A later Begin may reuse
            // the old slot before the peer sends Attach.
            self.channel = u16::MAX;
            return true;
        }
        false
    }

    /// The interrupted payload can be released. Its unsettled claim
    /// remains live until settlement, timeout or receiver cleanup.
    #[must_use]
    pub fn interrupted_delivery(&self) -> bool {
        self.endpoint
            .sender()
            .is_some_and(|s| s.suspended && s.pending.is_some())
    }

    pub(super) fn suspend(&mut self) -> bool {
        let Some(sender) = self.endpoint.sender_mut() else {
            if let super::Target::Fixed {
                suspended,
                expiry: Expiry::Session | Expiry::Connection | Expiry::Durable | Expiry::Outcomes,
                ..
            }
            | super::Target::Dynamic {
                suspended,
                expiry: Expiry::Session | Expiry::Connection,
                ..
            } = &mut self.target
                && !self.closing
                && self.partial.is_none()
                && self
                    .endpoint
                    .publisher_mut()
                    .is_none_or(super::publisher::Window::suspend)
            {
                *suspended = true;
                return true;
            }
            return false;
        };
        if self.closing
            || sender.expiry == Expiry::Detach
            || sender.pending.is_some_and(|id| {
                sender.acquisition.is_some() || !sender.unsettled.contains(&Some(id))
            })
        {
            return false;
        }
        sender.suspended = true;
        sender.activity = Activity::NoCredit;
        sender.credit = 0;
        sender.drain = false;
        true
    }

    pub(super) fn resume(
        &mut self,
        candidate: &Self,
        valid: bool,
        map: Option<Value<'_>>,
        maximum: usize,
        out: &mut [u8],
    ) -> Result<usize, Error> {
        let compatible = valid
            && self.source_filter() == candidate.source_filter()
            && self.filter_name() == candidate.filter_name()
            && self.offset_entry() == candidate.offset_entry()
            && self.presettled() == candidate.presettled();
        let sender = self.endpoint.sender_mut().ok_or(Error::Sequence)?;
        let other = candidate.endpoint.sender().ok_or(Error::Sequence)?;
        let matched = compatible
            && sender.expiry == other.expiry
            && sender.receiver_mode == other.receiver_mode
            && sender.priority == other.priority
            && sender.maximum == other.maximum
            && sender.matches_tags::<false>(map)?;
        // The next Transfer starts a new delivery ID, even if the
        // interrupted ID was settled while the handle was detached.
        sender.pending = None;
        sender.offset = 0;
        sender.suspended = false;
        sender.initial_count = self.count;
        self.remote_handle = candidate.remote_handle;
        self.handle = candidate.handle;
        self.deadline = None;
        if !matched {
            return self.decline_receiver(b"amqp:precondition-failed", out);
        }
        let len = out.len().min(maximum);
        match self.source_reply(None, true, out.get_mut(..len).ok_or(Error::Capacity)?) {
            Err(Error::Capacity) => self.decline_receiver(b"amqp:resource-limit-exceeded", out),
            result => result,
        }
    }

    /// Complete a queue subscription only after registration commits.
    /// # Errors
    /// Invalid link or insufficient output.
    pub fn subscribed(&mut self, error: Option<u16>, out: &mut [u8]) -> Result<usize, Error> {
        if error.is_none() && self.dynamic() && self.node_len == 0 {
            return Err(Error::Sequence);
        }
        self.source_reply(error, false, out)
    }

    // Source.default-outcome is field nine. Omit it on presettled links.
    pub(super) fn source_default(&self) -> (u8, &'static [u8], &'static [u8]) {
        let (count, padding): (u8, &[u8]) = if self.direct_reply() {
            return (11, &[], &[]);
        } else if self.dynamic() {
            (6, b"@@")
        } else if self.filter.is_some() {
            (8, b"")
        } else if self.expiry_encoding().is_some() {
            (3, b"@@@@@")
        } else {
            (1, b"@@@@@@@")
        };
        if self.endpoint.sender().is_none() || self.presettled() {
            (count, &[], &[])
        } else {
            (9, padding, DEFAULT_OUTCOME)
        }
    }

    #[must_use]
    pub fn durable_source(&self) -> bool {
        self.endpoint
            .sender()
            .is_some_and(|s| matches!(s.expiry, Expiry::Durable | Expiry::Outcomes))
    }

    #[must_use]
    pub fn stream_recovery(&self) -> bool {
        self.endpoint
            .sender()
            .is_some_and(|s| s.expiry == Expiry::Outcomes)
    }

    /// Install only the committed offsets, in database claim order. An
    /// absent peer entry can mean the first transfer never reached it.
    /// # Errors
    /// Non-durable link, malformed offsets or an already active window.
    pub fn restore_stream(
        &mut self,
        saved: &[u8],
    ) -> Result<[Option<i64>; Self::MAX_UNSETTLED], Error> {
        self.restore_window(saved, false)
    }

    #[must_use]
    pub fn work_window(&self) -> bool {
        self.endpoint.sender().is_some_and(|s| s.work_window)
    }

    /// Restore the ordered delivery IDs of a work queue or offsets of a stream.
    /// # Errors
    /// Invalid tags, an active window or a non-durable receiver.
    pub fn restore_window(
        &mut self,
        saved: &[u8],
        work: bool,
    ) -> Result<[Option<i64>; Self::MAX_UNSETTLED], Error> {
        let sender = self
            .endpoint
            .sender_mut()
            .filter(|s| s.expiry == Expiry::Outcomes && s.unsettled.iter().all(Option::is_none))
            .ok_or(Error::Sequence)?;
        let (offsets, tail) = saved.as_chunks::<8>();
        if !tail.is_empty() || offsets.len() > Self::MAX_UNSETTLED {
            return Err(Error::Encoding);
        }
        let mut claims = [None; Self::MAX_UNSETTLED];
        let mut tags = [0; Self::MAX_UNSETTLED];
        let mut states = [0; Self::MAX_UNSETTLED];
        let mut last = if work { 0 } else { -1 };
        for (i, bytes) in offsets.iter().enumerate() {
            let offset = i64::from_be_bytes(*bytes);
            if offset <= last || offset == i64::MAX {
                return Err(Error::Encoding);
            }
            last = offset;
            let tag = u64::from_be_bytes(*bytes);
            *claims.get_mut(i).ok_or(Error::Sequence)? = Some(offset);
            *tags.get_mut(i).ok_or(Error::Sequence)? = tag;
            *states.get_mut(i).ok_or(Error::Sequence)? = sender
                .tags
                .iter()
                .zip(sender.resumed.iter())
                .find_map(|(&k, &state)| (state != 0 && k == tag).then_some(state))
                .unwrap_or(2);
        }
        sender.work_window = work;
        sender.tags = tags;
        sender.resumed = states;
        // Pending slots are masked from disposition ranges until Transfer.
        sender.unsettled = claims.map(|offset| offset.map(|_| 0));
        Ok(claims)
    }

    #[must_use]
    pub fn link_name(&self) -> &[u8] {
        self.name
            .get(..usize::from(self.name_len))
            .unwrap_or_default()
    }

    /// Stable equality key, independent of channel, handle and credit.
    /// The queue identity is checked separately by storage.
    /// # Errors
    /// Not a receiver or insufficient output.
    pub fn source_config<'a>(&self, out: &'a mut [u8]) -> Result<&'a [u8], Error> {
        let s = self.endpoint.sender().ok_or(Error::Sequence)?;
        let mut pos = 0;
        let (len, kind) = self.filter.map_or((0, 0), |(len, k, _)| {
            (
                len,
                match k {
                    super::FilterKind::Exact => 1,
                    super::FilterKind::Topic => 2,
                    super::FilterKind::Selector => 3,
                    super::FilterKind::Stream => 4,
                    super::FilterKind::Expressions => 5,
                },
            )
        });
        for part in [
            &[
                if self.stream_recovery() { 2 } else { 1 },
                self.mode,
                s.receiver_mode,
                kind | if self.offset_entry().is_empty() { 0 } else { 8 },
                len,
            ][..],
            &s.priority.to_be_bytes(),
            &s.maximum.to_be_bytes(),
            self.filter_name()
                .get(..usize::from(len))
                .ok_or(Error::Capacity)?,
            if self.offset_entry().is_empty() {
                &[][..]
            } else {
                core::slice::from_ref(&self.key_len)
            },
            self.routing_key(),
            self.offset_entry(),
        ] {
            super::properties::put(out, &mut pos, part)?;
        }
        out.get(..pos).ok_or(Error::Capacity)
    }

    pub(super) fn expiry_encoding(&self) -> Option<&'static [u8]> {
        match self.endpoint.sender()?.expiry {
            Expiry::Outcomes => Some(b"\x52\x02\xa3\x05never"),
            Expiry::Durable => Some(b"\x52\x01\xa3\x05never"),
            Expiry::Connection => Some(CONNECTION_EXPIRY),
            _ => None,
        }
    }

    // The filter and dynamic tails already contain nulls for durable
    // and expiry-policy. Replace those two fields when supplied explicitly.
    fn expiry_tail<'a>(&self, tail: &'a [u8]) -> Result<(&'static [u8], &'a [u8]), Error> {
        if let Some(policy) = self.expiry_encoding() {
            Ok((
                policy,
                if tail.is_empty() {
                    tail
                } else {
                    tail.strip_prefix(b"@@").ok_or(Error::Encoding)?
                },
            ))
        } else {
            Ok((&[], tail))
        }
    }

    fn encode_filter<'a>(
        &self,
        len: u8,
        kind: super::FilterKind,
        filter: &'a mut [u8],
    ) -> Result<&'a [u8], Error> {
        let mut pos = 0;
        let name = self
            .filter_name()
            .get(..usize::from(len))
            .ok_or(Error::Capacity)?;
        let key = self.routing_key();
        if kind == super::FilterKind::Expressions {
            let put = super::properties::put;
            put(filter, &mut pos, b"@@@@@@")?;
            put(filter, &mut pos, &[0xc1, self.key_len])?;
            put(filter, &mut pos, key)?;
            return filter.get(..pos).ok_or(Error::Capacity);
        }
        let descriptor = kind.descriptor();
        let extra = if descriptor.is_some() {
            12
        } else {
            3 + super::STREAM_DESCRIPTOR.len()
        };
        let size = u32::try_from(6 + extra + name.len() + key.len() + self.offset_entry().len())
            .map_err(|_| Error::Capacity)?;
        for part in [
            &b"@@@@@@\xd1"[..],
            &size.to_be_bytes(),
            &[
                0,
                0,
                0,
                if self.offset_entry().is_empty() { 2 } else { 4 },
                0xa3,
                len,
            ],
            name,
        ] {
            super::properties::put(filter, &mut pos, part)?;
        }
        if let Some(id) = descriptor {
            super::properties::put(filter, &mut pos, &[0, 0x80])?;
            super::properties::put(filter, &mut pos, &id.to_be_bytes())?;
            super::properties::put(filter, &mut pos, &[0xa1, self.key_len])?;
        } else {
            super::properties::put(
                filter,
                &mut pos,
                &[
                    0,
                    0xa3,
                    u8::try_from(super::STREAM_DESCRIPTOR.len()).map_err(|_| Error::Capacity)?,
                ],
            )?;
            super::properties::put(filter, &mut pos, super::STREAM_DESCRIPTOR)?;
        }
        super::properties::put(filter, &mut pos, key)?;
        super::properties::put(filter, &mut pos, self.offset_entry())?;
        filter.get(..pos).ok_or(Error::Capacity)
    }

    fn source_reply(
        &mut self,
        error: Option<u16>,
        resuming: bool,
        out: &mut [u8],
    ) -> Result<usize, Error> {
        let sender = self.endpoint.sender().ok_or(Error::Sequence)?;
        let name = self
            .name
            .get(..usize::from(self.name_len))
            .ok_or(Error::Capacity)?;
        if let Some(code) = error {
            let condition: &[u8] = match code {
                404 => b"amqp:not-found",
                405 if self.durable_source() => b"amqp:resource-locked",
                406 if self.durable_source() => b"amqp:precondition-failed",
                406 if self.dynamic() => b"amqp:internal-error",
                406 => b"amqp:not-implemented",
                403 | 405 => b"amqp:unauthorized-access",
                _ => b"amqp:resource-limit-exceeded",
            };
            return self.decline_receiver(condition, out);
        }
        let mut tags = [0; 3 + 11 * Self::MAX_UNSETTLED];
        let unsettled = if resuming || self.stream_recovery() {
            sender.tags(&mut tags)?
        } else {
            &[0x40]
        };
        let mut filter;
        let tail: &[u8] = if let Some((len, kind, _)) = self.filter {
            filter = [0; 384];
            self.encode_filter(len, kind, &mut filter)?
        } else if self.dynamic() {
            super::dynamic::tail(self.lifetime())
        } else if self.direct_reply() {
            b"\x40\xa3\x0blink-detach\x43\x41\x40\x40\x40\x40\x40\xe0\x1a\x01\xa3\x17rabbitmq:volatile-queue"
        } else {
            b""
        };
        let (expiry, tail) = self.expiry_tail(tail)?;
        let (count, padding, default) = self.source_default();
        let address = self
            .address
            .get(..usize::from(self.address_len))
            .ok_or(Error::Capacity)?;
        encode(
            out,
            self.channel,
            0x12,
            10,
            &[
                &[0xa1, self.name_len],
                name,
                &number(self.handle),
                &[
                    0x42,
                    0x50,
                    u8::from(self.presettled()),
                    0x50,
                    sender.receiver_mode,
                    0,
                    0x53,
                    0x28,
                    0xd0,
                ],
                &(u32::from(self.address_len)
                    + 6
                    + u32::try_from(expiry.len() + tail.len() + padding.len() + default.len())
                        .map_err(|_| Error::Capacity)?)
                .to_be_bytes(),
                &[0, 0, 0, count, 0xa1, self.address_len],
                address,
                expiry,
                tail,
                padding,
                default,
                &[0, 0x53, 0x29, 0x45],
                unsettled,
                &[0x40],
                super::serial(&number(self.count)),
            ],
        )
    }

    #[must_use]
    pub fn subscribed_link(&self) -> bool {
        self.endpoint.sender().is_some() && !self.closing
    }

    /// Before starting a delivery, check whether even a single-frame
    /// transfer will leave the receiver unable to start another one.
    #[must_use]
    pub fn last_credit(&self, sessions: &[Session]) -> bool {
        sessions
            .get(usize::from(self.channel))
            .is_none_or(|s| s.incoming_window <= 1)
            || self.endpoint.sender().is_none_or(|s| {
                s.credit <= 1
                    || (!self.presettled()
                        && s.unsettled
                            .iter()
                            .filter(|slot| slot.is_none())
                            .nth(1)
                            .is_none())
            })
    }

    /// True even if a different delivery is partway through its payload.
    #[must_use]
    pub fn pending_resumes(&self) -> bool {
        self.endpoint
            .sender()
            .is_some_and(|s| s.resumed != [0; Self::MAX_UNSETTLED])
    }

    /// Original claim to read before starting a resumed delivery.
    #[must_use]
    pub fn replay_slot(&self) -> Option<usize> {
        self.endpoint.sender()?.replay()
    }

    /// Retained log position of the current delivery.
    #[must_use]
    pub fn delivery_offset(&self) -> Option<i64> {
        self.endpoint.sender()?.stream_offset
    }

    /// Terminal receiver state awaiting settlement, in local slot order.
    /// Returns slot, requeue, delivery-failed and undeliverable-here.
    #[must_use]
    pub fn resume_claim(&self) -> Option<(usize, bool, bool, bool)> {
        let sender = self.endpoint.sender()?;
        if sender.resumed == [0; Self::MAX_UNSETTLED] {
            return None;
        }
        let (slot, &code) = sender.resumed.iter().enumerate().find(|(_, v)| **v > 2)?;
        Some((
            slot,
            code >= 0x26,
            code == 0x25 || (code >= 0x28 && code & 1 != 0),
            code >= 0x28 && code & 2 != 0,
        ))
    }

    /// Send a payload-free resumed transfer after the matching settlement commits.
    /// # Errors
    /// Stale claim, missing credit or insufficient output.
    pub fn resume_committed(
        &mut self,
        sessions: &mut [Session],
        slot: usize,
        out: &mut [u8],
    ) -> Result<usize, Error> {
        if self.suspended() || self.closing {
            return Err(Error::Sequence);
        }
        let session = sessions
            .get_mut(usize::from(self.channel))
            .filter(|s| s.incoming_window > 0)
            .ok_or(Error::Sequence)?;
        let sender = self
            .endpoint
            .sender_mut()
            .filter(|s| s.credit > 0 && s.pending.is_none())
            .ok_or(Error::Sequence)?;
        let entry = sender.unsettled.get_mut(slot).ok_or(Error::Sequence)?;
        entry.ok_or(Error::Sequence)?;
        let tag = sender.tags.get(slot).ok_or(Error::Sequence)?;
        let code = sender
            .resumed
            .get_mut(slot)
            .filter(|v| **v > 2)
            .ok_or(Error::Sequence)?;
        let modified = [
            0,
            0x53,
            0x27,
            0xc0,
            3,
            2,
            if *code & 1 != 0 { 0x41 } else { 0x42 },
            if *code & 2 != 0 { 0x41 } else { 0x42 },
        ];
        let simple = [0, 0x53, *code, 0x45];
        let outcome: &[u8] = if *code >= 0x28 { &modified } else { &simple };
        let width = if sender.expiry == Expiry::Outcomes {
            8u8
        } else {
            4
        };
        let n = encode(
            out,
            self.channel,
            0x14,
            9,
            &[
                &number(self.handle),
                &number(session.next_send_id),
                &[0xa0, width],
                tag.to_be_bytes()
                    .get(8 - usize::from(width)..)
                    .ok_or(Error::Sequence)?,
                &[0x43, 0x41, 0x42, 0x40],
                outcome,
                &[0x41],
            ],
        )?;
        *code = 0;
        *entry = None;
        sender.credit -= 1;
        self.count = self.count.wrapping_add(1);
        session.next_send_id = session.next_send_id.wrapping_add(1);
        session.next_outgoing = session.next_outgoing.wrapping_add(1);
        session.incoming_window -= 1;
        Ok(n)
    }

    #[must_use]
    pub fn writable(&self, sessions: &[Session]) -> bool {
        self.subscribed_link()
            && !self.suspended()
            && sessions
                .get(usize::from(self.channel))
                .is_some_and(|s| s.incoming_window > 0)
            && self.endpoint.sender().is_some_and(|s| {
                s.pending.is_some()
                    || (s.credit > 0
                        && (self.vacant().is_some() || s.resumed != [0; Self::MAX_UNSETTLED]))
            })
    }

    #[must_use]
    pub fn needs_activity(&self) -> bool {
        self.endpoint
            .sender()
            .is_some_and(|s| matches!(s.activity, Activity::Initial | Activity::Standby))
            && !self.direct_reply()
    }

    /// Apply a committed probe. Classic queues have no activity property.
    /// # Errors
    /// Invalid link, session or insufficient output.
    pub fn activity(
        &mut self,
        sessions: &[Session],
        active: Option<bool>,
        out: &mut [u8],
    ) -> Result<usize, Error> {
        if !self.needs_activity() {
            return Ok(0);
        }
        let sender = self.endpoint.sender().ok_or(Error::Sequence)?;
        if sender.activity == Activity::Standby && active == Some(false) {
            return Ok(0);
        }
        let n = if let Some(value) = active {
            let session = sessions
                .get(usize::from(self.channel))
                .ok_or(Error::Sequence)?;
            self.sender_flow(sender, session, Some(value), out)?
        } else {
            0
        };
        self.endpoint.sender_mut().ok_or(Error::Sequence)?.activity = if active == Some(false) {
            Activity::Standby
        } else {
            Activity::Complete
        };
        Ok(n)
    }

    /// # Errors
    /// Invalid session or short output.
    pub fn drained(&mut self, sessions: &[Session], out: &mut [u8]) -> Result<usize, Error> {
        let session = sessions
            .get(usize::from(self.channel))
            .ok_or(Error::Sequence)?;
        self.finish_drain(session, out)
    }

    pub(super) fn finish_drain(
        &mut self,
        session: &Session,
        out: &mut [u8],
    ) -> Result<usize, Error> {
        let sender = self.endpoint.sender_mut().ok_or(Error::Sequence)?;
        if !sender.drain || sender.pending.is_some() {
            return Ok(0);
        }
        let count = self.count;
        let credit = sender.credit;
        self.count = count.wrapping_add(credit);
        sender.credit = 0;
        let result = self.flow(session, out);
        let sender = self.endpoint.sender_mut().ok_or(Error::Sequence)?;
        if result.is_ok() {
            sender.drain = false;
        } else {
            self.count = count;
            sender.credit = credit;
        }
        result
    }

    /// # Errors
    /// Insufficient output.
    pub fn cancel(&mut self, condition: &[u8], out: &mut [u8]) -> Result<usize, Error> {
        self.detach(condition, out)
    }

    /// Write one Transfer from a committed queue claim. Return the number
    /// of bytes and whether the caller can release its copy of the message.
    /// # Errors
    /// No credit, peer message limit, invalid state or insufficient capacity.
    pub fn send(
        &mut self,
        sessions: &mut [Session],
        message: &Message<'_>,
        again: impl Into<u32>,
        out: &mut [u8],
    ) -> Result<(usize, bool), Error> {
        if !self.writable(sessions) || self.resume_claim().is_some() {
            return Err(Error::Sequence);
        }
        let sender = self.endpoint.sender_mut().ok_or(Error::Sequence)?;
        let session = sessions
            .get_mut(usize::from(self.channel))
            .ok_or(Error::Sequence)?;
        let body = message.body;
        let first = sender.pending.is_none();
        let mut storage;
        // Body-only continuations need no table validation or scratch initialization.
        let metadata = if first || sender.offset < sender.prefix_len {
            storage = [0; 8192];
            let n = sender.prefix(message, again.into(), &mut storage)?;
            sender.prefix_len = n;
            storage.get(..n).ok_or(Error::Capacity)?
        } else {
            &[]
        };
        self.send_parts(session, metadata, body, out)
    }

    /// The caller checks writability and limits output to one peer frame.
    /// Management sends an already encoded payload with an empty prefix.
    #[inline]
    pub(super) fn send_parts(
        &mut self,
        session: &mut Session,
        metadata: &[u8],
        body: &[u8],
        out: &mut [u8],
    ) -> Result<(usize, bool), Error> {
        let settled = self.presettled();
        let sender = self.endpoint.sender_mut().ok_or(Error::Sequence)?;
        let first = sender.pending.is_none();
        let id = sender.pending.unwrap_or(session.next_send_id);
        let prefix = sender.prefix_len;
        let total = prefix.checked_add(body.len()).ok_or(Error::Capacity)?;
        let replay = sender.replay();
        let tx = sender.acquisition.filter(|_| first && replay.is_none());
        let durable = first && sender.expiry == Expiry::Outcomes;
        let mut tag = u64::from(id);
        let header = if durable {
            tag = u64::try_from(sender.stream_offset.ok_or(Error::Sequence)?)
                .map_err(|_| Error::Sequence)?;
            if tx.is_some() { 55 } else { 40 }
        } else if replay.is_some() {
            36
        } else if tx.is_some() {
            50
        } else if first {
            33
        } else {
            24
        };
        let space = out
            .len()
            .checked_sub(header)
            .filter(|n| *n > 0)
            .ok_or(Error::Capacity)?;
        let take = space.min(total.checked_sub(sender.offset).ok_or(Error::Sequence)?);
        let done = sender.offset + take == total;
        let more = if done { 0x42 } else { 0x41 };
        let mut pos = if durable || replay.is_some() {
            if let Some(slot) = replay {
                let original = *sender.tags.get(slot).ok_or(Error::Sequence)?;
                if durable && original != tag {
                    return Err(Error::Sequence);
                }
                tag = original;
            }
            let resume = replay.is_some_and(|slot| sender.resumed.get(slot) == Some(&1));
            recovered_start(
                self.channel,
                self.handle,
                id,
                (tag, durable),
                resume,
                (more, tx),
                out,
            )?
        } else if first {
            transfer_start(self.channel, self.handle, id, settled, more, tx, out)?
        } else {
            encode(
                out,
                self.channel,
                0x14,
                6,
                &[&number(self.handle), &[0x40, 0x40, 0x40, 0x40, more]],
            )?
        };
        let start = sender.offset;
        let end = start + take;
        for chunk in [
            metadata.get(start.min(metadata.len())..end.min(metadata.len())),
            body.get(start.saturating_sub(prefix)..end.saturating_sub(prefix)),
        ] {
            pos += copy(
                out.get_mut(pos..).ok_or(Error::Capacity)?,
                chunk.ok_or(Error::Capacity)?,
            )?;
        }
        copy(
            out,
            &u32::try_from(pos)
                .map_err(|_| Error::Capacity)?
                .to_be_bytes(),
        )?;
        if first {
            sender.credit -= 1;
            self.count = self.count.wrapping_add(1);
            sender.pending = Some(id);
            session.next_send_id = id.wrapping_add(1);
            if !settled {
                sender.record(id, tag, replay)?;
            }
        }
        if done {
            sender.pending = None;
            sender.offset = 0;
        } else {
            sender.offset += take;
        }
        session.next_outgoing = session.next_outgoing.wrapping_add(1);
        session.incoming_window -= 1;
        Ok((pos, done))
    }

    fn only_unsettled(&self) -> Result<usize, Error> {
        let mut slots = self.matching(0, u32::MAX);
        match (slots.next(), slots.next()) {
            (Some(slot), None) => Ok(slot),
            _ => Err(Error::Sequence),
        }
    }

    /// Roll back an acquisition. Stop a partial payload before reporting
    /// discharge. A closed session window permits only link teardown.
    /// # Errors
    /// Missing claim, invalid session or short output.
    pub fn rollback_acquisition(
        &mut self,
        slot: usize,
        settled: bool,
        sessions: &mut [Session],
        out: &mut [u8],
    ) -> Result<(usize, bool), Error> {
        let sender = self.endpoint.sender_mut().ok_or(Error::Sequence)?;
        let id = sender
            .unsettled
            .get(slot)
            .copied()
            .flatten()
            .ok_or(Error::Sequence)?;
        if sender.pending != Some(id) {
            return if settled {
                self.discharge_slot(slot, false, out)
            } else {
                self.release_slot(slot, out)
            }
            .map(|n| (n, false));
        }
        let session = sessions
            .get_mut(usize::from(self.channel))
            .ok_or(Error::Sequence)?;
        let n = if session.incoming_window == 0 {
            self.cancel(b"amqp:transaction:rollback", out)?
        } else {
            let n = encode(
                out,
                self.channel,
                0x14,
                10,
                &[&number(self.handle), b"@@@@@@@@A"],
            )?;
            session.next_outgoing = session.next_outgoing.wrapping_add(1);
            session.incoming_window -= 1;
            sender.pending = None;
            sender.offset = 0;
            *sender.unsettled.get_mut(slot).ok_or(Error::Sequence)? = None;
            n
        };
        Ok((n, true))
    }

    /// Release a timed-out transfer after its database requeue commits.
    /// # Errors
    /// Expected exactly one unsettled delivery and sufficient output.
    pub fn released(&mut self, out: &mut [u8]) -> Result<usize, Error> {
        let slot = self.only_unsettled()?;
        self.release_slot(slot, out)
    }

    /// Release a specific timed-out delivery after its claim was requeued.
    /// # Errors
    /// Missing delivery or short output.
    pub fn release_slot(&mut self, slot: usize, out: &mut [u8]) -> Result<usize, Error> {
        let sender = self.endpoint.sender_mut().ok_or(Error::Sequence)?;
        let pending = sender.unsettled.get_mut(slot).ok_or(Error::Sequence)?;
        let resumed = sender.resumed.get_mut(slot).ok_or(Error::Sequence)?;
        let id = pending.ok_or(Error::Sequence)?;
        let n = encode(
            out,
            self.channel,
            0x15,
            5,
            &[&[0x42], &number(id), &[0x40, 0x41, 0, 0x53, 0x26, 0x45]],
        )?;
        *pending = None;
        *resumed = 0;
        Ok(n)
    }

    /// Whether an unsettled delivery belongs to this session range.
    #[must_use]
    pub fn in_range(&self, channel: u16, first: u32, last: u32) -> bool {
        !self.closing
            && self.channel == channel
            && !self.presettled()
            && self.matching(first, last).next().is_some()
    }

    /// Forget a delivery after discharge and optionally settle it with the peer.
    /// # Errors
    /// Expected exactly one unsettled delivery and sufficient output.
    pub fn discharge_delivery(&mut self, reply: bool, out: &mut [u8]) -> Result<usize, Error> {
        let slot = self.only_unsettled()?;
        self.discharge_slot(slot, reply, out)
    }

    /// Complete one enlisted delivery after the transaction resolves.
    /// # Errors
    /// Missing delivery or insufficient output.
    pub fn discharge_slot(
        &mut self,
        slot: usize,
        reply: bool,
        out: &mut [u8],
    ) -> Result<usize, Error> {
        let sender = self.endpoint.sender_mut().ok_or(Error::Sequence)?;
        let pending = sender.unsettled.get_mut(slot).ok_or(Error::Sequence)?;
        let resumed = sender.resumed.get_mut(slot).ok_or(Error::Sequence)?;
        let id = pending.ok_or(Error::Sequence)?;
        let n = if reply {
            encode(
                out,
                self.channel,
                0x15,
                4,
                &[&[0x42], &number(id), &[0x40, 0x41]],
            )
        } else {
            Ok(0)
        }?;
        *pending = None;
        *resumed = 0;
        Ok(n)
    }

    /// Advance a disposition range after one committed settlement. Only
    /// return the sender disposition once every affected link has committed.
    /// # Errors
    /// Invalid action, stale delivery state or short output.
    pub fn committed(
        links: &mut [Option<Self>],
        action: Action,
        out: &mut [u8],
    ) -> Result<Action, Error> {
        let Action::Settle {
            transaction: None,
            index,
            requeue,
            failed,
            undeliverable,
            annotations,
            reply,
            first,
            last,
        } = action
        else {
            return Err(Error::Sequence);
        };
        let link = links
            .get_mut(index)
            .and_then(Option::as_mut)
            .ok_or(Error::Sequence)?;
        let channel = link.channel;
        let slot = link.matching(first, last).next().ok_or(Error::Sequence)?;
        link.discharge_slot(slot, false, out)?;
        let next = settlement(
            channel,
            first,
            last,
            links,
            Terminal {
                requeue,
                failed,
                undeliverable,
                annotations,
            },
            reply,
        )?;
        if !reply || !matches!(next, Action::Reply(_)) {
            return Ok(next);
        }
        encode(
            out,
            channel,
            0x15,
            4,
            &[&[0x42], &number(first), &number(last), &[0x41]],
        )
        .map(Action::Reply)
    }
}

// Modified(delivery-failed=true) matches lease and link cleanup.
const DEFAULT_OUTCOME: &[u8] = b"\0S\x27\xc0\x02\x01A";

pub(super) struct Terminal {
    requeue: bool,
    failed: bool,
    pub(super) undeliverable: bool,
    annotations: u16,
}

fn received(mut fields: Fields<'_>) -> Result<(), Error> {
    fields.required()?.uint()?;
    fields.required()?.ulong()?;
    fields.finish()
}

fn recovery_state(code: u8, fields: Fields<'_>) -> Result<u8, Error> {
    if code == 0x23 {
        // Messaging 3.4, delivery-tag 2. A null Transfer state restarts
        // at byte zero. Never seek into the payload using peer coordinates.
        received(fields)?;
        return Ok(1);
    }
    let outcome = terminal(code, fields, None)?;
    Ok(if code == 0x27 {
        0x28 | u8::from(outcome.failed) | (u8::from(outcome.undeliverable) << 1)
    } else {
        code
    })
}

pub(super) fn terminal(
    state: u8,
    mut outcome: Fields<'_>,
    out: Option<&mut [u8]>,
) -> Result<Terminal, Error> {
    let mut annotations = 0;
    let mut failed = false;
    let mut undeliverable = false;
    let requeue = match state {
        0x24 => {
            outcome.finish()?;
            false
        }
        0x25 => {
            outcome.error()?;
            failed = true;
            false
        }
        0x26 => {
            outcome.finish()?;
            true
        }
        0x27 => {
            failed = outcome
                .next()?
                .map(Value::boolean)
                .transpose()?
                .unwrap_or(false);
            undeliverable = outcome
                .next()?
                .map(Value::boolean)
                .transpose()?
                .unwrap_or(false);
            if let Some(map) = outcome.next()? {
                annotations = super::inbound::modifications(map, out.ok_or(Error::Encoding)?)?;
            }
            outcome.finish()?;
            true
        }
        _ => return Err(Error::Encoding),
    };

    Ok(Terminal {
        requeue,
        failed,
        undeliverable,
        annotations,
    })
}

pub(super) fn disposition(
    channel: u16,
    (id, last): (u32, u32),
    mut fields: Fields<'_>,
    session: &mut Session,
    links: &[Option<Link>],
    out: &mut [u8],
) -> Result<Action, Error> {
    let settled = fields
        .next()?
        .map(Value::boolean)
        .transpose()?
        .unwrap_or(false);
    let state = fields.optional_described()?;
    fields.next()?.map(Value::boolean).transpose()?;
    fields.finish()?;
    let Some((state, mut outcome)) = state else {
        // A missing state leaves the last state unchanged. Every terminal
        // outcome is processed immediately, so only nonterminal claims remain.
        return if settled {
            settlement(
                channel,
                id,
                last,
                links,
                Terminal {
                    requeue: true,
                    failed: true,
                    undeliverable: false,
                    annotations: 0,
                },
                false,
            )
        } else {
            Ok(Action::Reply(0))
        };
    };
    if state == 0x23 {
        // Received reports progress, including on an incomplete transfer.
        // Never free a claim, grant credit or extend its deadline here.
        received(outcome)?;
        if settled {
            return Err(Error::Sequence);
        }
        // A progress report cannot reopen the session window. Ask for
        // fresh state once if the matching transfer still needs frames.
        if session.incoming_window == 0
            && !session.window_requested
            && links.iter().flatten().any(|link| {
                link.channel == channel
                    && link.subscribed_link()
                    && !link.presettled()
                    && !link.suspended()
                    && link
                        .endpoint
                        .sender()
                        .and_then(|s| s.pending)
                        .is_some_and(|n| {
                            n.wrapping_sub(id) <= last.wrapping_sub(id)
                                && link.in_range(channel, n, n)
                        })
            })
        {
            let n = session.window_state(channel, true, out)?;
            session.window_requested = true;
            return Ok(Action::Reply(n));
        }
        return Ok(Action::Reply(0));
    }
    let (transaction, state, outcome) = if state == 0x34 {
        let id = super::transactions::id(outcome.required()?)?;
        let (code, nested) = outcome.described()?;
        outcome.finish()?;
        (Some(id), code, nested)
    } else {
        (None, state, outcome)
    };
    let flags = match terminal(state, outcome, Some(out)) {
        Err(Error::Capacity) => {
            return Ok(links
                .iter()
                .position(|slot| {
                    slot.as_ref()
                        .is_some_and(|link| link.in_range(channel, id, last))
                })
                .map_or(Action::Reply(0), Action::AnnotationLimit));
        }
        result => result?,
    };
    let mut action = settlement(channel, id, last, links, flags, !settled)?;
    if let Action::Settle {
        transaction: tx, ..
    } = &mut action
    {
        *tx = transaction;
    }
    Ok(action)
}

fn settlement(
    channel: u16,
    id: u32,
    last: u32,
    links: &[Option<Link>],
    Terminal {
        requeue,
        failed,
        undeliverable,
        annotations,
    }: Terminal,
    reply: bool,
) -> Result<Action, Error> {
    if last.wrapping_sub(id) > i32::MAX as u32 {
        return Err(Error::Sequence);
    }
    let mut matched = None;
    for (index, slot) in links.iter().enumerate() {
        if let Some(link) = slot
            && !link.closing
            && link.channel == channel
            && !link.presettled()
            && let Some(s) = link.endpoint.sender()
        {
            if link.matching(id, last).next().is_none() {
                continue;
            }
            if s.receiver_mode == 1 && !reply {
                return Err(Error::Sequence);
            }
            matched.get_or_insert(Action::Settle {
                transaction: None,
                first: id,
                last,
                index,
                requeue,
                failed,
                undeliverable,
                annotations,
                reply,
            });
        }
    }
    Ok(matched.unwrap_or(Action::Reply(0)))
}
