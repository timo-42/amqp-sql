//! Shared message slots. Each active content sequence has exactly one owner
//! until cancellation, commit, or the end of a mandatory return.
use crate::database;
use amqp_sql_core::permissions::{Permissions, Right};
use amqp_sql_core::pool::{Handle, Slab};
use amqp_sql_protocol::amqp091::delivery;
use amqp_sql_protocol::amqp091::{Error, Frame, Kind, Message, publish::Publish};
use amqp_sql_protocol::postgres::Batch;
use rustix::io::Errno;

#[derive(Clone, Copy)]
pub struct Claim {
    pub offset: Option<i64>,
    pub tag: i64,
    pub deadline: u64,
    pub enlisted: Option<bool>,
    pub acquired: bool,
}

#[derive(Default)]
pub struct Channel {
    // A 1.0 link has exactly one registration. For 0-9-1 this is only
    // a marker that the channel may need subscription cleanup.
    pub registered: Option<Handle>,
    pub dynamic: bool,
    pub durable_target: bool,
    pub direct: Option<(
        Handle,
        [u8; amqp_sql_protocol::amqp091::publish::DIRECT_SIZE],
    )>,
    pub prior: u32,
    pub window: amqp_sql_core::consumers::Window,
    pub last_queue: Option<([u8; 255], u8)>,
    pub receiver: i64,
    pub tag: i64,
    pub outstanding: u32,
    pub due_tag: i64,
    pub ack_deadline: Option<u64>,
    pub replay: Option<usize>,
    pub fetched: Option<(usize, usize)>,
    pub transactional: bool,
    pub returns: u32,
    // AMQP 1.0 claim slots mirror the sender's unsettled delivery IDs.
    pub claims: [Option<Claim>; amqp_sql_protocol::amqp10::Link::MAX_UNSETTLED],
    pub transfer_deadline: Option<u64>,
    pub batch: Option<(Handle, Batch, u64)>,
    pub confirm: Option<u64>,
    pub slot: Option<Handle>,
    pub deadline: Option<u64>,
    pub closing: Option<[u8; 4]>,
}

impl Channel {
    pub fn needs_cleanup(
        &self,
        link: Option<&amqp_sql_protocol::amqp10::Link>,
        done: bool,
    ) -> bool {
        (self.durable_target
            && (done
                || !link.is_some_and(amqp_sql_protocol::amqp10::Link::owns_target)
                || link.is_some_and(amqp_sql_protocol::amqp10::Link::checkpoint_due)))
            || (self.dynamic
                && (done || !link.is_some_and(amqp_sql_protocol::amqp10::Link::owns_dynamic)))
            || (self.registered.is_some()
                && (done || !link.is_some_and(amqp_sql_protocol::amqp10::Link::subscribed_link)))
    }

    pub fn fetched_delivery(&mut self, p: &database::Pull, sizes: (usize, usize)) {
        if p.replay.is_none() {
            self.tag = p.tag;
        }
        self.replay = p.replay;
        self.fetched = Some(sizes);
        self.prior = p.prior;
        self.transfer_deadline = Some(p.deadline);
        self.refresh_deadline();
    }

    pub fn restore_source(
        &mut self,
        link: &mut amqp_sql_protocol::amqp10::Link,
        job: &database::Job,
        available: &mut u32,
    ) -> Result<bool, Errno> {
        let (receiver, deadline, work) = job.source_window.ok_or(Errno::PROTO)?;
        let offsets = link
            .restore_window(job.reply(), work)
            .map_err(|_| Errno::PROTO)?;
        let count = u32::try_from(job.reply().len() / 8).map_err(|_| Errno::OVERFLOW)?;
        self.receiver = receiver;
        if count > *available {
            return Ok(false);
        }
        for (i, (dest, offset)) in self.claims.iter_mut().zip(offsets).enumerate() {
            if offset.is_some() {
                let tag = i64::try_from(i + 1).map_err(|_| Errno::OVERFLOW)?;
                *dest = Some(Claim {
                    offset,
                    tag,
                    deadline,
                    enlisted: None,
                    acquired: false,
                });
            }
        }
        self.tag = i64::from(count);
        self.outstanding = count;
        *available -= count;
        self.refresh_deadline();
        Ok(true)
    }

    pub fn refresh_deadline(&mut self) {
        self.ack_deadline = self
            .claims
            .iter()
            .flatten()
            .map(|c| c.deadline)
            .chain(self.transfer_deadline)
            .min();
    }

    pub fn sent(
        &mut self,
        slot: Option<usize>,
        done: bool,
        acquired: bool,
        offset: Option<i64>,
    ) -> Result<(), Errno> {
        let deadline = self.transfer_deadline.ok_or(Errno::PROTO)?;
        if let Some(i) = slot {
            let dest = self
                .claims
                .get_mut(i)
                .filter(|c| c.is_none())
                .ok_or(Errno::PROTO)?;
            *dest = Some(Claim {
                offset,
                tag: self.tag,
                deadline,
                enlisted: None,
                acquired,
            });
        }
        // An early disposition frees the claim, but the payload and its
        // original deadline remain live until the last frame.
        if done {
            self.transfer_deadline = None;
            self.refresh_deadline();
        }
        Ok(())
    }

    pub fn forget(&mut self, tag: i64) -> Result<usize, Errno> {
        let i = self
            .claims
            .iter()
            .position(|c| c.is_some_and(|c| c.tag == tag && c.enlisted.is_none()))
            .ok_or(Errno::PROTO)?;
        self.claims.get_mut(i).ok_or(Errno::PROTO)?.take();
        self.refresh_deadline();
        Ok(i)
    }

    pub fn resolve<'a>(&'a self, queue: &'a [u8]) -> Result<&'a [u8], u16> {
        if !queue.is_empty() {
            return Ok(queue);
        }
        let (name, len) = self.last_queue.as_ref().ok_or(404u16)?;
        name.get(..usize::from(*len)).ok_or(406u16)
    }
}
pub struct Messages<'a> {
    pub slots: Slab<'a, Option<Publish>>,
    pub data: &'a mut [u8],
    pub width: usize,
}

impl amqp_sql_protocol::amqp10::Payloads for Messages<'_> {
    fn limit(&self) -> usize {
        self.width
    }
    fn acquire(&mut self) -> Option<u64> {
        self.slots.insert(None).ok().map(Handle::token)
    }
    fn bytes(&mut self, token: u64) -> Option<&mut [u8]> {
        let handle = Handle::from_token(token);
        if self.slots.get(handle)?.is_some() {
            return None;
        }
        let range = self.range(handle)?;
        self.data.get_mut(range)
    }
    fn release(&mut self, token: u64) {
        assert!(matches!(
            self.slots.remove(Handle::from_token(token)),
            Some(None)
        ));
    }
}

impl Messages<'_> {
    fn range(&self, handle: Handle) -> Option<core::ops::Range<usize>> {
        let start = (handle.index() as usize).checked_mul(self.width)?;
        Some(start..start.checked_add(self.width)?)
    }

    pub fn reserve_batch(&mut self, state: &mut Channel, now: u64) -> Result<(Handle, Batch), u16> {
        if let Some((id, batch, until)) = state.batch {
            if now >= until {
                return Err(506);
            }
            return Ok((id, batch));
        }
        let id = self.slots.insert(None).map_err(|_| 506u16)?;
        state.batch = Some((id, Batch::default(), now.saturating_add(30_000_000_000)));
        Ok((id, Batch::default()))
    }

    pub fn publish(
        &mut self,
        state: &mut Channel,
        mut job: database::Job,
        permissions: &Permissions,
        now: u64,
        poll: &rustix::fd::OwnedFd,
        slots: &mut [database::Slot<'_>],
    ) -> Result<bool, u16> {
        let handle = state.slot.ok_or(506u16)?;
        self.authorize(handle, permissions)?;
        let db = database::publisher(slots)?;

        if state.transactional {
            job.basic_tx = true;
            job.stage = Some(self.reserve_batch(state, now)?);
        }
        db.publish(poll, now, job, handle, self)
            .map_err(|_| 506u16)?;
        Ok(true)
    }

    fn authorize(&self, handle: Handle, permissions: &Permissions) -> Result<(), u16> {
        if !permissions.has_topics() {
            return Ok(());
        }
        let publish = self
            .slots
            .get(handle)
            .and_then(Option::as_ref)
            .ok_or(506u16)?;
        if publish.exchange().is_empty() {
            return Ok(());
        }
        permissions.topic(
            Right::Write,
            publish.exchange(),
            self.keys(handle).map_err(|_| 506u16)?,
        )
    }

    pub fn exchange(
        &mut self,
        state: &mut Channel,
        link: &mut amqp_sql_protocol::amqp10::Link,
        len: usize,
        properties: &[u8],
    ) -> Result<Handle, Errno> {
        assert!(state.slot.is_none());
        let (token, publish) = link
            .take_exchange(self, len, properties)
            .map_err(|_| Errno::PROTO)?;
        let handle = Handle::from_token(token);
        let slot = self.slots.get_mut(handle).ok_or(Errno::INVAL)?;
        assert!(slot.is_none());
        *slot = Some(publish);
        state.slot = Some(handle);
        Ok(handle)
    }

    pub fn transaction(
        &mut self,
        state: &mut Channel,
        method: u8,
        job: database::Job,
        now: u64,
        poll: &rustix::fd::OwnedFd,
        slots: &mut [database::Slot<'_>],
    ) -> Result<bool, u16> {
        if state.confirm.is_some() || (method != 10 && !state.transactional) {
            return Err(406);
        }
        state.transactional = true;
        if method == 20
            && let Some((id, batch, deadline)) = state.batch
        {
            if now >= deadline {
                return Err(506);
            }
            let arena = self.arena(id).map_err(|_| 506u16)?;
            let db = slots.iter_mut().find(|db| db.idle()).ok_or(506u16)?;
            db.commit(poll, now, job, batch, arena)
                .map_err(|_| 506u16)?;
            return Ok(true);
        }
        if method == 30 {
            self.rollback(state);
        }
        Ok(false)
    }

    pub fn stage_ack(
        &mut self,
        state: &mut Channel,
        request: delivery::Request<'_>,
        now: u64,
        owner: i64,
        limits: &amqp_sql_core::Limits,
    ) -> Result<bool, u16> {
        let delivery::Request::Settle {
            tag,
            multiple,
            requeue,
            failed,
        } = request
        else {
            return Err(505);
        };
        if tag == 0 && state.outstanding == 0 {
            return Ok(false);
        }
        let tag = i64::try_from(tag).map_err(|_| 406u16)?;
        if tag > state.tag || state.outstanding == 0 {
            return Err(406);
        }
        let (id, _) = self.reserve_batch(state, now)?;
        let (_, batch, _) = state.batch.as_mut().ok_or(506u16)?;
        let settlement = database::Settlement {
            tag,
            multiple,
            requeue,
            failed,
            receiver: state.receiver,
            scope: database::Scope::Deliveries,
        };
        database::stage_settlement(
            limits,
            owner,
            &settlement,
            &[],
            state.tag,
            batch,
            self.arena(id).map_err(|_| 506u16)?,
        )
        .map_err(|error| {
            if error == Errno::ALREADY {
                406u16
            } else {
                506u16
            }
        })?;
        Ok(false)
    }

    pub fn returned(&mut self, state: &Channel) -> Result<Message<'_>, Errno> {
        let [_, _, _, _, properties, body, ..] = self.return_params(state)?;
        Ok(Message { properties, body })
    }

    pub fn return_params(&mut self, state: &Channel) -> Result<[&[u8]; 12], Errno> {
        let (id, batch, _) = state.batch.ok_or(Errno::PROTO)?;
        let index = batch
            .count()
            .checked_sub((u32::BITS - state.returns.trailing_zeros()) as usize)
            .ok_or(Errno::PROTO)?;
        batch
            .parameters(self.arena(id)?, index)
            .map_err(|_| Errno::PROTO)
    }

    pub fn rollback(&mut self, state: &mut Channel) {
        state.returns = 0;
        if let Some((id, _, _)) = state.batch.take() {
            assert!(matches!(self.slots.remove(id), Some(None)));
        }
    }

    pub fn arena(&mut self, id: Handle) -> Result<&mut [u8], Errno> {
        if !matches!(self.slots.get(id), Some(None)) {
            return Err(Errno::INVAL);
        }
        let range = self.range(id).ok_or(Errno::INVAL)?;
        self.data.get_mut(range).ok_or(Errno::INVAL)
    }

    pub fn letter(
        &mut self,
        handle: Handle,
        death: &amqp_sql_protocol::amqp091::death::Death<'_>,
        props: &[u8],
    ) -> Option<()> {
        let range = self.range(handle)?;
        let publish = death.prepare(props, self.data.get_mut(range)?).ok()?;
        *self.slots.get_mut(handle)? = Some(publish);
        Some(())
    }

    pub fn reserve_pull(
        &mut self,
        state: &mut Channel,
        tag: i64,
        auto: bool,
        header_limit: u32,
    ) -> Result<database::Pull, u16> {
        let slot = self.slots.insert(None).map_err(|_| 506u16)?;
        state.slot = Some(slot);
        Ok(database::Pull {
            replay: None,
            selection: database::Selection::Ordinary,
            check_activity: false,
            active: None,
            prior: 0,
            failures: None,
            offset: None,
            remaining_ttl: None,
            absolute_expiry: None,
            slot,
            tag,
            auto,
            receiver: state.receiver,
            header_limit,
            sizes: None,
            deadline: 0,
        })
    }

    pub fn prepare<'r>(
        &mut self,
        state: &'r mut Channel,
        request: delivery::Request<'r>,
        header_limit: u32,
        job: &mut database::Job,
        available: u32,
    ) -> Result<&'r [u8], u16> {
        match request {
            delivery::Request::Get { queue, auto } => {
                if !auto && available == 0 {
                    return Err(506);
                }
                let tag = state.tag.checked_add(1).ok_or(506u16)?;
                job.pull = Some(self.reserve_pull(state, tag, auto, header_limit)?);
                state.resolve(queue)
            }
            delivery::Request::Settle {
                tag,
                multiple,
                requeue,
                failed,
            } => {
                if state.outstanding == 0 {
                    return if tag == 0 { Ok(&[]) } else { Err(406) };
                }
                job.settlement = Some(database::Settlement {
                    receiver: state.receiver,
                    tag: i64::try_from(tag).map_err(|_| 406u16)?,
                    multiple,
                    requeue,
                    failed,
                    scope: database::Scope::Deliveries,
                });
                Ok(&[])
            }
        }
    }
    pub fn store(&mut self, handle: Handle, props: &[u8], body: &[u8]) -> Option<()> {
        // A disconnected client may already have returned its reservation.
        let Some(slot) = self.slots.get(handle) else {
            return Some(());
        };
        if slot.is_some() {
            return None;
        }
        let range = self.range(handle)?;
        let (p, b) = self
            .data
            .get_mut(range)?
            .split_at_mut_checked(props.len())?;
        p.copy_from_slice(props);
        b.get_mut(..body.len())?.copy_from_slice(body);
        Some(())
    }
    pub fn content(&self, channel: &Channel) -> Option<Message<'_>> {
        if let Some((p, b)) = channel.fetched {
            let data = self.data.get(self.range(channel.slot?)?)?;
            let (properties, tail) = data.split_at_checked(p)?;
            return Some(Message {
                properties,
                body: tail.get(..b)?,
            });
        }
        Some(self.get(channel)?.1)
    }
    pub fn release(&mut self, channel: &mut Channel) {
        if let Some(handle) = channel.slot.take() {
            assert!(self.slots.remove(handle).is_some());
        }
        channel.deadline = None;
        channel.fetched = None;
        channel.replay = None;
    }

    pub fn start(
        &mut self,
        channel: &mut Channel,
        frame: Frame<'_>,
        now: u64,
        permissions: &amqp_sql_core::permissions::Permissions,
    ) -> Result<(), u16> {
        let publish = Publish::decode(frame.channel, frame.payload)?;
        permissions.require(Right::Write, Permissions::exchange(publish.exchange()))?;
        let next = channel
            .confirm
            .map(|n| n.checked_add(1).ok_or(506u16))
            .transpose()?;
        let handle = self.slots.insert(Some(publish)).map_err(|_| 506u16)?;
        channel.slot = Some(handle);
        channel.confirm = next;
        channel.deadline = Some(now.saturating_add(30_000_000_000));
        Ok(())
    }

    pub fn push(&mut self, channel: &mut Channel, frame: Frame<'_>) -> Result<bool, u16> {
        let handle = channel.slot.ok_or(505u16)?;
        let range = self.range(handle).ok_or(506u16)?;
        let publish = self
            .slots
            .get_mut(handle)
            .and_then(Option::as_mut)
            .ok_or(506u16)?;
        let data = self.data.get_mut(range).ok_or(506u16)?;
        let done = publish.push(frame, data).map_err(|e| {
            if e == Error::MessageTooLarge {
                311u16
            } else if matches!(e, Error::InvalidExpiration | Error::InvalidDistribution) {
                406u16
            } else {
                505u16
            }
        })?;
        if frame.kind == Kind::Header {
            publish.expand_reply(data, channel.direct.as_ref().map(|(_, addr)| addr))?;
        }
        if done {
            channel.deadline = None;
        }
        Ok(done)
    }

    pub fn get(&self, channel: &Channel) -> Option<(&Publish, Message<'_>)> {
        self.by_handle(channel.slot?)
    }
    pub fn keys(
        &self,
        handle: Handle,
    ) -> Result<impl ExactSizeIterator<Item = &[u8]> + Clone, Errno> {
        let publish = self
            .slots
            .get(handle)
            .and_then(Option::as_ref)
            .ok_or(Errno::PROTO)?;
        let data = self
            .data
            .get(self.range(handle).ok_or(Errno::PROTO)?)
            .ok_or(Errno::PROTO)?;
        publish.keys(data).map_err(|_| Errno::PROTO)
    }
    pub fn by_handle(&self, handle: Handle) -> Option<(&Publish, Message<'_>)> {
        let publish = self.slots.get(handle)?.as_ref()?;
        let data = self.data.get(self.range(handle)?)?;
        Some((publish, publish.message(data)?))
    }
}

/// One frame per writable event. The previous frame must drain before the
/// next is encoded into the socket's receive buffer.
pub enum Return {
    Header(Option<(u32, u32)>, Option<i64>),
    Body(usize),
    Confirm,
}

impl Return {
    pub fn next(
        &mut self,
        channel: u16,
        message: &Message<'_>,
        out: &mut [u8],
        max: u32,
    ) -> Result<Option<usize>, Error> {
        let n = match *self {
            Self::Header(counts, offset) => {
                *self = if message.body.is_empty() {
                    Self::Confirm
                } else {
                    Self::Body(0)
                };
                // A Basic header is indivisible. The database checked it
                // against the configured frame buffer before committing the
                // claim. Only body fragments use the smaller negotiated size.
                let limit = u32::try_from(out.len()).map_err(|_| Error::FrameTooLarge)?;
                if let Some(pos) = offset {
                    message.stream_header(channel, out, limit, pos)?
                } else {
                    message.delivery_header(channel, out, limit, counts)?
                }
            }
            Self::Body(start) => {
                let end = start
                    .saturating_add((max as usize).saturating_sub(8))
                    .min(message.body.len());
                let payload = message.body.get(start..end).ok_or(Error::InvalidLength)?;
                if payload.is_empty() {
                    return Err(Error::InvalidLength);
                }
                *self = if end == message.body.len() {
                    Self::Confirm
                } else {
                    Self::Body(end)
                };
                Frame {
                    kind: Kind::Body,
                    channel,
                    payload,
                }
                .encode(out, max)?
            }
            Self::Confirm => return Ok(None),
        };
        Ok(Some(n))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use amqp_sql_core::pool::Slot;

    #[test]
    fn transaction_deadline_and_generation_reuse() -> Result<(), u16> {
        let mut slots = [Slot::EMPTY];
        let mut messages = Messages {
            slots: Slab::new(&mut slots),
            data: &mut [0; 64],
            width: 64,
        };
        let mut channel = Channel::default();
        let (old, _) = messages.reserve_batch(&mut channel, 10)?;
        assert_eq!(messages.reserve_batch(&mut channel, 30_000_000_009)?.0, old);
        assert!(matches!(
            messages.reserve_batch(&mut channel, 30_000_000_010),
            Err(506)
        ));
        messages.rollback(&mut channel);
        let (new, _) = messages.reserve_batch(&mut channel, 30_000_000_011)?;
        assert_ne!(old, new);
        assert!(messages.arena(old).is_err());
        assert!(messages.arena(new).is_ok());
        messages.rollback(&mut channel);
        assert!(messages.slots.is_empty());
        Ok(())
    }
}
