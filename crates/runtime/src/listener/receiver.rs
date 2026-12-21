//! AMQP 1.0 receivers share the push scheduler, message pool and database
//! leases with 0-9-1. A connection uses only one protocol, so link slot i
//! can own the same state and database scope as channel i + 1.
use super::{
    CHECK_NS, Channel, Connections, Errno, EventFlags, Handle, amqp10, database, delivery,
};
use amqp10::Action;

fn channel(index: usize) -> Result<u16, Errno> {
    u16::try_from(index)
        .ok()
        .and_then(|n| n.checked_add(1))
        .ok_or(Errno::PROTO)
}

fn conversion_error(error: amqp10::Error) -> Result<&'static [u8], Errno> {
    match error {
        amqp10::Error::Capacity => Ok(b"amqp:link:message-size-exceeded"),
        amqp10::Error::Encoding => Ok(b"amqp:not-implemented"),
        _ => Err(Errno::PROTO),
    }
}

fn registration(
    link: &amqp10::Link,
    create: bool,
    position: Option<(&'static str, i64)>,
) -> database::Registration {
    let priority = i64::from(link.consumer_priority());
    if link.tracks_dynamic() {
        database::Registration::Dynamic(priority, link.lifetime())
    } else if link.direct_reply() {
        database::Registration::Direct
    } else {
        database::Registration::Subscribe {
            ready: false,
            create,
            exclusive: false,
            priority,
            global: false,
            position: position.unwrap_or(("default", 0)),
        }
    }
}

impl Connections<'_> {
    pub(super) fn receiver_request(
        &mut self,
        key: Handle,
        now: u64,
        action: Action,
    ) -> Result<(), Errno> {
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let b = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        c.used = 0;
        c.target = 8;
        match action {
            Action::Subscribe(index) => {
                let scope = channel(index)?;
                let link = b
                    .links
                    .get_mut(index)
                    .and_then(Option::as_mut)
                    .ok_or(Errno::PROTO)?;
                let state = b.states.get_mut(index).ok_or(Errno::INVAL)?;
                let queue = link.node();
                let allowed = b.permissions.allows(super::Right::Read, queue)
                    && (!link.dynamic() || b.permissions.allows(super::Right::Configure, queue));
                if allowed
                    && let Some(db) = self.database.iter_mut().find(|db| db.idle())
                    && let Ok(id) = self.consumers.subscribe(key, scope, queue, &[], false, 1)
                {
                    let mut job = database::Job::new(key, scope);
                    let tag = self.consumers.get(id).ok_or(Errno::INVAL)?.tag;
                    let position = link.stream_position().map_err(|_| Errno::PROTO)?;
                    let create = position.is_none()
                        && link.plain_queue()
                        && b.permissions.allows(super::Right::Configure, queue);
                    state.dynamic = link.tracks_dynamic();
                    job.ownership = state.dynamic.then_some(database::Ownership::Declare);
                    job.registration = Some((id, tag, registration(link, create, position)));
                    state.registered = Some(id);
                    let cid = c.transport.as_ref().ok_or(Errno::PROTO)?.container_id();
                    db.registration(
                        &self.poll,
                        now,
                        self.owner,
                        job,
                        queue,
                        Some((link, cid, c.grant.map_or(0, |g| g.identity().0))),
                    )?;
                } else {
                    c.waiting = false;
                    c.action = None;
                    let n = link
                        .subscribed(Some(if allowed { 506 } else { 403 }), &mut c.output)
                        .map_err(|_| Errno::PROTO)?;
                    link.arm(now);
                    return c.queue(&self.poll, key, now, n);
                }
            }
            Action::Settle {
                index,
                requeue,
                failed,
                undeliverable,
                annotations,
                first,
                last,
                ..
            } => {
                let state = b.states.get(index).ok_or(Errno::INVAL)?;
                let link = b
                    .links
                    .get(index)
                    .and_then(Option::as_ref)
                    .ok_or(Errno::PROTO)?;
                let claim = link
                    .matching(first, last)
                    .next()
                    .and_then(|i| state.claims.get(i))
                    .and_then(Option::as_ref)
                    .filter(|claim| claim.enlisted.is_none())
                    .ok_or(Errno::PROTO)?;
                let mut job = database::Job::new(key, channel(index)?);
                job.settlement = Some(database::Settlement {
                    receiver: state.receiver,
                    tag: claim.tag,
                    multiple: false,
                    requeue,
                    failed,
                    scope: database::Scope::disposition(undeliverable, state.registered)?,
                });
                let db = self
                    .database
                    .iter_mut()
                    .find(|db| db.idle())
                    .ok_or(Errno::BUSY)?;
                // committed() writes a reply only after the last claim.
                // Intermediate range settlements reuse the same patch.
                let patch = c
                    .output
                    .get(..usize::from(annotations))
                    .ok_or(Errno::PROTO)?;
                db.consumer_with_annotations(&self.poll, now, self.owner, job, &[], patch)?;
            }
            _ => return Err(Errno::PROTO),
        }
        c.interest(&self.poll, key, EventFlags::empty())
    }

    pub(super) fn pump_link(
        &mut self,
        key: Handle,
        id: Handle,
        now: u64,
        database: &mut Option<usize>,
    ) -> Result<bool, Errno> {
        let sub = self.consumers.get(id).ok_or(Errno::INVAL)?;
        let scope = sub.channel;
        let index = usize::from(scope) - 1;
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let b = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        match b.check_acquisition(index, now, self.messages.width) {
            Ok(true) => {}
            Ok(false) => {
                self.consumers.defer(id, now.saturating_add(CHECK_NS));
                return Ok(false);
            }
            Err(condition) => {
                self.cancel_link(key, index, condition, now)?;
                return Ok(true);
            }
        }
        let state = b.states.get_mut(index).ok_or(Errno::INVAL)?;
        let link = b
            .links
            .get_mut(index)
            .and_then(Option::as_mut)
            .ok_or(Errno::PROTO)?;
        if state.fetched.is_some() {
            return self.send_fetched(key, id, scope, now);
        }
        let Some(db) = (*database).and_then(|i| self.database.get_mut(i)) else {
            return Ok(false);
        };
        let mut job = database::Job::new(key, scope);
        let terminal = link.resume_claim();
        if let Some(slot) = terminal.map(|v| v.0).or_else(|| link.replay_slot())
            && link.writable(b.sessions)
        {
            return self.pump_resume(key, id, scope, now, database, slot, terminal);
        }
        job.push = Some((id, sub.tag));
        job.credit = database::PushCredit::for_delivery(
            link.writable(b.sessions),
            (!link.direct_reply()).then_some(self.available),
            || link.last_credit(b.sessions),
        );
        let auto = job.credit == database::PushCredit::Probe || link.direct_reply();
        let request = delivery::Request::Get {
            queue: sub.queue.bytes(),
            auto,
        };
        let Ok(queue) = self
            .messages
            .prepare(state, request, u32::MAX, &mut job, self.available)
        else {
            self.consumers.defer(id, now.saturating_add(CHECK_NS));
            return Ok(false);
        };
        let pull = job.pull.as_mut().ok_or(Errno::INVAL)?;
        pull.configure_link(link);
        if db
            .consumer(&self.poll, now, self.owner, job, queue)
            .is_err()
        {
            self.messages.release(state);
            db.disconnect(&self.poll, now);
            *database = None;
            return Ok(false);
        }
        if !auto {
            state.outstanding += 1;
            self.available -= 1;
        }
        c.waiting = true;
        c.interest(&self.poll, key, EventFlags::empty())?;
        Ok(true)
    }

    #[allow(clippy::too_many_arguments)]
    fn pump_resume(
        &mut self,
        key: Handle,
        id: Handle,
        scope: u16,
        now: u64,
        database: &mut Option<usize>,
        slot: usize,
        terminal: Option<(usize, bool, bool, bool)>,
    ) -> Result<bool, Errno> {
        let index = usize::from(scope) - 1;
        let sub = self.consumers.get(id).ok_or(Errno::INVAL)?;
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let b = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        let state = b.states.get_mut(index).ok_or(Errno::INVAL)?;
        let link = b
            .links
            .get_mut(index)
            .and_then(Option::as_mut)
            .ok_or(Errno::PROTO)?;
        let Some(db) = (*database).and_then(|i| self.database.get_mut(i)) else {
            return Ok(false);
        };
        let claim = state
            .claims
            .get(slot)
            .copied()
            .flatten()
            .ok_or(Errno::PROTO)?;
        if claim.enlisted.is_some() || claim.acquired {
            self.cancel_link(key, index, b"amqp:illegal-state", now)?;
            return Ok(true);
        }
        let mut job = database::Job::new(key, scope);
        let has_pull = terminal.is_none();
        if let Some((_, requeue, failed, exclude)) = terminal {
            job.settlement = Some(database::Settlement {
                receiver: state.receiver,
                tag: claim.tag,
                multiple: false,
                requeue,
                failed,
                scope: database::Scope::disposition(exclude, state.registered)?,
            });
        } else {
            let Ok(mut pull) = self
                .messages
                .reserve_pull(state, claim.tag, false, u32::MAX)
            else {
                self.consumers.defer(id, now.saturating_add(CHECK_NS));
                return Ok(false);
            };
            if link.work_window() {
                pull.selection = database::Selection::WorkWindow;
            }
            pull.replay = Some(slot);
            pull.deadline = claim.deadline;
            pull.offset = claim.offset;
            job.pull = Some(pull);
            job.push = Some((id, sub.tag));
        }
        if db.consumer(&self.poll, now, self.owner, job, &[]).is_err() {
            if has_pull {
                self.messages.release(state);
            }
            db.disconnect(&self.poll, now);
            *database = None;
            return Ok(false);
        }
        c.waiting = true;
        c.interest(&self.poll, key, EventFlags::empty())?;
        Ok(true)
    }

    fn send_fetched(
        &mut self,
        key: Handle,
        id: Handle,
        scope: u16,
        now: u64,
    ) -> Result<bool, Errno> {
        let index = usize::from(scope) - 1;
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let b = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        let state = b.states.get_mut(index).ok_or(Errno::INVAL)?;
        let link = b
            .links
            .get_mut(index)
            .and_then(Option::as_mut)
            .ok_or(Errno::PROTO)?;
        let transport = c.transport.as_ref().ok_or(Errno::PROTO)?;
        if !link.writable(b.sessions) {
            self.consumers.defer(id, now.saturating_add(CHECK_NS));
            return Ok(false);
        }
        // A pipelined Detach and Attach can change the next delivery
        // between a successful fetch and the first frame.
        if state.replay != link.replay_slot() || link.resume_claim().is_some() {
            self.cancel_link(key, index, b"amqp:illegal-state", now)?;
            return Ok(true);
        }
        let message = self.messages.content(state).ok_or(Errno::INVAL)?;
        if link.presettled() && state.outstanding != 0 {
            // Validate while we can still requeue. Never advance session
            // numbers or expose bytes before settlement commits.
            if let Err(error) = link.check_message(&message, state.prior) {
                self.cancel_link(key, index, conversion_error(error)?, now)?;
                return Ok(true);
            }
            let Some(db) = self.database.iter_mut().find(|db| db.idle()) else {
                self.consumers.defer(id, now.saturating_add(CHECK_NS));
                return Ok(false);
            };
            let mut job = database::Job::new(key, scope);
            job.settlement = Some(database::Settlement {
                receiver: state.receiver,
                tag: state.tag,
                multiple: false,
                requeue: false,
                failed: false,
                scope: database::Scope::Disposition,
            });
            if db.consumer(&self.poll, now, self.owner, job, &[]).is_err() {
                db.disconnect(&self.poll, now);
                return Ok(false);
            }
            c.waiting = true;
            c.interest(&self.poll, key, EventFlags::empty())?;
            return Ok(true);
        }
        let maximum = b.input.len().min(transport.peer_frame() as usize);
        let out = b.input.get_mut(..maximum).ok_or(Errno::INVAL)?;
        let claim = link.starting_claim();
        let sent = link.send(b.sessions, &message, state.prior, out);
        match sent {
            Ok((n, done)) => {
                state.replay = None;
                state.sent(
                    claim,
                    done,
                    link.acquisition().is_some(),
                    link.delivery_offset(),
                )?;
                if done {
                    self.messages.release(state);
                }
                c.large = true;
                c.queue(&self.poll, key, now, n)?;
                Ok(true)
            }
            Err(error) => {
                self.cancel_link(key, index, conversion_error(error)?, now)?;
                Ok(true)
            }
        }
    }

    pub(super) fn receiver_complete(&mut self, job: &database::Job, now: u64) -> Result<(), Errno> {
        let key = job.client;
        let index = usize::from(job.channel)
            .checked_sub(1)
            .ok_or(Errno::PROTO)?;
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let b = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        let state = b.states.get_mut(index).ok_or(Errno::INVAL)?;
        let link = b.links.get_mut(index).and_then(Option::as_mut);
        if c.link_cleanup.is_some() {
            if job.error.is_some() {
                return Err(Errno::PROTO);
            }
            if job.is_checkpoint() {
                link.ok_or(Errno::PROTO)?.checkpointed();
            } else {
                self.available += state.outstanding;
                *state = Channel::default();
            }
            return self.cleanup_links(key, now);
        }
        let link = link.ok_or(Errno::PROTO)?;
        if job.settlement.is_some() {
            return self.finish_settlement(job, index, now);
        }
        let out = c.output.get_mut(c.pending..).ok_or(Errno::INVAL)?;
        let n = match c.action.take() {
            Some(Action::Subscribe(_)) => {
                if job.error.is_some() {
                    self.consumers.close(key, Some(job.channel));
                    state.registered = None;
                } else if job.source_window.is_some()
                    && !state.restore_source(link, job, &mut self.available)?
                {
                    let n = link.subscribed(Some(506), out).map_err(|_| Errno::PROTO)?;
                    link.arm(now);
                    c.link_cleanup = Some(c.pending + n);
                    return self.cleanup_links(key, now);
                } else if link.direct_reply() {
                    link.reply_address(job.reply()).map_err(|_| Errno::PROTO)?;
                }
                link.subscribed(job.error, out)
            }
            None => {
                let p = job.pull.as_ref().ok_or(Errno::PROTO)?;
                let (id, _) = job.push.ok_or(Errno::PROTO)?;
                if let Some(sizes) = p.sizes
                    && job.error.is_none()
                {
                    if p.auto != link.direct_reply() {
                        return Err(Errno::PROTO);
                    }
                    state.receiver = p.receiver;
                    link.delivery_metadata(p.remaining_ttl, p.absolute_expiry, p.offset)
                        .map_err(|_| Errno::PROTO)?;
                    state.fetched_delivery(p, sizes);
                    // A committed claim proves promotion even if the previous
                    // owner left after the statement snapshot.
                    link.activity(b.sessions, p.active.map(|_| true), out)
                } else {
                    if !p.auto && p.replay.is_none() {
                        self.available += 1;
                        state.outstanding -= 1;
                    }
                    self.messages.release(state);
                    if let Some(error) = job.error {
                        let condition: &[u8] = if error == 404 {
                            b"amqp:resource-deleted"
                        } else if error == 507 {
                            b"amqp:resource-limit-exceeded"
                        } else {
                            b"amqp:internal-error"
                        };
                        return self.cancel_link(key, index, condition, now);
                    }
                    self.consumers.defer(id, now.saturating_add(CHECK_NS));
                    let n = link
                        .activity(b.sessions, p.active, out)
                        .map_err(|_| Errno::PROTO)?;
                    if job.credit == database::PushCredit::Probe
                        || matches!(p.selection, database::Selection::NextPage)
                    {
                        Ok(n)
                    } else {
                        link.drained(b.sessions, out.get_mut(n..).ok_or(Errno::INVAL)?)
                            .map(|m| n + m)
                    }
                }
            }
            _ => return Err(Errno::PROTO),
        }
        .map_err(|_| Errno::PROTO)?;
        link.arm(now);
        c.waiting = false;
        if n > 0 {
            c.append(&self.poll, key, now, n)
        } else {
            c.confirm(&self.poll, key, now, None, true)
        }
    }

    fn finish_settlement(
        &mut self,
        job: &database::Job,
        index: usize,
        now: u64,
    ) -> Result<(), Errno> {
        let key = job.client;
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let b = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        let state = b.states.get_mut(index).ok_or(Errno::INVAL)?;
        if state.outstanding == 0 {
            return Err(Errno::PROTO);
        }
        let action = c.action.take();
        if job.error.is_some() || job.ready != 1 {
            let reason: &[u8] = if job.error == Some(507) {
                b"amqp:resource-limit-exceeded"
            } else {
                b"amqp:internal-error"
            };
            return self.cancel_link(key, index, reason, now);
        }
        self.available += 1;
        state.outstanding -= 1;
        // A probe while waiting for settlement may have deferred this link.
        // Restore its place in the rotation as soon as the credit is free.
        self.consumers
            .defer(state.registered.ok_or(Errno::PROTO)?, now);
        let settlement = job.settlement.as_ref().ok_or(Errno::PROTO)?;
        if settlement.scope == database::Scope::LinkTimeout {
            let slot = state.forget(settlement.tag)?;
            let out = c.output.get_mut(c.pending..).ok_or(Errno::PROTO)?;
            let n = b
                .links
                .get_mut(index)
                .and_then(Option::as_mut)
                .ok_or(Errno::PROTO)?
                .release_slot(slot, out)
                .map_err(|_| Errno::PROTO)?;
            c.waiting = false;
            return c.append(&self.poll, key, now, n);
        }
        let Some(action) = action else {
            let link = b
                .links
                .get_mut(index)
                .and_then(Option::as_mut)
                .ok_or(Errno::PROTO)?;
            if link.resume_claim().is_some() {
                let slot = state.forget(settlement.tag)?;
                let out = c.output.get_mut(c.pending..).ok_or(Errno::PROTO)?;
                let n = link
                    .resume_committed(b.sessions, slot, out)
                    .map_err(|_| Errno::PROTO)?;
                c.waiting = false;
                return c.append(&self.poll, key, now, n);
            }
            if !link.presettled() || state.fetched.is_none() {
                return Err(Errno::PROTO);
            }
            // Retain the delivery deadline until the last frame in case
            // the peer stops replenishing the session window.
            return c.confirm(&self.poll, key, now, None, true);
        };
        state.forget(settlement.tag)?;
        let out = c.output.get_mut(c.pending..).ok_or(Errno::INVAL)?;
        match amqp10::Link::committed(b.links, action, out).map_err(|_| Errno::PROTO)? {
            Action::Reply(0) => c.confirm(&self.poll, key, now, None, true),
            Action::Reply(n) => {
                c.waiting = false;
                c.append(&self.poll, key, now, n)
            }
            next @ Action::Settle { .. } => {
                c.action = Some(next);
                self.receiver_request(key, now, next)
            }
            _ => Err(Errno::PROTO),
        }
    }

    pub(super) fn expire_receiver(&mut self, key: Handle, now: u64) -> Result<(), Errno> {
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        if c.waiting
            || c.pending != 0
            || !c
                .transport
                .as_ref()
                .is_some_and(|t| t.phase() == amqp10::Phase::Ready)
        {
            return Ok(());
        }
        let b = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        if let Some(index) = b.coordinator()
            && b.states.iter().any(|s| {
                s.batch.is_some_and(|(_, _, until)| now >= until)
                    || s.claims.iter().flatten().any(|claim| {
                        (claim.acquired || claim.enlisted.is_some()) && now >= claim.deadline
                    })
            })
        {
            return self.cancel_link(key, index, b"amqp:transaction:timeout", now);
        }
        let Some(index) = b
            .states
            .iter()
            .position(|s| s.ack_deadline.is_some_and(|until| now >= until))
        else {
            return Ok(());
        };
        let state = b.states.get(index).ok_or(Errno::PROTO)?;
        if b.links
            .get(index)
            .and_then(Option::as_ref)
            .is_some_and(amqp10::Link::pending_resumes)
        {
            // Previous delivery IDs cannot carry timeout dispositions.
            return self.cancel_link(key, index, b"amqp:resource-limit-exceeded", now);
        }
        if state.transfer_deadline.is_some_and(|until| now >= until) {
            // A stalled payload retains its deadline even after settlement.
            return self.cancel_link(key, index, b"amqp:resource-limit-exceeded", now);
        }
        let claim = state
            .claims
            .iter()
            .flatten()
            .find(|c| now >= c.deadline)
            .ok_or(Errno::PROTO)?;
        let mut job = database::Job::new(key, channel(index)?);
        job.settlement = Some(database::Settlement {
            receiver: state.receiver,
            tag: claim.tag,
            multiple: false,
            requeue: true,
            failed: true,
            scope: database::Scope::LinkTimeout,
        });
        let db = self
            .database
            .iter_mut()
            .find(|db| db.idle())
            .ok_or(Errno::BUSY)?;
        db.consumer(&self.poll, now, self.owner, job, &[])?;
        c.waiting = true;
        c.interest(&self.poll, key, EventFlags::empty())
    }

    pub(super) fn cancel_link(
        &mut self,
        key: Handle,
        index: usize,
        condition: &[u8],
        now: u64,
    ) -> Result<(), Errno> {
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let b = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        if c.pending != 0 {
            return Err(Errno::BUSY);
        }
        let slot = b.links.get_mut(index).ok_or(Errno::PROTO)?;
        let link = slot.as_mut().ok_or(Errno::PROTO)?;
        let n = if link.suspended() {
            // Its handle may already belong to another link. Clean up
            // the registration without sending a second Detach.
            *slot = None;
            0
        } else {
            let n = link
                .cancel(condition, &mut c.output)
                .map_err(|_| Errno::PROTO)?;
            link.arm(now);
            n
        };
        c.link_cleanup = Some(n);
        c.waiting = true;
        self.cleanup_links(key, now)
    }

    fn checkpoint(
        database: &mut [database::Slot<'_>],
        poll: &rustix::fd::OwnedFd,
        owner: i64,
        key: Handle,
        now: u64,
        scope: u16,
        link: &amqp10::Link,
    ) -> Result<(), Errno> {
        let mut records = [0; 272];
        let len = link
            .outcome_snapshot(false, &mut records)
            .map_err(|_| Errno::PROTO)?;
        let mut job = database::Job::new(key, scope);
        job.settlement = Some(database::Settlement {
            receiver: 0,
            tag: 0,
            multiple: false,
            requeue: false,
            failed: false,
            scope: database::Scope::Checkpoint,
        });
        let db = database
            .iter_mut()
            .find(|db| db.idle())
            .ok_or(Errno::BUSY)?;
        db.consumer_with_annotations(
            poll,
            now,
            owner,
            job,
            &[],
            records.get(..len).ok_or(Errno::PROTO)?,
        )?;
        Ok(())
    }

    // Defer Detach, End and Close replies until every affected scope has
    // committed unsubscribe and requeue. At most one job per link slot.
    pub(super) fn cleanup_links(&mut self, key: Handle, now: u64) -> Result<(), Errno> {
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let b = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        if b.abandoned() {
            let i = b.coordinator().ok_or(Errno::PROTO)?;
            return self.submit_control(key, now, i, true);
        }
        let done = c
            .transport
            .as_ref()
            .is_some_and(|t| t.phase() == amqp10::Phase::Done);
        for (index, (state, link)) in b.states.iter_mut().zip(b.links.iter()).enumerate() {
            if !state.needs_cleanup(link.as_ref(), done) {
                continue;
            }
            if state
                .claims
                .iter()
                .flatten()
                .any(|c| c.acquired || c.enlisted.is_some())
            {
                c.rollback_reason = Some(super::transactions::ROLLBACK);
            }
            let scope = channel(index)?;
            if !done && let Some(link) = link.as_ref().filter(|l| l.checkpoint_due()) {
                Self::checkpoint(self.database, &self.poll, self.owner, key, now, scope, link)?;
                return c.interest(&self.poll, key, EventFlags::empty());
            }
            self.consumers.close(key, Some(scope));
            self.messages.release(state);
            let mut job = database::Job::new(key, scope);
            job.settlement = Some(database::Settlement {
                receiver: state.receiver,
                tag: 0,
                multiple: true,
                requeue: true,
                failed: true,
                scope: if state.durable_target {
                    let forget = c.forget_source == Some(index);
                    if forget {
                        c.forget_source = None;
                    }
                    database::Scope::Target { forget }
                } else if c.forget_source == Some(index) {
                    c.forget_source = None;
                    database::Scope::Forget
                } else {
                    database::Scope::Channel
                },
            });
            let db = self
                .database
                .iter_mut()
                .find(|db| db.idle())
                .ok_or(Errno::BUSY)?;
            db.consumer(&self.poll, now, self.owner, job, &[])?;
            return c.interest(&self.poll, key, EventFlags::empty());
        }
        let n = c.link_cleanup.take().ok_or(Errno::PROTO)?;
        if c.quota.is_some() {
            return self.change_channels(key, now);
        }
        if done && c.reserved {
            c.close_reply = n;
            if !super::cleanup(self.database, &self.poll, now, self.owner, key, 0) {
                return Err(Errno::BUSY);
            }
            return c.interest(&self.poll, key, EventFlags::empty());
        }
        c.waiting = false;
        if n == 0 {
            c.interest(&self.poll, key, EventFlags::IN)
        } else {
            c.queue(&self.poll, key, now, n)
        }
    }
}
