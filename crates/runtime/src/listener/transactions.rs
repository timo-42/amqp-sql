//! A local transaction spans sessions on one AMQP 1.0 connection. The
//! coordinator's message slot generation is its opaque transaction ID.
use super::{Buffers, Connections, Errno, EventFlags, Handle, Messages, amqp10, database, idle};
use amqp10::{Action, Command};
pub(super) const ROLLBACK: &[u8] = b"amqp:transaction:rollback";
pub(super) const UNKNOWN: &[u8] = b"amqp:transaction:unknown-id";
const LIMIT: &[u8] = b"amqp:resource-limit-exceeded";

impl Buffers<'_> {
    pub(super) fn coordinator(&self) -> Option<usize> {
        self.states.iter().position(|s| s.batch.is_some())
    }
    pub(super) fn reservation(
        &self,
        id: u64,
        now: u64,
    ) -> Option<(Handle, amqp_sql_protocol::postgres::Batch)> {
        self.states
            .iter()
            .filter_map(|s| s.batch)
            .find(|(slot, _, until)| slot.token() == id && now < *until)
            .map(|(slot, batch, _)| (slot, batch))
    }
    pub(super) fn active(&self, id: u64, now: u64) -> bool {
        self.reservation(id, now).is_some()
    }
    pub(super) fn abort_count(&self) -> usize {
        self.states
            .iter()
            .flat_map(|s| s.claims.iter().flatten())
            .filter(|c| c.acquired || c.enlisted == Some(false))
            .count()
    }

    pub(super) fn check_acquisition(
        &self,
        index: usize,
        now: u64,
        width: usize,
    ) -> Result<bool, &'static [u8]> {
        if let Some(link) = self.links.get(index).and_then(Option::as_ref)
            && let Some(id) = link.acquisition()
            && link.writable(self.sessions)
            && link.starting_claim().is_some()
        {
            if !self.active(id, now) {
                return Err(UNKNOWN);
            }
            let capacity = database::rollback_capacity(width);
            if capacity == 0 {
                return Err(LIMIT);
            }
            return Ok(self.abort_count() < capacity);
        }
        Ok(true)
    }

    pub(super) fn acquire(
        &mut self,
        index: usize,
        id: u64,
        echo: bool,
        now: u64,
        messages: &mut Messages<'_>,
        out: &mut [u8],
    ) -> Result<usize, amqp10::Error> {
        let active = self.active(id, now);
        let link = self
            .links
            .get_mut(index)
            .and_then(Option::as_mut)
            .ok_or(amqp10::Error::Sequence)?;
        let n = if active {
            link.acquire(id, echo, self.sessions, out)?
        } else {
            let n = link.cancel(UNKNOWN, out)?;
            link.arm(now);
            n
        };
        // A Flow on this link can also reopen the shared session window.
        let extra = amqp10::management::flush(
            link.channel(),
            self.links,
            self.sessions,
            messages,
            out.get_mut(n..).ok_or(amqp10::Error::Capacity)?,
        )?;
        Ok(n + extra)
    }

    pub(super) fn enlisted_in_range(
        &self,
        index: usize,
        first: u32,
        last: u32,
        transactional: bool,
    ) -> Result<Option<usize>, Errno> {
        let channel = self
            .links
            .get(index)
            .and_then(Option::as_ref)
            .ok_or(Errno::PROTO)?
            .channel();
        Ok(self
            .links
            .iter()
            .zip(self.states.iter())
            .position(|(link, state)| {
                link.as_ref().is_some_and(|link| {
                    link.in_range(channel, first, last)
                        && link.matching(first, last).any(|slot| {
                            state
                                .claims
                                .get(slot)
                                .and_then(Option::as_ref)
                                .is_some_and(|c| {
                                    c.enlisted.is_some() || (c.acquired && !transactional)
                                })
                        })
                })
            }))
    }
    pub(super) fn abandoned(&self) -> bool {
        self.coordinator().is_some_and(|index| {
            !self
                .links
                .get(index)
                .and_then(Option::as_ref)
                .is_some_and(amqp10::Link::coordinator)
        })
    }
    // A settled disposition cannot be revised by its controller. Restore the
    // source's default release on abort. Roll back acquisitions as well.
    fn stage_abort(
        &mut self,
        db: &mut database::Slot<'_>,
        messages: &mut Messages<'_>,
        owner: i64,
        index: usize,
    ) -> Result<(), Errno> {
        let (slot, _, until) = self
            .states
            .get(index)
            .and_then(|s| s.batch)
            .ok_or(Errno::PROTO)?;
        let mut batch = amqp_sql_protocol::postgres::Batch::default();
        for state in self.states.iter() {
            for claim in state
                .claims
                .iter()
                .flatten()
                .filter(|c| c.acquired || c.enlisted == Some(false))
            {
                let release = database::Settlement {
                    receiver: state.receiver,
                    tag: claim.tag,
                    multiple: false,
                    requeue: true,
                    failed: false,
                    scope: match (claim.acquired, claim.offset) {
                        (true, Some(pos)) => {
                            database::Scope::AbortStream(state.registered.ok_or(Errno::PROTO)?, pos)
                        }
                        _ => database::Scope::Disposition,
                    },
                };
                db.stage_settlement(
                    owner,
                    &release,
                    &[],
                    state.tag,
                    &mut batch,
                    messages.arena(slot)?,
                )?;
            }
        }
        self.states.get_mut(index).ok_or(Errno::PROTO)?.batch = Some((slot, batch, until));
        Ok(())
    }
    // One command per acquired durable receiver, including acquisitions
    // without an outcome. Never clear a marker outside the discharge batch.
    fn stage_source_commits(
        &self,
        db: &mut database::Slot<'_>,
        owner: i64,
        batch: &mut amqp_sql_protocol::postgres::Batch,
        arena: &mut [u8],
    ) -> Result<(), Errno> {
        for (link, state) in self.links.iter().zip(self.states.iter()) {
            if let Some(link) = link.as_ref().filter(|l| l.stream_recovery())
                && let Some(first) = state
                    .claims
                    .iter()
                    .flatten()
                    .filter(|claim| claim.acquired)
                    .filter_map(|claim| claim.offset)
                    .min()
            {
                let checkpoint = if link.work_window() {
                    let pending = state
                        .claims
                        .iter()
                        .flatten()
                        .filter(|claim| claim.acquired && claim.enlisted.is_none())
                        .count();
                    i64::try_from(pending).map_err(|_| Errno::OVERFLOW)?
                } else {
                    first
                };
                db.stage_source_commit(
                    owner,
                    state.registered.ok_or(Errno::PROTO)?,
                    checkpoint,
                    batch,
                    arena,
                )?;
            }
        }
        Ok(())
    }

    // A sender may have settled or reused tags between Transfer and
    // Discharge. Use each live window once, after all such changes.
    fn stage_outcomes(
        &self,
        batch: amqp_sql_protocol::postgres::Batch,
        arena: &mut [u8],
    ) -> Result<(), Errno> {
        for link in self.links.iter().flatten() {
            if let Some(index) = link.outcome_command() {
                let mut value = [0; database::OUTCOME_PARAM];
                let (prefix, records) = value.split_at_mut(2);
                let len = link.committed_outcomes(records).map_err(|_| Errno::PROTO)?;
                let encoded = u16::try_from(len + 1).map_err(|_| Errno::OVERFLOW)?;
                prefix.copy_from_slice(&encoded.to_be_bytes());
                batch
                    .replace_last::<18>(arena, index, &value)
                    .map_err(|_| Errno::PROTO)?;
            }
        }
        Ok(())
    }

    fn finish_deliveries(
        &mut self,
        abort: bool,
        job: &database::Job,
        available: &mut u32,
        messages: &mut Messages<'_>,
        out: &mut [u8],
    ) -> Result<usize, Errno> {
        let mut n = 0;
        let mut count = 0u32;
        for (state, link) in self.states.iter_mut().zip(self.links.iter_mut()) {
            if let Some(link) = link.as_mut() {
                link.clear_acquisition();
                link.resolve_publications(abort);
            }
            let mut discard = false;
            for (slot, entry) in state.claims.iter_mut().enumerate() {
                let Some(claim) = entry.as_mut() else {
                    continue;
                };
                let rollback = abort && claim.acquired;
                claim.acquired = false;
                let reply = claim.enlisted.take();
                if !rollback && (reply.is_none() || (abort && reply == Some(true))) {
                    continue;
                }
                if let Some(link) = link.as_mut().filter(|l| l.subscribed_link()) {
                    let dst = out.get_mut(n..).ok_or(Errno::PROTO)?;
                    if rollback {
                        let (len, partial) = link
                            .rollback_acquisition(slot, reply == Some(false), self.sessions, dst)
                            .map_err(|_| Errno::PROTO)?;
                        n += len;
                        discard |= partial;
                    } else {
                        n += link
                            .discharge_slot(slot, reply == Some(true), dst)
                            .map_err(|_| Errno::PROTO)?;
                    }
                }
                *entry = None;
                state.outstanding = state.outstanding.checked_sub(1).ok_or(Errno::PROTO)?;
                *available += 1;
                count += 1;
            }
            if discard {
                messages.release(state);
                state.transfer_deadline = None;
            }
            state.refresh_deadline();
        }
        if count != job.ready {
            return Err(Errno::PROTO);
        }
        Ok(n)
    }
}

impl Connections<'_> {
    pub(super) fn invalid_transaction(
        &mut self,
        key: Handle,
        index: usize,
        now: u64,
    ) -> Result<(), Errno> {
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let b = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        let link = b
            .links
            .get_mut(index)
            .and_then(Option::as_mut)
            .ok_or(Errno::PROTO)?;
        link.discard(&mut self.messages);
        c.used = 0;
        c.target = 8;
        c.action = None;
        if link.transaction_id().is_some() {
            let n = link
                .unknown_transaction(b.sessions, &mut c.output)
                .map_err(|_| Errno::PROTO)?;
            link.arm(now);
            c.waiting = false;
            return c.queue(&self.poll, key, now, n);
        }
        self.cancel_link(key, index, UNKNOWN, now)
    }

    pub(super) fn coordinator_request(
        &mut self,
        key: Handle,
        now: u64,
        index: usize,
        command: Command,
    ) -> Result<(), Errno> {
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let b = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        c.used = 0;
        c.target = 8;
        let active = b.coordinator();
        let state = b.states.get_mut(index).ok_or(Errno::PROTO)?;
        let reason = match command {
            Command::Declare if active.is_some() => Some(LIMIT),
            Command::Declare => {
                if self.messages.reserve_batch(state, now).is_err() {
                    Some(LIMIT)
                } else {
                    c.rollback_reason = None;
                    None
                }
            }
            Command::Discharge { id, .. }
                if state.batch.is_none_or(|(slot, _, _)| slot.token() != id) =>
            {
                Some(UNKNOWN)
            }
            Command::Discharge { .. } => None,
        };
        if let Some(reason) = reason {
            let link = b
                .links
                .get_mut(index)
                .and_then(Option::as_mut)
                .ok_or(Errno::PROTO)?;
            let n = link
                .controlled(b.sessions, Err(reason), &mut c.output)
                .map_err(|_| Errno::PROTO)?;
            c.action = None;
            if !link.coordinator() {
                link.arm(now);
                c.link_cleanup = Some(n);
                return self.cleanup_links(key, now);
            }
            c.waiting = false;
            return c.queue(&self.poll, key, now, n);
        }
        let (_, _, until) = state.batch.ok_or(Errno::PROTO)?;
        // An incomplete transfer is still owned by the sender link. A
        // successful discharge must never omit a delivery in progress.
        if let Command::Discharge { id, .. } = command
            && b.links
                .iter()
                .flatten()
                .any(|l| l.transaction_id() == Some(id))
        {
            c.rollback_reason = Some(ROLLBACK);
        }
        if now >= until {
            c.rollback_reason = Some(b"amqp:transaction:timeout");
        }
        let abort =
            matches!(command, Command::Discharge { fail: true, .. }) || c.rollback_reason.is_some();
        self.submit_control(key, now, index, abort)
    }

    pub(super) fn submit_control(
        &mut self,
        key: Handle,
        now: u64,
        index: usize,
        abort: bool,
    ) -> Result<(), Errno> {
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let b = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        let db = idle(self.database).map_err(|_| Errno::BUSY)?;
        let (slot, mut batch, _) = b
            .states
            .get(index)
            .and_then(|s| s.batch)
            .ok_or(Errno::PROTO)?;
        if !abort {
            let arena = self.messages.arena(slot)?;
            b.stage_outcomes(batch, arena)?;
            match b.stage_source_commits(db, self.owner, &mut batch, arena) {
                Ok(()) => {}
                Err(Errno::NOSPC) => c.rollback_reason = Some(LIMIT),
                Err(error) => return Err(error),
            }
        }
        if abort || c.rollback_reason.is_some() {
            b.stage_abort(db, &mut self.messages, self.owner, index)?;
            batch = b
                .states
                .get(index)
                .and_then(|s| s.batch)
                .ok_or(Errno::PROTO)?
                .1;
        }
        let arena = self.messages.arena(slot)?;
        db.commit(&self.poll, now, database::Job::new(key, 0), batch, arena)?;
        c.interest(&self.poll, key, EventFlags::empty())
    }

    pub(super) fn coordinator_complete(
        &mut self,
        job: &database::Job,
        now: u64,
    ) -> Result<(), Errno> {
        let key = job.client;
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let b = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        let index = b.coordinator().ok_or(Errno::PROTO)?;
        if c.link_cleanup.is_some() {
            if job.error.is_some() {
                return Err(Errno::PROTO);
            }
            let start = c.link_cleanup.ok_or(Errno::PROTO)?;
            let n = b.finish_deliveries(
                true,
                job,
                &mut self.available,
                &mut self.messages,
                c.output.get_mut(start..).ok_or(Errno::PROTO)?,
            )?;
            c.link_cleanup = Some(start + n);
            super::arm_links(b.links, b.states, &mut self.messages, now);
            self.messages
                .rollback(b.states.get_mut(index).ok_or(Errno::PROTO)?);
            c.rollback_reason = None;
            return self.cleanup_links(key, now);
        }
        let Some(Action::Control { command, .. }) = c.action else {
            return Err(Errno::PROTO);
        };
        let abort =
            matches!(command, Command::Discharge { fail: true, .. }) || c.rollback_reason.is_some();
        if job.error.is_some() {
            if !abort
                && matches!(command, Command::Discharge { .. })
                && job.commit.as_ref().is_some_and(|x| x.aborted)
            {
                c.rollback_reason = Some(ROLLBACK);
                return self.submit_control(key, now, index, true);
            }
            return Err(Errno::PROTO);
        }
        let out = c.output.get_mut(c.pending..).ok_or(Errno::PROTO)?;
        let mut n = 0;
        let result = match command {
            Command::Declare => Ok(Some(
                b.states
                    .get(index)
                    .and_then(|s| s.batch)
                    .ok_or(Errno::PROTO)?
                    .0
                    .token(),
            )),
            Command::Discharge { fail, .. } => {
                n =
                    b.finish_deliveries(abort, job, &mut self.available, &mut self.messages, out)?;
                self.messages
                    .rollback(b.states.get_mut(index).ok_or(Errno::PROTO)?);
                match c.rollback_reason.take() {
                    Some(reason) if !fail => Err(reason),
                    _ => Ok(None),
                }
            }
        };
        let link = b
            .links
            .get_mut(index)
            .and_then(Option::as_mut)
            .ok_or(Errno::PROTO)?;
        n += link
            .controlled(b.sessions, result, out.get_mut(n..).ok_or(Errno::PROTO)?)
            .map_err(|_| Errno::PROTO)?;
        link.arm(now);
        c.action = None;
        if b.needs_link_cleanup(false) {
            super::arm_links(b.links, b.states, &mut self.messages, now);
            c.link_cleanup = Some(c.pending + n);
            return self.cleanup_links(key, now);
        }
        c.waiting = false;
        c.append(&self.poll, key, now, n)
    }

    // A settled range may cover multiple links. Restore all of their
    // leases on overflow, including the part we could not stage.
    fn settlement_limit(
        &mut self,
        key: Handle,
        now: u64,
        channel: u16,
        first: u32,
        last: u32,
    ) -> Result<(), Errno> {
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let b = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        let mut n = 0;
        for entry in b.links.iter_mut() {
            let Some(link) = entry.as_mut().filter(|l| l.in_range(channel, first, last)) else {
                continue;
            };
            if link.suspended() {
                *entry = None;
                continue;
            }
            n += link
                .cancel(LIMIT, c.output.get_mut(n..).ok_or(Errno::PROTO)?)
                .map_err(|_| Errno::PROTO)?;
            link.arm(now);
        }
        c.used = 0;
        c.target = 8;
        c.action = None;
        c.rollback_reason = Some(ROLLBACK);
        c.link_cleanup = Some(n);
        c.waiting = true;
        self.cleanup_links(key, now)
    }

    pub(super) fn enlist(&mut self, key: Handle, now: u64, action: Action) -> Result<(), Errno> {
        let Action::Settle {
            transaction: Some(id),
            index,
            first,
            last,
            requeue,
            failed,
            undeliverable,
            annotations,
            reply,
        } = action
        else {
            return Err(Errno::PROTO);
        };
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let b = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        if !b.active(id, now) {
            return self.invalid_transaction(key, index, now);
        }
        let control = b.coordinator().ok_or(Errno::PROTO)?;
        let (slot, mut batch, until) = b
            .states
            .get(control)
            .and_then(|s| s.batch)
            .ok_or(Errno::PROTO)?;
        let channel = b
            .links
            .get(index)
            .and_then(Option::as_ref)
            .ok_or(Errno::PROTO)?
            .channel();
        let mut room =
            database::rollback_capacity(self.messages.width).saturating_sub(b.abort_count());
        let overflow = 'stage: {
            for (state, link) in b.states.iter_mut().zip(b.links.iter()) {
                let Some(link) = link
                    .as_ref()
                    .filter(|link| link.in_range(channel, first, last))
                else {
                    continue;
                };
                for slot_index in link.matching(first, last) {
                    let claim = state
                        .claims
                        .get_mut(slot_index)
                        .and_then(Option::as_mut)
                        .filter(|claim| claim.enlisted.is_none())
                        .ok_or(Errno::PROTO)?;
                    if !claim.acquired && !reply {
                        let Some(remaining) = room.checked_sub(1) else {
                            break 'stage true;
                        };
                        room = remaining;
                    }
                    let s = database::Settlement {
                        receiver: state.receiver,
                        tag: claim.tag,
                        multiple: false,
                        requeue,
                        failed,
                        scope: database::Scope::disposition(undeliverable, state.registered)?,
                    };
                    let result = database::stage_settlement(
                        &self.limits,
                        self.owner,
                        &s,
                        c.output
                            .get(..usize::from(annotations))
                            .ok_or(Errno::PROTO)?,
                        state.tag,
                        &mut batch,
                        self.messages.arena(slot)?,
                    );
                    if result == Err(Errno::NOSPC) {
                        break 'stage true;
                    }
                    result?;
                    claim.enlisted = Some(reply);
                }
            }
            false
        };
        if overflow {
            return self.settlement_limit(key, now, channel, first, last);
        }
        b.states.get_mut(control).ok_or(Errno::PROTO)?.batch = Some((slot, batch, until));
        c.used = 0;
        c.target = 8;
        c.action = None;
        c.confirm(&self.poll, key, now, None, true)
    }
}
