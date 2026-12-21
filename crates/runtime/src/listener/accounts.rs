//! One isolated Argon2id worker. The event loop only tries mailbox locks.
//! Connection generations and the original SASL deadline fence all results.
use super::{Clock, Connection, Connections, Errno, Handle, Login, ServeError, amqp10};
use crate::{
    database::{Account, Check, Proof},
    password,
};
use amqp_sql_core::admission::Grant;
use amqp_sql_protocol::postgres::{GRANT_BATCH, GRANT_WIDTH};

use core::{
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    time::Duration,
};
use std::{
    sync::{Mutex, TryLockError},
    thread,
};
use subtle::ConstantTimeEq;
use zeroize::Zeroize;

#[derive(Default)]
enum State {
    #[default]
    Empty,
    Verify(Handle, u64),
    Done(Handle, Proof),
}
struct Mailbox {
    state: State,
    id: u32,
    revision: i64,
    salt: [u8; 16],
    verifier: [u8; 32],
    bytes: [u8; 255],
    len: usize,
}
impl Mailbox {
    fn clear(&mut self) {
        self.bytes.zeroize();
        self.verifier.zeroize();
        self.len = 0;
        if let State::Done(_, (_, _, digest)) = &mut self.state {
            digest.zeroize();
        }
    }
    fn check(&mut self, blocks: &mut [argon2::Block], now: u64) {
        if let State::Verify(key, deadline) = self.state {
            let mut revision = 0;
            let mut proof = [0; 32];
            if now < deadline
                && let Some(pwd) = self.bytes.get(..self.len)
                && let Some(mut digest) = password::derive(pwd, &self.salt, blocks)
            {
                if bool::from(digest.ct_eq(&self.verifier)) {
                    revision = self.revision;
                }
                proof.copy_from_slice(&digest);
                digest.zeroize();
            }
            self.clear();
            self.state = State::Done(key, (self.id, revision, proof));
        }
    }
}
impl Drop for Mailbox {
    fn drop(&mut self) {
        self.clear();
    }
}

#[derive(Default)]
pub(super) struct Worker {
    turns: AtomicU64,
    stop: AtomicBool,
    slots: [Mutex<Mailbox>; 8],
}
impl Default for Mailbox {
    fn default() -> Self {
        Self {
            state: State::Empty,
            id: 0,
            revision: 0,
            salt: [0; 16],
            verifier: [0; 32],
            bytes: [0; 255],
            len: 0,
        }
    }
}
impl Worker {
    pub fn turns(&self) -> u64 {
        self.turns.load(Ordering::Acquire)
    }

    pub fn serve(
        worker: Option<&Self>,
        clock: &Clock,
        start: impl FnOnce() -> Result<(), ServeError>,
    ) -> Result<(), ServeError> {
        let Some(worker) = worker else { return start() };
        let mut blocks = password::memory().ok_or(ServeError::Pool(Errno::NOMEM))?;
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        thread::scope(|scope| {
            thread::Builder::new()
                .spawn_scoped(scope, || {
                    if tx.send(()).is_err() {
                        return;
                    }
                    while !worker.stop.load(Ordering::Acquire) {
                        for cell in &worker.slots {
                            if worker.stop.load(Ordering::Acquire) {
                                return;
                            }
                            match cell.try_lock() {
                                Ok(mut slot) => slot.check(&mut blocks, clock.nanos()),
                                Err(TryLockError::WouldBlock) => {}
                                Err(TryLockError::Poisoned(_)) => std::process::abort(),
                            }
                            // A single writer. Even at one turn/ns saturation takes over 580 years.
                            worker.turns.store(
                                worker.turns.load(Ordering::Relaxed).saturating_add(1),
                                Ordering::Release,
                            );
                        }
                        thread::sleep(Duration::from_millis(5));
                    }
                })
                .map_err(|_| ServeError::Poll(Errno::AGAIN))?;
            let result = rx
                .recv_timeout(Duration::from_secs(3))
                .map_err(|_| ServeError::Poll(Errno::TIMEDOUT))
                .and_then(|()| start());
            worker.stop.store(true, Ordering::Release);
            result
        })
    }

    fn submit(
        &self,
        key: Handle,
        deadline: u64,
        account: &Account,
        pwd: &[u8],
    ) -> Result<(), Errno> {
        for cell in &self.slots {
            if let Ok(mut slot) = cell.try_lock()
                && matches!(slot.state, State::Empty)
            {
                slot.bytes
                    .get_mut(..pwd.len())
                    .ok_or(Errno::INVAL)?
                    .copy_from_slice(pwd);
                slot.len = pwd.len();
                slot.id = account.id;
                slot.revision = account.revision;
                slot.salt = account.salt;
                slot.verifier = account.verifier;
                slot.state = State::Verify(key, deadline);
                return Ok(());
            }
        }
        Err(Errno::BUSY)
    }
}

impl Connection {
    // Called only on a validated Basic header or a locally converted 1.0
    // property block. Most publications omit user-id and need no second scan.
    pub(super) fn allows_user_id(&self, properties: &[u8]) -> bool {
        if properties.get(1).is_some_and(|flags| flags & 0x10 == 0) {
            return true;
        }
        matches!(super::publish::user_id(properties), Ok(Some(user))
            if self.principal.as_ref().is_some_and(|name| name.bytes() == user))
    }

    pub(super) fn credentials<'a>(
        &'a self,
        data: &'a [u8],
    ) -> Option<(&'a [u8], Option<&'a [u8]>)> {
        let frame = data.get(..self.used)?;
        // Before SASL, only a verified proxy mapping can set the principal
        // on an account listener. Never fall back to passwords on that socket.
        if let Some(name) = self.principal.as_ref() {
            let user = name.bytes();
            let matches = if self.transport.is_some() {
                amqp10::external(frame, user)
            } else {
                amqp_sql_protocol::amqp091::connection::external(frame, user)
            };
            return matches.then_some((user, None));
        }
        let (user, pwd) = if self.transport.is_some() {
            amqp10::credentials(frame)?
        } else {
            amqp_sql_protocol::amqp091::connection::credentials(frame)?
        };
        (user.len() <= 255 && pwd.len() <= 255).then_some((user, Some(pwd)))
    }
}

impl Connections<'_> {
    pub(super) fn change_channels(&mut self, key: Handle, now: u64) -> Result<(), Errno> {
        let c = self.slots.get(key).ok_or(Errno::INVAL)?;
        let (_, opening, _) = c.quota.ok_or(Errno::PROTO)?;
        if !c.waiting || c.expired(now) || c.grant.is_none() || c.pending != 0 {
            return Err(Errno::PROTO);
        }
        c.interest(&self.poll, key, rustix::event::epoll::EventFlags::empty())?;
        let index = if opening {
            let Some(index) = self.claim_database() else {
                return self.channel_result(key, now, true, false);
            };
            index
        } else {
            self.database
                .iter()
                .position(crate::database::Slot::idle)
                .ok_or(Errno::BUSY)?
        };
        let db = self.database.get_mut(index).ok_or(Errno::INVAL)?;
        if let Err(e) = db.change_channels(&self.poll, now, self.owner, key, opening) {
            db.disconnect(&self.poll, now);
            return Err(e);
        }
        Ok(())
    }

    pub(super) fn channel_result(
        &mut self,
        key: Handle,
        now: u64,
        requested_open: bool,
        granted: bool,
    ) -> Result<(), Errno> {
        let Some(c) = self.slots.get_mut(key) else {
            return Ok(());
        };
        let (channel, opening, mut n) = c.quota.take().ok_or(Errno::PROTO)?;
        if !c.waiting || c.expired(now) || c.pending != 0 || requested_open != opening {
            return Err(Errno::PROTO);
        }
        c.waiting = false;
        if !granted {
            if !opening {
                return Err(Errno::PROTO);
            }
            let b = self
                .buffers
                .get_mut(key.index() as usize)
                .ok_or(Errno::INVAL)?;
            if c.transport.is_none() {
                c.failed = [0, 20, 0, 10];
                return c.reject(&self.poll, key, now, b, channel, 506);
            }
            let out = c.output.get_mut(n..).ok_or(Errno::PROTO)?;
            n += amqp10::Connection::reject_session(
                b.sessions,
                channel,
                now.saturating_add(super::HEADER_NS),
                out,
            )
            .map_err(|_| Errno::PROTO)?;
        }
        if n == 0 {
            c.interest(&self.poll, key, rustix::event::epoll::EventFlags::IN)
        } else {
            c.queue(&self.poll, key, now, n)
        }
    }

    pub(super) fn lookup(
        &mut self,
        key: Handle,
        now: u64,
        proof: Option<Proof>,
    ) -> Result<(), Errno> {
        let c = self.slots.get(key).ok_or(Errno::INVAL)?;
        if !c.waiting || c.expired(now) || c.permit.is_none() {
            return Err(Errno::PROTO);
        }
        let b = self.buffers.get(key.index() as usize).ok_or(Errno::INVAL)?;
        let (user, password) = c.credentials(b.input).ok_or(Errno::PROTO)?;
        let check = match (password, proof) {
            (None, None) if self.mutual => Check::Certificate,
            (Some(_), None) if !self.mutual => Check::Initial,
            (Some(_), Some(p)) if !self.mutual => Check::Password(p),
            _ => return Err(Errno::PROTO),
        };
        let index = self.claim_database().ok_or(Errno::BUSY)?;
        let db = self.database.get_mut(index).ok_or(Errno::INVAL)?;
        if let Err(e) = db.lookup_account(&self.poll, now, self.owner, key, user, check) {
            db.disconnect(&self.poll, now);
            return Err(e);
        }
        Ok(())
    }
    pub(super) fn verify(
        &mut self,
        key: Handle,
        now: u64,
        account: &Account,
        db: usize,
    ) -> Result<(), Errno> {
        let Some(c) = self.slots.get(key) else {
            return Ok(());
        };
        if !account.loaded || c.expired(now) {
            return Err(Errno::PROTO);
        }
        let b = self.buffers.get(key.index() as usize).ok_or(Errno::INVAL)?;
        let (login, password) = c.credentials(b.input).ok_or(Errno::PROTO)?;
        let valid = match (account.check, password) {
            (Check::Initial, Some(pwd)) => {
                return self
                    .worker
                    .ok_or(Errno::INVAL)?
                    .submit(key, c.deadline, account, pwd);
            }
            (Check::Certificate, None) => self.mutual,
            (Check::Password((user, revision, mut digest)), Some(_)) => {
                let valid = bool::from(digest.ct_eq(&account.verifier))
                    && user == account.id
                    && revision == account.revision;
                digest.zeroize();
                valid
            }
            _ => return Err(Errno::PROTO),
        };
        let id = if valid { account.id } else { 0 };
        if id != 0 {
            let principal = super::Name::new(login).ok_or(Errno::PROTO)?;
            let client = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
            let policy = &self.database.get(db).ok_or(Errno::INVAL)?.permissions;
            self.buffers
                .get_mut(key.index() as usize)
                .ok_or(Errno::INVAL)?
                .permissions
                .clone_from(policy);
            client.principal = Some(principal);
            client.reserved = true;
            client.grant = Some(Grant::new(id, account.revision, account.started));
        }
        self.auth_reply(key, id, now)
    }

    pub(super) fn passwords(&mut self, now: u64) {
        let Some(worker) = self.worker else { return };
        for cell in &worker.slots {
            if self.claim_database().is_none() {
                return;
            }
            let Ok(mut slot) = cell.try_lock() else {
                continue;
            };
            let State::Done(key, mut proof) = slot.state else {
                continue;
            };
            slot.clear();
            slot.state = State::Empty;
            drop(slot);
            // A revocation or password rotation can commit while Argon2 runs.
            // Fetch the current grant and verifier again for every outcome.
            let looked_up = self.lookup(key, now, Some(proof));
            zeroize::Zeroize::zeroize(&mut proof.2);
            if looked_up.is_err() {
                self.close(key, now);
            }
        }
    }
    fn auth_reply(&mut self, key: Handle, id: u32, now: u64) -> Result<(), Errno> {
        let Some(c) = self.slots.get_mut(key) else {
            return Ok(());
        };
        if !c.waiting || c.expired(now) || c.permit.is_none() {
            return Err(Errno::PROTO);
        }
        let b = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        c.waiting = false;
        let access = if self.mutual {
            Login::Certificate(id)
        } else {
            Login::Verified(id)
        };
        let alive = if c.transport.is_some() {
            c.process_transport(&self.poll, key, now, access, b, &mut self.messages)?
        } else {
            c.process(&self.poll, key, now, access, b)?
        };
        c.update_admission(&mut self.admission, &mut self.stats, false);
        if alive { Ok(()) } else { Err(Errno::PROTO) }
    }
}

/// One outstanding snapshot per broker. Results refer to the original
/// generation, even if the socket disappeared during the query.
pub(super) struct Review {
    pub due: u64,
    first: u32,
    started: u64,
    count: usize,
    keys: [Handle; GRANT_BATCH],
}
impl Default for Review {
    fn default() -> Self {
        Self {
            due: 0,
            first: 0,
            started: 0,
            count: 0,
            keys: [Handle::from_token(0); GRANT_BATCH],
        }
    }
}

impl Connections<'_> {
    pub(super) fn check_grants(&mut self, now: u64) {
        if !matches!(self.access, Login::Accounts(_)) || now < self.review.due {
            return;
        }
        let mut revisions = [(0, 0); GRANT_BATCH];
        let mut count = 0;
        let start = self.review.first;
        let end = start
            .saturating_add(GRANT_WIDTH)
            .min(self.limits.max_connections);
        for index in start..end {
            if let Some((key, c)) = self.slots.occupied_at(index)
                && let Some(grant) = c.grant
            {
                let Some(dst) = revisions.get_mut(count) else {
                    std::process::abort()
                };
                let Some(handle) = self.review.keys.get_mut(count) else {
                    std::process::abort()
                };
                *dst = (key.token(), grant.identity().1);
                *handle = key;
                count += 1;
            }
        }
        self.review.first = if end == self.limits.max_connections {
            0
        } else {
            end
        };
        let pages = self.limits.max_connections.div_ceil(GRANT_WIDTH);
        self.review.due = now.saturating_add(1_000_000_000 / u64::from(pages));
        if count == 0 {
            return;
        }
        let Some(index) = self.claim_database() else {
            return;
        };
        let Some(db) = self.database.get_mut(index) else {
            std::process::abort()
        };
        let Some(batch) = revisions.get(..count) else {
            std::process::abort()
        };
        if db.check_grants(&self.poll, now, self.owner, batch).is_err() {
            db.disconnect(&self.poll, now);
            return;
        }
        self.review.count = count;
        self.review.started = now;
        self.review.due = u64::MAX;
    }

    pub(super) fn reviewed(&mut self, now: u64, mask: Option<u64>) {
        let count = self.review.count;
        let result = mask.filter(|bits| bits >> count == 0);
        let pages = self.limits.max_connections.div_ceil(GRANT_WIDTH);
        self.review.due = self
            .review
            .started
            .saturating_add(1_000_000_000 / u64::from(pages));
        self.review.count = 0;
        for i in 0..count {
            let Some(&key) = self.review.keys.get(i) else {
                std::process::abort()
            };
            let Some(grant) = self.slots.get_mut(key).and_then(|c| c.grant.as_mut()) else {
                continue;
            };
            let confirmed = result.map(|bits| bits & (1u64 << i) != 0);
            if !grant.refresh(self.review.started, now, confirmed) {
                self.revoke(key, now);
            }
        }
    }

    pub(super) fn revoke(&mut self, key: Handle, now: u64) {
        let Some(c) = self.slots.get_mut(key) else {
            return;
        };
        c.grant = None;
        // Never interleave a forced close with a partial delivery or an
        // outstanding operation. Normal disconnect cleanup handles both.
        if c.pending != 0
            || c.waiting
            || c.returning.is_some()
            || !c.force_close(&self.poll, key, now)
        {
            self.close(key, now);
        }
    }
}

use super::{Permissions, Right};

fn declare(
    policy: &Permissions,
    name: &[u8],
    passive: bool,
    forward: Option<&[u8]>,
) -> Result<(), u16> {
    if passive && (policy.allows(Right::Read, name) || policy.allows(Right::Write, name)) {
        return Ok(());
    }
    policy.require(Right::Configure, name)?;
    if !passive && let Some(target) = forward {
        policy.require(Right::Read, name)?;
        policy.require(Right::Write, Permissions::exchange(target))?;
    }
    Ok(())
}
pub(super) fn sender(policy: &Permissions, link: &amqp10::Link) -> bool {
    policy.allows(Right::Write, link.node())
        && link.fixed_routing_key().is_none_or(|key| {
            policy
                .topic(Right::Write, link.node(), core::iter::once(key))
                .is_ok()
        })
}

pub(super) fn transfer(
    policy: &Permissions,
    link: &amqp10::Link,
    properties: &[u8],
) -> Result<bool, Errno> {
    use amqp_sql_protocol::amqp091::distribution::visible_keys;
    if link.is_exchange() {
        if !policy.has_topics() {
            return Ok(true);
        }
        let keys = visible_keys(link.routing_key(), properties).map_err(|_| Errno::PROTO)?;
        Ok(policy.topic(Right::Write, link.node(), keys).is_ok())
    } else {
        // A queue link authorizes its own target at attach. Every copied
        // destination also needs queue write permission.
        let keys = visible_keys(link.node(), properties).map_err(|_| Errno::PROTO)?;
        Ok(keys.skip(1).all(|key| policy.allows(Right::Write, key)))
    }
}

pub(super) fn topology(policy: &Permissions, r: &super::topology::Request<'_>) -> Result<(), u16> {
    match r.reply {
        [0, 40, 0, 11] => declare(
            policy,
            Permissions::exchange(r.exchange),
            r.flags & 1 != 0,
            (!r.arguments.is_empty()).then_some(r.arguments),
        ),
        [0, 40, 0, 21] => policy.require(Right::Configure, r.exchange),
        _ => {
            policy.require(Right::Read, r.exchange)?;
            policy.topic(Right::Read, r.exchange, core::iter::once(r.key))?;
            policy.require(Right::Write, r.queue)
        }
    }
}

pub(super) fn queue(policy: &Permissions, r: &super::queue::Declare<'_>) -> Result<(), u16> {
    declare(policy, r.name, r.passive, r.dead_exchange)
}

// Authorize the exact name submitted to PostgreSQL, including anonymous declares.
fn generated_queue() -> Result<[u8; 40], u16> {
    use rustix::rand::{GetRandomFlags, getrandom};
    let mut random = [0; 16];
    if getrandom(&mut random[..], GetRandomFlags::NONBLOCK).map_err(|_| 506u16)? != random.len() {
        return Err(506);
    }
    let mut name = *b"amq.gen-00000000000000000000000000000000";
    for (out, byte) in name
        .get_mut(8..)
        .ok_or(506u16)?
        .chunks_exact_mut(2)
        .zip(random)
    {
        let hex = b"0123456789abcdef";
        out.copy_from_slice(&[
            *hex.get(usize::from(byte >> 4)).ok_or(506u16)?,
            *hex.get(usize::from(byte & 15)).ok_or(506u16)?,
        ]);
    }
    Ok(name)
}

pub(super) fn binding<'a>(
    policy: &Permissions,
    state: &'a super::Channel,
    payload: &'a [u8],
    scratch: &'a mut [u8; 255],
) -> Result<super::topology::Request<'a>, u16> {
    let mut request = super::topology::decode(payload)?;
    if request.reply == [0, 40, 0, 11] {
        request.exchange = super::topology::declared_name(request.exchange, scratch)?;
    }
    if request.reply[1] == 50 && request.queue.is_empty() {
        request.queue = state.resolve(request.queue)?;
        // Apply the channel default before checking topic permissions.
        // An explicitly named queue can still bind the empty key.
        if request.key.is_empty() {
            request.key = request.queue;
        }
    }
    topology(policy, &request)?;
    Ok(request)
}

pub(super) fn clear<'a>(
    policy: &Permissions,
    state: &'a super::Channel,
    payload: &'a [u8],
) -> Result<super::queue::Clear<'a>, u16> {
    let mut request = super::queue::clear(payload)?;
    request.name = state.resolve(request.name)?;
    policy.require(
        if request.delete {
            Right::Configure
        } else {
            Right::Read
        },
        request.name,
    )?;
    Ok(request)
}

pub(super) fn declaration<'a>(
    policy: &Permissions,
    payload: &'a [u8],
    account: bool,
    scratch: &'a mut [u8; 255],
) -> Result<super::queue::Declare<'a>, u16> {
    let mut request = super::queue::decode(payload)?;
    if account && !request.passive && request.name.is_empty() {
        let generated = scratch.first_chunk_mut::<40>().ok_or(506u16)?;
        *generated = generated_queue()?;
        request.name = generated;
    } else {
        let name = super::topology::declared_name(request.name, scratch)?;
        if !request.passive && name.len() != request.name.len() && name.starts_with(b"amq.") {
            return Err(403);
        }
        request.name = name;
    }
    queue(policy, &request)?;
    Ok(request)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bounded_worker_expiry_and_reuse() -> Result<(), Errno> {
        let worker = Worker::default();
        for token in 1..=8 {
            worker.submit(
                Handle::from_token(token),
                100,
                &Account::default(),
                b"secret",
            )?;
        }
        let next = Handle::from_token(1 << 32 | 1);
        assert_eq!(
            worker.submit(next, 200, &Account::default(), b"secret"),
            Err(Errno::BUSY)
        );
        let cell = worker.slots.first().ok_or(Errno::INVAL)?;
        {
            let mut item = cell.try_lock().map_err(|_| Errno::BUSY)?;
            item.check(&mut [], 100);
            assert!(item.bytes.iter().all(|b| *b == 0));
            assert_eq!(item.len, 0);
            assert!(matches!(item.state,State::Done(key,(_,0,_)) if key==Handle::from_token(1)));
            item.state = State::Empty;
        }
        worker.submit(next, 200, &Account::default(), b"new")?;
        let item = cell.try_lock().map_err(|_| Errno::BUSY)?;
        assert!(matches!(item.state,State::Verify(key,200) if key==next));
        Ok(())
    }
}
