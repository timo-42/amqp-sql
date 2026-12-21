//! Level-triggered epoll. Each ready slot gets one I/O operation per turn.
mod accounts;
mod descriptors;
mod notify;
mod observe;
mod sandbox;
mod shutdown;
use amqp_sql_protocol::observe::{BOUNDS_NS, Snapshot};
mod log;
pub use log::log_diagnostic;
mod management;
mod memory;
pub use memory::{memory_plan, startup_bytes};
mod receiver;
mod transactions;
use crate::{
    alloc_guard,
    clock::Clock,
    database::{self, Database, Maintenance, Route},
    messages::{Channel, Messages, Return},
};
use amqp_sql_core::admission::{Admission, Decision, Grant, Permit};
use amqp_sql_core::permissions::{Permissions, Right};
use amqp_sql_core::{
    Limits,
    consumers::{Consumers, Name, PendingGet},
    pool::{Handle, Slab},
};
use amqp_sql_protocol::{
    HEADER_LEN, Protocol, amqp10,
    amqp091::{
        Frame, Kind, PRE_TUNE_MAX,
        connection::{Access, Phase, Session, Tune, buffer_pressure, database_pressure},
        delivery, prefix, publish, queue, topology,
    },
    proxy,
};
use core::hash::BuildHasher;
use core::net::SocketAddr;
use core::time::Duration;
use rustix::{
    event::{
        Timespec,
        epoll::{self, Event, EventData, EventFlags},
    },
    fd::OwnedFd,
    io::Errno,
    net::{self, RecvFlags, SendFlags, SocketFlags, sockopt},
};
use std::hash::RandomState;
#[cfg(test)]
use std::net::TcpListener;
use std::os::unix::fs::MetadataExt;
use zeroize::Zeroize;

const LISTENER: u64 = u64::MAX;
const AUTH_DELAY_NS: u64 = 250_000_000;
const HEADER_NS: u64 = 10_000_000_000;
const BACKOFF_NS: u64 = 100_000_000;

const BATCH: usize = 64;

const CHECK_NS: u64 = 100_000_000;

#[derive(Clone, Copy)]
enum Login<'a> {
    Deny,
    LoopbackTest,
    DirectTest,
    Accounts(&'a str),
    Verified(u32),
    Certificate(u32),
}

impl Access for Login<'_> {
    fn authenticate(&self, user: &[u8], password: &[u8]) -> Option<u32> {
        if let Self::Verified(id) = *self {
            return (id != 0).then_some(id);
        }
        (matches!(self, Self::LoopbackTest | Self::DirectTest)
            && user == b"guest"
            && password == b"guest")
            .then_some(1)
    }
    fn external(&self, _: &[u8]) -> Option<u32> {
        // Only issued for a retained Init/StartOk matching the mapped account.
        match *self {
            Self::Certificate(id) if id != 0 => Some(id),
            _ => None,
        }
    }
    fn authorize(&self, user: u32, vhost: &[u8]) -> bool {
        match self {
            Self::LoopbackTest | Self::DirectTest => vhost == b"/" && user == 1,
            Self::Accounts(name) => user != 0 && vhost == name.as_bytes(),
            _ => false,
        }
    }
}

struct Buffers<'a> {
    permissions: Permissions,
    sessions: &'a mut [amqp10::Session],
    links: &'a mut [Option<amqp10::Link>],
    input: &'a mut [u8],
    channels: &'a mut [bool],
    states: &'a mut [Channel],
}

fn arm_links(
    links: &mut [Option<amqp10::Link>],
    states: &mut [Channel],
    messages: &mut Messages<'_>,
    now: u64,
) -> bool {
    let mut rollback = false;
    let active = states
        .iter()
        .find_map(|s| s.batch.map(|(slot, _, _)| slot.token()));
    for (index, link) in links.iter_mut().enumerate() {
        let Some(link) = link else { continue };
        link.arm(now);
        if link.interrupted_delivery()
            && let Some(state) = states.get_mut(index).filter(|s| s.fetched.is_some())
        {
            messages.release(state);
            state.transfer_deadline = None;
            state.refresh_deadline();
        }
        if active.is_some() && link.failed_transaction() == active {
            rollback = true;
        }
    }
    rollback
}

impl Buffers<'_> {
    fn arm_suspended(&mut self, now: u64) {
        for link in self.links.iter_mut().flatten().filter(|l| l.suspended()) {
            link.arm(now);
        }
    }

    fn needs_link_cleanup(&self, done: bool) -> bool {
        self.abandoned()
            || self
                .states
                .iter()
                .zip(self.links.iter())
                .any(|(state, link)| state.needs_cleanup(link.as_ref(), done))
    }

    fn request(
        &mut self,
        c: &mut Connection,
    ) -> Result<(&mut Channel, Frame<'_>, &Permissions), Errno> {
        let index = usize::from(c.request_channel)
            .checked_sub(1)
            .ok_or(Errno::INVAL)?;
        let state = self.states.get_mut(index).ok_or(Errno::INVAL)?;
        let input = self.input.get(..c.used).ok_or(Errno::INVAL)?;
        let (frame, _) = Frame::decode(input, c.current_limit())
            .map_err(|_| Errno::PROTO)?
            .ok_or(Errno::PROTO)?;
        c.used = 0;
        Ok((state, frame, &self.permissions))
    }
}

// One 3800-byte management response plus eight Transfer headers,
// a credit refresh and a preceding Flow echo or link error.
const OUTPUT_BYTES: usize = 4224;

struct Connection {
    fd: OwnedFd,
    proxy_target: Option<usize>,
    permit: Option<Permit>,
    grant: Option<Grant>,
    principal: Option<Name>,
    reserved: bool,
    // Local channel, opening flag and deferred reply length.
    quota: Option<(u16, bool, usize)>,
    output: [u8; OUTPUT_BYTES],
    closed: Option<u16>,
    close_reply: usize,
    close_cursor: usize,
    waiting: bool,
    request_channel: u16,
    failed: [u8; 4],
    returning: Option<Return>,
    pending_get: Option<PendingGet>,
    large: bool,
    session: Option<Session>,
    action: Option<amqp10::Action>,
    rollback_reason: Option<&'static [u8]>,
    link_cleanup: Option<usize>,
    forget_source: Option<usize>,
    transport: Option<amqp10::Connection>,
    used: usize,
    target: usize,
    sent: usize,
    pending: usize,
    credit_updates: Option<amqp10::PublisherCredit>,
    management_cursor: Option<usize>,
    write_deadline: u64,
    delay_until: u64,
    renew_at: Option<u64>,
    heartbeat_left: u8,
    next_heartbeat: u64,
    heartbeat_ns: u64,
    check_at: u64,
    deadline: u64,
    prev: Option<Handle>,
    next: Option<Handle>,
}

// A committed discard may have staged a dead letter. Preserve the active
// worker sentinel and coalesce hints into the next millisecond.
fn after_rejection(due: u64, now: u64) -> u64 {
    if due == u64::MAX {
        due
    } else {
        due.min(now.saturating_add(1_000_000))
    }
}

// A committed claim already postponed this item for a second. Let
// unrelated routes progress without retrying the missing destination.
fn letter_delay(item: i64, forwarded: bool, error: Option<u16>) -> u64 {
    match (item, forwarded, error) {
        (_, true, None) => 0,
        (0, false, None) => 25_000_000,
        (1.., false, None | Some(404)) => 5_000_000,
        _ => CHECK_NS,
    }
}

// A single periodic timer bucket. Visit a bounded batch, moving live
// entries to the tail. Absolute phase deadlines never slide on partial reads.
struct Connections<'a> {
    proxy_uid: Option<u32>,
    mutual: bool,
    forwarding: u32,
    worker: Option<&'a accounts::Worker>,
    review: accounts::Review,
    stats: Snapshot,
    admission: Admission<'a>,
    source_hash: RandomState,
    limits: Limits,
    last_ok: u64,
    storage_at: u64,
    maintenance_at: u64,
    dispatch_at: u64,
    letter_at: u64,
    pressure_since: Option<u64>,
    database_since: Option<u64>,
    sample_database_at: u64,
    deferred: Option<(Handle, u64)>,
    segment_cursor: i64,
    next_task: Maintenance,
    consumers: Consumers<'a>,
    owner: i64,
    dynamic_seq: u64,
    available: u32,
    messages: Messages<'a>,
    database: &'a mut [database::Slot<'a>],
    access: Login<'a>,
    buffers: &'a mut [Buffers<'a>],
    slots: Slab<'a, Connection>,
    first: Option<Handle>,
    last: Option<Handle>,
    poll: OwnedFd,
}

#[derive(Debug)]
pub enum ServeError {
    Limits(amqp_sql_core::LimitError),
    Bind(std::io::Error),
    Observe(std::io::Error),
    Notify(Errno),
    Poll(Errno),
    Pool(Errno),
    MemoryLimit {
        needed: u64,
        maximum: u64,
    },
    Cgroup(std::io::Error),
    Sandbox(std::io::Error),
    Log(std::io::Error),
    DescriptorLimit {
        needed: u64,
        hard: nix::sys::resource::rlim_t,
    },
    Descriptors(std::io::Error),
    Database(Errno),
    TestModeRequiresLoopback,
    AccountsRequireLoopback,
}

fn configure(fd: &OwnedFd) -> rustix::io::Result<()> {
    crate::sockets::cap(fd)?;
    sockopt::set_tcp_nodelay(fd, true)?;
    sockopt::set_socket_keepalive(fd, true)?;
    sockopt::set_tcp_keepidle(fd, Duration::from_secs(30))?;
    sockopt::set_tcp_keepintvl(fd, Duration::from_secs(10))?;
    sockopt::set_tcp_keepcnt(fd, 3)?;
    sockopt::set_tcp_user_timeout(fd, 60_000)
}

fn submitted(result: Result<(), Errno>) -> Result<bool, u16> {
    match result {
        Ok(()) => Ok(true),
        Err(Errno::BADMSG) => Err(406),
        Err(_) => Err(506),
    }
}

fn sustained(since: &mut Option<u64>, now: u64, high: bool) -> bool {
    if !high {
        *since = None;
        return false;
    }
    now.saturating_sub(*since.get_or_insert(now)) >= CHECK_NS
}

#[allow(clippy::too_many_arguments)]
fn submit_delivery(
    c: &mut Connection,
    state: &mut Channel,
    req: delivery::Request<'_>,
    mut job: database::Job,
    now: u64,
    owner: i64,
    poll: &OwnedFd,
    limits: &Limits,
    messages: &mut Messages<'_>,
    database: &mut [database::Slot<'_>],
    available: &mut u32,
) -> Result<bool, u16> {
    if state.transactional && matches!(c.failed[3], 80 | 90 | 120) {
        return messages.stage_ack(state, req, now, owner, limits);
    }
    let batch = state.batch;
    let queue = messages.prepare(state, req, limits.frame_max, &mut job, *available)?;
    let Some(manual) = c.delivery_credit(&mut job) else {
        return Ok(false);
    };
    let held = c.recovery_tags(messages, batch).map_err(|_| 506u16)?;
    idle(database)?
        .delivery(poll, now, owner, job, queue, held)
        .map_err(|_| 506u16)?;
    if manual {
        *available -= 1;
        state.outstanding += 1;
    }
    Ok(true)
}

fn idle<'a, 'b>(slots: &'a mut [database::Slot<'b>]) -> Result<&'a mut database::Slot<'b>, u16> {
    slots.iter_mut().find(|db| db.idle()).ok_or(506)
}

// A graceful close waits for completion. On socket loss, missed cleanup
// is recovered by the lease sweep or the next pull under the queue lock.
fn cleanup(
    database: &mut [database::Slot<'_>],
    poll: &OwnedFd,
    now: u64,
    owner: i64,
    key: Handle,
    receiver: i64,
) -> bool {
    if let Some(db) = database.iter_mut().find(|db| db.idle()) {
        let mut job = database::Job::new(key, 0);
        job.settlement = Some(database::Settlement {
            receiver,
            tag: 0,
            multiple: true,
            requeue: true,
            failed: true,
            scope: database::Scope::Connection,
        });
        if db.consumer(poll, now, owner, job, &[]).is_ok() {
            return true;
        }
        db.disconnect(poll, now);
    }
    false
}

impl Connections<'_> {
    fn accept_batch(
        &mut self,
        listener: &OwnedFd,
        clock: &Clock,
    ) -> Result<Option<u64>, ServeError> {
        for _ in 0..BATCH {
            let now = clock.nanos();
            if let Some(due) = self.admission.accept_after(now) {
                epoll::delete(&self.poll, listener).map_err(ServeError::Poll)?;
                return Ok(Some(due));
            }
            match net::acceptfrom_with(listener, SocketFlags::NONBLOCK | SocketFlags::CLOEXEC) {
                Ok((fd, peer)) => {
                    self.admission.accepted(now);
                    self.register(fd, peer, now);
                }
                Err(Errno::AGAIN | Errno::INTR) => break,
                Err(_) => {
                    epoll::delete(&self.poll, listener).map_err(ServeError::Poll)?;
                    return Ok(Some(now.saturating_add(BACKOFF_NS)));
                }
            }
        }
        Ok(None)
    }
    fn handshakes(&self) -> u32 {
        self.admission.active() + self.forwarding
    }

    fn admit(
        &mut self,
        fd: &OwnedFd,
        peer: Option<net::SocketAddrAny>,
        now: u64,
    ) -> rustix::io::Result<Option<Permit>> {
        if let Some(uid) = self.proxy_uid {
            if self.handshakes() >= self.limits.admission.concurrent
                || sockopt::socket_peercred(fd)?.uid.as_raw() != uid
            {
                return Err(Errno::ACCESS);
            }
            crate::sockets::cap(fd)?;
            return Ok(None);
        }
        let ip = peer
            .and_then(|addr| SocketAddr::try_from(addr).ok())
            .ok_or(Errno::INVAL)?
            .ip()
            .to_canonical();
        let permit = self
            .admission
            .acquire(ip, self.source_hash.hash_one(ip), now)
            .ok_or(Errno::AGAIN)?;
        if let Err(error) = configure(fd) {
            assert!(self.admission.release(permit));
            return Err(error);
        }
        Ok(Some(permit))
    }
    fn register(&mut self, fd: OwnedFd, peer: Option<net::SocketAddrAny>, now: u64) {
        let Ok(permit) = self.admit(&fd, peer, now) else {
            self.stats.refused = self.stats.refused.saturating_add(1);
            return;
        };
        let Ok(key) = self.slots.insert(Connection {
            fd,
            proxy_target: self.proxy_uid.map(|_| proxy::PREFIX),
            permit: None,
            grant: None,
            principal: if matches!(self.access, Login::LoopbackTest | Login::DirectTest) {
                Name::new(b"guest")
            } else {
                None
            },
            reserved: false,
            quota: None,

            output: [0; OUTPUT_BYTES],
            closed: None,
            close_reply: 0,
            close_cursor: 0,
            waiting: false,
            request_channel: 0,
            failed: [0; 4],
            returning: None,
            pending_get: None,
            large: false,
            session: None,
            transport: None,
            action: None,
            rollback_reason: None,
            link_cleanup: None,
            forget_source: None,
            used: 0,
            target: HEADER_LEN,
            sent: 0,
            pending: 0,
            credit_updates: None,
            management_cursor: None,
            write_deadline: 0,
            delay_until: 0,
            renew_at: None,
            heartbeat_left: 0,
            next_heartbeat: 0,
            heartbeat_ns: 0,
            check_at: now.saturating_add(CHECK_NS),
            deadline: now.saturating_add(HEADER_NS),
            prev: self.last,
            next: None,
        }) else {
            if let Some(permit) = permit {
                assert!(self.admission.release(permit));
            }
            self.stats.refused = self.stats.refused.saturating_add(1);
            return;
        };
        let Some(c) = self.slots.get_mut(key) else {
            std::process::abort()
        };
        if epoll::add(
            &self.poll,
            &c.fd,
            EventData::new_u64(key.token()),
            EventFlags::IN,
        )
        .is_err()
        {
            drop(self.slots.remove(key));
            if let Some(permit) = permit {
                assert!(self.admission.release(permit));
            }
            self.stats.refused = self.stats.refused.saturating_add(1);
            return;
        }
        c.permit = permit;
        self.forwarding += u32::from(c.proxy_target.is_some());
        if let Some(prev) = self.last.and_then(|k| self.slots.get_mut(k)) {
            prev.next = Some(key);
        } else {
            self.first = Some(key);
        }
        self.stats.accepted = self.stats.accepted.saturating_add(1);
        self.last = Some(key);
    }

    fn close(&mut self, key: Handle, now: u64) {
        let Some(mut c) = self.slots.remove(key) else {
            return;
        };
        if self.deferred.is_some_and(|(client, _)| client == key) {
            self.deferred = None;
        }
        self.forwarding -= u32::from(c.proxy_target.is_some());
        if let Some(permit) = c.permit.take() {
            assert!(self.admission.release(permit));
        }
        self.consumers.close(key, None);
        let mut detached = false;
        if let Some(buffers) = self.buffers.get_mut(key.index() as usize) {
            if c.phase() == Some(Phase::StartOk)
                || c.transport
                    .as_ref()
                    .is_some_and(|t| t.phase() == amqp10::Phase::Init)
            {
                let n = c.used.min(buffers.input.len());
                if let Some(data) = buffers.input.get_mut(..n) {
                    data.zeroize();
                }
            }
            if c.transport.is_some() {
                for link in buffers.links.iter_mut().flatten() {
                    link.discard(&mut self.messages);
                }
                buffers.links.fill_with(|| None);
                buffers.sessions.fill(amqp10::Session::default());
            }
            for state in buffers.states.iter_mut() {
                self.messages.rollback(state);
                self.messages.release(state);
                assert!(self.consumers.settle(&mut state.window, 0, true).is_some());
                self.available += state.outstanding;
                if ((state.registered.is_some() || state.dynamic || state.durable_target)
                    && !detached)
                    || (state.outstanding > 0 && state.receiver > 0)
                {
                    detached = true;
                    cleanup(
                        self.database,
                        &self.poll,
                        now,
                        self.owner,
                        key,
                        state.receiver,
                    );
                }
                *state = Channel::default();
            }
        }
        if !detached && (c.renew_at.is_some() || c.reserved) {
            cleanup(self.database, &self.poll, now, self.owner, key, 0);
        }
        if let Some(prev) = c.prev.and_then(|k| self.slots.get_mut(k)) {
            prev.next = c.next;
        } else {
            self.first = c.next;
        }
        if let Some(next) = c.next.and_then(|k| self.slots.get_mut(k)) {
            next.prev = c.prev;
        } else {
            self.last = c.prev;
        }
        if epoll::delete(&self.poll, &c.fd).is_err() {
            // Last owner: closing the descriptor also removes it from epoll.
            drop(c.fd);
        }
    }

    // Enforce suspension deadlines before processing a new frame as
    // well as on timer ticks. The old handle may have a new owner.
    fn check_links(&mut self, key: Handle, now: u64) -> Result<bool, Errno> {
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let buffers = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        if let Some(index) = c.service_links(
            &self.poll,
            key,
            now,
            buffers,
            &mut self.messages,
            &mut self.stats,
        )? {
            self.cancel_link(key, index, b"amqp:resource-limit-exceeded", now)?;
            return Ok(true);
        }
        Ok(false)
    }

    fn sample_pressure(&mut self, now: u64) {
        // The idle dead-letter poll temporarily borrows a message slot.
        // Count only demand external to that single background worker.
        let worker = u32::from(self.letter_at == u64::MAX && !self.database.is_empty());
        let used = self.messages.slots.len().saturating_sub(worker);
        let high = buffer_pressure(
            self.stats.buffer_pressure,
            used,
            self.limits.message_buffers,
        );
        let active = sustained(&mut self.pressure_since, now, high);
        if active && !self.stats.buffer_pressure {
            self.stats.pressure_events = self.stats.pressure_events.saturating_add(1);
        }
        self.stats.buffer_pressure = active;

        // Sample independently of metrics. Avoid scanning every database
        // socket on each client frame when the event loop is busy.
        if self.database.is_empty() || now < self.sample_database_at {
            return;
        }
        self.sample_database_at = now.saturating_add(CHECK_NS / 2);
        // Startup bounds the number of sessions by a u16.
        let mut online = 0u32;
        let mut idle = 0u32;
        for db in self.database.iter() {
            online += u32::from(db.online());
            idle += u32::from(db.idle());
        }
        let high = database_pressure(self.stats.database_pressure, online, idle);
        self.stats.database_pressure = sustained(&mut self.database_since, now, high);
    }

    fn receive_proxy(&mut self, key: Handle, now: u64) {
        let Some(c) = self.slots.get_mut(key) else {
            std::process::abort()
        };
        let Some(buffers) = self.buffers.get_mut(key.index() as usize) else {
            std::process::abort()
        };
        match c.read_proxy(buffers.input, self.mutual) {
            Ok(None) | Err(Errno::AGAIN | Errno::INTR) => return,
            Ok(Some(ip)) => {
                c.permit = self
                    .admission
                    .acquire(ip, self.source_hash.hash_one(ip), now);
                if c.permit.is_some() {
                    self.forwarding -= 1;
                    c.proxy_target = None;
                    c.used = 0;
                    return;
                }
            }
            Err(_) => {}
        }
        self.stats.refused = self.stats.refused.saturating_add(1);
        self.close(key, now);
    }

    fn ready(&mut self, key: Handle, now: u64) {
        let Some(c) = self.slots.get_mut(key) else {
            return;
        };
        if c.expired(now)
            || c.notify_pressure(&self.poll, key, now, &mut self.stats)
                .is_err()
        {
            self.close(key, now);
            return;
        }
        if c.heartbeat_left != 0 {
            if c.write_heartbeat(&self.poll, key, now).is_err() {
                self.close(key, now);
            }
            return;
        }
        if c.proxy_target.is_some() {
            self.receive_proxy(key, now);
            return;
        }
        match self.check_links(key, now) {
            Ok(true) => return,
            Err(_) => {
                self.close(key, now);
                return;
            }
            Ok(false) => {}
        }
        self.advance_client(key, now);
    }

    fn advance_client(&mut self, key: Handle, now: u64) {
        let Some(c) = self.slots.get_mut(key) else {
            std::process::abort()
        };
        let Some(buffers) = self.buffers.get_mut(key.index() as usize) else {
            std::process::abort()
        };
        let waiting = c.waiting;
        let previously_delayed = c.delay_until != 0;
        let result = c.advance(
            &self.poll,
            key,
            now,
            (self.access, &mut self.admission),
            buffers,
            &mut self.messages,
        );
        c.update_admission(&mut self.admission, &mut self.stats, previously_delayed);
        match result {
            Ok(true) if !waiting && c.close_reply != 0 => {
                let receiver = c.next_close_receiver(buffers).unwrap_or(0);
                c.waiting = true;
                if c.interest(&self.poll, key, EventFlags::empty()).is_err()
                    || !cleanup(self.database, &self.poll, now, self.owner, key, receiver)
                {
                    self.close(key, now);
                }
            }
            Ok(true) if c.closed.is_some() => {
                let Some(channel) = c.closed.take() else {
                    std::process::abort()
                };
                let Some(state) = buffers.states.get_mut(usize::from(channel) - 1) else {
                    std::process::abort()
                };
                self.messages.rollback(state);
                self.messages.release(state);
                self.consumers.close(key, Some(channel));
                assert!(self.consumers.settle(&mut state.window, 0, true).is_some());
                if state.outstanding > 0 || state.registered.is_some() {
                    let mut job = database::Job::new(key, channel);
                    job.settlement = Some(database::Settlement {
                        receiver: state.receiver,
                        tag: 0,
                        multiple: true,
                        requeue: true,
                        failed: true,
                        scope: database::Scope::Channel,
                    });
                    c.waiting = true;
                    c.failed = [0, 20, 0, 40];
                    if !self
                        .database
                        .iter_mut()
                        .find(|db| db.idle())
                        .is_some_and(|db| {
                            db.consumer(&self.poll, now, self.owner, job, &[]).is_ok()
                        })
                        || c.interest(&self.poll, key, EventFlags::empty()).is_err()
                    {
                        self.close(key, now);
                    }
                } else {
                    *state = Channel::default();
                    if c.quota.is_some() && self.change_channels(key, now).is_err() {
                        self.close(key, now);
                    }
                }
            }
            Ok(true) if !waiting && c.waiting => {
                let result = self.admit_request(key, now);
                if result.is_err() {
                    self.close(key, now);
                }
            }
            Ok(true) if c.returning.is_some() && c.pending == 0 => {
                if self.refill(key, now).is_err() {
                    self.close(key, now);
                }
            }
            Ok(true) | Err(Errno::AGAIN | Errno::INTR) => {}
            Ok(false) | Err(_) => self.close(key, now),
        }
    }

    // A background poll can temporarily take the only session available
    // to the next publish. Retain one unsubmitted frame in its original
    // receive buffer. Nothing already handed to PostgreSQL is retried.
    fn background_contention(&self, c: &Connection) -> bool {
        let publishing = matches!(c.action, Some(amqp10::Action::Publish { .. }))
            || (c.session.is_some() && c.failed == [0; 4] && c.request_channel != 0);
        self.database
            .iter()
            .filter(|s| s.idle())
            .nth(usize::from(publishing))
            .is_none()
            && self.database.iter().any(|s| {
                s.maintenance.is_some() || s.job.as_ref().is_some_and(|j| j.letter.is_some())
            })
    }

    fn admit_request(&mut self, key: Handle, now: u64) -> Result<(), Errno> {
        let c = self.slots.get(key).ok_or(Errno::INVAL)?;
        if self.deferred.is_none() && self.background_contention(c) {
            c.interest(&self.poll, key, EventFlags::empty())?;
            self.deferred = Some((key, now.saturating_add(CHECK_NS)));
            return Ok(());
        }
        self.submit_waiting(key, now)
    }

    fn resume_deferred(&mut self, now: u64) {
        let Some((key, until)) = self.deferred else {
            return;
        };
        let Some(c) = self.slots.get(key) else {
            std::process::abort()
        };
        if now < until && self.background_contention(c) {
            return;
        }
        self.deferred = None;
        if c.expired(now)
            || c.interest(&self.poll, key, EventFlags::IN).is_err()
            || self.submit_waiting(key, now).is_err()
        {
            self.close(key, now);
        }
    }

    fn submit_waiting(&mut self, key: Handle, now: u64) -> Result<(), Errno> {
        let c = self.slots.get(key).ok_or(Errno::INVAL)?;
        if c.permit.is_some() {
            self.lookup(key, now, None)
        } else if c.link_cleanup.is_some() {
            self.cleanup_links(key, now)
        } else if c.quota.is_some() {
            self.change_channels(key, now)
        } else if let Some(action) = c.action {
            self.dispatch_link(key, now, action)
        } else if matches!(c.failed, [0, 60, 0, 10 | 20 | 30] | [0, 20, 0, 20]) {
            self.control(key, now)
        } else {
            self.dispatch(key, now)
        }
    }

    fn renewed(&mut self, job: &database::Job, now: u64, failed: bool) {
        if let Some(c) = self.slots.get_mut(job.client)
            && c.renew_at == Some(u64::MAX)
        {
            c.renew_at = if failed || job.error.is_some() {
                Some(now.saturating_add(1_000_000_000))
            } else if job.ready == 0 {
                None
            } else {
                Some(now.saturating_add(20_000_000_000))
            };
        }
    }
    fn maintained(&mut self, task: Maintenance, cursor: i64, committed: bool, now: u64) {
        if task == Maintenance::RenewDispatch {
            // Drain a full batch promptly. Failure leaves the previous
            // fencing time in force and never extends a stale lease.
            self.dispatch_at = now.saturating_add(if committed && cursor == 64 {
                1_000_000
            } else {
                250_000_000
            });
            return;
        }
        // Advance only after ReadyForQuery confirms the implicit commit.
        if committed && cursor >= 0 {
            self.segment_cursor = cursor;
            self.maintenance_at = now.saturating_add(if task == Maintenance::Connections {
                1_000_000
            } else {
                125_000_000
            });
        } else {
            self.maintenance_at = now.saturating_add(1_000_000_000);
        }
    }
    fn database_event(&mut self, index: usize, now: u64) {
        let Some(slot) = self.database.get_mut(index) else {
            return;
        };
        let elapsed = slot.elapsed(now);
        let expired = slot.timed_out(now);
        let result = if expired {
            Err(Errno::TIMEDOUT)
        } else {
            slot.advance(&self.poll, &mut self.messages)
        };
        match result {
            Ok(false) | Err(Errno::INTR | Errno::AGAIN) => return,
            Ok(true) => {
                if slot.drop_after_reply {
                    slot.disconnect(&self.poll, now);
                }
            }
            Err(_) => slot.disconnect(&self.poll, now),
        }
        let read_only = result == Err(Errno::ROFS);
        if result.is_err() || slot.maintenance.is_some_and(|(_, cursor)| cursor < 0) {
            self.stats.failures = self.stats.failures.saturating_add(1);
        } else {
            self.last_ok = now;
        }
        if slot.job.is_some() || slot.maintenance.is_some() {
            observe::record(&mut self.stats, elapsed);
        }
        let mut maintenance = slot.maintenance.take();
        let sample = if maintenance.is_some_and(|(t, _)| t == Maintenance::Observe) {
            slot.sample.take()
        } else {
            None
        };
        let mut job = if maintenance.is_none() {
            slot.job.take()
        } else {
            None
        };
        if read_only {
            for db in self.database.iter_mut() {
                if !db.is_connected() {
                    continue;
                }
                if db.job.is_none() && db.maintenance.is_none() {
                    db.disconnect(&self.poll, now);
                } else {
                    db.drop_after_reply = true;
                }
            }
        }
        if let Some((task, cursor)) = maintenance.take() {
            if task == Maintenance::Grants {
                self.reviewed(
                    now,
                    if result.is_ok() {
                        u64::try_from(cursor).ok()
                    } else {
                        None
                    },
                );
                return;
            }
            if task == Maintenance::Observe {
                let sample = sample.filter(|_| result.is_ok() && cursor == 0);
                self.stats.storage = sample.map(|s| s.storage);
                self.stats.durable = sample.and_then(|s| s.durable);
                self.storage_at = now.saturating_add(5_000_000_000);
                return;
            }
            self.maintained(task, cursor, result.is_ok(), now);
            return;
        }
        if let Some(mut job) = job.take() {
            if let Some(opening) = job.quota {
                if result.is_err()
                    || job.error.is_some()
                    || job.ready > 1
                    || self
                        .channel_result(job.client, now, opening, job.ready == 1)
                        .is_err()
                {
                    self.close(job.client, now);
                }
            } else if let Some(account) = job.account.take() {
                if result.is_err()
                    || job.error.is_some()
                    || self.verify(job.client, now, &account, index).is_err()
                {
                    self.close(job.client, now);
                }
            } else {
                self.finish_job(job, now, result);
            }
        }
    }

    fn finish_cleanup(&mut self, job: &database::Job, now: u64) {
        if let Some(c) = self.slots.get_mut(job.client) {
            if c.transport.is_none() && job.error.is_none() && c.close_reply != 0 {
                let Some(buffers) = self.buffers.get_mut(job.client.index() as usize) else {
                    std::process::abort()
                };
                if let Some(receiver) = c.next_close_receiver(buffers) {
                    if !cleanup(
                        self.database,
                        &self.poll,
                        now,
                        self.owner,
                        job.client,
                        receiver,
                    ) {
                        self.close(job.client, now);
                    }
                    return;
                }
                // Avoid dispatching duplicate cleanup on socket teardown.
                // Leave the credit counters intact for close().
                for state in buffers.states.iter_mut() {
                    state.receiver = 0;
                    state.registered = None;
                }
            }
            let n = core::mem::take(&mut c.close_reply);
            c.waiting = false;
            if n == 0 || job.error.is_some() || c.queue(&self.poll, job.client, now, n).is_err() {
                self.close(job.client, now);
            } else {
                c.renew_at = None;
                c.reserved = false;
                c.grant = None;
            }
        }
    }

    fn finish_job(&mut self, mut job: database::Job, now: u64, result: Result<bool, Errno>) {
        if let Some(item) = job.letter {
            assert!(self.messages.slots.remove(job.client).is_some());
            if let Some((key, until)) = job.waiter {
                if now < until
                    && result.is_ok()
                    && job.error.is_none()
                    && job.ready == 1
                    && !job.reply().is_empty()
                    && self.slots.get(key).is_some()
                    && self.start_letter(now, Some((key, until, job.reply())))
                {
                    return;
                }
                if let Some(c) = self.slots.get_mut(key)
                    && c.confirm(&self.poll, key, now, None, true).is_err()
                {
                    self.close(key, now);
                }
            } else {
                let delay = if result.is_ok() {
                    letter_delay(item, job.ready == 1, job.error)
                } else {
                    CHECK_NS
                };
                self.letter_at = now.saturating_add(delay);
            }
            return;
        }
        if job.ownership == Some(database::Ownership::Renew) {
            self.renewed(&job, now, result.is_err());
            return;
        }
        if result.is_err() {
            if let Some(other) = self.database.iter_mut().find(|db| db.idle())
                && other.resolve(&self.poll, now, &mut job)
            {
                other.job = Some(job);
                return;
            }
            job.error = Some(506);
        }
        if job
            .settlement
            .as_ref()
            .is_some_and(|s| s.scope == database::Scope::Connection)
        {
            self.finish_cleanup(&job, now);
            return;
        }
        if self.slots.get(job.client).is_none() {
            if job.registration.is_some() || job.ownership == Some(database::Ownership::Declare) {
                cleanup(self.database, &self.poll, now, self.owner, job.client, 0);
            }
            if let Some(p) = job.pull
                && !p.auto
                && p.receiver > 0
            {
                cleanup(
                    self.database,
                    &self.poll,
                    now,
                    self.owner,
                    job.client,
                    p.receiver,
                );
            }
            return;
        }
        if job.ownership == Some(database::Ownership::Declare)
            && let Some(c) = self.slots.get_mut(job.client)
        {
            // Include uncertain commits. A renewal finding no queues disarms
            // the timer. A concurrent declaration supersedes an old result.
            c.renew_at = Some(
                c.renew_at
                    .unwrap_or(u64::MAX)
                    .min(now.saturating_add(20_000_000_000)),
            );
        }
        if self.complete(&job, now).is_err() {
            self.close(job.client, now);
        }
    }

    fn control(&mut self, key: Handle, now: u64) -> Result<(), Errno> {
        use database::Registration;
        use delivery::Subscription;
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let channel = c.request_channel;
        let b = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        let (state, frame, access) = b.request(c)?;
        let result = delivery::subscription(frame.payload).and_then(|op| match op {
            Subscription::Flow { active } => {
                state.window.paused = !active;
                delivery::flow_ok(channel, active, &mut c.output)
                    .map(Some)
                    .map_err(|_| 506u16)
            }
            Subscription::Qos { count, global } => {
                state.window.qos(global, count);
                delivery::subscription_ok(channel, 11, &[], &mut c.output)
                    .map(Some)
                    .map_err(|_| 506u16)
            }
            Subscription::Cancel { tag, no_wait } => {
                if let Some(id) = self.consumers.lookup(key, channel, tag) {
                    let mut job = database::Job::new(key, channel);
                    job.registration = Some((
                        id,
                        self.consumers.get(id).ok_or(506u16)?.tag,
                        database::Registration::Cancel,
                    ));
                    job.no_wait = no_wait;
                    idle(self.database)?
                        .registration(&self.poll, now, self.owner, job, &[], None)
                        .map_err(|_| 506u16)?;
                    return Ok(None);
                }
                if no_wait {
                    return Ok(Some(0));
                }
                delivery::subscription_ok(channel, 31, tag, &mut c.output)
                    .map(Some)
                    .map_err(|_| 506u16)
            }
            Subscription::Consume {
                queue,
                tag,
                auto,
                exclusive,
                priority,
                offset,
                no_wait,
            } => {
                let queue = state.resolve(queue)?;
                access.require(Right::Read, queue)?;
                let direct = queue == publish::DIRECT;
                let prefetch = state.window.prefetch;
                let stream_allowed =
                    !auto && !exclusive && prefetch != 0 && state.window.global == 0;
                if offset.is_some() && (!stream_allowed || direct) {
                    return Err(406);
                }
                if direct && (!auto || state.direct.is_some()) {
                    return Err(406);
                }

                let mut job = database::Job::new(key, channel);
                let db = idle(self.database)?;
                let id = self
                    .consumers
                    .subscribe(key, channel, queue, tag, auto, prefetch)?;
                let consumer = self.consumers.get(id).ok_or(506u16)?;
                let name = consumer.tag;
                let registration = if direct {
                    Registration::Direct
                } else {
                    Registration::Subscribe {
                        ready: state.window.allows(consumer) && (auto || self.available != 0),
                        create: false,
                        exclusive,
                        priority,
                        global: state.window.global != 0,
                        position: offset
                            .unwrap_or((if stream_allowed { "default" } else { "" }, 0)),
                    }
                };
                job.registration = Some((id, name, registration));
                job.no_wait = no_wait;
                if db
                    .registration(&self.poll, now, self.owner, job, queue, None)
                    .is_err()
                {
                    self.consumers.cancel(key, channel, name.bytes());
                    return Err(506);
                }
                state.registered = Some(id);
                Ok(None)
            }
        });
        c.after_control(&self.poll, key, now, b, channel, result)
    }

    fn claim_database(&self) -> Option<usize> {
        database::unreserved(self.database)
    }
    // One claim at a time per client. Keep a database slot for settlements
    // and let any queued client frames (especially cancel and ack) go first.
    fn pump(&mut self, now: u64) {
        if self.consumers.count() == 0 {
            return;
        }
        let mut database = self.claim_database();
        for _ in 0..self.consumers.count().min(BATCH) {
            let Some(id) = self.consumers.rotate() else {
                break;
            };
            let Some(sub) = self.consumers.get(id) else {
                std::process::abort()
            };
            if !self.consumers.ready(sub, now) {
                continue;
            }
            let key = sub.client;
            let channel = sub.channel;
            let Some(c) = self.slots.get_mut(key) else {
                std::process::abort()
            };
            if c.waiting
                || c.pending != 0
                || c.used != 0
                || c.transport.as_ref().map_or_else(
                    || c.phase() != Some(Phase::Ready),
                    |t| t.phase() != amqp10::Phase::Ready,
                )
                || c.expired(now)
            {
                continue;
            }
            let Some(b) = self.buffers.get_mut(key.index() as usize) else {
                std::process::abort()
            };
            let Some(state) = b.states.get_mut(usize::from(channel) - 1) else {
                std::process::abort()
            };
            if (state.slot.is_some() && c.transport.is_none())
                || state.closing.is_some()
                || state.ack_deadline.is_some_and(|until| now >= until)
            {
                continue;
            }
            match net::recv(&c.fd, &mut [0u8; 1], RecvFlags::PEEK | RecvFlags::DONTWAIT) {
                Err(Errno::AGAIN) => {}
                Ok(_) | Err(Errno::INTR) => continue,
                Err(_) => {
                    self.close(key, now);
                    return;
                }
            }
            if c.transport.is_some() {
                if self
                    .pump_link(key, id, now, &mut database)
                    .map_err(|_| self.close(key, now))
                    != Ok(false)
                {
                    return;
                }
                continue;
            }
            let Some(db_index) = database else {
                continue;
            };
            self.pump_basic(key, id, channel, db_index, now);
            break;
        }
    }

    fn pump_basic(&mut self, key: Handle, id: Handle, channel: u16, db_index: usize, now: u64) {
        let Some(sub) = self.consumers.get(id) else {
            std::process::abort()
        };
        let Some(c) = self.slots.get_mut(key) else {
            std::process::abort()
        };
        let Some(b) = self.buffers.get_mut(key.index() as usize) else {
            std::process::abort()
        };
        let Some(state) = b.states.get_mut(usize::from(channel) - 1) else {
            std::process::abort()
        };
        let Some(db) = self.database.get_mut(db_index) else {
            return;
        };
        let mut job = database::Job::new(key, channel);
        job.push = Some((id, sub.tag));
        job.credit = database::PushCredit::for_delivery(
            state.window.allows(sub),
            (!sub.auto).then_some(self.available),
            || state.window.last_credit(sub),
        );
        let auto = sub.auto || job.credit == database::PushCredit::Probe;
        let request = delivery::Request::Get {
            queue: sub.queue.bytes(),
            auto,
        };
        let Ok(queue) = self.messages.prepare(
            state,
            request,
            self.limits.frame_max,
            &mut job,
            self.available,
        ) else {
            return;
        };
        if db
            .consumer(&self.poll, now, self.owner, job, queue)
            .is_err()
        {
            self.messages.release(state);
            db.disconnect(&self.poll, now);
            return;
        }
        if !auto {
            self.available -= 1;
            state.outstanding += 1;
        }
        c.waiting = true;
        c.failed = [0, 60, 0, 20];
        c.request_channel = channel;
        if c.interest(&self.poll, key, EventFlags::empty()).is_err() {
            self.close(key, now);
        }
    }

    fn dispatch_link(
        &mut self,
        key: Handle,
        now: u64,
        action: amqp10::Action,
    ) -> Result<(), Errno> {
        if let amqp10::Action::Lookup(i) | amqp10::Action::Subscribe(i) = action
            && let Some(link) = self
                .buffers
                .get_mut(key.index() as usize)
                .and_then(|b| b.links.get_mut(i))
                .and_then(Option::as_mut)
            && link.dynamic()
        {
            self.dynamic_seq = self.dynamic_seq.checked_add(1).ok_or(Errno::OVERFLOW)?;
            link.assign_dynamic(self.owner, self.dynamic_seq)
                .map_err(|_| Errno::PROTO)?;
        }
        if matches!(action, amqp10::Action::Manage { .. }) {
            return self.management(key, now, None);
        }
        if let amqp10::Action::Control { index, command } = action {
            return self.coordinator_request(key, now, index, command);
        }
        if let amqp10::Action::AnnotationLimit(index) = action {
            let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
            c.used = 0;
            c.target = 8;
            c.action = None;
            return self.cancel_link(key, index, b"amqp:resource-limit-exceeded", now);
        }
        if let amqp10::Action::Settle {
            index,
            first,
            last,
            transaction,
            ..
        } = action
        {
            // Validate the entire range before the first individual database
            // commit. A later enlisted claim must not cause a partial ack.
            let buffers = self.buffers.get(key.index() as usize).ok_or(Errno::INVAL)?;
            if buffers.coordinator().is_some()
                && let Some(conflict) =
                    buffers.enlisted_in_range(index, first, last, transaction.is_some())?
            {
                let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
                c.used = 0;
                c.target = 8;
                c.action = None;
                return self.cancel_link(key, conflict, b"amqp:illegal-state", now);
            }
            if transaction.is_some() {
                return self.enlist(key, now, action);
            }
            return self.receiver_request(key, now, action);
        }
        if matches!(action, amqp10::Action::Subscribe(_)) {
            return self.receiver_request(key, now, action);
        }
        let (index, length) = match action {
            amqp10::Action::Lookup(i) => (i, None),
            amqp10::Action::Publish {
                index,
                length,
                properties,
            } => (index, Some((length, properties))),
            _ => return Err(Errno::PROTO),
        };
        self.sender_request(key, now, index, length)
    }

    fn register_target(
        &mut self,
        key: Handle,
        now: u64,
        index: usize,
        scope: u16,
    ) -> Result<(), Errno> {
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let buffers = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        let Ok(db) = idle(self.database) else {
            return c.finish_link(&self.poll, key, now, buffers, None, &mut self.stats);
        };
        let link = buffers
            .links
            .get(index)
            .and_then(Option::as_ref)
            .ok_or(Errno::PROTO)?;
        let state = buffers.states.get_mut(index).ok_or(Errno::PROTO)?;
        let job = database::Job::new(key, scope);
        if link.durable_target() {
            let cid = c.transport.as_ref().ok_or(Errno::PROTO)?.container_id();
            db.durable_target(
                &self.poll,
                now,
                self.owner,
                job,
                link,
                (cid, c.grant.map_or(0, |g| g.identity().0)),
            )?;
            state.durable_target = true;
        } else {
            db.dynamic_target(&self.poll, now, self.owner, job, link)?;
            state.dynamic = true;
        }
        c.interest(&self.poll, key, EventFlags::empty())
    }

    fn sender_request(
        &mut self,
        key: Handle,
        now: u64,
        index: usize,
        length: Option<(usize, usize)>,
    ) -> Result<(), Errno> {
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let buffers = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        let tx = buffers
            .links
            .get(index)
            .and_then(Option::as_ref)
            .and_then(amqp10::Link::transaction_id);
        let reservation = tx.and_then(|id| buffers.reservation(id, now));
        if tx.is_some() && reservation.is_none() {
            return self.invalid_transaction(key, index, now);
        }
        let link = buffers
            .links
            .get_mut(index)
            .and_then(Option::as_mut)
            .ok_or(Errno::PROTO)?;
        let frame = buffers.input.get(..c.used).ok_or(Errno::PROTO)?;
        c.used = 0;
        c.target = 8;
        if link.relay() && length.is_none() {
            return c.finish_link(&self.poll, key, now, buffers, None, &mut self.stats);
        }
        if !c.allows_link(&buffers.permissions, link, length.map(|(_, n)| n))? {
            if tx.is_some() {
                c.rollback_reason = Some(transactions::ROLLBACK);
            }
            c.action = None;
            c.waiting = false;
            link.discard(&mut self.messages);
            let n = if length.is_some() {
                link.deny_transfer(buffers.sessions, &mut c.output)
            } else {
                link.unauthorized(buffers.sessions, &mut c.output)
            }
            .map_err(|_| Errno::PROTO)?;
            link.arm(now);
            return c.queue(&self.poll, key, now, n);
        }
        let scope = u16::try_from(index + 1).map_err(|_| Errno::PROTO)?;
        if length.is_none() && (link.durable_target() || link.tracks_dynamic()) {
            return self.register_target(key, now, index, scope);
        }
        let slot = match length {
            Some(_) => database::publisher(self.database),
            None => idle(self.database),
        };
        if let Ok(db) = slot {
            let resolving = link.relay() && link.target_id() == 0;
            let length = length.filter(|_| !resolving);
            if (link.is_exchange() || reservation.is_some())
                && let Some((len, n)) = length
            {
                let state = buffers.states.get_mut(index).ok_or(Errno::INVAL)?;
                let handle = self.messages.exchange(
                    state,
                    link,
                    len,
                    c.output.get(..n).ok_or(Errno::PROTO)?,
                )?;
                let job = database::Job::publisher_link(key, link, self.owner, scope, reservation)?;
                db.publish(&self.poll, now, job, handle, &self.messages)?;
                return c.interest(&self.poll, key, EventFlags::empty());
            }
            let message = length
                .map(|(len, n)| {
                    Ok::<_, amqp10::Error>(amqp_sql_protocol::amqp091::Message {
                        properties: c.output.get(..n).ok_or(amqp10::Error::Capacity)?,
                        body: link.payload(&mut self.messages, frame, len)?,
                    })
                })
                .transpose()
                .map_err(|_| Errno::PROTO)?;
            let create = length.is_none()
                && link.plain_queue()
                && buffers.permissions.allows(Right::Configure, link.node());
            db.link(
                &self.poll,
                now,
                (self.owner, key, scope),
                link,
                create,
                message,
            )?;
            // Only a lookup still needs the original message on completion.
            if !resolving {
                link.discard(&mut self.messages);
            }
            return c.interest(&self.poll, key, EventFlags::empty());
        }
        if tx.is_some() {
            c.rollback_reason = Some(transactions::ROLLBACK);
        }
        link.discard(&mut self.messages);
        c.finish_link(&self.poll, key, now, buffers, None, &mut self.stats)
    }

    fn dispatch(&mut self, key: Handle, now: u64) -> Result<(), Errno> {
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let buffers = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        let channel = c.request_channel;
        let job = || database::Job::new(key, channel);
        let (state, frame, access) = buffers.request(c)?;
        let result = if state.slot.is_some() {
            c.failed = [0, 60, 0, 40];
            self.messages.push(state, frame).and_then(|done| {
                if frame.kind == Kind::Header
                    && !c.allows_user_id(frame.payload.get(12..).ok_or(505u16)?)
                {
                    return Err(406);
                }
                if !done {
                    return Ok(false);
                }
                self.messages
                    .publish(state, job(), access, now, &self.poll, self.database)
            })
        } else if frame.kind != Kind::Method {
            c.failed = [0; 4];
            Err(505)
        } else {
            c.failed = *frame.payload.first_chunk::<4>().ok_or(Errno::PROTO)?;
            match c.failed {
                [0, 40, 0, 10 | 20 | 30 | 40] | [0, 50, 0, 20 | 50] => {
                    let mut name = [0; 255];
                    accounts::binding(access, state, frame.payload, &mut name).and_then(|request| {
                        let db = idle(self.database)?;
                        submitted(db.topology(&self.poll, now, self.owner, job(), request))
                    })
                }
                [0, 90, 0, 10 | 20 | 30] if frame.payload.len() != 4 => Err(502),
                [0, 90, 0, method @ (10 | 20 | 30)] => {
                    self.messages
                        .transaction(state, method, job(), now, &self.poll, self.database)
                }
                [0, 85, 0, 10] => c.select_confirm(state, frame.payload, &self.poll, key, now),
                [0, 60, 0, 70 | 80 | 90 | 100 | 110 | 120] => delivery::decode(frame.payload)
                    .and_then(|req| {
                        let mut job = job();
                        let req = c.before_get(
                            req,
                            state,
                            access,
                            &mut job,
                            &self.consumers,
                            self.available,
                        )?;
                        submit_delivery(
                            c,
                            state,
                            req,
                            job,
                            now,
                            self.owner,
                            &self.poll,
                            &self.limits,
                            &mut self.messages,
                            self.database,
                            &mut self.available,
                        )
                    }),
                [0, 60, 0, 40] => self
                    .messages
                    .start(state, frame, now, access)
                    .map(|()| false),
                [0, 50, 0, 30 | 40] => {
                    accounts::clear(access, state, frame.payload).and_then(|request| {
                        let db = idle(self.database)?;
                        submitted(db.clear(&self.poll, now, self.owner, job(), request))
                    })
                }
                [0, 50, 0, 10] => {
                    let account = c.grant.is_some();
                    accounts::declaration(access, frame.payload, account, &mut [0; 255]).and_then(
                        |request| {
                            let db = idle(self.database)?;
                            submitted(db.submit(&self.poll, now, self.owner, key, channel, request))
                        },
                    )
                }
                _ => Err(505),
            }
        };
        if result.is_err() {
            self.messages.release(state);
        }
        c.after_dispatch(&self.poll, key, now, buffers, result)
    }

    // Resume only after the previous content sequence has drained.
    // The pending request carries the remaining probe budget.
    fn resume_get(&mut self, key: Handle, now: u64) -> Result<(), Errno> {
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let channel = c.request_channel;
        let get = c.pending_get.take().ok_or(Errno::PROTO)?;
        let buffers = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        let state = buffers
            .states
            .get_mut(usize::from(channel) - 1)
            .ok_or(Errno::INVAL)?;
        let result = idle(self.database).and_then(|db| {
            let mut job = database::Job::new(key, channel);
            let auto = c.prefer_push(get, state, &mut job, &self.consumers, self.available);
            let request = delivery::Request::Get {
                queue: get.name.bytes(),
                auto,
            };
            let queue = self.messages.prepare(
                state,
                request,
                self.limits.frame_max,
                &mut job,
                self.available,
            )?;
            db.consumer(&self.poll, now, self.owner, job, queue)
                .map_err(|_| 506u16)?;
            if !auto {
                self.available -= 1;
                state.outstanding += 1;
            }
            Ok(true)
        });
        if result.is_err() {
            self.messages.release(state);
        }
        c.waiting = true;
        c.after_dispatch(&self.poll, key, now, buffers, result)
    }

    fn refill(&mut self, key: Handle, now: u64) -> Result<(), Errno> {
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let channel = c.request_channel;
        let max = c.current_limit();
        let buffers = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        let state = buffers
            .states
            .get_mut(usize::from(channel) - 1)
            .ok_or(Errno::INVAL)?;
        let message = if state.returns != 0 {
            self.messages.returned(state)?
        } else {
            self.messages.content(state).ok_or(Errno::INVAL)?
        };
        let step = c.returning.as_mut().ok_or(Errno::INVAL)?;
        if let Some(len) = step
            .next(channel, &message, buffers.input, max)
            .map_err(|_| Errno::PROTO)?
        {
            c.large = true;
            c.queue(&self.poll, key, now, len)
        } else {
            c.returning = None;
            c.large = false;
            if state.returns != 0 {
                state.returns &= state.returns - 1;
                return c.commit_reply(&self.poll, key, now, state, &mut self.messages);
            }
            let confirm = if state.fetched.is_some() {
                None
            } else {
                state.confirm
            };
            self.messages.release(state);
            if c.pending_get.is_some() {
                return self.resume_get(key, now);
            }
            c.confirm(&self.poll, key, now, confirm, true)
        }
    }

    fn deliver(&mut self, job: &database::Job, p: &database::Pull, now: u64) -> Result<(), Errno> {
        let key = job.client;
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let buffers = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        let state = buffers
            .states
            .get_mut(usize::from(job.channel) - 1)
            .ok_or(Errno::INVAL)?;

        if !p.auto && (p.sizes.is_none() || job.error.is_some()) {
            self.available += 1;
            state.outstanding -= 1;
        }
        if let Some((id, tag)) = job.push {
            if let Some(get) = &mut c.pending_get {
                get.claimed(id, p.sizes.map(|_| job.ready));
            }
            if job.error == Some(404)
                && c.pending_get.is_none()
                && c.session.as_ref().is_some_and(|s| s.cancel_notify)
            {
                self.messages.release(state);
                self.consumers.cancel(key, job.channel, tag.bytes());
                if state.direct.is_some_and(|(handle, _)| handle == id) {
                    state.direct = None;
                }
                c.waiting = false;
                let n = delivery::cancel(
                    job.channel,
                    tag.bytes(),
                    c.output.get_mut(c.pending..).ok_or(Errno::INVAL)?,
                )
                .map_err(|_| Errno::PROTO)?;
                return c.append(&self.poll, key, now, n);
            }
            if p.sizes.is_none() && job.error.is_none() {
                if job.credit == database::PushCredit::Probe {
                    self.consumers.defer(id, now.saturating_add(CHECK_NS));
                } else {
                    self.consumers.idle(id, now, CHECK_NS);
                }
                self.messages.release(state);
                if c.pending_get.is_some() {
                    return self.resume_get(key, now);
                }
                return c.confirm(&self.poll, key, now, None, true);
            }
            self.consumers.defer(id, now);
            if !p.auto && job.error.is_none() {
                assert!(
                    self.consumers
                        .record(&mut state.window, id, p.tag)
                        .is_some()
                );
            }
        }
        if let Some(code) = job.error {
            self.messages.release(state);
            return c.reject(&self.poll, key, now, buffers, job.channel, code);
        }
        if let Some(sizes) = p.sizes {
            state.fetched = Some(sizes);
            state.tag = p.tag;
            state.receiver = p.receiver;
            if !p.auto && state.ack_deadline.is_none_or(|t| p.deadline < t) {
                state.ack_deadline = Some(p.deadline);
                state.due_tag = p.tag;
            }
            c.returning = Some(Return::Header(p.failures.map(|n| (p.prior, n)), p.offset));
        } else {
            self.messages.release(state);
            c.waiting = false;
        }
        c.append_reply(&self.poll, job, now)
    }
    fn complete_sender(&mut self, job: &database::Job, now: u64) -> Result<(), Errno> {
        let key = job.client;
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let buffers = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;

        if let Some(amqp10::Action::Publish {
            index,
            length,
            properties,
        }) = c.action
        {
            if let Some(id) = job.target
                && job.publish.is_none()
            {
                let link = buffers
                    .links
                    .get_mut(index)
                    .and_then(Option::as_mut)
                    .ok_or(Errno::PROTO)?;
                if id > 0 && job.error.is_none() {
                    link.resolve_relay(id).map_err(|_| Errno::PROTO)?;
                    return self.sender_request(key, now, index, Some((length, properties)));
                }
                if link.transaction_id().is_some()
                    && (job.error.is_some() || id != 0 || !link.relay_rejectable())
                {
                    c.rollback_reason = Some(transactions::ROLLBACK);
                }
                link.discard(&mut self.messages);
            }
            if let Some((id, batch)) = job.stage {
                let (_, cursor, _) = buffers
                    .states
                    .iter_mut()
                    .filter_map(|s| s.batch.as_mut())
                    .find(|(h, _, _)| *h == id)
                    .ok_or(Errno::PROTO)?;
                *cursor = batch;
                if job.error.is_some()
                    || !job
                        .publish
                        .as_ref()
                        .is_some_and(|p| p.route == Some(Route::Accepted))
                {
                    c.rollback_reason = Some(transactions::ROLLBACK);
                }
            }
            self.messages
                .release(buffers.states.get_mut(index).ok_or(Errno::INVAL)?);
        }
        c.finish_link(&self.poll, key, now, buffers, Some(job), &mut self.stats)?;
        if c.link_cleanup.is_some() {
            self.cleanup_links(key, now)
        } else {
            Ok(())
        }
    }
    fn complete(&mut self, job: &database::Job, now: u64) -> Result<(), Errno> {
        let key = job.client;
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        if c.expired(now) {
            return Err(Errno::TIMEDOUT);
        }
        let buffers = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;

        if c.transport.is_some() && job.commit.is_some() {
            return self.coordinator_complete(job, now);
        }
        if c.transport.is_some()
            && (c.link_cleanup.is_some()
                || job.pull.is_some()
                || job.registration.is_some()
                || job.settlement.is_some())
        {
            return self.receiver_complete(job, now);
        }
        if matches!(c.action, Some(amqp10::Action::Manage { .. })) {
            return self.management(key, now, Some(job));
        }
        if c.action.is_some() {
            return self.complete_sender(job, now);
        }
        if let Some(commit) = &job.commit {
            let state = buffers
                .states
                .get_mut(usize::from(job.channel) - 1)
                .ok_or(Errno::INVAL)?;
            if let Some(code) = job.error {
                self.messages.rollback(state);
                return c.reject(&self.poll, key, now, buffers, job.channel, code);
            }
            for &signed in &commit.tags {
                if signed.abs() > state.tag {
                    return Err(Errno::PROTO);
                }
                if signed != 0 {
                    assert!(
                        self.consumers
                            .settle(&mut state.window, signed.abs(), signed < 0)
                            .is_some()
                    );
                }
            }
            if job.ready > 0 {
                state.release_credit(job, now, &mut self.available)?;
            }
            state.returns = commit.returns;
            return c.commit_reply(&self.poll, key, now, state, &mut self.messages);
        }
        if let Some(p) = &job.pull {
            return self.deliver(job, p, now);
        }
        if let Some(settle) = &job.settlement {
            return self.settled(job, settle, now);
        }
        let Some(published) = &job.publish else {
            return c.finish(&self.poll, key, now, buffers, job, &mut self.consumers);
        };
        self.finish_publish(job, published, now)
    }

    fn settled(
        &mut self,
        job: &database::Job,
        settle: &database::Settlement,
        now: u64,
    ) -> Result<(), Errno> {
        let key = job.client;
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let buffers = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        let state = buffers
            .states
            .get_mut(usize::from(job.channel) - 1)
            .ok_or(Errno::INVAL)?;
        if settle.scope == database::Scope::Channel {
            let reply = state.closing.is_none();
            // Never send close-ok on failed cleanup. For a server-initiated
            // close the peer already acknowledged our error. Local consumers
            // are detached and any surviving leases will expire in storage.
            if (reply || c.quota.is_some()) && job.error.is_some() {
                return Err(Errno::PROTO);
            }
            self.available += state.outstanding;
            *state = Channel::default();
            if c.quota.is_some() {
                return self.change_channels(key, now);
            }
            c.waiting = false;
            if reply {
                let n = Frame {
                    kind: Kind::Method,
                    channel: job.channel,
                    payload: &[0, 20, 0, 41],
                }
                .encode(
                    c.output.get_mut(c.pending..).ok_or(Errno::INVAL)?,
                    PRE_TUNE_MAX,
                )
                .map_err(|_| Errno::PROTO)?;
                return c.append(&self.poll, key, now, n);
            }
        } else {
            if let Some(code) = job.error {
                return c.reject(&self.poll, key, now, buffers, job.channel, code);
            }
            let held = if settle.scope == database::Scope::Deliveries {
                c.recovery_tags(&mut self.messages, state.batch)?
            } else {
                &[]
            };
            assert!(
                self.consumers
                    .settle_except(&mut state.window, settle.tag, settle.multiple, held)
                    .is_some()
            );
            state.release_credit(job, now, &mut self.available)?;
            if settle.scope == database::Scope::NegativeAck {
                if settle.multiple {
                    self.letter_at = after_rejection(self.letter_at, now);
                }
                let items = job.reply();
                if !items.is_empty()
                    && self.start_letter(now, Some((key, now.saturating_add(1_000_000_000), items)))
                {
                    return Ok(());
                }
                return self
                    .slots
                    .get_mut(key)
                    .ok_or(Errno::INVAL)?
                    .confirm(&self.poll, key, now, None, true);
            }
            match settle.scope {
                database::Scope::ConsumerTimeout(id) => {
                    if let Some(sub) = self.consumers.get(id) {
                        let tag = sub.tag;
                        self.consumers.cancel(key, job.channel, tag.bytes());
                        let n = delivery::cancel(
                            job.channel,
                            tag.bytes(),
                            c.output.get_mut(c.pending..).ok_or(Errno::PROTO)?,
                        )
                        .map_err(|_| Errno::PROTO)?;
                        c.waiting = false;
                        return c.append(&self.poll, key, now, n);
                    }
                }
                database::Scope::ChannelTimeout => {
                    self.consumers.close(key, Some(job.channel));
                    self.messages.rollback(state);
                    self.messages.release(state);
                    *state = Channel::default();
                    c.failed = [0, 60, 0, 70];
                    return c.reject(&self.poll, key, now, buffers, job.channel, 406);
                }
                _ => {}
            }
        }
        if settle.scope == database::Scope::Deliveries && c.failed == [0, 60, 0, 110] {
            return c.method_ok(&self.poll, key, now, [0, 60, 0, 111]);
        }
        c.confirm(&self.poll, key, now, None, true)
    }

    fn finish_publish(
        &mut self,
        job: &database::Job,
        published: &database::Publisher,
        now: u64,
    ) -> Result<(), Errno> {
        let key = job.client;
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        let buffers = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        let state = buffers
            .states
            .get_mut(usize::from(job.channel) - 1)
            .ok_or(Errno::INVAL)?;
        if let Some((id, batch)) = job.stage {
            let (_, cursor, _) = state
                .batch
                .as_mut()
                .filter(|(h, _, _)| *h == id)
                .ok_or(Errno::PROTO)?;
            *cursor = batch;
        }
        let (publish, _) = self.messages.get(state).ok_or(Errno::INVAL)?;
        if job.error.is_none() && job.stage.is_none() && published.route == Some(Route::Accepted) {
            self.consumers.published(publish.key(), now);
        }
        if job.stage.is_none()
            && job.error.is_none()
            && published.route == Some(Route::Unroutable)
            && publish.mandatory
        {
            let out = c.output.get_mut(c.pending..).ok_or(Errno::INVAL)?;
            let n = publish.returned(out).map_err(|_| Errno::PROTO)?;
            c.returning = Some(Return::Header(None, None));
            return c.append(&self.poll, key, now, n);
        }
        self.messages.release(state);
        if let Some(code) = job.error
            && !(published.aborted && state.confirm.is_some())
        {
            return c.reject(&self.poll, key, now, buffers, job.channel, code);
        }
        c.confirm(
            &self.poll,
            key,
            now,
            state.confirm,
            job.error.is_none()
                && matches!(published.route, Some(Route::Accepted | Route::Unroutable)),
        )
    }
    fn forward_letter(&mut self, now: u64) {
        if now < self.letter_at {
            return;
        }
        if self.database.is_empty() {
            self.letter_at = u64::MAX;
            return;
        }
        self.letter_at = now.saturating_add(100_000_000);
        if self.start_letter(now, None) {
            self.letter_at = u64::MAX;
        }
    }

    fn start_letter(&mut self, now: u64, requested: Option<(Handle, u64, &[u8])>) -> bool {
        let Some(slot) = self.claim_database().and_then(|i| self.database.get_mut(i)) else {
            return false;
        };
        let Ok(handle) = self.messages.slots.insert(None) else {
            return false;
        };
        if slot
            .fetch_letter(&self.poll, now, handle, requested)
            .is_ok()
        {
            true
        } else {
            assert!(self.messages.slots.remove(handle).is_some());
            slot.disconnect(&self.poll, now);
            false
        }
    }

    fn maintain(&mut self, now: u64) {
        if now < self.maintenance_at {
            return;
        }
        let task = self.next_task;
        self.next_task = match task {
            Maintenance::Segments => Maintenance::Sweep,
            Maintenance::Sweep if matches!(self.access, Login::Accounts(_)) => {
                Maintenance::Connections
            }
            _ => Maintenance::Segments,
        };
        self.maintenance_at = self.background(now, task, self.segment_cursor);
    }

    fn background(&mut self, now: u64, task: Maintenance, argument: i64) -> u64 {
        if self.database.is_empty() {
            return u64::MAX;
        }
        // Preserve the last session for acknowledgements when possible.
        let count = self.database.len();
        let mut idle = self.database.iter_mut().rev().filter(|s| s.idle());
        let Some(slot) = idle.next() else {
            return now.saturating_add(CHECK_NS);
        };
        if idle.next().is_none() && count > 1 {
            return now.saturating_add(CHECK_NS);
        }
        if slot.maintain(&self.poll, now, task, argument).is_err() {
            slot.disconnect(&self.poll, now);
            return now.saturating_add(1_000_000_000);
        }
        u64::MAX
    }

    fn expire_queries(&mut self, now: u64) {
        for i in 0..self.database.len() {
            let Some(db) = self.database.get_mut(i) else {
                break;
            };
            db.reconnect(&self.poll, now);
            if db.timed_out(now) {
                self.database_event(i, now);
            }
        }
    }

    fn expire_basic(&mut self, key: Handle, now: u64) -> Result<(), Errno> {
        let c = self.slots.get_mut(key).ok_or(Errno::INVAL)?;
        if c.waiting || c.pending != 0 || c.phase() != Some(Phase::Ready) {
            return Ok(());
        }
        let b = self
            .buffers
            .get_mut(key.index() as usize)
            .ok_or(Errno::INVAL)?;
        if let Some((i, state)) =
            b.states.iter_mut().enumerate().find(|(_, s)| {
                s.closing.is_none() && s.batch.is_some_and(|(_, _, until)| now >= until)
            })
        {
            self.messages.rollback(state);
            c.failed = [0, 90, 0, 20];
            return c.reject(
                &self.poll,
                key,
                now,
                b,
                u16::try_from(i + 1).map_err(|_| Errno::PROTO)?,
                506,
            );
        }
        let Some((i, state)) =
            b.states.iter().enumerate().find(|(_, s)| {
                s.closing.is_none() && s.ack_deadline.is_some_and(|until| now >= until)
            })
        else {
            return Ok(());
        };
        let channel = u16::try_from(i + 1).map_err(|_| Errno::PROTO)?;
        let consumer = self
            .consumers
            .owner(&state.window, state.due_tag)
            .filter(|_| c.session.as_ref().is_some_and(|s| s.cancel_notify));
        let mut job = database::Job::new(key, channel);
        job.settlement = Some(database::Settlement {
            receiver: state.receiver,
            tag: if consumer.is_some() { state.due_tag } else { 0 },
            multiple: consumer.is_none(),
            requeue: true,
            failed: true,
            scope: consumer.map_or(
                database::Scope::ChannelTimeout,
                database::Scope::ConsumerTimeout,
            ),
        });
        let Some(db) = self.database.iter_mut().find(|db| db.idle()) else {
            return Err(Errno::BUSY);
        };
        db.consumer(&self.poll, now, self.owner, job, &[])?;
        c.waiting = true;
        c.interest(&self.poll, key, EventFlags::empty())
    }

    fn expire(&mut self, now: u64) {
        for _ in 0..BATCH {
            let Some(key) = self.first else { break };
            let Some(c) = self.slots.get_mut(key) else {
                std::process::abort()
            };
            if c.check_at > now {
                break;
            }
            if c.grant.is_some_and(|g| g.expired(now)) {
                self.revoke(key, now);
                if let Some(c) = self.slots.get_mut(key) {
                    c.check_at = now.saturating_add(CHECK_NS);
                    if let Some(next) = c.next {
                        self.first = Some(next);
                        c.prev = self.last;
                        c.next = None;
                        if let Some(head) = self.slots.get_mut(next) {
                            head.prev = None;
                        }
                        if let Some(tail) = self.last.and_then(|k| self.slots.get_mut(k)) {
                            tail.next = Some(key);
                        }
                        self.last = Some(key);
                    }
                }
                continue;
            }
            if self.expire_receiver(key, now).is_err()
                || self.expire_basic(key, now).is_err()
                || self.check_links(key, now).is_err()
            {
                self.close(key, now);
                continue;
            }
            let Some(c) = self.slots.get_mut(key) else {
                std::process::abort()
            };
            let Some(b) = self.buffers.get_mut(key.index() as usize) else {
                std::process::abort()
            };
            let stalled = b
                .states
                .iter()
                .any(|s| s.deadline.is_some_and(|until| now >= until));
            if stalled
                || b.sessions
                    .iter()
                    .any(|s| s.ending.is_some_and(|until| now >= until))
                || c.expired(now)
                || c.notify_pressure(&self.poll, key, now, &mut self.stats)
                    .is_err()
                || c.tick(&self.poll, key, now).is_err()
            {
                self.close(key, now);
                continue;
            }
            if c.renew_at.is_some_and(|deadline| now >= deadline)
                && let Some(db) = self.database.iter_mut().rev().find(|db| db.idle())
            {
                if db.renew(&self.poll, now, self.owner, key).is_ok() {
                    c.renew_at = Some(u64::MAX);
                } else {
                    db.disconnect(&self.poll, now);
                }
            }
            c.check_at = now.saturating_add(CHECK_NS);
            if let Some(next) = c.next {
                self.first = Some(next);
                c.prev = self.last;
                c.next = None;
                if let Some(head) = self.slots.get_mut(next) {
                    head.prev = None;
                }
                if let Some(tail) = self.last.and_then(|k| self.slots.get_mut(k)) {
                    tail.next = Some(key);
                }
                self.last = Some(key);
            }
        }
    }
}

impl Channel {
    fn release_credit(
        &mut self,
        job: &database::Job,
        now: u64,
        available: &mut u32,
    ) -> Result<(), Errno> {
        self.outstanding = self
            .outstanding
            .checked_sub(job.ready)
            .ok_or(Errno::PROTO)?;
        *available += job.ready;
        self.ack_deadline = if self.outstanding == 0 {
            None
        } else {
            let (deadline, tag) = job
                .next_due
                .filter(|(t, tag)| {
                    *tag <= self.tag && *t <= now.saturating_add(u64::from(u32::MAX) * 1_000_000)
                })
                .ok_or(Errno::PROTO)?;
            self.due_tag = tag;
            Some(deadline)
        };
        Ok(())
    }
}

fn broker_method(payload: &[u8]) -> bool {
    matches!(
        payload,
        [0, 20, 0, 20, ..]
            | [0, 40, 0, 10 | 20 | 30 | 40, ..]
            | [0, 50, 0, 10 | 20 | 30 | 40 | 50, ..]
            | [0, 90, 0, 10 | 20 | 30, ..]
            | [0, 85, 0, 10, ..]
            | [
                0,
                60,
                0,
                10 | 20 | 30 | 40 | 70 | 80 | 90 | 100 | 110 | 120,
                ..
            ]
    )
}
impl Connection {
    fn after_control(
        &mut self,
        poll: &OwnedFd,
        key: Handle,
        now: u64,
        b: &mut Buffers<'_>,
        channel: u16,
        result: Result<Option<usize>, u16>,
    ) -> Result<(), Errno> {
        match result {
            Ok(None) => self.interest(poll, key, EventFlags::empty()),
            Ok(Some(n)) => {
                self.waiting = false;
                if n == 0 {
                    Ok(())
                } else {
                    self.queue(poll, key, now, n)
                }
            }
            Err(code) => self.reject(poll, key, now, b, channel, code),
        }
    }
}

impl Connection {
    fn select_confirm(
        &mut self,
        state: &mut Channel,
        payload: &[u8],
        poll: &OwnedFd,
        key: Handle,
        now: u64,
    ) -> Result<bool, u16> {
        if state.transactional {
            return Err(406);
        }
        let [_, _, _, _, flag @ (0 | 1)] = payload else {
            return Err(502);
        };
        state.confirm.get_or_insert(0);
        if *flag == 0 {
            self.method_ok(poll, key, now, [0, 85, 0, 11])
                .map_err(|_| 506u16)?;
        }
        Ok(false)
    }

    // A no-op settlement needs no database job. Only a manual Get
    // consumes credit. Recover and negative acknowledgements can both
    // request requeue, but only the latter reserve immediate forwards.
    fn delivery_credit(&self, job: &mut database::Job) -> Option<bool> {
        if let Some(pull) = &job.pull {
            return Some(!pull.auto);
        }
        let settlement = job.settlement.as_mut()?;
        if matches!(self.failed[3], 90 | 120) {
            settlement.scope = database::Scope::NegativeAck;
        }
        Some(false)
    }

    fn before_get<'a>(
        &mut self,
        request: delivery::Request<'a>,
        state: &Channel,
        access: &Permissions,
        job: &mut database::Job,
        consumers: &Consumers<'_>,
        available: u32,
    ) -> Result<delivery::Request<'a>, u16> {
        let delivery::Request::Get { queue, auto } = request else {
            return Ok(request);
        };
        let name = state.resolve(queue)?;
        access.require(Right::Read, name)?;
        if state.registered.is_none() || name == publish::DIRECT || (!auto && available == 0) {
            return Ok(request);
        }
        let get = PendingGet::new(Name::new(name).ok_or(406u16)?, auto);
        Ok(delivery::Request::Get {
            queue,
            auto: self.prefer_push(get, state, job, consumers, available),
        })
    }

    fn prefer_push(
        &mut self,
        mut get: PendingGet,
        state: &Channel,
        job: &mut database::Job,
        consumers: &Consumers<'_>,
        available: u32,
    ) -> bool {
        let Some((id, sub)) =
            consumers.before_get(job.client, job.channel, &mut get, &state.window, available)
        else {
            return get.auto;
        };
        self.pending_get = Some(get);
        job.push = Some((id, sub.tag));
        job.credit =
            database::PushCredit::for_delivery(true, (!sub.auto).then_some(available), || {
                state.window.last_credit(sub)
            });
        sub.auto
    }

    fn after_dispatch(
        &mut self,
        poll: &OwnedFd,
        key: Handle,
        now: u64,
        buffers: &mut Buffers<'_>,
        result: Result<bool, u16>,
    ) -> Result<(), Errno> {
        match result {
            Ok(true) => self.interest(poll, key, EventFlags::empty()),
            Ok(false) if self.failed[1] == 90 => {
                self.method_ok(poll, key, now, [0, 90, 0, self.failed[3] + 1])
            }
            Ok(false) if self.failed == [0, 60, 0, 110] => {
                self.method_ok(poll, key, now, [0, 60, 0, 111])
            }
            Ok(false) => {
                if self.failed == [0, 60, 0, 40] {
                    self.session.as_mut().ok_or(Errno::PROTO)?.publishing();
                }
                self.waiting = false;
                Ok(())
            }
            Err(code) => self.reject(poll, key, now, buffers, self.request_channel, code),
        }
    }

    fn recovery_tags<'a>(
        &self,
        messages: &'a mut Messages<'_>,
        batch: Option<(Handle, amqp_sql_protocol::postgres::Batch, u64)>,
    ) -> Result<&'a [[u8; 8]], Errno> {
        if matches!(self.failed, [0, 60, 0, 100 | 110])
            && let Some((id, batch, _)) = batch
        {
            return batch.reservations(messages.arena(id)?).ok_or(Errno::PROTO);
        }
        Ok(&[])
    }

    fn commit_reply(
        &mut self,
        poll: &OwnedFd,
        key: Handle,
        now: u64,
        state: &mut Channel,
        messages: &mut Messages<'_>,
    ) -> Result<(), Errno> {
        if state.returns == 0 {
            messages.rollback(state);
            return self.method_ok(poll, key, now, [0, 90, 0, 21]);
        }
        let [_, _, exchange, routing_key, ..] = messages.return_params(state)?;
        let out = self.output.get_mut(self.pending..).ok_or(Errno::INVAL)?;
        let n = publish::Publish::return_method(self.request_channel, exchange, routing_key, out)
            .map_err(|_| Errno::PROTO)?;
        self.waiting = false;
        self.returning = Some(Return::Header(None, None));
        self.append(poll, key, now, n)
    }

    fn method_ok(
        &mut self,
        poll: &OwnedFd,
        key: Handle,
        now: u64,
        payload: [u8; 4],
    ) -> Result<(), Errno> {
        self.waiting = false;
        let n = Frame {
            kind: Kind::Method,
            channel: self.request_channel,
            payload: &payload,
        }
        .encode(
            self.output.get_mut(self.pending..).ok_or(Errno::INVAL)?,
            PRE_TUNE_MAX,
        )
        .map_err(|_| Errno::PROTO)?;
        self.append(poll, key, now, n)
    }
    fn confirm(
        &mut self,
        poll: &OwnedFd,
        key: Handle,
        now: u64,
        tag: Option<u64>,
        accepted: bool,
    ) -> Result<(), Errno> {
        self.waiting = false;
        if let Some(tag) = tag {
            let out = self.output.get_mut(self.pending..).ok_or(Errno::INVAL)?;
            // The connection reads no next publish until the previous
            // outcome has been written. Earlier nacks are already settled.
            let len = if accepted && tag > 1 {
                publish::confirm_through(self.request_channel, tag, out)
            } else {
                publish::confirm(self.request_channel, tag, accepted, out)
            }
            .map_err(|_| Errno::PROTO)?;
            self.append(poll, key, now, len)?;
        } else if self.pending == 0 {
            self.interest(poll, key, EventFlags::IN)?;
        }
        Ok(())
    }

    fn finish(
        &mut self,
        poll: &OwnedFd,
        key: Handle,
        now: u64,
        buffers: &mut Buffers<'_>,
        job: &database::Job,
        consumers: &mut Consumers<'_>,
    ) -> rustix::io::Result<()> {
        self.waiting = false;
        if let Some(code) = job.error {
            return self.reject(poll, key, now, buffers, job.channel, code);
        }
        if let Some(delete) = job.clear {
            if job.no_wait {
                return self.confirm(poll, key, now, None, true);
            }
            let n = queue::cleared(
                job.channel,
                delete,
                job.ready,
                self.output.get_mut(self.pending..).ok_or(Errno::INVAL)?,
            )
            .map_err(|_| Errno::PROTO)?;
            return self.append(poll, key, now, n);
        }
        if let Some(reply) = job.topology {
            if job.no_wait {
                return self.confirm(poll, key, now, None, true);
            }
            let n = Frame {
                kind: Kind::Method,
                channel: job.channel,
                payload: &reply,
            }
            .encode(
                self.output.get_mut(self.pending..).ok_or(Errno::INVAL)?,
                PRE_TUNE_MAX,
            )
            .map_err(|_| Errno::PROTO)?;
            return self.append(poll, key, now, n);
        }
        let state = buffers
            .states
            .get_mut(usize::from(job.channel) - 1)
            .ok_or(Errno::INVAL)?;
        if let Some((id, tag, op)) = job.registration {
            let adding = !matches!(op, database::Registration::Cancel);
            if matches!(op, database::Registration::Direct) {
                state.direct = Some((id, job.reply().try_into().map_err(|_| Errno::PROTO)?));
            }
            if !adding {
                if state.direct.is_some_and(|(handle, _)| handle == id) {
                    state.direct = None;
                }
                consumers.cancel(key, job.channel, tag.bytes());
            }
            if job.no_wait {
                return self.confirm(poll, key, now, None, true);
            }
            let n = delivery::subscription_ok(
                job.channel,
                if adding { 21 } else { 31 },
                tag.bytes(),
                self.output.get_mut(self.pending..).ok_or(Errno::INVAL)?,
            )
            .map_err(|_| Errno::PROTO)?;
            return self.append(poll, key, now, n);
        }
        let mut name = [0; 255];
        name.get_mut(..job.reply().len())
            .ok_or(Errno::PROTO)?
            .copy_from_slice(job.reply());
        state.last_queue = Some((
            name,
            u8::try_from(job.reply().len()).map_err(|_| Errno::PROTO)?,
        ));
        if job.no_wait {
            if self.pending == 0 {
                self.interest(poll, key, EventFlags::IN)?;
            }
            return Ok(());
        }
        let out = self.output.get_mut(self.pending..).ok_or(Errno::INVAL)?;
        let n = queue::declare_with_consumers(
            job.channel,
            job.reply(),
            job.ready,
            job.consumer_count,
            out,
        )
        .map_err(|_| Errno::INVAL)?;
        self.append(poll, key, now, n)
    }

    fn append_reply(&mut self, poll: &OwnedFd, job: &database::Job, now: u64) -> Result<(), Errno> {
        let len = job.reply().len();
        self.output
            .get_mut(self.pending..)
            .and_then(|b| b.get_mut(..len))
            .ok_or(Errno::INVAL)?
            .copy_from_slice(job.reply());
        self.append(poll, job.client, now, len)
    }

    fn append(
        &mut self,
        poll: &OwnedFd,
        key: Handle,
        now: u64,
        n: usize,
    ) -> rustix::io::Result<()> {
        if self.pending == 0 {
            self.queue(poll, key, now, n)
        } else {
            // Preserve the write offset of the frames already queued.
            self.pending += n;
            Ok(())
        }
    }

    fn reject(
        &mut self,
        poll: &OwnedFd,
        key: Handle,
        now: u64,
        buffers: &mut Buffers<'_>,
        channel: u16,
        code: u16,
    ) -> rustix::io::Result<()> {
        self.waiting = false;
        self.pending_get = None;
        *buffers
            .channels
            .get_mut(usize::from(channel).saturating_sub(1))
            .ok_or(Errno::INVAL)? = false;
        let out = self.output.get_mut(self.pending..).ok_or(Errno::INVAL)?;
        let state = buffers
            .states
            .get_mut(usize::from(channel).saturating_sub(1))
            .ok_or(Errno::INVAL)?;
        state.closing = Some(self.failed);
        state.deadline = Some(now.saturating_add(HEADER_NS));
        let n = queue::close(channel, code, self.failed, out).map_err(|_| Errno::INVAL)?;
        self.append(poll, key, now, n)
    }

    fn phase(&self) -> Option<Phase> {
        self.session.as_ref().map(Session::phase)
    }

    fn service_links(
        &mut self,
        poll: &OwnedFd,
        key: Handle,
        now: u64,
        buffers: &mut Buffers<'_>,
        messages: &mut Messages<'_>,
        stats: &mut Snapshot,
    ) -> Result<Option<usize>, Errno> {
        // Only one reply at a time. Writes and database operations have
        // their own deadlines, and reads stay paused until both drain.
        if self.pending != 0
            || self.waiting
            || !self
                .transport
                .as_ref()
                .is_some_and(|t| t.phase() == amqp10::Phase::Ready)
        {
            return Ok(None);
        }
        for (index, slot) in buffers.links.iter_mut().enumerate() {
            let Some(link) = slot.as_mut() else {
                continue;
            };
            if !link.expired(now) {
                let n = link
                    .pressure(
                        buffers.sessions,
                        stats.publisher_pressure(),
                        now,
                        &mut self.output,
                    )
                    .map_err(|_| Errno::PROTO)?;
                if n != 0 {
                    self.queue(poll, key, now, n)?;
                    if stats.publisher_pressure() {
                        stats.credit_withheld = stats.credit_withheld.saturating_add(1);
                    }
                    break;
                }
                continue;
            }
            if link.suspended() {
                return Ok(Some(index));
            }
            if let Some(id) = link.transaction_id()
                && buffers
                    .states
                    .iter()
                    .any(|s| s.batch.is_some_and(|(slot, _, _)| slot.token() == id))
            {
                self.rollback_reason = Some(transactions::ROLLBACK);
            }
            let n = link
                .timeout(now, messages, &mut self.output)
                .map_err(|_| Errno::TIMEDOUT)?;
            self.queue(poll, key, now, n)?;
            break;
        }
        Ok(None)
    }

    fn update_admission(
        &mut self,
        admission: &mut Admission<'_>,
        stats: &mut Snapshot,
        previously_delayed: bool,
    ) {
        if self.permit.is_some() {
            if self.phase() == Some(Phase::Ready)
                || self
                    .transport
                    .as_ref()
                    .is_some_and(|t| t.phase() == amqp10::Phase::Ready)
            {
                let Some(permit) = self.permit.take() else {
                    std::process::abort()
                };
                assert!(admission.release(permit));
            } else if !previously_delayed && self.delay_until != 0 {
                if self.pending == 0 && self.phase() != Some(Phase::Done) {
                    stats.throttled = stats.throttled.saturating_add(1);
                } else {
                    stats.auth_failures = stats.auth_failures.saturating_add(1);
                }
            }
        }
    }

    fn needs_basic_cleanup(&self, buffers: &Buffers<'_>) -> bool {
        self.renew_at.is_some()
            || self.reserved
            || buffers
                .states
                .iter()
                .any(|state| state.outstanding > 0 || state.registered.is_some())
    }

    // A Basic connection may have independent unsettled deliveries on
    // every channel. Visit each slot once, with one cleanup in flight.
    fn next_close_receiver(&mut self, buffers: &Buffers<'_>) -> Option<i64> {
        while let Some(state) = buffers.states.get(self.close_cursor) {
            self.close_cursor += 1;
            if state.outstanding > 0 && state.receiver > 0 {
                return Some(state.receiver);
            }
        }
        None
    }

    fn expired(&self, now: u64) -> bool {
        self.grant.is_some_and(|g| g.expired(now))
            || now >= self.deadline
            || ((self.pending > 0 || self.heartbeat_left != 0) && now >= self.write_deadline)
    }

    fn interest(&self, poll: &OwnedFd, key: Handle, flags: EventFlags) -> rustix::io::Result<()> {
        // A database completion may change interest during a short write.
        let flags = if self.heartbeat_left != 0 {
            EventFlags::OUT
        } else {
            flags
        };
        epoll::modify(poll, &self.fd, EventData::new_u64(key.token()), flags)
    }

    fn queue(&mut self, poll: &OwnedFd, key: Handle, now: u64, n: usize) -> rustix::io::Result<()> {
        self.sent = 0;
        self.pending = n;
        if self.heartbeat_left == 0 {
            self.write_deadline = now.saturating_add(HEADER_NS);
        }
        self.interest(
            poll,
            key,
            if self.delay_until > now {
                EventFlags::empty()
            } else {
                EventFlags::OUT
            },
        )
    }

    fn notify_pressure(
        &mut self,
        poll: &OwnedFd,
        key: Handle,
        now: u64,
        stats: &mut Snapshot,
    ) -> Result<(), Errno> {
        // Never interleave a method with a pending write or displace a
        // reply held for commit. Check again on both I/O and timer turns.
        if self.pending == 0
            && !self.waiting
            && self.returning.is_none()
            && let Some(s) = &mut self.session
        {
            let n = s
                .publisher_pressure(
                    stats.buffer_pressure,
                    stats.database_pressure,
                    now,
                    &mut self.output,
                )
                .map_err(|_| Errno::INVAL)?;
            if n > 0 {
                if stats.publisher_pressure() && s.phase() == Phase::Ready {
                    stats.blocked = stats.blocked.saturating_add(1);
                }
                self.queue(poll, key, now, n)?;
            }
        }
        Ok(())
    }

    fn tick(&mut self, poll: &OwnedFd, key: Handle, now: u64) -> rustix::io::Result<()> {
        if self.delay_until != 0 && now >= self.delay_until {
            self.delay_until = 0;
            self.interest(poll, key, EventFlags::OUT)?;
        }
        if self.heartbeat_ns != 0
            && self.pending == 0
            && self.heartbeat_left == 0
            && now >= self.next_heartbeat
            && (self.phase() == Some(Phase::Ready)
                || self
                    .transport
                    .as_ref()
                    .is_some_and(|t| t.phase() == amqp10::Phase::Ready))
        {
            // The output buffer can contain a reply awaiting a database
            // commit even when there are no bytes ready to transmit.
            self.heartbeat_left = 8;
            self.write_deadline = now.saturating_add(HEADER_NS);
            self.interest(poll, key, EventFlags::OUT)?;
        }
        Ok(())
    }

    fn write_heartbeat(&mut self, poll: &OwnedFd, key: Handle, now: u64) -> Result<(), Errno> {
        let mut frame = amqp10::HEARTBEAT;
        if self.transport.is_none() {
            Frame {
                channel: 0,
                kind: Kind::Heartbeat,
                payload: &[],
            }
            .encode(&mut frame, PRE_TUNE_MAX)
            .map_err(|_| Errno::INVAL)?;
        }
        let offset = frame
            .len()
            .checked_sub(usize::from(self.heartbeat_left))
            .ok_or(Errno::INVAL)?;
        let bytes = frame.get(offset..).ok_or(Errno::INVAL)?;
        let written = match net::send(&self.fd, bytes, SendFlags::NOSIGNAL) {
            Ok(0) => return Err(Errno::PIPE),
            Ok(n) => n,
            Err(Errno::AGAIN | Errno::INTR) => return Ok(()),
            Err(error) => return Err(error),
        };
        self.heartbeat_left = u8::try_from(bytes.len() - written).map_err(|_| Errno::INVAL)?;
        if self.heartbeat_left == 0 {
            self.next_heartbeat = now.saturating_add(self.heartbeat_ns / 2);
            if self.pending == 0 {
                self.interest(
                    poll,
                    key,
                    if self.waiting {
                        EventFlags::empty()
                    } else {
                        EventFlags::IN
                    },
                )?;
            }
        }
        Ok(())
    }

    fn finish_writes(&mut self, poll: &OwnedFd, key: Handle, now: u64) -> rustix::io::Result<()> {
        // A client may still have queued channel traffic behind
        // Connection.Close. Dropping a socket with unread data can
        // reset the stream before CloseOk reaches the client.
        net::shutdown(&self.fd, net::Shutdown::Write)?;
        self.deadline = self.deadline.min(now.saturating_add(1_000_000_000));
        self.interest(poll, key, EventFlags::IN)
    }

    fn drain_closed(&self, input: &mut [u8]) -> rustix::io::Result<bool> {
        // One bounded read per turn. Never extend the close deadline
        // or dispatch any trailing methods.
        let (n, _) = net::recv(&self.fd, &mut *input, RecvFlags::empty())?;
        input.get_mut(..n).ok_or(Errno::INVAL)?.zeroize();
        Ok(n != 0)
    }

    fn login_attempt(&self, access: Login<'_>, input: &[u8]) -> bool {
        if let Some(transport) = &self.transport {
            self.target > 8 && transport.phase() == amqp10::Phase::Init
        } else if let Some(session) = &self.session {
            self.target > 7 && session.phase() == Phase::StartOk
        } else {
            matches!(access, Login::DirectTest)
                && input.first_chunk::<HEADER_LEN>() == Some(&amqp_sql_protocol::AMQP_1_0)
        }
    }

    fn continue_credit(
        &mut self,
        poll: &OwnedFd,
        key: Handle,
        mut updates: amqp10::PublisherCredit,
        buffers: &mut Buffers<'_>,
    ) -> rustix::io::Result<bool> {
        // Keep the original write deadline and writable interest until
        // every affected link has advertised its replenished credit.
        let (n, more) = updates
            .write(buffers.sessions, buffers.links, &mut self.output)
            .map_err(|_| Errno::PROTO)?;
        self.credit_updates = more.then_some(updates);
        self.sent = 0;
        if buffers.needs_link_cleanup(false) {
            self.link_cleanup = Some(n);
            self.waiting = true;
        } else {
            self.pending = n;
            if n == 0 {
                self.interest(poll, key, EventFlags::IN)?;
            }
        }
        Ok(true)
    }

    // Keep the original AMQP header deadline across both reads.
    fn read_proxy(
        &mut self,
        input: &mut [u8],
        mutual: bool,
    ) -> rustix::io::Result<Option<core::net::IpAddr>> {
        let target = self.proxy_target.ok_or(Errno::INVAL)?;
        let buf = input.get_mut(self.used..target).ok_or(Errno::INVAL)?;
        let (n, _) = net::recv(&self.fd, buf, RecvFlags::empty())?;
        if n == 0 {
            return Err(Errno::PROTO);
        }
        self.used += n;
        if self.used != target {
            return Ok(None);
        }
        let header = input.get(..self.used).ok_or(Errno::INVAL)?;
        if self.used == proxy::PREFIX {
            self.proxy_target = Some(proxy::target(header).ok_or(Errno::PROTO)?);
            return Ok(None);
        }
        if mutual {
            let (ip, user) = proxy::mutual(header).ok_or(Errno::PROTO)?;
            self.principal = Some(Name::new(user).ok_or(Errno::PROTO)?);
            return Ok(Some(ip));
        }
        proxy::source(header).map(Some).ok_or(Errno::PROTO)
    }

    fn write_pending(
        &mut self,
        poll: &OwnedFd,
        key: Handle,
        now: u64,
        buffers: &mut Buffers<'_>,
        messages: &mut Messages<'_>,
    ) -> rustix::io::Result<bool> {
        let src = if self.large {
            &*buffers.input
        } else {
            self.output.as_slice()
        };
        let buf = src.get(self.sent..self.pending).ok_or(Errno::INVAL)?;
        let n = net::send(&self.fd, buf, SendFlags::NOSIGNAL)?;
        if n == 0 {
            return Ok(false);
        }
        self.sent += n;
        if self.sent == self.pending {
            self.pending = 0;
            if let Some(updates) = self.credit_updates.take() {
                return self.continue_credit(poll, key, updates, buffers);
            }
            if self.transport.is_some() {
                self.large = false;
            }
            if self.phase() == Some(Phase::Done) {
                self.finish_writes(poll, key, now)?;
                return Ok(true);
            }
            if self.transport.as_ref().map_or_else(
                || self.session.is_none(),
                |t| t.phase() == amqp10::Phase::Done,
            ) {
                return Ok(false);
            }
            // One Flow can restore the session window for several
            // paired links. Emit one response per writable turn.
            if let Some(cursor) = self.management_cursor
                && !self.waiting
                && self
                    .transport
                    .as_ref()
                    .is_some_and(|t| t.phase() == amqp10::Phase::Ready)
            {
                let (n, pending) = amqp10::management::resume(
                    cursor,
                    buffers.links,
                    buffers.sessions,
                    messages,
                    &mut self.output,
                )
                .map_err(|_| Errno::PROTO)?;
                self.management_cursor = pending;
                if n != 0 {
                    self.sent = 0;
                    self.pending = n;
                    return Ok(true);
                }
            }
            self.next_heartbeat = now.saturating_add(self.heartbeat_ns / 2);
            self.interest(
                poll,
                key,
                if self.waiting {
                    EventFlags::empty()
                } else {
                    EventFlags::IN
                },
            )?;
        }
        Ok(true)
    }

    fn advance(
        &mut self,
        poll: &OwnedFd,
        key: Handle,
        now: u64,
        security: (Login<'_>, &mut Admission<'_>),
        buffers: &mut Buffers<'_>,
        messages: &mut Messages<'_>,
    ) -> rustix::io::Result<bool> {
        if self.delay_until != 0 {
            return Ok(false);
        }
        if self.pending > 0 {
            return self.write_pending(poll, key, now, buffers, messages);
        }
        if self.phase() == Some(Phase::Done) && self.close_reply == 0 {
            return self.drain_closed(buffers.input);
        }
        if self.waiting {
            return Ok(false);
        }
        let (access, admission) = security;
        if self.used < self.target {
            let buf = buffers
                .input
                .get_mut(self.used..self.target)
                .ok_or(Errno::INVAL)?;
            let (n, _) = net::recv(&self.fd, buf, RecvFlags::empty())?;
            if n == 0 {
                return Ok(false);
            }
            self.used += n;
            if self.used < self.target {
                return Ok(true);
            }
        }
        if self.login_attempt(access, buffers.input) {
            let permit = self.permit.as_ref().ok_or(Errno::PROTO)?;
            if let Decision::WaitUntil(due) =
                admission.attempt(permit, now).ok_or(Errno::OVERFLOW)?
            {
                // Retain the complete frame and the original SASL deadline.
                // The timer rearms OUT to retry without a second socket read.
                self.delay_until = due;
                self.interest(poll, key, EventFlags::empty())?;
                return Ok(true);
            }
            if matches!(access, Login::Accounts(_)) && self.credentials(buffers.input).is_some() {
                self.waiting = true;
                self.interest(poll, key, EventFlags::empty())?;
                return Ok(true);
            }
        }
        if self.transport.is_some() {
            return self.process_transport(poll, key, now, access, buffers, messages);
        }
        if self.session.is_none() {
            return self.detect(poll, key, now, buffers, access);
        }
        if self.target == 7 {
            self.target = match prefix(buffers.input, self.current_limit()) {
                Ok(Some((_, _, total))) => total,
                Ok(None) => return Err(Errno::INVAL),
                Err(error) => return self.frame_error(poll, key, now, error),
            };
            return Ok(true);
        }
        self.process(poll, key, now, access, buffers)
    }

    fn frame_error(
        &mut self,
        poll: &OwnedFd,
        key: Handle,
        now: u64,
        error: amqp_sql_protocol::amqp091::Error,
    ) -> Result<bool, Errno> {
        let n = self
            .session
            .as_mut()
            .ok_or(Errno::INVAL)?
            .frame_error(error, &mut self.output)
            .map_err(|_| Errno::INVAL)?;
        self.deadline = now.saturating_add(HEADER_NS);
        if self.renew_at.is_some() || self.reserved {
            self.close_reply = n;
        } else {
            self.queue(poll, key, now, n)?;
        }
        Ok(true)
    }

    fn detect(
        &mut self,
        poll: &OwnedFd,
        key: Handle,
        now: u64,
        buffers: &mut Buffers<'_>,
        access: Login<'_>,
    ) -> Result<bool, Errno> {
        let header = buffers
            .input
            .first_chunk::<HEADER_LEN>()
            .ok_or(Errno::INVAL)?;
        let anonymous = if matches!(access, Login::LoopbackTest | Login::DirectTest) {
            core::num::NonZeroU32::new(1)
        } else {
            None
        };
        let external = matches!(access, Login::Accounts(_)) && self.principal.is_some();
        let len = match Protocol::detect(header) {
            Ok(Protocol::Amqp091) => {
                let tune = Tune {
                    channels: u16::try_from(buffers.channels.len()).map_err(|_| Errno::INVAL)?,
                    frame_max: u32::try_from(buffers.input.len()).map_err(|_| Errno::INVAL)?,
                    heartbeat: 60,
                };
                let (session, n) = if external {
                    Session::start_external(tune, &mut self.output)
                } else {
                    Session::start_with_anonymous(tune, anonymous, &mut self.output)
                }
                .map_err(|_| Errno::INVAL)?;
                self.session = Some(session);
                self.deadline = now.saturating_add(HEADER_NS);
                buffers.channels.fill(false);
                n
            }
            Ok(protocol)
                if protocol == Protocol::Amqp10Sasl
                    || (protocol == Protocol::Amqp10 && matches!(access, Login::DirectTest)) =>
            {
                let maximum = u32::try_from(buffers.input.len()).map_err(|_| Errno::INVAL)?;
                let sessions = u16::try_from(buffers.sessions.len()).map_err(|_| Errno::INVAL)?;
                let links = u32::try_from(buffers.links.len()).map_err(|_| Errno::INVAL)?;
                let (transport, n) = if protocol == Protocol::Amqp10 {
                    amqp10::Connection::start_direct(
                        maximum,
                        sessions,
                        links,
                        anonymous.ok_or(Errno::INVAL)?,
                        &mut self.output,
                    )
                } else if external {
                    amqp10::Connection::start_external(maximum, sessions, links, &mut self.output)
                } else {
                    amqp10::Connection::start_with_anonymous(
                        maximum,
                        sessions,
                        links,
                        anonymous,
                        &mut self.output,
                    )
                }
                .map_err(|_| Errno::INVAL)?;
                self.transport = Some(transport);
                self.deadline = now.saturating_add(HEADER_NS);
                n
            }
            Ok(Protocol::Amqp10Tls) => return Ok(false),
            _ => {
                *self
                    .output
                    .first_chunk_mut::<HEADER_LEN>()
                    .ok_or(Errno::INVAL)? = Protocol::preferred_header(header);
                HEADER_LEN
            }
        };
        self.used = 0;
        self.target = if self.transport.is_some() { 8 } else { 7 };
        self.queue(poll, key, now, len)?;
        Ok(true)
    }

    fn allows_link(
        &self,
        permissions: &Permissions,
        link: &amqp10::Link,
        properties: Option<usize>,
    ) -> Result<bool, Errno> {
        let Some(n) = properties else {
            return Ok(accounts::sender(permissions, link)
                && (!link.dynamic() || permissions.allows(Right::Configure, link.node())));
        };
        let properties = self.output.get(..n).ok_or(Errno::PROTO)?;
        Ok(
            (!link.relay() || (!link.node().is_empty() && accounts::sender(permissions, link)))
                && self.allows_user_id(properties)
                && (self.grant.is_none() || accounts::transfer(permissions, link, properties)?),
        )
    }

    fn publisher_outcome(
        job: Option<&database::Job>,
        link: &mut amqp10::Link,
    ) -> Result<amqp10::Outcome, Errno> {
        let outcome = if let Some(j) = job {
            if link.relay() && j.target.is_some() && j.publish.is_none() {
                return Ok(if j.error.is_none() && j.target == Some(0) {
                    amqp10::Outcome::Deleted
                } else {
                    amqp10::Outcome::Released
                });
            }
            let p = j.publish.as_ref().ok_or(Errno::PROTO)?;
            // During routing no append has been submitted. After that,
            // an unknown commit outcome must remain unsettled.
            if j.stage.is_some() && j.error.is_none() && p.route == Some(Route::Accepted) {
                if let Some(index) = j.outcome_command {
                    link.reserve_outcomes(index).map_err(|_| Errno::PROTO)?;
                }
                amqp10::Outcome::Accepted
            } else if (link.durable_target() && j.error == Some(405) && p.aborted)
                || (p.lookup.is_some() && j.error == Some(404))
            {
                amqp10::Outcome::Deleted
            } else if p.aborted || p.lookup.is_some() {
                amqp10::Outcome::Released
            } else if j.error.is_some() {
                return Err(Errno::PROTO);
            } else {
                match p.route.ok_or(Errno::PROTO)? {
                    Route::Accepted => amqp10::Outcome::Accepted,
                    Route::Unroutable if !link.is_exchange() => amqp10::Outcome::Deleted,
                    Route::Rejected | Route::Unroutable => amqp10::Outcome::Released,
                }
            }
        } else {
            amqp10::Outcome::Released
        };
        if link.durable_outcomes()
            && outcome == amqp10::Outcome::Released
            && job.is_none_or(|j| {
                j.publish
                    .as_ref()
                    .is_none_or(|p| p.aborted || p.lookup.is_some())
            })
        {
            if job.is_none() {
                return Err(Errno::BUSY);
            }
            link.checkpoint_release();
        }
        Ok(outcome)
    }

    fn finish_link(
        &mut self,
        poll: &OwnedFd,
        key: Handle,
        now: u64,
        buffers: &mut Buffers<'_>,
        job: Option<&database::Job>,
        stats: &mut Snapshot,
    ) -> Result<(), Errno> {
        let out = self.output.get_mut(self.pending..).ok_or(Errno::INVAL)?;
        let mut checkpoint = false;
        let n = match self.action.take().ok_or(Errno::PROTO)? {
            amqp10::Action::Lookup(index) => {
                let link = buffers
                    .links
                    .get_mut(index)
                    .and_then(Option::as_mut)
                    .ok_or(Errno::PROTO)?;
                if link.dynamic() && job.is_some_and(|j| j.error == Some(406)) {
                    link.creation_failed(buffers.sessions, out)
                } else {
                    let id = job.filter(|j| j.error.is_none()).and_then(|j| j.target);
                    let pressure = stats.publisher_pressure().then_some(now);
                    let result = if link.durable_outcomes()
                        && let Some(node) = id.filter(|&n| n > 0)
                    {
                        let maximum =
                            self.transport.as_ref().ok_or(Errno::PROTO)?.peer_frame() as usize;
                        link.recover_target(
                            buffers.sessions,
                            node,
                            job.ok_or(Errno::PROTO)?.reply(),
                            maximum,
                            pressure,
                            out,
                        )
                    } else {
                        link.attached_with_pressure(buffers.sessions, id, pressure, out)
                    };
                    if stats.publisher_pressure()
                        && (link.relay() || id.is_some_and(|n| n > 0))
                        && result.is_ok()
                    {
                        stats.credit_withheld = stats.credit_withheld.saturating_add(1);
                    }
                    checkpoint = link.checkpoint_due()
                        || (link.durable_outcomes()
                            && id.is_some_and(|n| n > 0)
                            && !link.owns_target());
                    result
                }
            }
            amqp10::Action::Publish { index, .. } => {
                let link = buffers
                    .links
                    .get_mut(index)
                    .and_then(Option::as_mut)
                    .ok_or(Errno::PROTO)?;
                let outcome = Self::publisher_outcome(job, link)?;
                let result = link.published(buffers.sessions, outcome, out);
                checkpoint = link.checkpoint_due();
                result
            }
            _ => return Err(Errno::PROTO),
        }
        .map_err(|_| Errno::PROTO)?;
        for link in buffers.links.iter_mut().flatten() {
            link.arm(now);
        }
        if checkpoint {
            if self.pending != 0 {
                return Err(Errno::PROTO);
            }
            self.link_cleanup = Some(n);
            return Ok(());
        }
        self.waiting = false;
        if n == 0 && self.pending == 0 {
            return self.interest(poll, key, EventFlags::IN);
        }
        self.append(poll, key, now, n)
    }

    fn process_transport(
        &mut self,
        poll: &OwnedFd,
        key: Handle,
        now: u64,
        access: Login<'_>,
        buffers: &mut Buffers<'_>,
        messages: &mut Messages<'_>,
    ) -> Result<bool, Errno> {
        use amqp10::Phase as State;
        let transport = self.transport.as_mut().ok_or(Errno::PROTO)?;
        let data = buffers.input.get_mut(..self.used).ok_or(Errno::INVAL)?;
        let before = transport.phase();
        let action = match transport.input_size(data) {
            Ok(total) if self.used < total => {
                self.target = total;
                return Ok(true);
            }
            Ok(_) => transport.link(
                data,
                buffers.sessions,
                buffers.links,
                messages,
                &mut self.output,
            ),
            Err(error) => Err(error),
        };
        let reply = match action {
            Err(error) => Err(error),
            Ok(None) => transport.receive(data, &access, buffers.sessions, &mut self.output),
            Ok(Some(amqp10::Action::End { channel, length })) => {
                transport
                    .arm_end(buffers.sessions, channel, now.saturating_add(HEADER_NS))
                    .map_err(|_| Errno::PROTO)?;
                Ok(length)
            }
            Ok(Some(amqp10::Action::MoreCredit { length, cursor })) => {
                self.credit_updates = Some(cursor);
                Ok(length)
            }
            Ok(Some(amqp10::Action::Acquire { index, id, echo })) => {
                buffers.acquire(index, id, echo, now, messages, &mut self.output)
            }
            Ok(Some(amqp10::Action::Forget { index, length })) => {
                self.forget_source = Some(index);
                Ok(length)
            }
            Ok(Some(amqp10::Action::Reply(n))) => {
                if arm_links(buffers.links, buffers.states, messages, now) {
                    self.rollback_reason = Some(transactions::ROLLBACK);
                }
                Ok(n)
            }
            Ok(Some(action)) => {
                self.deadline = now.saturating_add(u64::from(amqp10::IDLE_MS) * 2_000_000);
                self.action = Some(action);
                self.waiting = true;
                return Ok(true);
            }
        };
        if before == State::Init {
            buffers
                .input
                .get_mut(..self.used)
                .ok_or(Errno::INVAL)?
                .zeroize();
        }
        let len = match reply {
            Err(amqp10::Error::Frame) if before == State::Ready => {
                transport.framing_error(&mut self.output)
            }
            Err(amqp10::Error::Encoding) if matches!(before, State::Open | State::Ready) => {
                transport.decode_error(&mut self.output)
            }
            result => result,
        }
        .map_err(|_| Errno::PROTO)?;
        self.target = 8;
        self.used = 0;
        match transport.phase() {
            State::Ready => {
                self.heartbeat_ns = u64::from(transport.peer_idle_ms()) * 1_000_000;
                self.deadline = now.saturating_add(u64::from(amqp10::IDLE_MS) * 2_000_000);
            }
            State::Done if len == 0 => return Ok(false),
            State::Done if before == State::Init => {
                self.delay_until = now.saturating_add(AUTH_DELAY_NS);
                self.deadline = now.saturating_add(HEADER_NS);
            }
            next if next != before => self.deadline = now.saturating_add(HEADER_NS),
            _ => {}
        }
        self.finish_transport(poll, key, now, buffers, len)
    }

    fn finish_transport(
        &mut self,
        poll: &OwnedFd,
        key: Handle,
        now: u64,
        buffers: &mut Buffers<'_>,
        len: usize,
    ) -> Result<bool, Errno> {
        let transport = self.transport.as_mut().ok_or(Errno::PROTO)?;
        let change = transport.take_session_change();
        if matches!(change, Some((_, false))) {
            buffers.arm_suspended(now);
        }
        if let Some((channel, opening)) = change
            && self.reserved
        {
            self.quota = Some((channel, opening, len));
            self.waiting = true;
        }
        let done = transport.phase() == amqp10::Phase::Done;
        if (self.reserved && done) || buffers.needs_link_cleanup(done) {
            self.link_cleanup = Some(len);
            self.waiting = true;
            return Ok(true);
        }
        if self.quota.is_some() {
            return Ok(true);
        }
        if len > 0 {
            self.queue(poll, key, now, len)?;
        }
        Ok(true)
    }

    fn current_limit(&self) -> u32 {
        match &self.session {
            Some(s) if matches!(s.phase(), Phase::Open | Phase::Ready) => s.tune().frame_max,
            _ => PRE_TUNE_MAX,
        }
    }

    fn defer_channel(
        &mut self,
        opening_channel: Option<u16>,
        closing_channel: Option<u16>,
        len: usize,
        buffers: &Buffers<'_>,
    ) -> bool {
        if self.reserved
            && self.phase() == Some(Phase::Ready)
            && let Some(channel) = opening_channel.or(closing_channel)
        {
            self.quota = Some((channel, opening_channel.is_some(), len));
            self.waiting = true;
            self.closed = closing_channel;
            return true;
        }
        if self.phase() == Some(Phase::Ready)
            && let Some(ch) = closing_channel
        {
            self.closed = Some(ch);
            if buffers
                .states
                .get(usize::from(ch) - 1)
                .is_some_and(|s| s.outstanding > 0 || s.registered.is_some())
            {
                return true;
            }
        }
        false
    }

    // A peer without authentication_failure_close expects EOF. Keep reads
    // disarmed until the deadline scan closes the socket after the SASL delay.
    fn delay_disconnect(&mut self, poll: &OwnedFd, key: Handle, now: u64) -> Result<bool, Errno> {
        self.delay_until = now.saturating_add(AUTH_DELAY_NS);
        self.deadline = self.delay_until;
        self.interest(poll, key, EventFlags::empty())?;
        Ok(true)
    }

    fn process(
        &mut self,
        poll: &OwnedFd,
        key: Handle,
        now: u64,
        access: Login<'_>,
        buffers: &mut Buffers<'_>,
    ) -> rustix::io::Result<bool> {
        let max = self.current_limit();
        let session = self.session.as_mut().ok_or(Errno::INVAL)?;
        let before = session.phase();
        let data = buffers.input.get_mut(..self.used).ok_or(Errno::INVAL)?;
        let frame = match Frame::decode(data, max) {
            Ok(Some((frame, _))) => frame,
            Ok(None) => return Err(Errno::INVAL),
            Err(error) => return self.frame_error(poll, key, now, error),
        };
        // A sender can already have queued content when a publish is
        // rejected. Discard those frames on this channel until close-ok.
        if before == Phase::Ready
            && frame.channel != 0
            && let Some(state) = buffers.states.get_mut(usize::from(frame.channel) - 1)
            && let Some(failed) = state.closing
        {
            if frame.kind == Kind::Method && frame.payload == [0, 20, 0, 41] {
                self.closed = Some(frame.channel);
                if self.reserved && failed != [0, 20, 0, 10] {
                    self.quota = Some((frame.channel, false, 0));
                    self.waiting = true;
                }
            }
            self.used = 0;
            self.target = 7;
            return Ok(true);
        }
        let assembling = frame
            .channel
            .checked_sub(1)
            .and_then(|i| buffers.states.get(usize::from(i)))
            .is_some_and(|s| s.slot.is_some());
        if before == Phase::Ready
            && frame.channel != 0
            && frame.channel <= session.tune().channels
            && (frame.kind != Kind::Method || assembling || broker_method(frame.payload))
            && buffers.channels.get(usize::from(frame.channel) - 1) == Some(&true)
        {
            self.failed = if frame.kind == Kind::Method && !assembling {
                frame
                    .payload
                    .first_chunk::<4>()
                    .copied()
                    .unwrap_or_default()
            } else {
                [0; 4]
            };
            self.waiting = true;
            self.request_channel = frame.channel;
            self.target = 7;
            self.deadline = now.saturating_add(2 * self.heartbeat_ns);
            return Ok(true);
        }
        if frame.channel > 0
            && frame.kind == Kind::Method
            && frame.payload == [0, 20, 0, 10, 0]
            && let Some(state) = buffers.states.get_mut(usize::from(frame.channel) - 1)
        {
            state.confirm = None;
        }
        let opening_channel =
            (frame.channel != 0 && frame.payload == [0, 20, 0, 10, 0]).then_some(frame.channel);
        let closing_channel = (frame.channel != 0 && frame.payload.starts_with(&[0, 20, 0, 40]))
            .then_some(frame.channel);
        let reply = session.receive(frame, &access, buffers.channels, &mut self.output);
        if before == Phase::StartOk
            || (frame.kind == Kind::Method && frame.payload.starts_with(&[0, 10, 0, 70]))
        {
            data.zeroize();
        }
        let len = reply.map_err(|_| Errno::INVAL)?;
        self.target = 7;
        self.used = 0;
        match session.phase() {
            Phase::Ready => {
                self.heartbeat_ns = u64::from(session.tune().heartbeat) * 1_000_000_000;
                self.deadline = now.saturating_add(2 * self.heartbeat_ns);
            }
            Phase::Done if before == Phase::StartOk && len == 0 => {
                return self.delay_disconnect(poll, key, now);
            }
            Phase::Closing if before == Phase::StartOk => {
                self.delay_until = now.saturating_add(AUTH_DELAY_NS);
                self.deadline = now.saturating_add(HEADER_NS);
            }
            Phase::Done if len == 0 => return Ok(false),
            phase if phase != before => self.deadline = now.saturating_add(HEADER_NS),
            _ => {}
        }
        if session.phase() == Phase::Done && self.needs_basic_cleanup(buffers) {
            self.close_reply = len;
            return Ok(true);
        }
        if self.defer_channel(opening_channel, closing_channel, len, buffers) {
            return Ok(true);
        }
        if len > 0 {
            self.queue(poll, key, now, len)?;
        }
        Ok(true)
    }
}

/// Serve AMQP with logins denied until a user store is configured.
///
/// # Errors
/// Invalid limits, listener setup failure, or failure of the epoll instance.
pub fn serve(listen: SocketAddr, limits: &Limits) -> Result<(), ServeError> {
    run(Endpoint::Tcp(listen), limits, Login::Deny, None, None)
}

/// Serve the guest account for local interoperability tests only.
///
/// # Errors
/// Refuses non-loopback binds and returns the same startup errors as [serve].
pub fn serve_test(listen: SocketAddr, limits: &Limits) -> Result<(), ServeError> {
    if !listen.ip().is_loopback() {
        return Err(ServeError::TestModeRequiresLoopback);
    }
    run(
        Endpoint::Tcp(listen),
        limits,
        Login::LoopbackTest,
        None,
        None,
    )
}

#[allow(clippy::disallowed_types)] // Fixed backing arrays reserved only during startup.
fn reserve<T>(budget: &mut usize, count: usize) -> Result<Vec<T>, ServeError> {
    // Charge the actual element type before reserving. A layout change
    // must not silently exceed the advertised pool budget.
    *budget = count
        .checked_mul(size_of::<T>())
        .and_then(|n| budget.checked_sub(n))
        .ok_or(ServeError::Pool(Errno::OVERFLOW))?;
    let mut pool = Vec::new();
    pool.try_reserve_exact(count)
        .map_err(|_| ServeError::Pool(Errno::NOMEM))?;
    Ok(pool)
}

#[allow(clippy::disallowed_types)] // Fallible allocation before starting the event loop.
fn pool<T>(
    budget: &mut usize,
    slots: usize,
    width: usize,
    init: impl FnMut() -> T,
) -> Result<Vec<T>, ServeError> {
    let count = slots
        .checked_mul(width)
        .ok_or(ServeError::Pool(Errno::OVERFLOW))?;
    let mut pool = reserve(budget, count)?;
    pool.resize_with(count, init);
    Ok(pool)
}

/// Serve AMQP using a local `PostgreSQL` connection pool. Only explicit test
/// mode allows the loopback guest account.
///
/// # Errors
/// Invalid limits, unsafe test bind, database setup or listener failure.
pub fn serve_postgres(
    listen: SocketAddr,
    limits: &Limits,
    config: Database<'_>,
    test_mode: bool,
) -> Result<(), ServeError> {
    if test_mode && !listen.ip().is_loopback() {
        return Err(ServeError::TestModeRequiresLoopback);
    }
    run(
        Endpoint::Tcp(listen),
        limits,
        if test_mode {
            Login::LoopbackTest
        } else {
            Login::Deny
        },
        Some(config),
        None,
    )
}

#[allow(clippy::disallowed_types)] // Fixed database pool allocated at startup.
fn database_pool<'a>(
    budget: &mut usize,
    storage: &'a mut [u8],
    access: Login<'a>,
    config: Option<Database<'_>>,
    limits: &Limits,
) -> Result<Vec<database::Slot<'a>>, ServeError> {
    let vhost = if let Login::Accounts(name) = access {
        name
    } else {
        "/"
    };
    let mut database = reserve(
        budget,
        config
            .as_ref()
            .map_or(0, |_| usize::from(limits.db_connections)),
    )?;
    if let Some(config) = config {
        let mut chunks =
            storage.chunks_exact_mut(storage.len() / usize::from(limits.db_connections));
        for i in 0..limits.db_connections {
            let buf = chunks.next().ok_or(ServeError::Database(Errno::NOMEM))?;
            database.push(
                database::Slot::prepare(config, vhost, limits, i, buf)
                    .map_err(ServeError::Database)?,
            );
        }
    }
    Ok(database)
}

fn connect_database(
    database: &mut [database::Slot<'_>],
    poll: &OwnedFd,
    clock: &Clock,
    shutdown: &shutdown::Shutdown,
) -> Result<bool, ServeError> {
    for slot in database.iter_mut() {
        if !slot
            .connect(poll, clock, || shutdown.requested())
            .map_err(ServeError::Database)?
        {
            return Ok(false);
        }
    }
    if database
        .windows(2)
        .any(|pair| matches!(pair,[a,b] if a.vhost_id != b.vhost_id || a.broker_id!=b.broker_id))
    {
        return Err(ServeError::Database(Errno::ACCESS));
    }
    Ok(true)
}

#[allow(clippy::disallowed_types)] // Startup-only message and database arenas.
fn byte_pool(budget: &mut usize, count: usize, width: usize) -> Result<Vec<u8>, ServeError> {
    static ZERO: [u8; 65536] = [0; 65536];
    let size = count
        .checked_mul(width)
        .filter(|n| isize::try_from(*n).is_ok())
        .ok_or(ServeError::Pool(Errno::OVERFLOW))?;
    let mut arena = reserve(budget, size)?;
    // Write every page now. Bulk copies also keep debug startup bounded
    // for gigabyte-scale pools without relying on lazy zeroed allocation.
    for _ in 0..size / ZERO.len() {
        arena.extend_from_slice(&ZERO);
    }
    arena.resize(size, 0);
    Ok(arena)
}

/// Loopback guest access. Direct AMQP 1.0 is a separate opt-in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GuestAccess {
    Disabled,
    Sasl,
    Direct,
}

impl From<bool> for GuestAccess {
    fn from(enabled: bool) -> Self {
        if enabled { Self::Sasl } else { Self::Disabled }
    }
}

/// CLI entry point with process signal handling and an optional HTTP listener.
/// # Errors
/// Returns startup, configuration or event loop failures.
pub fn serve_configured(
    listen: SocketAddr,
    limits: &Limits,
    config: Option<Database<'_>>,
    guest: impl Into<GuestAccess>,
    metrics: Option<SocketAddr>,
    delay_ms: u32,
) -> Result<(), ServeError> {
    managed(
        Endpoint::Tcp(listen),
        limits,
        config,
        guest.into(),
        None,
        Operations {
            metrics,
            delay_ms,
            sandbox: false,
        },
    )
}

/// Serve local `PostgreSQL` accounts with resource permissions for the root vhost.
/// # Errors
/// Requires a loopback listener and initialized database.
pub fn serve_accounts(
    listen: SocketAddr,
    limits: &Limits,
    config: Database<'_>,
    metrics: Option<SocketAddr>,
    delay_ms: u32,
) -> Result<(), ServeError> {
    serve_vhost(listen, limits, config, "/", metrics, delay_ms)
}

/// Serve one virtual host on a dedicated listener and database pool.
/// # Errors
/// Invalid host, non-loopback listener or failed database startup checks.
pub fn serve_vhost(
    listen: SocketAddr,
    limits: &Limits,
    config: Database<'_>,
    vhost: &str,
    metrics: Option<SocketAddr>,
    delay_ms: u32,
) -> Result<(), ServeError> {
    serve_endpoint(
        Endpoint::Tcp(listen),
        limits,
        config,
        vhost,
        metrics,
        delay_ms,
    )
}

/// Broker listener. Only a trusted local TLS terminator may forward addresses.
#[derive(Clone, Copy, Debug)]
pub enum Endpoint<'a> {
    Tcp(SocketAddr),
    TlsProxy { uid: u32, path: &'a std::path::Path },
    MutualTlsProxy { uid: u32, path: &'a std::path::Path },
}

impl core::fmt::Display for Endpoint<'_> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Tcp(addr) => addr.fmt(f),
            Self::MutualTlsProxy { uid, path } => {
                write!(f, "{} (mutual TLS proxy UID {uid})", path.display())
            }
            Self::TlsProxy { uid, path } => write!(f, "{} (TLS proxy UID {uid})", path.display()),
        }
    }
}

/// Serve a single host with database accounts. Place the Unix socket in
/// a private directory managed by the service supervisor (ADR 0129).
/// # Errors
/// Returns startup errors for invalid endpoints, limits or database setup.
pub fn serve_endpoint(
    listen: Endpoint<'_>,
    limits: &Limits,
    config: Database<'_>,
    vhost: &str,
    metrics: Option<SocketAddr>,
    delay_ms: u32,
) -> Result<(), ServeError> {
    managed(
        listen,
        limits,
        Some(config),
        GuestAccess::Disabled,
        Some(vhost),
        Operations {
            metrics,
            delay_ms,
            sandbox: false,
        },
    )
}

#[derive(Clone, Copy)]
struct Operations {
    metrics: Option<SocketAddr>,
    delay_ms: u32,
    sandbox: bool,
}

/// Serve from a dedicated single-threaded CLI process. Permanently drop
/// privileges and restrict the calling thread and all its future workers.
/// # Errors
/// Returns privilege, configuration, startup or event loop failures.
pub fn serve_process(
    listen: Endpoint<'_>,
    limits: &Limits,
    config: Option<Database<'_>>,
    guest: GuestAccess,
    vhost: Option<&str>,
    metrics: Option<SocketAddr>,
    delay_ms: u32,
) -> Result<(), ServeError> {
    sandbox::drop_privileges().map_err(ServeError::Sandbox)?;
    managed(
        listen,
        limits,
        config,
        guest,
        vhost,
        Operations {
            metrics,
            delay_ms,
            sandbox: true,
        },
    )
}

fn managed(
    listen: Endpoint<'_>,
    limits: &Limits,
    config: Option<Database<'_>>,
    guest: GuestAccess,
    vhost: Option<&str>,
    ops: Operations,
) -> Result<(), ServeError> {
    let login = if let Some(name) = vhost {
        if config.is_none()
            || guest != GuestAccess::Disabled
            || !(1..=255).contains(&name.len())
            || name.chars().any(char::is_control)
        {
            return Err(ServeError::Database(Errno::INVAL));
        }
        if matches!(listen, Endpoint::Tcp(addr) if !addr.ip().is_loopback()) {
            return Err(ServeError::AccountsRequireLoopback);
        }
        Login::Accounts(name)
    } else {
        let Endpoint::Tcp(addr) = listen else {
            return Err(ServeError::Bind(Errno::INVAL.into()));
        };
        if guest != GuestAccess::Disabled && !addr.ip().is_loopback() {
            return Err(ServeError::TestModeRequiresLoopback);
        }
        match guest {
            GuestAccess::Disabled => Login::Deny,
            GuestAccess::Sasl => Login::LoopbackTest,
            GuestAccess::Direct => Login::DirectTest,
        }
    };
    run(listen, limits, login, config, Some(ops))
}

fn bind(listen: Endpoint<'_>) -> Result<(OwnedFd, Endpoint<'_>, Option<u32>), ServeError> {
    Ok(match listen {
        Endpoint::Tcp(addr) => {
            let socket = crate::sockets::tcp(addr, crate::sockets::AMQP_BACKLOG)
                .map_err(ServeError::Bind)?;
            let bound = socket.local_addr().map_err(ServeError::Bind)?;
            (socket.into(), Endpoint::Tcp(bound), None)
        }
        Endpoint::TlsProxy { uid, path } | Endpoint::MutualTlsProxy { uid, path } => {
            if !path.is_absolute() || uid == u32::MAX {
                return Err(ServeError::Bind(Errno::INVAL.into()));
            }
            // Prevent other local users replacing the backend while it is down.
            // The supervisor must also keep all ancestors trusted.
            let parent = path
                .parent()
                .ok_or_else(|| ServeError::Bind(Errno::INVAL.into()))?;
            let metadata = parent.symlink_metadata().map_err(ServeError::Bind)?;
            if !metadata.is_dir() || metadata.mode() & 0o022 != 0 {
                return Err(ServeError::Bind(Errno::ACCESS.into()));
            }
            let socket = crate::sockets::unix(path).map_err(ServeError::Bind)?;
            (socket, listen, Some(uid))
        }
    })
}

#[allow(clippy::disallowed_types)] // Startup-only slices into preallocated pools.
fn split_buffers<'a>(
    budget: &mut usize,
    limits: &Limits,
    inputs: &'a mut [u8],
    channels: &'a mut [bool],
    states: &'a mut [Channel],
    sessions: &'a mut [amqp10::Session],
    links: &'a mut [Option<amqp10::Link>],
) -> Result<Vec<Buffers<'a>>, ServeError> {
    let width = usize::from(limits.max_channels_per_connection);
    let link_width = limits.max_links_per_session as usize;
    let state_width = width.max(link_width);
    let frame = limits.frame_max as usize;
    let session_width = usize::from(limits.max_sessions_per_connection);
    let mut buffers = reserve(budget, limits.max_connections as usize)?;
    buffers.extend(
        inputs
            .chunks_exact_mut(frame)
            .zip(channels.chunks_exact_mut(width))
            .zip(states.chunks_exact_mut(state_width))
            .zip(sessions.chunks_exact_mut(session_width))
            .zip(links.chunks_exact_mut(link_width))
            .map(|((((input, channels), states), sessions), links)| Buffers {
                permissions: Permissions::FULL,
                sessions,
                links,
                input,
                channels,
                states,
            }),
    );
    Ok(buffers)
}

// Bind the last listener before Landlock denies further binds. Both
// the password worker and HTTP worker inherit the calling thread's policy.
fn prepare_workers(
    ops: Option<Operations>,
    config: Option<Database<'_>>,
    notification: Option<&std::ffi::OsStr>,
    shutdown: &mut shutdown::Shutdown,
) -> Result<Option<std::net::TcpListener>, ServeError> {
    let Some(ops) = ops else { return Ok(None) };
    let http = ops
        .metrics
        .map(|addr| crate::sockets::tcp(addr, crate::sockets::HTTP_BACKLOG))
        .transpose()
        .map_err(ServeError::Observe)?;
    if ops.sandbox {
        shutdown.sink = Some(log::Sink::prepare());
        shutdown.landlock = Some(
            sandbox::restrict(config.map(|db| db.socket), notification)
                .map_err(ServeError::Sandbox)?,
        );
    }
    Ok(http)
}

fn run(
    listen: Endpoint<'_>,
    limits: &Limits,
    access: Login<'_>,
    config: Option<Database<'_>>,
    ops: Option<Operations>,
) -> Result<(), ServeError> {
    let mutual = matches!(listen, Endpoint::MutualTlsProxy { .. });
    let passwords = matches!(access, Login::Accounts(_)) && !mutual;
    let metrics = ops.and_then(|o| o.metrics);
    let (mut budget, plan) = memory_plan(limits, config.is_some(), passwords, metrics.is_some())?;
    let notification = ops.and_then(|_| std::env::var_os("NOTIFY_SOCKET"));
    let descriptors = descriptors::check(
        limits,
        config.is_some(),
        ops.is_some(),
        metrics.is_some(),
        notification.as_deref(),
    )?;
    let poll = epoll::create(epoll::CreateFlags::CLOEXEC).map_err(ServeError::Poll)?;
    let shutdown = &mut shutdown::Shutdown::new(&poll, ops.map(|o| o.delay_ms))?;
    let estimate = startup_bytes(limits, budget, config.is_some(), metrics.is_some())?;
    crate::cgroup::check(estimate)?;
    shutdown.notify = notification
        .as_deref()
        .map(notify::Notify::open)
        .transpose()
        .map_err(ServeError::Notify)?;
    let (listener, listen, proxy_uid) = bind(listen)?;
    enable_listener(&poll, &listener)?;
    let mut storage = memory::Storage::allocate(&mut budget, limits, config.is_some())?;
    let mut buffers = split_buffers(
        &mut budget,
        limits,
        &mut storage.inputs,
        &mut storage.channels,
        &mut storage.states,
        &mut storage.sessions,
        &mut storage.links,
    )?;
    let clock = Clock::start();
    let mut database = database_pool(&mut budget, &mut storage.db_buffers, access, config, limits)?;
    if shutdown.requested().map_err(ServeError::Poll)?
        || !connect_database(&mut database, &poll, &clock, shutdown)?
    {
        return Ok(());
    }
    let http = prepare_workers(ops, config, notification.as_deref(), shutdown)?;
    let worker = passwords.then(accounts::Worker::default);
    if passwords {
        budget = budget
            .checked_sub(crate::password::MEMORY_BYTES)
            .ok_or(ServeError::Pool(Errno::OVERFLOW))?;
    }
    let clients = &mut Connections {
        proxy_uid,
        mutual,
        forwarding: 0,
        worker: worker.as_ref(),
        review: accounts::Review::default(),
        source_hash: RandomState::new(),
        admission: Admission::new(limits.admission, &mut storage.buckets),
        limits: *limits,
        stats: Snapshot {
            capacity: u64::from(limits.max_connections),
            ..Snapshot::default()
        },
        last_ok: clock.nanos(),
        storage_at: 0,
        maintenance_at: 0,
        dispatch_at: 0,
        letter_at: 0,
        pressure_since: None,
        database_since: None,
        sample_database_at: 0,
        deferred: None,
        segment_cursor: 0,
        next_task: Maintenance::Segments,
        consumers: Consumers::new(
            &mut storage.consumers,
            &mut storage.credits,
            &mut storage.order,
        ),
        dynamic_seq: 0,
        owner: database.first().map_or(0, |slot| slot.instance),
        available: limits.max_unacked_total,
        database: &mut database,
        messages: Messages {
            slots: Slab::new(&mut storage.message_slots),
            data: &mut storage.message_data,
            width: limits.max_message_size as usize,
        },
        access,
        buffers: &mut buffers,
        poll,
        slots: Slab::new(&mut storage.slots),
        first: None,
        last: None,
    };
    accounts::Worker::serve(worker.as_ref(), &clock, || {
        observe::serve(budget, http, &clock, |address, shared| {
            let addresses = (listen, address, descriptors, estimate);
            event_loop(
                addresses, &listener, clients, &clock, shared, shutdown, &plan,
            )
        })
    })
}

fn enable_listener(poll: &OwnedFd, listener: &OwnedFd) -> Result<(), ServeError> {
    epoll::add(poll, listener, EventData::new_u64(LISTENER), EventFlags::IN)
        .map_err(ServeError::Poll)
}

fn next_deadline(
    clients: &Connections<'_>,
    shutdown: &shutdown::Shutdown,
    report_at: u64,
    resume: Option<u64>,
    now: u64,
) -> u64 {
    if shutdown.draining(now) {
        return now
            .saturating_add(10_000_000)
            .min(shutdown.deadline())
            .min(report_at);
    }
    clients
        .first
        .and_then(|key| clients.slots.get(key))
        .map_or(u64::MAX, |c| c.check_at)
        .min(clients.deferred.map_or(u64::MAX, |(_, until)| until))
        .min(clients.maintenance_at)
        .min(clients.dispatch_at)
        .min(clients.letter_at)
        .min(resume.unwrap_or(u64::MAX))
        .min(report_at)
        .min(clients.storage_at)
        .min(shutdown.deadline())
        .min(
            if clients.consumers.count() > 0 || matches!(clients.access, Login::Accounts(_)) {
                now.saturating_add(10_000_000)
            } else {
                u64::MAX
            },
        )
}

impl Connections<'_> {
    fn run_background(&mut self, now: u64) {
        self.expire(now);
        self.check_grants(now);
        if self.dispatch_at <= now {
            self.dispatch_at = self.background(now, Maintenance::RenewDispatch, self.owner);
        }
        self.maintain(now);
        self.forward_letter(now);
        if now >= self.storage_at {
            self.storage_at = self.background(
                now,
                Maintenance::Observe,
                i64::from(self.limits.max_queues) + 1,
            );
        }
        self.pump(now);
    }
}
fn event_loop(
    addresses: (Endpoint<'_>, Option<SocketAddr>, u64, u64),
    listener: &OwnedFd,
    clients: &mut Connections<'_>,
    clock: &Clock,
    shared: Option<&observe::Shared>,
    shutdown: &mut shutdown::Shutdown,
    plan: &impl core::fmt::Display,
) -> Result<(), ServeError> {
    if shutdown.requested().map_err(ServeError::Poll)? {
        return Ok(());
    }
    let mut report_at = shared.map_or(u64::MAX, |_| 0);
    if shared.is_none() {
        clients.storage_at = u64::MAX;
    }
    let mut events = [Event {
        flags: EventFlags::empty(),
        data: EventData::new_u64(0),
    }; BATCH];

    let mut resume = None;
    // Event loop. Level triggering requeues work after a budget is exhausted.
    loop {
        let now = clock.nanos();
        clients.stats.turns = clients.stats.turns.saturating_add(1);
        clients.sample_pressure(now);
        if let Some(writer) = &mut shutdown.writer {
            writer.sample(now, &mut clients.stats);
        }
        if now >= report_at
            && let Some(cache) = shared
        {
            cache.publish(clients, now, shutdown.closing())?;
            report_at = now.saturating_add(50_000_000);
        }
        // The listening announcement can trigger an immediate health probe.
        if clients.stats.turns == 1 {
            log::announce(addresses, clients.limits.max_connections, plan, shutdown)?;
            if let Some(service) = &mut shutdown.notify {
                service.ready(clock.nanos())?;
            }
            alloc_guard::mark_startup_complete();
        }
        shutdown.watchdog(now, clients, shared);
        clients.expire_queries(now);
        clients.resume_deferred(now);
        clients.passwords(now);
        if shutdown.draining(now) {
            if shutdown.drain(clients, listener, now, resume.is_some())? {
                return Ok(());
            }
        } else {
            clients.run_background(now);
        }
        if !shutdown.draining(now) && resume.is_some_and(|t| t <= now) {
            enable_listener(&clients.poll, listener)?;
            resume = None;
        }
        let deadline = next_deadline(clients, shutdown, report_at, resume, now).min(
            shutdown
                .notify
                .as_ref()
                .map_or(u64::MAX, notify::Notify::deadline),
        );
        let timeout = Duration::from_nanos(deadline.saturating_sub(now).min(1_000_000_000));
        let wait = Timespec::try_from(timeout).map_err(|_| ServeError::Poll(Errno::INVAL))?;
        let count = match epoll::wait(&clients.poll, &mut events[..], Some(&wait)) {
            Ok(n) => n,
            Err(Errno::INTR) => continue,
            Err(e) => return Err(ServeError::Poll(e)),
        };
        for event in events.iter().take(count) {
            let token = event.data.u64();
            if token == shutdown::TOKEN {
                shutdown.receive(clock.nanos(), &mut clients.stats)?;
                report_at = shared.map_or(u64::MAX, |_| 0);
                continue;
            }
            if token != LISTENER && token & database::MASK == database::MASK {
                let index = ((token >> 32) & 0xffff) as usize;
                if clients
                    .database
                    .get(index)
                    .is_some_and(|db| db.matches_token(token))
                {
                    clients.database_event(index, clock.nanos());
                }
                continue;
            }
            if token != LISTENER {
                let key = Handle::from_token(token);
                if !shutdown.draining(clock.nanos())
                    || clients
                        .slots
                        .get(key)
                        .is_some_and(|c| c.pending != 0 || c.heartbeat_left != 0)
                {
                    clients.ready(key, clock.nanos());
                }
                continue;
            }
            if shutdown.draining(clock.nanos()) {
                continue;
            }
            resume = clients.accept_batch(listener, clock)?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use amqp_sql_core::{admission::Bucket, pool::Slot};
    use std::{
        io::{Read, Write},
        net::TcpStream,
    };

    #[test]
    fn pressure_requires_consecutive_high_samples() {
        let mut since = None;
        assert!(!sustained(&mut since, 0, true));
        assert!(!sustained(&mut since, CHECK_NS - 1, false));
        assert!(!sustained(&mut since, CHECK_NS, true));
        assert!(!sustained(&mut since, CHECK_NS * 2 - 1, true));
        assert!(sustained(&mut since, CHECK_NS * 2, true));
        assert!(!sustained(&mut since, CHECK_NS * 2 + 1, false));
    }

    #[test]
    fn dead_letter_delays_distinguish_missing_routes_from_database_errors() {
        assert_eq!(letter_delay(0, false, None), 25_000_000);
        for id in [1, i64::MAX] {
            assert_eq!(letter_delay(id, true, None), 0);
            assert_eq!(letter_delay(id, false, None), 5_000_000);
            assert_eq!(letter_delay(id, false, Some(404)), 5_000_000);
            assert_eq!(letter_delay(id, false, Some(506)), CHECK_NS);
            assert_eq!(letter_delay(id, true, Some(506)), CHECK_NS);
        }
    }

    #[test]
    fn rejection_hint_preserves_active_worker_and_earliest_deadline() {
        assert_eq!(after_rejection(u64::MAX, 42), u64::MAX);
        assert_eq!(after_rejection(10, 42), 10);
        let first = after_rejection(100_000_000, 42);
        assert_eq!(first, 1_000_042);
        assert_eq!(after_rejection(first, 77), first);
        assert_eq!(after_rejection(u64::MAX - 1, u64::MAX - 2), u64::MAX - 1);
    }

    fn connect(
        listener: &TcpListener,
        clients: &mut Connections<'_>,
        now: u64,
    ) -> std::io::Result<TcpStream> {
        let client = TcpStream::connect_timeout(&listener.local_addr()?, Duration::from_secs(1))?;
        client.set_read_timeout(Some(Duration::from_secs(1)))?;
        client.set_write_timeout(Some(Duration::from_secs(1)))?;
        let (fd, peer) =
            net::acceptfrom_with(listener, SocketFlags::NONBLOCK | SocketFlags::CLOEXEC)?;
        clients.register(fd, peer, now);
        Ok(client)
    }

    #[allow(clippy::large_stack_arrays)] // Two fixed client buffers in this test fixture.
    fn with_clients(
        test: impl FnOnce(&TcpListener, &mut Connections<'_>) -> std::io::Result<()>,
    ) -> std::io::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let mut slots = [Slot::EMPTY, Slot::EMPTY];
        let mut buckets = [Bucket::default()];
        let mut clients = Connections {
            proxy_uid: None,
            mutual: false,
            forwarding: 0,
            worker: None,
            review: accounts::Review::default(),
            source_hash: RandomState::new(),
            admission: Admission::new(Limits::DEFAULT.admission, &mut buckets),
            limits: Limits::DEFAULT,
            stats: Snapshot::default(),
            storage_at: 0,
            last_ok: 0,
            maintenance_at: 0,
            dispatch_at: 0,
            letter_at: 0,
            pressure_since: None,
            database_since: None,
            sample_database_at: 0,
            deferred: None,
            segment_cursor: 0,
            next_task: Maintenance::Segments,
            consumers: Consumers::new(&mut [], &mut [], &mut []),
            dynamic_seq: 0,
            owner: 0,
            available: 0,
            database: &mut [],
            messages: Messages {
                slots: Slab::new(&mut []),
                data: &mut [],
                width: 1,
            },
            access: Login::LoopbackTest,
            buffers: &mut [
                Buffers {
                    permissions: Permissions::FULL,
                    sessions: &mut [amqp10::Session::default(); 2],
                    links: &mut [const { None }; 2],
                    input: &mut [0; 4096],
                    channels: &mut [false; 2],
                    states: &mut [Channel::default(), Channel::default()],
                },
                Buffers {
                    permissions: Permissions::FULL,
                    sessions: &mut [amqp10::Session::default(); 2],
                    links: &mut [const { None }; 2],
                    input: &mut [0; 4096],
                    channels: &mut [false; 2],
                    states: &mut [Channel::default(), Channel::default()],
                },
            ],
            poll: epoll::create(epoll::CreateFlags::CLOEXEC)?,
            slots: Slab::new(&mut slots),
            first: None,
            last: None,
        };
        test(&listener, &mut clients)
    }

    #[test]
    fn d2_l5_o5_deadline_shedding_and_stale_events() -> std::io::Result<()> {
        with_clients(|listener, clients| {
            let mut slow = connect(listener, clients, 0)?;
            let first = clients.first.ok_or(Errno::NOENT)?;
            slow.write_all(b"A")?;
            clients.ready(first, 1);
            let mut fast = connect(listener, clients, 2)?;
            let second = clients.last.ok_or(Errno::NOENT)?;
            let mut excess = connect(listener, clients, 3)?;
            let mut bytes = [0; 8];
            assert_eq!(excess.read(&mut bytes)?, 0);
            fast.write_all(b"GET / HT")?;
            clients.ready(second, 4);
            clients.ready(second, 5);
            fast.read_exact(&mut bytes)?;
            assert_eq!(bytes, amqp_sql_protocol::AMQP_0_9_1);
            let mut replacement = connect(listener, clients, 6)?;
            let third = clients.last.ok_or(Errno::NOENT)?;
            assert_eq!(third.index(), second.index());
            assert_ne!(third, second);
            clients.ready(Handle::from_token(second.token()), u64::MAX);
            assert_eq!(clients.slots.len(), 2);
            clients.expire(HEADER_NS);
            assert_eq!(slow.read(&mut bytes)?, 0);
            assert_eq!(clients.first, Some(third));
            clients.expire(HEADER_NS + CHECK_NS);
            assert_eq!(replacement.read(&mut bytes)?, 0);
            assert!(clients.slots.is_empty());
            assert_eq!((clients.first, clients.last), (None, None));
            assert_eq!(clients.admission.active(), 0);
            check_deferred_credentials(listener, clients)
        })
    }

    #[test]
    fn heartbeat_short_write_preserves_reply_and_deadline() -> std::io::Result<()> {
        with_clients(|listener, clients| {
            let mut socket = connect(listener, clients, 0)?;
            let key = clients.first.ok_or(Errno::NOENT)?;
            for transport in [false, true] {
                let mut out = [0; 512];
                let c = clients.slots.get_mut(key).ok_or(Errno::NOENT)?;
                let expected = if transport {
                    c.session = None;
                    c.transport = Some(
                        amqp10::Connection::start(4096, 2, 2, &mut out)
                            .map_err(|_| Errno::PROTO)?
                            .0,
                    );
                    amqp10::HEARTBEAT
                } else {
                    c.session = Some(
                        Session::start(
                            Tune {
                                channels: 2,
                                frame_max: 4096,
                                heartbeat: 1,
                            },
                            &mut out,
                        )
                        .map_err(|_| Errno::PROTO)?
                        .0,
                    );
                    [8, 0, 0, 0, 0, 0, 0, 0xce]
                };
                for remaining in 1u8..=8 {
                    let c = clients.slots.get_mut(key).ok_or(Errno::NOENT)?;
                    c.deadline = u64::MAX;
                    c.heartbeat_ns = 1_000_000_000;
                    c.heartbeat_left = remaining;
                    c.write_deadline = 100;
                    c.waiting = true;
                    c.interest(&clients.poll, key, EventFlags::empty())?;
                    assert!(c.expired(100));
                    // A commit arrives between two socket writes.
                    c.waiting = false;
                    *c.output.first_chunk_mut::<4>().ok_or(Errno::INVAL)? = *b"done";
                    c.queue(&clients.poll, key, 1, 4)?;
                    assert_eq!(c.write_deadline, 100);
                    clients.ready(key, 2);
                    let c = clients.slots.get(key).ok_or(Errno::NOENT)?;
                    assert_eq!((c.heartbeat_left, c.sent, c.pending), (0, 0, 4));
                    assert_eq!(c.next_heartbeat, 500_000_002);
                    clients.ready(key, 3);
                    let mut received = [0; 12];
                    let prefix = 8 - usize::from(remaining);
                    socket.read_exact(received.get_mut(prefix..).ok_or(Errno::INVAL)?)?;
                    assert_eq!(received.get(prefix..8), expected.get(prefix..));
                    assert_eq!(received.get(8..), Some(b"done".as_slice()));
                }
            }
            Ok(())
        })
    }

    fn check_deferred_credentials(
        listener: &TcpListener,
        clients: &mut Connections<'_>,
    ) -> std::io::Result<()> {
        use amqp_sql_protocol::{AMQP_0_9_1, AMQP_1_0_SASL};
        let init =
            b"\0\0\0\x23\x02\x01\0\0\0\x53\x41\xc0\x16\x02\xa3\x05PLAIN\xa0\x0c\0guest\0guest";
        let partial = b"\x01\0\0\0\0\0\x40\0\x0a\0\x0bsecret";
        for (now, header, data) in [
            (2 * HEADER_NS, AMQP_0_9_1, partial.as_slice()),
            (4 * HEADER_NS, AMQP_1_0_SASL, init.as_slice()),
        ] {
            let mut socket = connect(listener, clients, now)?;
            let key = clients.first.ok_or(Errno::NOENT)?;
            let permit = clients
                .slots
                .get(key)
                .and_then(|c| c.permit.as_ref())
                .ok_or(Errno::NOENT)?;
            for _ in 0..8 {
                assert_eq!(
                    clients.admission.attempt(permit, now),
                    Some(Decision::Allow)
                );
            }
            socket.write_all(&header)?;
            clients.ready(key, now);
            clients.ready(key, now);
            socket.write_all(data)?;
            clients.ready(key, now + 1);
            clients.ready(key, now + 2);
            let c = clients.slots.get(key).ok_or(Errno::NOENT)?;
            assert_eq!(c.used, data.len());
            assert_eq!(c.deadline, now + HEADER_NS);
            assert_eq!(c.delay_until > now, header == AMQP_1_0_SASL);
            clients.expire(now + HEADER_NS);
            assert_eq!(clients.admission.active(), 0);
            let buf = clients
                .buffers
                .get(key.index() as usize)
                .ok_or(Errno::NOENT)?;
            assert!(
                buf.input
                    .get(..data.len())
                    .is_some_and(|b| b.iter().all(|v| *v == 0))
            );
        }
        Ok(())
    }

    fn partial_sender(
        buffers: &mut Buffers<'_>,
        messages: &mut Messages<'_>,
    ) -> Result<amqp10::Connection, amqp10::Error> {
        let mut out = [0; 800];
        let (mut transport, _) = amqp10::Connection::start(4096, 2, 2, &mut out)?;
        let init =
            b"\0\0\0\x23\x02\x01\0\0\0\x53\x41\xc0\x16\x02\xa3\x05PLAIN\xa0\x0c\0guest\0guest";
        let open = b"\0\0\0\x11\x02\0\0\0\0\x53\x10\xc0\x04\x01\xa1\x01x";
        let begin = b"\0\0\0\x12\x02\0\0\0\0\x53\x11\xc0\x05\x04\x40\x43\x43\x43";
        for frame in [&init[..], &amqp_sql_protocol::AMQP_1_0, open, begin] {
            transport.receive(frame, &Login::LoopbackTest, buffers.sessions, &mut out)?;
        }
        let attach=b"\0\0\0\x2d\x02\0\0\0\0\x53\x12\xc0\x20\x0a\xa1\x01L\x43\x42\x40\x40\x40\0\x53\x29\xc0\x0f\x01\xa1\x0c/queues/work\x40\x40\x43";
        transport.link(attach, buffers.sessions, buffers.links, messages, &mut out)?;
        let link = buffers
            .links
            .first_mut()
            .and_then(Option::as_mut)
            .ok_or(amqp10::Error::Sequence)?;
        link.attached(buffers.sessions, Some(91), &mut out)?;
        let first =
            b"\0\0\0\x18\x02\0\0\0\0\x53\x14\xc0\x09\x06\x43\x43\xa0\x01t\x43\x40\x41\0\x53";
        transport.link(first, buffers.sessions, buffers.links, messages, &mut out)?;
        for link in buffers.links.iter_mut().flatten() {
            link.arm(0);
        }
        Ok(transport)
    }

    #[test]
    #[allow(clippy::large_stack_arrays)] // Fixed client buffers for the test fixture.
    fn fragmented_publish_timeout_and_disconnect_reuse_one_slot() -> std::io::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let mut connection_slots = [Slot::EMPTY];
        let mut payload_slots = [Slot::EMPTY];
        let mut buckets = [Bucket::default()];
        let mut clients = Connections {
            proxy_uid: None,
            mutual: false,
            forwarding: 0,
            worker: None,
            review: accounts::Review::default(),
            source_hash: RandomState::new(),
            admission: Admission::new(Limits::DEFAULT.admission, &mut buckets),
            limits: Limits::DEFAULT,
            stats: Snapshot::default(),
            storage_at: 0,
            last_ok: 0,
            maintenance_at: 0,
            dispatch_at: 0,
            letter_at: 0,
            pressure_since: None,
            database_since: None,
            sample_database_at: 0,
            deferred: None,
            segment_cursor: 0,
            next_task: Maintenance::Segments,
            consumers: Consumers::new(&mut [], &mut [], &mut []),
            dynamic_seq: 0,
            owner: 0,
            available: 0,
            database: &mut [],
            messages: Messages {
                slots: Slab::new(&mut payload_slots),
                data: &mut [0; 64],
                width: 64,
            },
            access: Login::LoopbackTest,
            buffers: &mut [Buffers {
                permissions: Permissions::FULL,
                sessions: &mut [amqp10::Session::default(); 2],
                links: &mut [const { None }; 2],
                input: &mut [0; 4096],
                channels: &mut [false; 2],
                states: &mut [Channel::default(), Channel::default()],
            }],
            poll: epoll::create(epoll::CreateFlags::CLOEXEC)?,
            slots: Slab::new(&mut connection_slots),
            first: None,
            last: None,
        };
        for timeout in [false, true] {
            let mut socket = connect(&listener, &mut clients, 0)?;
            let key = clients.first.ok_or(Errno::NOENT)?;
            let c = clients.slots.get_mut(key).ok_or(Errno::NOENT)?;
            let buffers = clients.buffers.first_mut().ok_or(Errno::NOENT)?;
            c.transport =
                Some(partial_sender(buffers, &mut clients.messages).map_err(|_| Errno::PROTO)?);
            c.deadline = 60_000_000_000;
            assert_eq!(clients.messages.slots.len(), 1);
            if timeout {
                clients.expire(30_000_000_000);
                assert!(clients.messages.slots.is_empty());
                assert_eq!(clients.slots.len(), 1);
                clients.ready(key, 30_000_000_001);
                let mut header = [0; 11];
                socket.read_exact(&mut header)?;
                assert_eq!(header.last(), Some(&0x16));
                clients.expire(40_000_000_000);
            } else {
                drop(socket);
                clients.ready(key, 1);
            }
            assert!(clients.messages.slots.is_empty());
            assert!(clients.slots.is_empty());
        }
        Ok(())
    }
}
