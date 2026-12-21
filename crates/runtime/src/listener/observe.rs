//! Dedicated bounded HTTP worker. Only fixed-size snapshots cross threads.
use super::{Clock, Connections, ServeError, alloc_guard, configure};
use amqp_sql_protocol::observe::{self, MAX_REPLY, Snapshot};
use core::{
    net::SocketAddr,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    time::Duration,
};
use rustix::{
    event::{
        Timespec,
        epoll::{self, Event, EventData, EventFlags},
    },
    fd::OwnedFd,
    io::Errno,
    net::{self, RecvFlags, SendFlags, SocketFlags},
};
use std::{net::TcpListener, sync::Mutex, thread};

pub(super) fn record(stats: &mut Snapshot, elapsed: u64) {
    if let Some((_, bucket)) = super::BOUNDS_NS
        .iter()
        .zip(&mut stats.duration)
        .find(|(bound, _)| elapsed <= **bound)
    {
        *bucket = bucket.saturating_add(1);
    }
    stats.sum_ns = stats.sum_ns.saturating_add(elapsed);
}

pub(super) const SIZE: usize = 16;
pub(super) const DESCRIPTORS: u64 = SIZE as u64 + 2; // HTTP listener and epoll
pub(super) const MEMORY_BYTES: usize = SIZE * size_of::<Client>();
const LIMIT: u64 = 2_000_000_000;
const LISTEN: u64 = u64::MAX;

#[derive(Default)]
pub(super) struct Shared {
    turns: AtomicU64,
    latest: Mutex<(u64, Snapshot)>,
    stop: AtomicBool,
    failed: AtomicBool,
}

impl Shared {
    pub fn turns(&self) -> u64 {
        self.turns.load(Ordering::Acquire)
    }

    pub fn publish(
        &self,
        c: &mut Connections<'_>,
        now: u64,
        closing: bool,
    ) -> Result<(), ServeError> {
        if self.failed.load(Ordering::Acquire) {
            return Err(ServeError::Poll(Errno::IO));
        }
        let Ok(mut data) = self.latest.try_lock() else {
            return Ok(());
        };
        let handshakes = c.handshakes();
        let s = &mut c.stats;
        s.handshakes = u64::from(handshakes);
        s.connections = u64::from(c.slots.len());
        s.buffers = u64::from(c.messages.slots.len());
        s.consumers = c.consumers.count() as u64;
        s.unacked = u64::from(c.limits.max_unacked_total - c.available);
        s.online = c.database.iter().filter(|db| db.online()).count() as u64;
        s.idle = c.database.iter().filter(|db| db.idle()).count() as u64;
        s.allocations = alloc_guard::post_startup_allocations();
        s.ready = !closing
            && s.online > 0
            && now.saturating_sub(c.last_ok) < 7_000_000_000
            && handshakes < c.limits.admission.concurrent
            && s.connections < s.capacity
            && s.buffers < u64::from(c.limits.message_buffers)
            && c.available > 0;
        *data = (now, *s);
        Ok(())
    }
}

pub(super) fn serve(
    mut budget: usize,
    listener: Option<TcpListener>,
    clock: &Clock,
    start: impl FnOnce(Option<SocketAddr>, Option<&Shared>) -> Result<(), ServeError>,
) -> Result<(), ServeError> {
    let Some(listener) = listener else {
        assert_eq!(budget, 0);
        return start(None, None);
    };
    let address = listener.local_addr().map_err(ServeError::Observe)?;
    let poll = epoll::create(epoll::CreateFlags::CLOEXEC).map_err(ServeError::Poll)?;
    epoll::add(&poll, &listener, EventData::new_u64(LISTEN), EventFlags::IN)
        .map_err(ServeError::Poll)?;
    let mut slots = super::pool(&mut budget, SIZE, 1, Client::empty)?;
    assert_eq!(budget, 0);
    let shared = Shared::default();
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    thread::scope(|scope| {
        thread::Builder::new()
            .spawn_scoped(scope, || {
                if tx.send(()).is_err()
                    || run(&listener, &poll, clock, &shared, &mut slots).is_err()
                {
                    shared.failed.store(true, Ordering::Release);
                }
            })
            .map_err(ServeError::Observe)?;
        let result = rx
            .recv_timeout(Duration::from_secs(3))
            .map_err(|_| ServeError::Poll(Errno::TIMEDOUT))
            .and_then(|()| start(Some(address), Some(&shared)));
        shared.stop.store(true, Ordering::Release);
        result
    })
}

struct Client {
    fd: Option<OwnedFd>,
    buf: [u8; MAX_REPLY],
    generation: u64,
    deadline: u64,
    pos: usize,
    total: usize,
}
impl Client {
    const fn empty() -> Self {
        Self {
            fd: None,
            buf: [0; MAX_REPLY],
            generation: 0,
            deadline: 0,
            pos: 0,
            total: 0,
        }
    }
    fn close(&mut self, poll: &OwnedFd) {
        if let Some(fd) = self.fd.take()
            && epoll::delete(poll, &fd).is_err()
        {
            // Last owner, so close also removes the registration.
            drop(fd);
        }
    }

    fn step(
        &mut self,
        poll: &OwnedFd,
        token: EventData,
        now: u64,
        s: &Snapshot,
    ) -> Result<bool, Errno> {
        let fd = self.fd.as_ref().ok_or(Errno::BADF)?;
        if self.total == 0 {
            let (n, _) = net::recv(
                fd,
                self.buf
                    .get_mut(self.pos..observe::MAX_REQUEST)
                    .ok_or(Errno::INVAL)?,
                RecvFlags::empty(),
            )?;
            if n == 0 {
                return Ok(false);
            }
            let previous = self.pos;
            self.pos += n;
            if let Some(req) =
                observe::request(self.buf.get(..self.pos).ok_or(Errno::INVAL)?, previous)
            {
                self.total = observe::reply(req, s, &mut self.buf).map_err(|_| Errno::OVERFLOW)?;
                self.pos = 0;
                self.deadline = now.saturating_add(LIMIT);
                epoll::modify(poll, fd, token, EventFlags::OUT)?;
            }
            return Ok(true);
        }
        let bytes = self
            .buf
            .get(self.pos..self.total.min(self.pos + 2048))
            .ok_or(Errno::INVAL)?;
        let n = net::send(fd, bytes, SendFlags::NOSIGNAL)?;
        self.pos += n;
        Ok(n != 0 && self.pos < self.total)
    }
}

fn run(
    listener: &TcpListener,
    poll: &OwnedFd,
    clock: &Clock,
    shared: &Shared,
    slots: &mut [Client],
) -> Result<(), Errno> {
    let mut events = [Event {
        flags: EventFlags::empty(),
        data: EventData::new_u64(0),
    }; SIZE + 1];
    let timeout = Timespec {
        tv_sec: 0,
        tv_nsec: 25_000_000,
    };
    let mut cache = (0, Snapshot::default());
    let mut resume = None;
    while !shared.stop.load(Ordering::Acquire) {
        let n = match epoll::wait(poll, &mut events[..], Some(&timeout)) {
            Ok(n) => n,
            Err(Errno::INTR) => continue,
            Err(e) => return Err(e),
        };
        let now = clock.nanos();
        if resume.is_some_and(|due| now >= due) {
            epoll::add(poll, listener, EventData::new_u64(LISTEN), EventFlags::IN)?;
            resume = None;
        }
        if let Ok(data) = shared.latest.try_lock() {
            cache = *data;
        }
        let (last, mut s) = cache;
        s.live = s.turns != 0 && now.saturating_sub(last) < 3_000_000_000;
        s.ready &= s.live;
        for c in slots.iter_mut().filter(|c| c.deadline <= now) {
            c.close(poll);
        }
        let mut accept = false;
        for event in events.iter().take(n) {
            if event.data.u64() == LISTEN {
                accept = true;
                continue;
            }
            let c = slots
                .get_mut(usize::try_from(event.data.u64() & 0xff).map_err(|_| Errno::INVAL)?)
                .ok_or(Errno::INVAL)?;
            if c.generation != event.data.u64() >> 8 {
                continue;
            }
            match c.step(poll, event.data, now, &s) {
                Ok(true) | Err(Errno::AGAIN | Errno::INTR) => {}
                Ok(false) | Err(_) => c.close(poll),
            }
        }
        // A single writer. Even at one turn/ns saturation takes over 580 years.
        shared.turns.store(
            shared.turns.load(Ordering::Relaxed).saturating_add(1),
            Ordering::Release,
        );
        // Reuse a slot only after consuming all events for its old fd.
        if accept {
            for _ in 0..SIZE {
                let fd = match net::accept_with(
                    listener,
                    SocketFlags::NONBLOCK | SocketFlags::CLOEXEC,
                ) {
                    Ok(fd) => fd,
                    Err(Errno::INTR | Errno::AGAIN) => break,
                    Err(Errno::MFILE | Errno::NFILE | Errno::NOMEM | Errno::NOBUFS) => {
                        // Leave registered HTTP clients runnable during descriptor pressure.
                        epoll::delete(poll, listener)?;
                        resume = Some(now.saturating_add(super::BACKOFF_NS));
                        break;
                    }
                    Err(_) => continue,
                };
                let Some((i, c)) = slots
                    .iter_mut()
                    .enumerate()
                    .find(|(_, c)| c.fd.is_none() && c.generation < u64::MAX >> 8)
                else {
                    continue;
                };
                let Some(generation) = c.generation.checked_add(1) else {
                    continue;
                };
                let token = EventData::new_u64((generation << 8) | i as u64);
                if configure(&fd).is_err() || epoll::add(poll, &fd, token, EventFlags::IN).is_err()
                {
                    continue;
                }
                c.generation = generation;
                c.pos = 0;
                c.total = 0;
                c.deadline = now.saturating_add(LIMIT);
                c.fd = Some(fd);
            }
        }
    }
    for c in slots {
        c.close(poll);
    }
    Ok(())
}
