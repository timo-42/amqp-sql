//! CLI signals are blocked before spawning workers and consumed via epoll.
use super::{BATCH, Connections, Phase, ServeError, amqp10};
use nix::sys::{
    signal::{SigSet, SigmaskHow, Signal},
    signalfd::{SfdFlags, SignalFd},
};
use rustix::{
    event::epoll::{self, EventData, EventFlags},
    fd::OwnedFd,
    io::Errno,
    net::{self, SocketFlags},
};

// Index 65535 is outside even the largest u16-sized database pool.
pub(super) const TOKEN: u64 = 0xffff_ffff_ffff;
pub(super) struct Shutdown {
    pub sink: Option<super::log::Sink>,
    pub writer: Option<super::log::Writer>,
    pub landlock: Option<landlock::LandlockStatus>,
    pub notify: Option<super::notify::Notify>,
    fd: Option<SignalFd>,
    previous: Option<SigSet>,
    delay: u64,
    at: u64,
    started: bool,
}
fn error(e: nix::errno::Errno) -> ServeError {
    ServeError::Poll(Errno::from_raw_os_error(e as i32))
}
impl Drop for Shutdown {
    fn drop(&mut self) {
        if let Some(previous) = &self.previous
            && previous.thread_set_mask().is_err()
        {
            std::process::abort();
        }
    }
}

impl Shutdown {
    pub fn new(poll: &OwnedFd, ms: Option<u32>) -> Result<Self, ServeError> {
        let mut state = Self {
            sink: None,
            writer: None,
            landlock: None,
            notify: None,
            fd: None,
            previous: None,
            delay: u64::from(ms.unwrap_or(0)) * 1_000_000,
            at: u64::MAX,
            started: false,
        };
        if ms.is_some() {
            let mut mask = SigSet::empty();
            mask.add(Signal::SIGINT);
            mask.add(Signal::SIGTERM);
            mask.add(Signal::SIGHUP);
            state.previous = Some(
                mask.thread_swap_mask(SigmaskHow::SIG_BLOCK)
                    .map_err(error)?,
            );
            let fd = SignalFd::with_flags(&mask, SfdFlags::SFD_NONBLOCK | SfdFlags::SFD_CLOEXEC)
                .map_err(error)?;
            epoll::add(poll, &fd, EventData::new_u64(TOKEN), EventFlags::IN)
                .map_err(ServeError::Poll)?;
            state.fd = Some(fd);
        }
        Ok(state)
    }
    pub fn requested(&self) -> Result<bool, Errno> {
        let Some(fd) = &self.fd else { return Ok(false) };
        let mut stop = false;
        // The three standard signals coalesce. Bound work under repeated
        // delivery. SIGHUP does not terminate links (TLS reloads at the proxy).
        for _ in 0..3 {
            let Some(info) = fd
                .read_signal()
                .map_err(|e| Errno::from_raw_os_error(e as i32))?
            else {
                break;
            };
            stop |= info.ssi_signo != Signal::SIGHUP as u32;
        }
        Ok(stop)
    }

    pub fn watchdog(
        &mut self,
        now: u64,
        clients: &mut Connections<'_>,
        shared: Option<&super::observe::Shared>,
    ) {
        if let Some(service) = &mut self.notify
            && now >= service.deadline()
        {
            service.tick(
                now,
                &mut clients.stats,
                shared.map(super::observe::Shared::turns),
                clients.worker.map(super::accounts::Worker::turns),
            );
        }
    }

    pub fn receive(&mut self, now: u64, stats: &mut super::Snapshot) -> Result<(), ServeError> {
        if self.requested().map_err(ServeError::Poll)? && !self.closing() {
            self.at = now.saturating_add(self.delay);
            if let Some(writer) = &self.writer {
                writer.stopping();
            }
            if let Some(service) = &self.notify {
                service.stopping(stats);
            }
        }
        Ok(())
    }
    pub fn closing(&self) -> bool {
        self.at != u64::MAX
    }
    pub fn draining(&self, now: u64) -> bool {
        now >= self.at
    }
    pub fn deadline(&self) -> u64 {
        if self.started {
            self.at.saturating_add(8_000_000_000)
        } else {
            self.at
        }
    }
    pub fn drain(
        &mut self,
        c: &mut Connections<'_>,
        listener: &OwnedFd,
        now: u64,
        paused: bool,
    ) -> Result<bool, ServeError> {
        if !self.started {
            self.started = true;
            if !paused {
                epoll::delete(&c.poll, listener).map_err(ServeError::Poll)?;
            }
            for _ in 0..BATCH {
                let Ok((fd, peer)) =
                    net::acceptfrom_with(listener, SocketFlags::NONBLOCK | SocketFlags::CLOEXEC)
                else {
                    break;
                };
                c.register(fd, peer, now);
            }
        }
        if now >= self.deadline() {
            return Ok(true);
        }
        let mut next = c.first;
        for _ in 0..c.slots.len() {
            let Some(key) = next else { break };
            let Some(client) = c.slots.get_mut(key) else {
                std::process::abort()
            };
            next = client.next;
            if client.waiting || client.pending != 0 || client.returning.is_some() {
                continue;
            }
            if !client.force_close(&c.poll, key, now) {
                c.close(key, now);
            }
        }
        Ok(c.slots.is_empty() && c.database.iter().all(|slot| slot.job.is_none()))
    }
}

impl super::Connection {
    pub(super) fn force_close(&mut self, poll: &OwnedFd, key: super::Handle, now: u64) -> bool {
        self.large = false;
        let len = if let Some(t) = self
            .transport
            .as_mut()
            .filter(|t| t.phase() == amqp10::Phase::Ready)
        {
            t.shutdown(&mut self.output).ok()
        } else if let Some(s) = self.session.as_mut().filter(|s| s.phase() == Phase::Ready) {
            s.shutdown(&mut self.output).ok()
        } else {
            None
        };
        len.is_some_and(|n| self.queue(poll, key, now, n).is_ok())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_restores_signal_mask_on_return() -> Result<(), ServeError> {
        let before = SigSet::thread_get_mask().map_err(error)?;
        let poll = epoll::create(epoll::CreateFlags::CLOEXEC).map_err(ServeError::Poll)?;
        for delay in [None, Some(0), Some(250)] {
            let handler = Shutdown::new(&poll, delay)?;
            let during = SigSet::thread_get_mask().map_err(error)?;
            for signal in [Signal::SIGTERM, Signal::SIGINT, Signal::SIGHUP] {
                assert_eq!(
                    during.contains(signal),
                    delay.is_some() || before.contains(signal)
                );
            }
            drop(handler);
            assert_eq!(SigSet::thread_get_mask().map_err(error)?, before);
        }
        Ok(())
    }
}
