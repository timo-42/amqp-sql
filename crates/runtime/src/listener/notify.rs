//! Optional systemd notifications for process-managed listeners.
mod schedule;
use super::ServeError;
use amqp_sql_protocol::observe::Snapshot;
use rustix::{
    fd::OwnedFd,
    io::Errno,
    net::{self, AddressFamily, SendFlags, SocketAddrUnix, SocketFlags, SocketType},
};
use std::os::unix::ffi::OsStrExt;

pub(super) struct Notify {
    socket: OwnedFd,
    address: SocketAddrUnix,
    schedule: schedule::Schedule,
    interval: u64,
}

impl Notify {
    // Environment and addresses are read once before starting workers.
    pub fn open(path: &std::ffi::OsStr) -> Result<Self, Errno> {
        let address = match path.as_bytes() {
            [b'@', name @ ..] if !name.is_empty() => SocketAddrUnix::new_abstract_name(name)?,
            [b'/', ..] => SocketAddrUnix::new(path)?,
            _ => return Err(Errno::INVAL),
        };
        let usec = std::env::var_os("WATCHDOG_USEC");
        let pid = std::env::var_os("WATCHDOG_PID");
        let interval = schedule::interval(
            usec.as_deref().map(OsStrExt::as_bytes),
            pid.as_deref().map(OsStrExt::as_bytes),
            std::process::id(),
        )
        .ok_or(Errno::INVAL)?;
        let socket = net::socket_with(
            AddressFamily::UNIX,
            SocketType::DGRAM,
            SocketFlags::NONBLOCK | SocketFlags::CLOEXEC,
            None,
        )?;
        crate::sockets::cap(&socket)?;
        Ok(Self {
            socket,
            address,
            interval,
            schedule: schedule::Schedule::default(),
        })
    }

    fn send(&self, bytes: &[u8]) -> Result<(), Errno> {
        let n = net::sendto(&self.socket, bytes, SendFlags::NOSIGNAL, &self.address)?;
        if n == bytes.len() {
            Ok(())
        } else {
            Err(Errno::IO)
        }
    }

    pub fn ready(&mut self, now: u64) -> Result<(), ServeError> {
        self.send(b"READY=1").map_err(ServeError::Notify)?;
        self.schedule.start(now, self.interval);
        Ok(())
    }

    pub fn deadline(&self) -> u64 {
        self.schedule.due
    }

    fn report(&self, bytes: &[u8], stats: &mut Snapshot) {
        if self.send(bytes).is_err() {
            stats.notify_errors = stats.notify_errors.saturating_add(1);
        }
    }

    pub fn stopping(&self, stats: &mut Snapshot) {
        self.report(b"STOPPING=1", stats);
    }

    pub fn tick(
        &mut self,
        now: u64,
        stats: &mut Snapshot,
        http: Option<u64>,
        password: Option<u64>,
    ) {
        if self
            .schedule
            .poll(now, self.interval, [Some(stats.turns), http, password])
        {
            self.report(b"WATCHDOG=1", stats);
        }
    }
}
