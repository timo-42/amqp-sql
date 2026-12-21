//! One process-owned writer for the standalone CLI. The serving loop never
//! waits for a log lock, file, pipe, socket or sleeping worker.
mod ring;
use super::{Endpoint, ServeError, Snapshot};
use core::{
    net::SocketAddr,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    time::Duration,
};
use ring::{Notice, Ring};
use rustix::{
    fs::{self, FileType, Mode, OFlags},
    net::{self, SendFlags},
    stdio::stderr,
};
use std::{
    io::{self, Write},
    sync::{Mutex, TryLockError},
    thread,
};

const STARTUP: usize = 2048;
static QUEUE: Mutex<Ring> = Mutex::new(Ring::new());
static STOP: AtomicBool = AtomicBool::new(false);
static DROPPED: AtomicU64 = AtomicU64::new(0);

fn dropped() {
    // At most four runtime notices/s plus startup and shutdown. Even
    // counting both producer and sink errors takes over 70 billion years.
    DROPPED.fetch_add(1, Ordering::Relaxed);
}

#[derive(Clone, Copy)]
pub(super) enum Sink {
    Output,
    Pipe,
    Socket,
    Closed,
}

impl Sink {
    fn detect() -> Self {
        let Ok(stat) = fs::fstat(stderr()) else {
            return Self::Closed;
        };
        match FileType::from_raw_mode(stat.st_mode) {
            FileType::Socket => Self::Socket,
            FileType::Fifo
                if fs::fcntl_getfl(stderr())
                    .is_ok_and(|flags| flags.contains(OFlags::NONBLOCK)) =>
            {
                Self::Output
            }
            FileType::Fifo => Self::Pipe,
            _ => Self::Output,
        }
    }

    fn pipe() -> rustix::io::Result<rustix::fd::OwnedFd> {
        // A fresh open file description avoids changing O_NONBLOCK on
        // the launcher's copy.
        let flags = OFlags::WRONLY | OFlags::CLOEXEC | OFlags::NONBLOCK;
        fs::open("/proc/self/fd/2", flags, Mode::empty())
    }

    pub fn prepare() -> Self {
        match Self::detect() {
            // Replace only the CLI's descriptor before Landlock and keep
            // the steady-state descriptor budget unchanged.
            Self::Pipe => match Self::pipe().and_then(rustix::stdio::dup2_stderr) {
                Ok(()) => Self::Output,
                Err(_) => Self::Closed,
            },
            other => other,
        }
    }

    fn send(self, line: &[u8]) {
        let result = match self {
            Self::Socket => net::send(stderr(), line, SendFlags::DONTWAIT | SendFlags::NOSIGNAL),
            Self::Output => rustix::io::write(stderr(), line),
            Self::Pipe => Self::pipe().and_then(|fd| rustix::io::write(fd, line)),
            Self::Closed => Err(rustix::io::Errno::PIPE),
        };
        if result != Ok(line.len()) {
            dropped();
        }
    }

    fn run(self, startup: &[u8]) {
        for line in startup.split_inclusive(|&byte| byte == b'\n').take(3) {
            self.send(line);
        }
        loop {
            let stop = STOP.load(Ordering::Acquire);
            for _ in 0..ring::CAPACITY {
                let next = match QUEUE.try_lock() {
                    Ok(mut queue) => queue.pop(),
                    Err(TryLockError::WouldBlock) => break,
                    Err(TryLockError::Poisoned(_)) => std::process::abort(),
                };
                let Some(notice) = next else { break };
                self.send(notice.line());
            }
            if stop {
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }
    }
}

pub(super) struct Writer {
    worker: thread::JoinHandle<()>,
    next: u64,
    previous: [u64; 3],
    pressure: bool,
}

impl Writer {
    fn start(sink: Sink, buffer: &[u8; STARTUP], len: usize) -> io::Result<Self> {
        STOP.store(false, Ordering::Release);
        let bytes = *buffer;
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let worker = thread::Builder::new().spawn(move || {
            if tx.send(()).is_ok() {
                let Some(startup) = bytes.get(..len) else {
                    std::process::abort()
                };
                sink.run(startup);
            }
        })?;
        if rx.recv_timeout(Duration::from_secs(3)).is_err() {
            STOP.store(true, Ordering::Release);
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(Self {
            worker,
            next: 0,
            previous: [0; 3],
            pressure: false,
        })
    }

    fn queue(&self, notice: Notice) {
        if self.worker.is_finished() {
            dropped();
            return;
        }
        match QUEUE.try_lock() {
            Ok(mut queue) => {
                if !queue.push(notice) {
                    dropped();
                }
            }
            Err(TryLockError::WouldBlock) => dropped(),
            Err(TryLockError::Poisoned(_)) => std::process::abort(),
        }
    }

    pub fn sample(&mut self, now: u64, stats: &mut Snapshot) {
        stats.logs_dropped = DROPPED.load(Ordering::Relaxed);
        if now < self.next {
            return;
        }
        self.next = now.saturating_add(1_000_000_000);
        // Aggregate across all peers. A noisy peer cannot increase the
        // per-category rate or put credentials or addresses in a log.
        let current = [stats.auth_failures, stats.refused, stats.failures];
        for ((new, old), event) in current.into_iter().zip(self.previous).zip([
            Notice::Authentication,
            Notice::Admission,
            Notice::Database,
        ]) {
            if new > old {
                self.queue(event);
            }
        }
        self.previous = current;
        if stats.publisher_pressure() != self.pressure {
            self.pressure = stats.publisher_pressure();
            self.queue(if stats.database_pressure {
                Notice::DatabasePressure
            } else if stats.buffer_pressure {
                Notice::Messages
            } else {
                Notice::Recovered
            });
        }
    }

    pub fn stopping(&self) {
        self.queue(Notice::Shutdown);
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        STOP.store(true, Ordering::Release);
        // Regular files can stall despite O_NONBLOCK. Give the CLI writer a
        // bounded final flush and leave a stuck syscall to process exit.
        for _ in 0..50 {
            if self.worker.is_finished() {
                return;
            }
            thread::sleep(Duration::from_millis(2));
        }
    }
}

pub(super) fn announce(
    (listen, address, descriptors, estimate): (Endpoint<'_>, Option<SocketAddr>, u64, u64),
    count: u32,
    plan: &impl core::fmt::Display,
    shutdown: &mut super::shutdown::Shutdown,
) -> Result<(), ServeError> {
    let mut bytes = [0; STARTUP];
    let mut out = &mut bytes[..];
    let version = env!("CARGO_PKG_VERSION");
    write!(
        out,
        "amqp-sql: listening on {listen} ({count} connection slots, metrics "
    )
    .map_err(ServeError::Log)?;
    // A configured proxy socket path must not introduce extra log lines.
    let prefix = STARTUP - out.len();
    let (rendered, mut out) = bytes
        .split_at_mut_checked(prefix)
        .ok_or(ServeError::Poll(rustix::io::Errno::INVAL))?;
    for byte in rendered.iter_mut().filter(|b| b.is_ascii_control()) {
        *byte = b'?';
    }
    if let Some(addr) = address {
        write!(out, "{addr}")
    } else {
        write!(out, "off")
    }
    .map_err(ServeError::Log)?;
    writeln!(
        out,
        ", descriptors {descriptors}, estimated bytes {estimate}, version {version})"
    )
    .map_err(ServeError::Log)?;
    writeln!(out, "amqp-sql: pool bytes {plan}").map_err(ServeError::Log)?;
    if let Some(status) = shutdown.landlock {
        writeln!(out, "amqp-sql: Landlock {status:?}").map_err(ServeError::Log)?;
    }
    let len = STARTUP - out.len();
    if let Some(sink) = shutdown.sink {
        shutdown.writer = Some(Writer::start(sink, &bytes, len).map_err(ServeError::Log)?);
    } else {
        // Embedded callers retain control over process descriptors and threads.
        let line = bytes
            .get(..len)
            .ok_or(ServeError::Poll(rustix::io::Errno::INVAL))?;
        Sink::detect().send(line);
    }
    Ok(())
}

/// Write one CLI diagnostic outside the serving loop. Preserve the exit
/// status even if the supervisor stopped reading or closed stderr.
pub fn log_diagnostic(message: core::fmt::Arguments<'_>) {
    let mut buffer = [0; STARTUP];
    let mut out = &mut buffer[..];
    if writeln!(out, "{message}").is_err() {
        dropped();
        return;
    }
    let len = STARTUP - out.len();
    let Some(line) = buffer.get(..len) else {
        std::process::abort()
    };
    Sink::detect().send(line);
}
