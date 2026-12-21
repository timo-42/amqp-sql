//! Socket memory bounds used for the startup estimate and every new socket.
use core::net::SocketAddr;
use rustix::{
    fd::OwnedFd,
    io::Errno,
    net::{self, AddressFamily, SocketFlags, SocketType, sockopt},
};
use std::net::TcpListener;

const REQUEST: usize = 64 * 1024;
// Linux doubles each requested value for kernel bookkeeping.
pub(crate) const BUFFER_BYTES: u64 = 4 * REQUEST as u64;
pub(crate) const AMQP_BACKLOG: i32 = 128;
pub(crate) const HTTP_BACKLOG: i32 = 16;

pub(crate) fn cap(fd: &OwnedFd) -> Result<(), Errno> {
    sockopt::set_socket_recv_buffer_size(fd, REQUEST)?;
    sockopt::set_socket_send_buffer_size(fd, REQUEST)?;
    Ok(())
}

pub(crate) fn stream(family: AddressFamily) -> Result<OwnedFd, Errno> {
    let fd = net::socket_with(
        family,
        SocketType::STREAM,
        SocketFlags::NONBLOCK | SocketFlags::CLOEXEC,
        None,
    )?;
    cap(&fd)?;
    Ok(fd)
}

pub(crate) fn tcp(addr: SocketAddr, backlog: i32) -> std::io::Result<TcpListener> {
    let family = if addr.is_ipv4() {
        AddressFamily::INET
    } else {
        AddressFamily::INET6
    };
    let fd = stream(family)?;
    sockopt::set_socket_reuseaddr(&fd, true)?;
    net::bind(&fd, &addr)?;
    net::listen(&fd, backlog)?;
    Ok(fd.into())
}

pub(crate) fn unix(path: &std::path::Path) -> std::io::Result<OwnedFd> {
    use std::os::unix::fs::FileTypeExt as _;
    let addr = net::SocketAddrUnix::new(path)?;
    let fd = stream(AddressFamily::UNIX)?;
    match net::bind(&fd, &addr) {
        Ok(()) => {}
        Err(Errno::ADDRINUSE) => {
            // Never unlink a regular file, directory or symlink; on Linux
            // AF_UNIX connect() returns ECONNREFUSED for non-socket inodes too.
            if !std::fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_socket()) {
                return Err(Errno::ADDRINUSE.into());
            }
            // Only remove a genuinely stale socket with no active listener.
            let probe = stream(AddressFamily::UNIX)?;
            if net::connect(&probe, &addr) != Err(Errno::CONNREFUSED) {
                return Err(Errno::ADDRINUSE.into());
            }
            drop(probe);
            std::fs::remove_file(path)?;
            net::bind(&fd, &addr)?;
        }
        Err(e) => return Err(e.into()),
    }
    net::listen(&fd, AMQP_BACKLOG)?;
    Ok(fd)
}

#[cfg(test)]
mod tests {
    use super::*;
    use core::time::Duration;
    use std::net::TcpStream;

    fn bounded(fd: &impl rustix::fd::AsFd) -> std::io::Result<()> {
        assert!((1..=2 * REQUEST).contains(&sockopt::socket_recv_buffer_size(fd)?));
        assert!((1..=2 * REQUEST).contains(&sockopt::socket_send_buffer_size(fd)?));
        Ok(())
    }

    #[test]
    fn socket_budgets_apply_before_and_after_accept() -> std::io::Result<()> {
        for backlog in [AMQP_BACKLOG, HTTP_BACKLOG] {
            let listener = tcp(SocketAddr::from(([127, 0, 0, 1], 0)), backlog)?;
            bounded(&listener)?;
            let _peer =
                TcpStream::connect_timeout(&listener.local_addr()?, Duration::from_secs(2))?;
            let client = net::accept_with(&listener, SocketFlags::NONBLOCK | SocketFlags::CLOEXEC)?;
            bounded(&client)?;
            cap(&client)?;
            bounded(&client)?;
        }
        bounded(&stream(AddressFamily::UNIX)?)?;
        Ok(())
    }

    #[test]
    #[allow(clippy::disallowed_macros)] // Isolated test socket path only.
    fn unix_keeps_active_listener_and_replaces_stale_socket() -> std::io::Result<()> {
        let path = std::env::temp_dir().join(format!("amqp-sql-sock-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let active = unix(&path)?;
        assert!(
            unix(&path).is_err_and(|e| e.raw_os_error() == Some(Errno::ADDRINUSE.raw_os_error()))
        );
        drop(active);
        let rebound = unix(&path)?;
        drop(rebound);
        let _ = std::fs::remove_file(&path);
        // A regular file must fail with ADDRINUSE and remain untouched.
        std::fs::write(&path, b"keep")?;
        assert!(
            unix(&path).is_err_and(|e| e.raw_os_error() == Some(Errno::ADDRINUSE.raw_os_error()))
        );
        assert_eq!(std::fs::read(&path)?, b"keep");
        let _ = std::fs::remove_file(&path);
        Ok(())
    }
}
