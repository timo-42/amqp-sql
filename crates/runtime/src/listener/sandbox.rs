//! Irreversible CLI process restrictions. Install before spawning any workers.
use landlock::{
    ABI, Access, AccessFs, AccessNet, LandlockStatus, PathBeneath, PathFd, Ruleset, RulesetAttr,
    RulesetCreatedAttr, RulesetStatus, Scope,
};
use rustix::thread::{self, CapabilitySet, CapabilitySets};
use std::{ffi::OsStr, io, os::unix::ffi::OsStrExt, path::Path};

pub(super) fn drop_privileges() -> io::Result<()> {
    let ids = nix::unistd::getresuid()?;
    if ids.real.is_root() || ids.effective != ids.real || ids.saved != ids.real {
        return Err(io::Error::other("serve requires a single non-root user ID"));
    }
    let gids = nix::unistd::getresgid()?;
    if gids.real.as_raw() == 0 || gids.effective != gids.real || gids.saved != gids.real {
        return Err(io::Error::other(
            "serve requires a single non-root group ID",
        ));
    }
    thread::set_no_new_privs(true)?;
    let empty = CapabilitySets {
        effective: CapabilitySet::empty(),
        inheritable: CapabilitySet::empty(),
        permitted: CapabilitySet::empty(),
    };
    // Ambient capabilities must belong to both the permitted and inheritable sets.
    thread::set_capabilities(None, empty)?;
    if !thread::no_new_privs()? || thread::capabilities(None)? != empty {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(())
}

pub(super) fn restrict(
    database: Option<&Path>,
    notify: Option<&OsStr>,
) -> io::Result<LandlockStatus> {
    let abstract_notify = notify.is_some_and(|s| s.as_bytes().starts_with(b"@"));
    let mut policy = Ruleset::default()
        .handle_access(AccessFs::from_all(ABI::V10))
        .map_err(io::Error::other)?
        .handle_access(AccessNet::from_all(ABI::V10))
        .map_err(io::Error::other)?
        .scope(Scope::Signal)
        .map_err(io::Error::other)?;
    if !abstract_notify {
        policy = policy
            .scope(Scope::AbstractUnixSocket)
            .map_err(io::Error::other)?;
    }
    let mut rules = policy.create().map_err(io::Error::other)?;
    let supervisor = notify.map(Path::new).filter(|path| path.is_absolute());
    for destination in [database, supervisor].into_iter().flatten() {
        // Pin the directory so a restarted service can replace its socket.
        // This grants socket lookup only, never file or directory reads.
        let dir = destination.parent().ok_or(io::ErrorKind::InvalidInput)?;
        let fd = PathFd::new(dir).map_err(io::Error::other)?;
        rules = rules
            .add_rule(PathBeneath::new(fd, AccessFs::ResolveUnix))
            .map_err(io::Error::other)?;
    }
    let status = rules.restrict_self().map_err(io::Error::other)?;
    if !status.no_new_privs
        || (matches!(status.landlock, LandlockStatus::Available { .. })
            && status.ruleset == RulesetStatus::NotEnforced)
    {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(status.landlock)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs::File, net::TcpListener, process::Command};

    fn denied<T>(result: io::Result<T>) {
        assert!(result.is_err_and(|e| e.kind() == io::ErrorKind::PermissionDenied));
    }

    #[test]
    #[allow(clippy::disallowed_macros)] // Isolated test sockets only.
    fn restrict_socket_lookup() -> io::Result<()> {
        use std::{fs, os::unix::net::UnixDatagram};
        let base = std::env::temp_dir().join(format!("amqp-sql-landlock-{}", std::process::id()));
        fs::create_dir(&base)?;
        let database = base.join("database");
        fs::create_dir(&database)?;
        let allowed = database.join("socket");
        let other = base.join("socket");
        let _db = UnixDatagram::bind(&allowed)?;
        let _other = UnixDatagram::bind(&other)?;
        let result = std::thread::scope(|scope| {
            scope
                .spawn(|| -> io::Result<()> {
                    if nix::unistd::getresuid()?.real.is_root() {
                        return Ok(());
                    }
                    drop_privileges()?;
                    let status = restrict(Some(&allowed), None)?;
                    let client = UnixDatagram::unbound()?;
                    client.set_nonblocking(true)?;
                    assert_eq!(client.send_to(b"x", &allowed)?, 1);
                    if let LandlockStatus::Available { effective_abi, .. } = status
                        && effective_abi >= ABI::V9
                    {
                        denied(client.send_to(b"x", &other));
                    }
                    Ok(())
                })
                .join()
        });
        fs::remove_file(allowed)?;
        fs::remove_file(other)?;
        fs::remove_dir(database)?;
        fs::remove_dir(base)?;
        result.map_err(|_| io::Error::other("restricted socket lookup failed"))?
    }

    #[test]
    fn restrict_before_workers() -> io::Result<()> {
        // Restrict only a disposable thread and its child. The test runner
        // must retain access to files for unrelated tests.
        std::thread::spawn(|| -> io::Result<()> {
            if nix::unistd::getresuid()?.real.is_root() {
                assert!(drop_privileges().is_err());
                return Ok(());
            }
            drop_privileges()?;
            File::open("/proc/self/status")?;
            let listener = TcpListener::bind("127.0.0.1:0")?;
            let address = listener.local_addr()?;
            let status = restrict(None, None)?;
            std::thread::spawn(move || -> io::Result<()> {
                assert!(thread::no_new_privs()?);
                let caps = thread::capabilities(None)?;
                assert!(
                    caps.inheritable.is_empty()
                        && caps.permitted.is_empty()
                        && caps.effective.is_empty()
                );
                let LandlockStatus::Available { effective_abi, .. } = status else {
                    return Ok(());
                };
                // Even a world-readable file and an ordinary executable
                // become inaccessible, while the bound listener survives.
                denied(File::open("/proc/self/status"));
                denied(Command::new("/bin/true").status());
                if effective_abi >= ABI::V4 {
                    denied(TcpListener::bind("127.0.0.1:0"));
                    let socket = crate::sockets::stream(rustix::net::AddressFamily::INET)?;
                    assert_eq!(
                        rustix::net::connect(&socket, &address),
                        Err(rustix::io::Errno::ACCESS)
                    );
                }
                assert_eq!(listener.local_addr()?, address);
                Ok(())
            })
            .join()
            .map_err(|_| io::Error::other("restricted worker failed"))?
        })
        .join()
        .map_err(|_| io::Error::other("restriction test failed"))?
    }
}
