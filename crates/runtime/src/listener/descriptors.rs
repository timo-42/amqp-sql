//! Linux descriptor capacity checks before bind or worker startup.
use super::{ServeError, observe};
use amqp_sql_core::Limits;
use nix::sys::resource::{Resource::RLIMIT_NOFILE, getrlimit, rlim_t, setrlimit};

// Headroom for concurrent accept-and-close on both listeners, reconnects
// and short-lived process descriptors even with every slot occupied.
const RESERVE: u64 = 8;

fn required(limits: &Limits, postgres: bool, signals: bool, metrics: bool) -> u64 {
    // All configurable counts are at most u32, and Linux fds are signed ints.
    let database = if postgres {
        u64::from(limits.db_connections)
    } else {
        0
    };
    let http = if metrics { observe::DESCRIPTORS } else { 0 };
    // The AMQP listener and its epoll instance each occupy one descriptor.
    u64::from(limits.max_connections) + database + http + u64::from(signals) + 2 + RESERVE
}

fn raise(needed: u64, soft: rlim_t, hard: rlim_t) -> Result<(), ServeError> {
    if u128::from(hard) < u128::from(needed) {
        return Err(ServeError::DescriptorLimit { needed, hard });
    }
    if u128::from(soft) < u128::from(needed) {
        let target =
            rlim_t::try_from(needed).map_err(|_| ServeError::DescriptorLimit { needed, hard })?;
        setrlimit(RLIMIT_NOFILE, target, hard).map_err(|e| ServeError::Descriptors(e.into()))?;
    }
    Ok(())
}

pub(super) fn check(
    limits: &Limits,
    postgres: bool,
    signals: bool,
    metrics: bool,
    notify: Option<&std::ffi::OsStr>,
) -> Result<u64, ServeError> {
    let (mut soft, hard) =
        getrlimit(RLIMIT_NOFILE).map_err(|e| ServeError::Descriptors(e.into()))?;
    let base = required(limits, postgres, signals, metrics) + u64::from(notify.is_some());
    // A launcher may already occupy every slot under the soft limit.
    // In that case, make room for the snapshot itself and retry just once.
    let entries = match std::fs::read_dir("/proc/self/fd") {
        Ok(entries) => entries,
        Err(e) if e.raw_os_error() == Some(nix::errno::Errno::EMFILE as i32) => {
            let occupied = u32::try_from(soft).unwrap_or(u32::MAX);
            let needed = base + u64::from(occupied);
            raise(needed, soft, hard)?;
            soft = soft.max(needed);
            std::fs::read_dir("/proc/self/fd").map_err(ServeError::Descriptors)?
        }
        Err(e) => return Err(ServeError::Descriptors(e)),
    };
    // Exclude the directory descriptor. Stop at the first inherited
    // descriptor that puts us over the hard limit. Linux fds are signed ints.
    let bound = usize::try_from(hard)
        .unwrap_or(usize::MAX)
        .min(i32::MAX as usize);
    let mut count = 0u64;
    for entry in entries.take(bound) {
        entry.map_err(ServeError::Descriptors)?;
        count += 1;
        if u128::from(base + count - 1) > u128::from(hard) {
            break;
        }
    }
    let needed = base + count.saturating_sub(1).max(3);
    raise(needed, soft, hard)?;
    Ok(needed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capacity_includes_only_enabled_services_and_never_wraps() {
        for connections in [1, 128, u32::MAX] {
            for sessions in [1, 16, u16::MAX] {
                let limits = Limits {
                    max_connections: connections,
                    db_connections: sessions,
                    ..Limits::DEFAULT
                };
                let base = u64::from(connections) + 2 + RESERVE;
                assert_eq!(required(&limits, false, false, false), base);
                assert_eq!(required(&limits, false, true, true), base + 1 + 18);
                assert_eq!(
                    required(&limits, true, true, false),
                    base + 1 + u64::from(sessions)
                );
                assert_eq!(
                    required(&limits, true, true, true),
                    base + 1 + 18 + u64::from(sessions)
                );
            }
        }
    }
}
