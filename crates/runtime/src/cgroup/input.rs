//! Bounded Linux cgroup v2 text records. Paths are relative to the visible mount.
pub const MEMBERSHIP_BYTES: usize = 8192;
pub const LIMIT_BYTES: usize = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Hierarchy<'a> {
    Legacy,
    Unified(&'a [u8]),
}

/// A missing unified record denotes a legacy hierarchy. Reject unsafe paths
/// before joining kernel-provided bytes to the cgroup filesystem root.
pub fn membership(data: &[u8]) -> Option<Hierarchy<'_>> {
    if data.is_empty()
        || data.len() > MEMBERSHIP_BYTES
        || !data.ends_with(b"\n")
        || data.contains(&0)
    {
        return None;
    }
    let mut found = None;
    for line in data.split_inclusive(|&b| b == b'\n') {
        let line = line.strip_suffix(b"\n")?;
        let (id, rest) = line.split_at_checked(line.iter().position(|&b| b == b':')?)?;
        if id.is_empty() || !id.iter().all(u8::is_ascii_digit) {
            return None;
        }
        if id != b"0" {
            if !rest.get(1..)?.contains(&b':') {
                return None;
            }
            continue;
        }
        let relative = rest.strip_prefix(b"::/")?;
        if found.is_some() || relative.len() >= 4096 {
            return None;
        }
        if !relative.is_empty() {
            for name in relative.split(|&b| b == b'/') {
                if name.is_empty() || name.len() > 255 || name == b"." || name == b".." {
                    return None;
                }
            }
        }
        found = Some(relative);
    }
    Some(found.map_or(Hierarchy::Legacy, Hierarchy::Unified))
}

/// The kernel reports either "max" or an unsigned decimal byte count.
pub fn maximum(data: &[u8]) -> Option<u64> {
    if data.len() > LIMIT_BYTES {
        return None;
    }
    let value = data.strip_suffix(b"\n")?;
    if value == b"max" {
        return Some(u64::MAX);
    }
    if value.is_empty() || !value.iter().all(u8::is_ascii_digit) {
        return None;
    }
    core::str::from_utf8(value).ok()?.parse().ok()
}
