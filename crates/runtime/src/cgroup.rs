//! Check the visible cgroup hierarchy once, before binding or allocating pools.
mod input;
use crate::ServeError;
use std::{
    ffi::OsStr,
    fs::File,
    io::{self, Read},
    os::unix::ffi::OsStrExt,
    path::Path,
};

fn invalid() -> io::Error {
    io::ErrorKind::InvalidData.into()
}

fn record(mut file: File, buffer: &mut [u8]) -> io::Result<&[u8]> {
    let mut n = 0;
    for _ in 0..=buffer.len() {
        let dst = buffer
            .get_mut(n..)
            .filter(|b| !b.is_empty())
            .ok_or_else(invalid)?;
        match file.read(dst) {
            Ok(0) => return buffer.get(..n).ok_or_else(invalid),
            Ok(size) => n += size,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Err(invalid())
}

#[allow(clippy::disallowed_methods)] // Temporary paths exist only during startup.
fn effective(root: &Path, relative: &[u8]) -> io::Result<u64> {
    let mut dir = root.join(OsStr::from_bytes(relative));
    // A missing controller in a child does not rule out a finite parent.
    dir.join("cgroup.procs").metadata()?;
    let mut cap = u64::MAX;
    let mut buffer = [0; input::LIMIT_BYTES + 1];
    for _ in 0..=relative.len() {
        match File::open(dir.join("memory.max")) {
            Ok(file) => {
                let bytes = record(file, &mut buffer)?;
                cap = cap.min(input::maximum(bytes).ok_or_else(invalid)?);
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        if dir == root {
            return Ok(cap);
        }
        if !dir.pop() {
            break;
        }
    }
    Err(invalid())
}

fn limit() -> io::Result<u64> {
    let mut buf = [0; input::MEMBERSHIP_BYTES + 1];
    let data = record(File::open("/proc/self/cgroup")?, &mut buf)?;
    let input::Hierarchy::Unified(relative) = input::membership(data).ok_or_else(invalid)? else {
        return Ok(u64::MAX);
    };
    for mount in ["/sys/fs/cgroup", "/sys/fs/cgroup/unified"] {
        let root = Path::new(mount);
        if root.join("cgroup.controllers").try_exists()? {
            return effective(root, relative);
        }
    }
    Err(io::ErrorKind::NotFound.into())
}

pub(crate) fn check(needed: u64) -> Result<(), ServeError> {
    let maximum = limit().map_err(ServeError::Cgroup)?;
    if needed > maximum {
        return Err(ServeError::MemoryLimit { needed, maximum });
    }
    Ok(())
}
