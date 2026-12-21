//! Pure watchdog timing. A check consumes at most one sample from each worker.
fn decimal(bytes: &[u8]) -> Option<u64> {
    if bytes.is_empty() || bytes.len() > 20 || !bytes.iter().all(u8::is_ascii_digit) {
        return None;
    }
    core::str::from_utf8(bytes).ok()?.parse().ok()
}

/// Quarter of `WATCHDOG_USEC` in nanoseconds. Zero disables pings.
pub fn interval(usec: Option<&[u8]>, pid: Option<&[u8]>, own: u32) -> Option<u64> {
    let Some(value) = usec else { return Some(0) };
    if let Some(pid) = pid {
        let target = u32::try_from(decimal(pid)?).ok()?;
        if target == 0 {
            return None;
        }
        if target != own {
            return Some(0);
        }
    }
    // Leave room for the HTTP worker's idle 50 ms poll.
    let micros = decimal(value)?;
    if micros < 200_000 {
        return None;
    }
    micros.checked_mul(1000).map(|timeout| timeout / 4)
}

#[derive(Default)]
pub struct Schedule {
    pub due: u64,
    previous: [u64; 3],
}

impl Schedule {
    pub fn start(&mut self, now: u64, interval: u64) {
        self.due = if interval == 0 {
            u64::MAX
        } else {
            now.saturating_add(interval)
        };
    }

    pub fn poll(&mut self, now: u64, interval: u64, turns: [Option<u64>; 3]) -> bool {
        if interval == 0 || now < self.due {
            return false;
        }
        self.start(now, interval);
        if turns
            .iter()
            .zip(self.previous)
            .any(|(new, old)| new.is_some_and(|n| n <= old))
        {
            return false;
        }
        self.previous = turns.map(Option::unwrap_or_default);
        true
    }
}
