//! Single monotonic time origin for event-loop deadlines (T1).
use std::time::Instant;

pub struct Clock(Instant);

#[allow(clippy::disallowed_methods)] // Runtime clock boundary.
impl Clock {
    pub fn start() -> Self {
        Self(Instant::now())
    }
    pub fn nanos(&self) -> u64 {
        u64::try_from(Instant::now().saturating_duration_since(self.0).as_nanos())
            .unwrap_or(u64::MAX)
    }
}
