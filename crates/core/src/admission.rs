//! Shared pre-open admission for both protocols. A keyed hash supplied by
//! the runtime selects four candidates. Never evict active or indebted IPs.
use core::net::IpAddr;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Policy {
    pub concurrent: u32,
    pub per_ip: u32,
    pub global_interval_ns: u64,
    pub ip_interval_ns: u64,
    pub accept_interval_ns: u64,
}
impl Policy {
    pub const DEFAULT: Self = Self {
        concurrent: 128,
        per_ip: 32,
        global_interval_ns: 8_000_000,
        ip_interval_ns: 125_000_000,
        accept_interval_ns: 1_000_000,
    };
    #[must_use]
    pub const fn valid(self) -> bool {
        self.concurrent > 0
            && self.per_ip > 0
            && self.global_interval_ns > 0
            && self.ip_interval_ns > 0
            && self.accept_interval_ns > 0
    }

    /// Lower budgets left at their defaults to fit the connection capacity.
    /// An explicitly chosen budget is never changed, so a conflicting one
    /// remains visible to validation.
    pub fn fit_defaults(&mut self, connections: u32, concurrent_set: bool, per_ip_set: bool) {
        if !concurrent_set {
            self.concurrent = self.concurrent.min(connections);
        }
        if !per_ip_set {
            self.per_ip = self.per_ip.min(self.concurrent);
        }
    }
}

#[derive(Default, Debug)]
struct Source {
    ip: Option<IpAddr>,
    active: u32,
    next: u64,
}
#[derive(Default, Debug)]
pub struct Bucket([Source; 4]);

/// Kept by exactly one connection from accept to Open or disconnect.
#[derive(Debug)]
pub struct Permit {
    bucket: usize,
    way: usize,
    ip: IpAddr,
}

#[derive(Debug)]
pub struct Admission<'a> {
    policy: Policy,
    buckets: &'a mut [Bucket],
    accept_next: u64,
    active: u32,
    next: u64,
}
impl<'a> Admission<'a> {
    pub fn new(policy: Policy, buckets: &'a mut [Bucket]) -> Self {
        buckets.fill_with(Bucket::default);
        Self {
            policy,
            buckets,
            accept_next: 0,
            active: 0,
            next: 0,
        }
    }
    #[must_use]
    pub const fn active(&self) -> u32 {
        self.active
    }

    /// Suspend listener interest until this time, leaving the backlog intact.
    #[must_use]
    pub fn accept_after(&self, now: u64) -> Option<u64> {
        let due = self
            .accept_next
            .saturating_sub(self.policy.accept_interval_ns.saturating_mul(63));
        (due > now).then_some(due)
    }
    /// Charge only real accepts, including those subsequently shed.
    pub fn accepted(&mut self, now: u64) {
        self.accept_next = self
            .accept_next
            .max(now)
            .saturating_add(self.policy.accept_interval_ns);
    }

    /// The caller must hash the canonical IP consistently for the life of this pool.
    pub fn acquire(&mut self, ip: IpAddr, hash: u64, now: u64) -> Option<Permit> {
        if self.active >= self.policy.concurrent || !self.policy.valid() {
            return None;
        }
        let ip = ip.to_canonical();
        let bucket = usize::try_from(hash.checked_rem(self.buckets.len() as u64)?).ok()?;
        let sources = &mut self.buckets.get_mut(bucket)?.0;
        let way = sources
            .iter()
            .position(|s| s.ip == Some(ip))
            .or_else(|| sources.iter().position(|s| s.active == 0 && s.next <= now))?;
        let s = sources.get_mut(way)?;
        if s.active >= self.policy.per_ip {
            return None;
        }
        s.ip = Some(ip);
        s.active += 1;
        self.active += 1;
        Some(Permit { bucket, way, ip })
    }

    fn source(&mut self, p: &Permit) -> Option<&mut Source> {
        self.buckets
            .get_mut(p.bucket)?
            .0
            .get_mut(p.way)
            .filter(|s| s.ip == Some(p.ip) && s.active > 0)
    }

    /// Charge a complete SASL frame once, before inspecting credentials.
    /// Both budgets must allow it. Deferral consumes neither budget.
    #[must_use]
    pub fn attempt(&mut self, p: &Permit, now: u64) -> Option<Decision> {
        let policy = self.policy;
        let global = self.next;
        let s = self.source(p)?;
        let due = global
            .saturating_sub(policy.global_interval_ns.saturating_mul(63))
            .max(
                s.next
                    .saturating_sub(policy.ip_interval_ns.saturating_mul(7)),
            );
        if now < due {
            return Some(Decision::WaitUntil(due));
        }
        let local_next = s.next.max(now).checked_add(policy.ip_interval_ns)?;
        let global_next = global.max(now).checked_add(policy.global_interval_ns)?;
        s.next = local_next;
        self.next = global_next;
        Some(Decision::Allow)
    }

    /// Returns false for a broken permit ownership invariant.
    #[must_use]
    #[allow(clippy::needless_pass_by_value)] // Consume the unique lease to prevent double release.
    pub fn release(&mut self, p: Permit) -> bool {
        if self.active == 0 {
            return false;
        }
        let Some(s) = self.source(&p) else {
            return false;
        };
        s.active -= 1;
        self.active -= 1;
        true
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    Allow,
    WaitUntil(u64),
}

/// Authorization is valid only for a bounded time after the last query
/// **started**, even if its committed result arrives much later.
#[derive(Clone, Copy, Debug)]
pub struct Grant {
    account: u32,
    revision: i64,
    until: u64,
}
impl Grant {
    pub const LIFETIME_NS: u64 = 5_000_000_000;

    #[must_use]
    pub fn new(account: u32, revision: i64, started: u64) -> Self {
        Self {
            account,
            revision,
            until: started.saturating_add(Self::LIFETIME_NS),
        }
    }
    #[must_use]
    pub const fn identity(self) -> (u32, i64) {
        (self.account, self.revision)
    }
    #[must_use]
    pub const fn expired(self, now: u64) -> bool {
        self.account == 0 || self.revision <= 0 || now >= self.until
    }

    /// A delayed answer cannot revive a lapsed grant. Errors never
    /// extend a deadline. An explicit denial invalidates it immediately.
    #[must_use]
    pub fn refresh(&mut self, started: u64, now: u64, confirmed: Option<bool>) -> bool {
        if self.expired(now) || confirmed == Some(false) {
            self.until = 0;
        } else if confirmed == Some(true) && started <= now {
            self.until = self.until.max(started.saturating_add(Self::LIFETIME_NS));
        }
        !self.expired(now)
    }
}
