//! Bounded subscription scheduling and channel credit. Delivery records
//! survive cancellation; generation checks keep their acknowledgments from
//! crediting a new consumer using the same tag.
use crate::pool::{Handle, Slab, Slot};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Name {
    bytes: [u8; 255],
    len: u8,
}
impl Name {
    #[must_use]
    pub fn new(value: &[u8]) -> Option<Self> {
        let mut bytes = [0; 255];
        bytes.get_mut(..value.len())?.copy_from_slice(value);
        Some(Self {
            bytes,
            len: u8::try_from(value.len()).ok()?,
        })
    }
    #[must_use]
    pub fn bytes(&self) -> &[u8] {
        self.bytes.get(..usize::from(self.len)).unwrap_or_default()
    }
}

/// One authorized Basic.Get, held only while local subscribers have a
/// bounded opportunity to claim messages already waiting on this queue.
#[derive(Clone, Copy, Debug)]
pub struct PendingGet {
    pub name: Name,
    pub auto: bool,
    next: usize,
    attempts: u8,
    missed: Option<Handle>,
}

impl PendingGet {
    const MAX_ATTEMPTS: u8 = 16;
    #[must_use]
    pub const fn new(name: Name, auto: bool) -> Self {
        Self {
            name,
            auto,
            next: 0,
            attempts: Self::MAX_ATTEMPTS,
            missed: None,
        }
    }

    /// Stop at an empty head. If a probe lost selection, try at most
    /// one different subscriber before yielding to the pull.
    pub fn claimed(&mut self, id: Handle, remaining: Option<u32>) {
        match remaining {
            Some(0) => self.attempts = 0,
            Some(_) => self.missed = None,
            None if self.missed.is_some() => self.attempts = 0,
            None => self.missed = Some(id),
        }
    }
}

#[derive(Debug)]
pub struct Consumer {
    pub client: Handle,
    pub channel: u16,
    pub queue: Name,
    pub tag: Name,
    pub auto: bool,
    pub due: u64,
    idle_since: u64,
    prefetch: u16,
    used: u32,
}
#[derive(Debug)]
pub struct Credit {
    owner: Handle,
    tag: i64,
    next: Option<Handle>,
}
#[derive(Debug, Default)]
pub struct Window {
    pub paused: bool,
    pub prefetch: u16,
    pub global: u16,
    first: Option<Handle>,
    last: Option<Handle>,
    used: u32,
}
impl Window {
    pub fn qos(&mut self, global: bool, count: u16) {
        if global {
            self.global = count;
        } else {
            self.prefetch = count;
        }
    }

    /// Called only for an eligible push. A successful claim must stop
    /// competing for the next arrival if it exhausts either prefetch limit.
    #[must_use]
    pub fn last_credit(&self, c: &Consumer) -> bool {
        !c.auto
            && (self.used.checked_add(1) == Some(u32::from(self.global))
                || c.used.checked_add(1) == Some(u32::from(c.prefetch)))
    }

    #[must_use]
    pub fn allows(&self, c: &Consumer) -> bool {
        if self.paused {
            return false;
        }
        // Auto-ack consumes no credit, but a full channel stops all push deliveries.
        (self.global == 0 || self.used < u32::from(self.global))
            && (c.auto || c.prefetch == 0 || c.used < u32::from(c.prefetch))
    }
}
#[derive(Debug)]
pub struct Consumers<'a> {
    slots: Slab<'a, Consumer>,
    credits: Slab<'a, Credit>,
    order: &'a mut [Handle],
    cursor: usize,
    serial: u64,
    published: Option<(Name, u64)>,
}
impl<'a> Consumers<'a> {
    pub fn new(
        slots: &'a mut [Slot<Consumer>],
        credits: &'a mut [Slot<Credit>],
        order: &'a mut [Handle],
    ) -> Self {
        Self {
            slots: Slab::new(slots),
            credits: Slab::new(credits),
            order,
            cursor: 0,
            serial: 0,
            published: None,
        }
    }
    #[must_use]
    pub fn count(&self) -> usize {
        self.slots.len() as usize
    }
    #[must_use]
    pub fn get(&self, key: Handle) -> Option<&Consumer> {
        self.slots.get(key)
    }
    pub fn defer(&mut self, key: Handle, due: u64) {
        if let Some(c) = self.slots.get_mut(key) {
            c.due = due;
            c.idle_since = u64::MAX;
        }
    }

    /// Only a completed empty claim can be retried on a publish hint.
    pub fn idle(&mut self, key: Handle, now: u64, delay: u64) {
        if let Some(c) = self.slots.get_mut(key) {
            c.due = now.saturating_add(delay);
            c.idle_since = now;
        }
    }

    /// Remember one local commit. Overwritten hints fall back to polling.
    pub fn published(&mut self, queue: &[u8], now: u64) {
        if self.count() != 0 {
            self.published = Name::new(queue).map(|name| (name, now));
        }
    }

    #[must_use]
    pub fn ready(&self, c: &Consumer, now: u64) -> bool {
        now >= c.due
            || self
                .published
                .as_ref()
                .is_some_and(|(queue, at)| *at > c.idle_since && queue.bytes() == c.queue.bytes())
    }

    /// Select a local subscription to probe. `PostgreSQL` still decides
    /// which eligible consumer wins by priority, lease and turn.
    #[must_use]
    pub fn before_get(
        &self,
        client: Handle,
        channel: u16,
        get: &mut PendingGet,
        window: &Window,
        available: u32,
    ) -> Option<(Handle, &Consumer)> {
        if get.attempts == PendingGet::MAX_ATTEMPTS {
            get.next = self.cursor;
        }
        get.attempts = get.attempts.checked_sub(1)?;
        let count = self.count();
        let start = if get.next < count { get.next } else { 0 };
        let (prefix, tail) = self.order.get(..count)?.split_at_checked(start)?;
        for (i, &id) in tail.iter().chain(prefix).take(64).enumerate() {
            let c = self.slots.get(id)?;
            if c.client == client
                && c.channel == channel
                && c.queue == get.name
                && get.missed != Some(id)
                && (c.auto || available > u32::from(!get.auto))
                && window.allows(c)
            {
                get.next = start + i + 1;
                if get.next >= count {
                    get.next -= count;
                }
                return Some((id, c));
            }
        }
        None
    }

    pub fn rotate(&mut self) -> Option<Handle> {
        if self.count() == 0 {
            return None;
        }
        if self.cursor >= self.count() {
            self.cursor = 0;
        }
        let key = *self.order.get(self.cursor)?;
        self.cursor += 1;
        Some(key)
    }
    fn find(&self, client: Handle, channel: u16, tag: &[u8]) -> Option<usize> {
        self.order.iter().take(self.count()).position(|&id| {
            self.slots
                .get(id)
                .is_some_and(|c| c.client == client && c.channel == channel && c.tag.bytes() == tag)
        })
    }
    /// # Errors
    /// Duplicate or oversized consumer tags and exhausted capacity.
    pub fn subscribe(
        &mut self,
        client: Handle,
        channel: u16,
        queue: &[u8],
        tag: &[u8],
        auto: bool,
        prefetch: u16,
    ) -> Result<Handle, u16> {
        let pos = self.count();
        if pos >= self.order.len() {
            return Err(506);
        }
        let mut generated = *b"amq.ctag-0000000000000000";
        let tag = if tag.is_empty() {
            let mut found = false;
            for _ in 0..=pos {
                self.serial = self.serial.checked_add(1).ok_or(506u16)?;
                for (dst, shift) in generated.iter_mut().rev().zip(0..16) {
                    let digit =
                        u8::try_from((self.serial >> (shift * 4)) & 15).map_err(|_| 506u16)?;
                    *dst = if digit < 10 {
                        b'0' + digit
                    } else {
                        b'a' + digit - 10
                    };
                }
                if self.find(client, channel, &generated).is_none() {
                    found = true;
                    break;
                }
            }
            if !found {
                return Err(506);
            }
            &generated[..]
        } else {
            if self.find(client, channel, tag).is_some() {
                return Err(530);
            }
            tag
        };
        let dst = self.order.get_mut(pos).ok_or(506u16)?;
        let key = self
            .slots
            .insert(Consumer {
                client,
                channel,
                queue: Name::new(queue).ok_or(406u16)?,
                tag: Name::new(tag).ok_or(406u16)?,
                auto,
                prefetch,
                used: 0,
                due: 0,
                idle_since: u64::MAX,
            })
            .map_err(|_| 506u16)?;
        *dst = key;
        Ok(key)
    }
    fn remove(&mut self, pos: usize) {
        let Some(&key) = self.order.get(pos) else {
            return;
        };
        assert!(self.slots.remove(key).is_some());
        let last = self.count();
        self.order.swap(pos, last);
        if self.cursor > pos {
            self.cursor = pos;
        }
    }
    #[must_use]
    pub fn lookup(&self, client: Handle, channel: u16, tag: &[u8]) -> Option<Handle> {
        self.order.get(self.find(client, channel, tag)?).copied()
    }
    pub fn cancel(&mut self, client: Handle, channel: u16, tag: &[u8]) {
        if let Some(pos) = self.find(client, channel, tag) {
            self.remove(pos);
        }
    }
    pub fn close(&mut self, client: Handle, channel: Option<u16>) {
        for i in (0..self.count()).rev() {
            if self
                .order
                .get(i)
                .and_then(|&id| self.slots.get(id))
                .is_some_and(|c| c.client == client && channel.is_none_or(|ch| ch == c.channel))
            {
                self.remove(i);
            }
        }
    }
    #[must_use]
    pub fn on_queue(&self, queue: &[u8]) -> u32 {
        self.order
            .iter()
            .take(self.count())
            .filter_map(|&id| self.slots.get(id))
            .filter(|c| c.queue.bytes() == queue)
            .fold(0u32, |n, _| n.saturating_add(1))
    }
    /// Record a committed manual delivery. The caller reserves one global
    /// unacknowledged slot before starting the database transaction.
    pub fn record(&mut self, window: &mut Window, key: Handle, tag: i64) -> Option<()> {
        let c = self.slots.get_mut(key)?;
        if c.auto || !window.allows(c) {
            return None;
        }
        let id = self
            .credits
            .insert(Credit {
                owner: key,
                tag,
                next: None,
            })
            .ok()?;
        if let Some(tail) = window.last {
            self.credits.get_mut(tail)?.next = Some(id);
        } else {
            window.first = Some(id);
        }
        window.last = Some(id);
        window.used += 1;
        c.used += 1;
        Some(())
    }
    /// Find a push delivery's original subscription, including a stale
    /// generation after cancellation. Pull deliveries have no credit entry.
    #[must_use]
    pub fn owner(&self, window: &Window, tag: i64) -> Option<Handle> {
        let mut cur = window.first;
        for _ in 0..window.used {
            let item = self.credits.get(cur?)?;
            if item.tag >= tag {
                return (item.tag == tag).then_some(item.owner);
            }
            cur = item.next;
        }
        None
    }
    /// Release only push credit after successful settlement. Pull tags
    /// may be interleaved but have no entry in this list.
    pub fn settle(&mut self, window: &mut Window, tag: i64, multiple: bool) -> Option<()> {
        self.settle_except(window, tag, multiple, &[])
    }

    /// Basic.Recover retains credit held by staged delivery reservations.
    pub fn settle_except(
        &mut self,
        window: &mut Window,
        tag: i64,
        multiple: bool,
        held: &[[u8; 8]],
    ) -> Option<()> {
        let mut prev = None;
        let mut cur = window.first;
        for _ in 0..window.used {
            let Some(id) = cur else { break };
            let item = self.credits.get(id)?;
            if tag != 0 && item.tag > tag {
                break;
            }
            cur = item.next;
            if (item.tag != tag && !multiple)
                || held.iter().any(|bytes| {
                    let signed = i64::from_be_bytes(*bytes);
                    signed == item.tag
                        || signed < 0 && signed.unsigned_abs() >= item.tag.unsigned_abs()
                })
            {
                prev = Some(id);
                continue;
            }
            let owner = item.owner;
            if let Some(p) = prev {
                let tail = self.credits.get_mut(p)?;
                tail.next = cur;
            } else {
                window.first = cur;
            }
            if cur.is_none() {
                window.last = prev;
            }
            if let Some(c) = self.slots.get_mut(owner) {
                c.used -= 1;
                // Recheck priority and newly available credit without waiting
                // for the next periodic probe.
                c.due = 0;
            }
            self.credits.remove(id)?;
            window.used -= 1;
            if !multiple {
                break;
            }
        }
        Some(())
    }
}
