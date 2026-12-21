//! Fixed-capacity pools over caller-provided memory.
//!
//! ADR 0002: all memory is allocated at startup. A [`Slab`] never allocates;
//! it manages slots inside a slice that the caller allocated up front.
//! Handles carry a generation so a stale handle can never reach a slot that
//! has been reused.
#![no_std]
#![forbid(unsafe_code)]

/// Handle to an occupied slot of a [`Slab`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Handle {
    index: u32,
    generation: u32,
}

impl Handle {
    /// Lossless kernel event token. The slab still validates the generation.
    #[must_use]
    pub const fn token(self) -> u64 {
        (self.generation as u64) << 32 | self.index as u64
    }

    /// Restore a token for lookup, including possibly stale events.
    #[must_use]
    pub const fn from_token(token: u64) -> Self {
        let [g0, g1, g2, g3, i0, i1, i2, i3] = token.to_be_bytes();
        Self {
            generation: u32::from_be_bytes([g0, g1, g2, g3]),
            index: u32::from_be_bytes([i0, i1, i2, i3]),
        }
    }

    /// Slot index, for diagnostics.
    #[must_use]
    pub const fn index(self) -> u32 {
        self.index
    }
}

/// One slot of a [`Slab`]. Callers allocate `[Slot<T>; N]` (or a slice of
/// them) at startup with [`Slot::EMPTY`] / [`Slot::empty`].
#[derive(Debug)]
pub struct Slot<T> {
    generation: u32,
    state: State<T>,
}

#[derive(Debug)]
enum State<T> {
    Free { next: Option<u32> },
    Occupied(T),
}

impl<T> Slot<T> {
    /// An unlinked free slot; [`Slab::new`] links the free list.
    pub const EMPTY: Self = Self::empty();

    /// An unlinked free slot; [`Slab::new`] links the free list.
    #[must_use]
    pub const fn empty() -> Self {
        Self {
            generation: 0,
            state: State::Free { next: None },
        }
    }
}

/// Error returned by [`Slab::insert`] when every slot is in use.
/// The value is handed back so the caller can apply backpressure.
#[derive(Debug, PartialEq, Eq)]
pub struct Full<T>(pub T);

/// Fixed-capacity slab with O(1) insert and remove.
#[derive(Debug)]
pub struct Slab<'a, T> {
    slots: &'a mut [Slot<T>],
    free_head: Option<u32>,
    len: u32,
}

impl<'a, T> Slab<'a, T> {
    /// Takes ownership of `slots` (all must be empty) and links the free list.
    ///
    /// Capacity is `min(slots.len(), u32::MAX)`.
    pub fn new(slots: &'a mut [Slot<T>]) -> Self {
        let capacity = u32::try_from(slots.len()).unwrap_or(u32::MAX);
        let mut next = None;
        for (i, slot) in slots.iter_mut().enumerate().take(capacity as usize).rev() {
            slot.state = State::Free { next };
            next = u32::try_from(i).ok();
        }
        Self {
            slots,
            free_head: next,
            len: 0,
        }
    }

    /// Number of occupied slots.
    #[must_use]
    pub const fn len(&self) -> u32 {
        self.len
    }

    /// Whether no slot is occupied.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Stores `value` in a free slot.
    ///
    /// # Errors
    ///
    /// Returns [`Full`] with the value when no slot is free.
    pub fn insert(&mut self, value: T) -> Result<Handle, Full<T>> {
        let Some(index) = self.free_head else {
            return Err(Full(value));
        };
        let Some(slot) = self.slots.get_mut(index as usize) else {
            return Err(Full(value));
        };
        let State::Free { next } = slot.state else {
            return Err(Full(value));
        };
        self.free_head = next;
        slot.state = State::Occupied(value);
        self.len += 1;
        Ok(Handle {
            index,
            generation: slot.generation,
        })
    }

    /// Returns the value for `handle`, or `None` if the handle is stale.
    #[must_use]
    pub fn get(&self, handle: Handle) -> Option<&T> {
        match self.slots.get(handle.index as usize) {
            Some(Slot {
                generation,
                state: State::Occupied(value),
            }) if *generation == handle.generation => Some(value),
            _ => None,
        }
    }

    /// Snapshot one slot during a bounded scan. Retain the returned
    /// generation-bearing handle for any later access.
    #[must_use]
    pub fn occupied_at(&self, index: u32) -> Option<(Handle, &T)> {
        let slot = self.slots.get(index as usize)?;
        let State::Occupied(value) = &slot.state else {
            return None;
        };
        Some((
            Handle {
                index,
                generation: slot.generation,
            },
            value,
        ))
    }

    /// Mutable access to the value for `handle`, or `None` if stale.
    #[must_use]
    pub fn get_mut(&mut self, handle: Handle) -> Option<&mut T> {
        match self.slots.get_mut(handle.index as usize) {
            Some(Slot {
                generation,
                state: State::Occupied(value),
            }) if *generation == handle.generation => Some(value),
            _ => None,
        }
    }

    /// Removes and returns the value for `handle`, or `None` if stale.
    pub fn remove(&mut self, handle: Handle) -> Option<T> {
        let slot = self.slots.get_mut(handle.index as usize)?;
        if slot.generation != handle.generation || matches!(slot.state, State::Free { .. }) {
            return None;
        }
        let next_generation = slot.generation.checked_add(1);
        let state = core::mem::replace(
            &mut slot.state,
            State::Free {
                next: self.free_head,
            },
        );
        // Retire exhausted slots so an old epoll token can never become valid again.
        if let Some(next) = next_generation {
            slot.generation = next;
            self.free_head = Some(handle.index);
        }
        self.len -= 1;
        match state {
            State::Occupied(value) => Some(value),
            State::Free { .. } => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Full, Slab, Slot};

    #[test]
    fn insert_until_full_then_reuse() {
        let mut slots = [Slot::EMPTY, Slot::EMPTY];
        let mut slab = Slab::new(&mut slots);

        let a = slab.insert(1_u8);
        let b = slab.insert(2_u8);
        assert!(a.is_ok() && b.is_ok());
        assert_eq!(slab.insert(3_u8), Err(Full(3)));
        assert_eq!(slab.len(), 2);

        let (Ok(a), Ok(b)) = (a, b) else { return };
        assert_eq!(slab.remove(a), Some(1));
        assert_eq!(slab.get(a), None, "stale handle must not resolve");
        assert_eq!(slab.get(b), Some(&2));

        let c = slab.insert(4_u8);
        assert!(c.is_ok());
        if let Ok(c) = c {
            assert_eq!(c.index(), a.index(), "freed slot is reused");
            assert_ne!(c, a, "reused slot gets a new generation");
            assert_eq!(slab.get(c), Some(&4));
        }
    }

    #[test]
    fn l5_exhausted_generation_never_aliases() {
        let mut slots = [Slot::EMPTY];
        slots[0].generation = u32::MAX;
        let mut slab = Slab::new(&mut slots);
        let last = super::Handle::from_token(0xffff_ffff_0000_0000);
        assert_eq!(slab.insert(7), Ok(last));
        assert_eq!(last.token(), 0xffff_ffff_0000_0000);
        assert_eq!(slab.remove(last), Some(7));
        assert_eq!(slab.insert(9), Err(Full(9)));
        assert_eq!(slab.get(last), None);
    }

    #[test]
    fn empty_backing_store_is_always_full() {
        let mut slots: [Slot<u8>; 0] = [];
        let mut slab = Slab::new(&mut slots);
        assert_eq!(slab.insert(1), Err(Full(1)));
        assert!(slab.is_empty());
    }
}
