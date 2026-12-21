//! Deterministic routing over one vhost's committed adjacency lists.
//! A destination is a dense index in that vhost's exchange or queue pool.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Direct,
    Fanout,
    Topic,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Destination {
    Queue(usize),
    Exchange(usize),
}
#[derive(Debug, Clone, Copy)]
pub struct Binding<'a> {
    pub key: &'a [u8],
    pub destination: Destination,
}
#[derive(Debug, Clone, Copy)]
pub struct Exchange<'a> {
    pub kind: Kind,
    pub bindings: &'a [Binding<'a>],
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    KeyTooLong,
    InvalidDestination,
    Capacity,
    Depth,
}

fn words(key: &[u8]) -> impl Iterator<Item = &[u8]> {
    key.split(|&byte| byte == b'.')
        .take(if key.is_empty() { 0 } else { 256 })
}

/// Match a single binding. Empty key means zero words. Empty segments between
/// dots are words. Wildcards are special only when they occupy a whole word.
///
/// # Errors
/// A key longer than the 255-byte short-string limit is rejected.
pub fn matches(kind: Kind, pattern: &[u8], key: &[u8]) -> Result<bool, Error> {
    if pattern.len() > 255 || key.len() > 255 {
        return Err(Error::KeyTooLong);
    }
    match kind {
        Kind::Direct => return Ok(pattern == key),
        Kind::Fanout => return Ok(true),
        Kind::Topic => {}
    }
    // reachable[i] means the previous pattern prefix matched i input words.
    // One forward pass per binding word, at most 256, independent of how
    // many ways adjacent '#' words can match. No recursion or backtracking.
    let mut reachable = [false; 257];
    reachable[0] = true;
    for part in words(pattern) {
        let mut diagonal = reachable[0];
        reachable[0] &= part == b"#";
        let mut left = reachable[0];
        for (cell, word) in reachable.iter_mut().skip(1).zip(words(key)) {
            let old = *cell;
            *cell = match part {
                b"#" => old || left,
                b"*" => diagonal,
                _ => diagonal && part == word,
            };
            diagonal = old;
            left = *cell;
        }
    }
    reachable
        .get(words(key).count())
        .copied()
        .ok_or(Error::KeyTooLong)
}

/// Scratch space from startup pools. Each exchange enters the FIFO at most
/// once. The result bitmap selects each queue at most once across all paths.
#[derive(Debug)]
pub struct Scratch<'a> {
    pub visited: &'a mut [bool],
    pub pending: &'a mut [usize],
    pub selected: &'a mut [bool],
}

impl Scratch<'_> {
    fn enqueue(&mut self, index: usize, count: &mut usize) -> Result<(), Error> {
        let seen = self
            .visited
            .get_mut(index)
            .ok_or(Error::InvalidDestination)?;
        if !*seen {
            *self.pending.get_mut(*count).ok_or(Error::Capacity)? = index;
            *seen = true;
            *count += 1;
        }
        Ok(())
    }

    /// Compute the complete delivery set before starting a publish transaction.
    /// The caller supplies exactly one selected bit per queue in this vhost.
    ///
    /// # Errors
    /// Invalid topology, key or insufficient scratch/depth. On failure no
    /// partial queue set survives.
    pub fn route(
        &mut self,
        exchanges: &[Exchange<'_>],
        source: usize,
        key: &[u8],
        max_depth: usize,
    ) -> Result<&[bool], Error> {
        self.selected.fill(false);
        self.visited.fill(false);
        if key.len() > 255 {
            return Err(Error::KeyTooLong);
        }
        if self.visited.len() != exchanges.len() {
            return Err(Error::Capacity);
        }
        if let Err(e) = self.walk(exchanges, source, key, max_depth) {
            self.selected.fill(false);
            return Err(e);
        }
        Ok(self.selected)
    }

    fn walk(
        &mut self,
        exchanges: &[Exchange<'_>],
        source: usize,
        key: &[u8],
        max_depth: usize,
    ) -> Result<(), Error> {
        let mut count = 0;
        self.enqueue(source, &mut count)?;
        let mut start = 0;
        for _ in 0..=max_depth.min(exchanges.len()) {
            let end = count;
            for pos in start..end {
                let index = *self.pending.get(pos).ok_or(Error::Capacity)?;
                let exchange = exchanges.get(index).ok_or(Error::InvalidDestination)?;
                for binding in exchange.bindings {
                    if !matches(exchange.kind, binding.key, key)? {
                        continue;
                    }
                    match binding.destination {
                        Destination::Exchange(next) => self.enqueue(next, &mut count)?,
                        Destination::Queue(q) => {
                            *self.selected.get_mut(q).ok_or(Error::InvalidDestination)? = true;
                        }
                    }
                }
            }
            if count == end {
                return Ok(());
            }
            start = end;
        }
        Err(Error::Depth)
    }
}
