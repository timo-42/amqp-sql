//! Receiver settle mode second. Only the peer's settlement is outstanding.
//! Durable windows checkpoint tag retirement before credit replenishment.
use super::super::INCOMING_WINDOW;
use super::{Action, Error, Fields, Link, Session, Value, outbound, transactions};

#[derive(Debug, Default, PartialEq, Eq)]
enum Recovery {
    #[default]
    Clean,
    PeerMap,
    Dirty,
}

#[derive(Debug, Default)]
pub(super) struct Window {
    ids: [Option<u32>; INCOMING_WINDOW as usize],
    deadlines: [u64; INCOMING_WINDOW as usize],
    tags: [[u8; 32]; INCOMING_WINDOW as usize],
    lengths: [u8; INCOMING_WINDOW as usize],
    states: [u8; INCOMING_WINDOW as usize],
    recovering: u8,
    recovery: Recovery,
    // The first retained publication reserves a snapshot in the batch.
    command: Option<u8>,
    pub(super) replay: bool,
    pending: usize,
    pub(super) current: bool,
}

impl Window {
    pub(super) fn intersects(&self, first: u32, last: u32) -> bool {
        self.ids
            .iter()
            .flatten()
            .any(|id| id.wrapping_sub(first) <= last.wrapping_sub(first))
    }

    pub(super) fn held(&self) -> u8 {
        self.ids.iter().fold(0, |n, id| n + u8::from(id.is_some()))
    }

    // Session delivery IDs die with the endpoint. Keep only the stable
    // tags, terminal outcomes and original settlement deadlines.
    pub(super) fn suspend(&mut self) -> bool {
        if self
            .ids
            .iter()
            .zip(self.states)
            .any(|(id, state)| id.is_some() && state == 0x34)
        {
            return false;
        }
        for (i, id) in self.ids.iter_mut().enumerate() {
            if id.take().is_some() {
                self.recovering |= 1 << i;
            }
        }
        self.replay = false;
        true
    }

    fn match_tag(&self, tag: &[u8]) -> Option<usize> {
        self.tags
            .iter()
            .zip(self.lengths)
            .enumerate()
            .find_map(|(i, (bytes, size))| {
                (self.recovering & (1 << i) != 0 && bytes.get(..usize::from(size)) == Some(tag))
                    .then_some(i)
            })
    }

    fn visit<const RESTORE: bool>(
        map: Value<'_>,
        mut entry: impl FnMut(usize, &[u8], Option<u8>) -> Result<(), Error>,
    ) -> Result<(), Error> {
        use super::types;
        if !matches!(map.tag, 0xc1 | 0xd1) {
            return Err(Error::Encoding);
        }
        let mut data = map.data;
        let count = types::number(&mut data, map.tag == 0xd1)? as usize;
        let mut seen: [Option<&[u8]>; INCOMING_WINDOW as usize] = [None; INCOMING_WINDOW as usize];
        if !count.is_multiple_of(2) || count / 2 > seen.len() {
            return Err(Error::Encoding);
        }
        for i in 0..count / 2 {
            let tag = types::value(&mut data)?.binary()?;
            if tag.len() > 32 || seen.contains(&Some(tag)) {
                return Err(Error::Encoding);
            }
            *seen.get_mut(i).ok_or(Error::Encoding)? = Some(tag);
            let state = if let Some(rest) = data.strip_prefix(b"@") {
                data = rest;
                None
            } else {
                let (code, mut fields) = Fields::read(&mut data)?;
                if RESTORE && code == 0x34 {
                    // A previous connection's transaction ID cannot enlist
                    // work here. Only the stored outcome resolves this tag.
                    transactions::id(fields.required()?)?;
                    if let Some((code, outcome)) = fields.optional_described()? {
                        outbound::terminal(code, outcome, None)?;
                    }
                    fields.finish()?;
                    None
                } else {
                    outbound::terminal(code, fields, None)?;
                    Some(code)
                }
            };
            entry(i, tag, state)?;
        }
        if !data.is_empty() {
            return Err(Error::Encoding);
        }
        Ok(())
    }

    fn finish_map(out: &mut [u8], mut pos: usize, keep: u8) -> Result<usize, Error> {
        use super::properties::put;
        if keep == 0 {
            pos = 0;
            put(out, &mut pos, b"\xc1\x01\0")?;
        } else {
            let mut start = 0;
            put(out, &mut start, &[0xd1])?;
            put(
                out,
                &mut start,
                &u32::try_from(pos - 5)
                    .map_err(|_| Error::Capacity)?
                    .to_be_bytes(),
            )?;
            put(out, &mut start, &(2 * keep.count_ones()).to_be_bytes())?;
        }
        Ok(pos)
    }

    // Before lookup these slots hold the sender's complete map, in peer order.
    pub(super) fn capture(&mut self, map: Option<Value<'_>>) -> Result<(), Error> {
        let Some(map) = map else { return Ok(()) };
        self.recovery = Recovery::PeerMap;
        Self::visit::<true>(map, |i, tag, state| {
            super::super::copy(self.tags.get_mut(i).ok_or(Error::Capacity)?, tag)?;
            *self.lengths.get_mut(i).ok_or(Error::Capacity)? =
                u8::try_from(tag.len()).map_err(|_| Error::Capacity)?;
            *self.states.get_mut(i).ok_or(Error::Capacity)? = state.unwrap_or(0);
            self.recovering |= 1 << i;
            Ok(())
        })
    }

    fn tag(&self, i: usize) -> Result<&[u8], Error> {
        self.tags
            .get(i)
            .and_then(|b| b.get(..usize::from(*self.lengths.get(i)?)))
            .ok_or(Error::Sequence)
    }

    // A snapshot consists of at most eight length, tag and outcome triples.
    // The pending slot goes last so the append can fill the outcome atomically.
    fn snapshot(&self, pending: bool, committing: bool, out: &mut [u8]) -> Result<usize, Error> {
        use super::properties::put;
        let mut pos = 0;
        for (i, id) in self.ids.iter().enumerate() {
            if id.is_some() || self.recovering & (1 << i) != 0 {
                let state = match *self.states.get(i).ok_or(Error::Sequence)? {
                    state @ (0x24 | 0x26) => state,
                    // Until discharge commits, connection loss means rollback.
                    0x34 => {
                        if committing {
                            0x24
                        } else {
                            0x26
                        }
                    }
                    _ => return Err(Error::Sequence),
                };
                put(
                    out,
                    &mut pos,
                    &[*self.lengths.get(i).ok_or(Error::Sequence)?],
                )?;
                put(out, &mut pos, self.tag(i)?)?;
                put(out, &mut pos, &[state])?;
            }
        }
        if pending {
            put(
                out,
                &mut pos,
                &[*self.lengths.get(self.pending).ok_or(Error::Sequence)?],
            )?;
            put(out, &mut pos, self.tag(self.pending)?)?;
            put(out, &mut pos, &[0])?;
        }
        Ok(pos)
    }

    fn restore(&mut self, mut stored: &[u8], out: &mut [u8]) -> Result<usize, Error> {
        use super::properties::put;
        let mut seen = [None; INCOMING_WINDOW as usize];
        let mut keep = 0u8;
        if self.recovery != Recovery::PeerMap && !stored.is_empty() {
            return Err(Error::Sequence);
        }
        for i in 0..seen.len() {
            let Some((&len, rest)) = stored.split_first() else {
                break;
            };
            let (tag, tail) = rest
                .split_at_checked(usize::from(len))
                .ok_or(Error::Encoding)?;
            let (&code, tail) = tail.split_first().ok_or(Error::Encoding)?;
            if len > 32 || !matches!(code, 0x24 | 0x26) || seen.contains(&Some(tag)) {
                return Err(Error::Encoding);
            }
            *seen.get_mut(i).ok_or(Error::Encoding)? = Some(tag);
            stored = tail;
            if let Some(slot) = self.match_tag(tag) {
                let state = self.states.get_mut(slot).ok_or(Error::Sequence)?;
                if *state != 0 && *state != code {
                    return Err(Error::Sequence);
                }
                *state = code;
                keep |= 1 << slot;
            }
        }
        if !stored.is_empty() {
            return Err(Error::Encoding);
        }
        self.recovering = keep;
        let supplied = self.recovery == Recovery::PeerMap;
        self.recovery = if seen.iter().flatten().count() == keep.count_ones() as usize {
            Recovery::Clean
        } else {
            Recovery::Dirty
        };
        if !supplied {
            return super::super::copy(out, b"@");
        }
        let mut pos = 9;
        for (i, (&len, &state)) in self.lengths.iter().zip(&self.states).enumerate() {
            if keep & (1 << i) != 0 {
                put(out, &mut pos, &[0xa0, len])?;
                put(out, &mut pos, self.tag(i)?)?;
                put(out, &mut pos, &[0, 0x53, state, 0x45])?;
            }
        }
        Self::finish_map(out, pos, keep)
    }

    // Validate the entire peer map before retiring any absent slots.
    pub(super) fn reconcile(&mut self, map: Value<'_>, out: &mut [u8]) -> Result<usize, Error> {
        let mut keep = 0u8;
        let mut pos = 9;
        Self::visit::<false>(map, |_, tag, state| {
            use super::properties::put;
            let Some(slot) = self.match_tag(tag) else {
                return Ok(());
            };
            let outcome = *self.states.get(slot).ok_or(Error::Sequence)?;
            if state.is_some_and(|s| s != outcome) {
                return Err(Error::Encoding);
            }
            keep |= 1 << slot;
            put(
                out,
                &mut pos,
                &[0xa0, u8::try_from(tag.len()).map_err(|_| Error::Capacity)?],
            )?;
            put(out, &mut pos, tag)?;
            put(out, &mut pos, &[0, 0x53, outcome, 0x45])?;
            Ok(())
        })?;
        let pos = Self::finish_map(out, pos, keep)?;
        if self.recovering != keep {
            self.recovery = Recovery::Dirty;
        }
        for (i, deadline) in self.deadlines.iter_mut().enumerate() {
            if keep & (1 << i) == 0 {
                *deadline = 0;
            }
        }
        self.recovering = keep;
        Ok(pos)
    }

    pub(super) fn awaiting_map(&self) -> bool {
        self.recovering != 0
    }

    pub(super) fn resume_transfer(&mut self, id: u32, tag: &[u8]) -> Option<&'static [u8]> {
        // Even a sender-only replay spends credit until its last fragment.
        if self.ids.iter().all(Option::is_some) {
            return Some(b"amqp:link:transfer-limit-exceeded");
        }
        if self.conflicts(id, tag) {
            return Some(b"amqp:invalid-field");
        }
        self.replay = true;
        self.pending = self.match_tag(tag).unwrap_or(self.ids.len());
        None
    }

    pub(super) fn matches_outcome(&self, code: u8) -> bool {
        self.states
            .get(self.pending)
            .is_none_or(|&known| known == code)
    }

    pub(super) fn replay_outcome(
        &mut self,
        settled: bool,
    ) -> Result<Option<super::Outcome>, Error> {
        self.replay = false;
        if self.pending == self.ids.len() {
            return Ok(None);
        }
        let state = *self.states.get(self.pending).ok_or(Error::Sequence)?;
        self.recovering &= !(1 << self.pending);
        if settled || !self.current {
            self.recovery = Recovery::Dirty;
            *self
                .deadlines
                .get_mut(self.pending)
                .ok_or(Error::Sequence)? = 0;
        }
        Ok(Some(if state == 0x24 {
            super::Outcome::Accepted
        } else {
            super::Outcome::Released
        }))
    }

    fn conflicts(&self, id: u32, tag: &[u8]) -> bool {
        for ((held, size), bytes) in self.ids.iter().zip(self.lengths).zip(&self.tags) {
            if let Some(previous) = held
                && (*previous == id
                    || (usize::from(size) == tag.len()
                        && match tag {
                            [byte] => bytes.first() == Some(byte),
                            _ => bytes.starts_with(tag),
                        }))
            {
                return true;
            }
        }
        false
    }

    // A link carries at most one partial delivery. Reserve its tag in a
    // vacant slot but keep it out of the committed settlement window until
    // the outcome is sent. Dispositions can free other slots in between.
    pub(super) fn prepare(&mut self, id: u32, tag: &[u8]) -> Result<Option<&'static [u8]>, Error> {
        self.replay = false;
        let vacant = if self.recovering == 0 {
            self.ids.iter().position(Option::is_none)
        } else {
            if self.match_tag(tag).is_some() {
                return Ok(Some(b"amqp:invalid-field"));
            }
            self.ids
                .iter()
                .enumerate()
                .find_map(|(i, id)| (id.is_none() && self.recovering & (1 << i) == 0).then_some(i))
        };
        let Some(slot) = vacant else {
            return Ok(Some(b"amqp:link:transfer-limit-exceeded"));
        };
        let len = u8::try_from(tag.len()).map_err(|_| Error::Capacity)?;
        if self.conflicts(id, tag) {
            return Ok(Some(b"amqp:invalid-field"));
        }
        super::super::copy(self.tags.get_mut(slot).ok_or(Error::Sequence)?, tag)?;
        *self.lengths.get_mut(slot).ok_or(Error::Sequence)? = len;
        self.pending = slot;
        Ok(None)
    }

    pub(super) fn record(&mut self, id: u32, state: u8) -> Result<(), Error> {
        let slot = self.ids.get_mut(self.pending).ok_or(Error::Sequence)?;
        if slot.is_some() {
            return Err(Error::Sequence);
        }
        *self.states.get_mut(self.pending).ok_or(Error::Sequence)? = state;
        *slot = Some(id);
        if state == 0x34 {
            self.recovery = Recovery::Dirty;
        }
        Ok(())
    }

    pub(super) fn arm(&mut self, now: u64) {
        for (i, (id, end)) in self.ids.iter().zip(&mut self.deadlines).enumerate() {
            if *end == 0 && (id.is_some() || self.recovering & (1 << i) != 0) {
                *end = now.saturating_add(30_000_000_000);
            }
        }
    }

    pub(super) fn expired(&self, now: u64) -> bool {
        self.deadlines.iter().any(|&end| end != 0 && now >= end)
    }
}

impl Link {
    /// Whether this target persists unsettled outcomes across connections.
    #[must_use]
    pub fn durable_outcomes(&self) -> bool {
        self.target_expiry() == Some(outbound::Expiry::Outcomes)
    }

    /// Whether sender settlement has changed a stored recovery window.
    #[must_use]
    pub fn checkpoint_due(&self) -> bool {
        self.durable_outcomes()
            && !self.closing
            && self
                .endpoint
                .publisher()
                .is_some_and(|w| w.recovery == Recovery::Dirty)
    }

    /// Record a definitive rollback or unroutable lookup before reporting Released.
    pub fn checkpoint_release(&mut self) {
        if let Some(w) = self.endpoint.publisher_mut() {
            w.recovery = Recovery::Dirty;
        }
    }

    /// Mark retirement durable after the database commits.
    pub fn checkpointed(&mut self) {
        if let Some(w) = self.endpoint.publisher_mut() {
            w.recovery = Recovery::Clean;
        }
    }

    /// Serialize the current durable window, optionally adding the pending publication.
    /// # Errors
    /// Invalid link state or short output.
    pub fn outcome_snapshot(&self, publishing: bool, out: &mut [u8]) -> Result<usize, Error> {
        if !self.durable_outcomes() {
            return Ok(0);
        }
        let w = self.endpoint.publisher().ok_or(Error::Sequence)?;
        if publishing && (self.delivery.is_none() || !w.current) {
            return Ok(0);
        }
        w.snapshot(publishing, false, out)
    }

    /// Index of the lease-guarded operation reserved for this publisher.
    #[must_use]
    pub fn outcome_command(&self) -> Option<usize> {
        self.endpoint.publisher()?.command.map(usize::from)
    }

    /// Reserve one commit-time snapshot per durable publisher, even when
    /// several transfers enlist in the same local transaction.
    #[must_use]
    pub fn needs_outcome_command(&self) -> bool {
        self.durable_outcomes()
            && self.transaction.is_some()
            && self.delivery.is_some()
            && self
                .endpoint
                .publisher()
                .is_some_and(|w| w.current && w.command.is_none())
    }

    /// Retain the command until the local transaction has resolved.
    /// # Errors
    /// Not a durable, unsettled transactional publish or a duplicate reservation.
    pub fn reserve_outcomes(&mut self, command: usize) -> Result<(), Error> {
        if !self.needs_outcome_command() {
            return Err(Error::Sequence);
        }
        let window = self.endpoint.publisher_mut().ok_or(Error::Sequence)?;
        window.command = Some(u8::try_from(command).map_err(|_| Error::Capacity)?);
        Ok(())
    }

    /// Build the window for successful discharge using only still-held tags.
    /// # Errors
    /// Missing reservation, invalid slot or insufficient output.
    pub fn committed_outcomes(&self, out: &mut [u8]) -> Result<usize, Error> {
        let window = self
            .endpoint
            .publisher()
            .filter(|w| w.command.is_some())
            .ok_or(Error::Sequence)?;
        window.snapshot(false, true, out)
    }

    /// Resolve provisional outcomes after the coordinator determines the result.
    pub fn resolve_publications(&mut self, abort: bool) {
        if let Some(window) = self.endpoint.publisher_mut() {
            window.command = None;
            for state in &mut window.states {
                if *state == 0x34 {
                    *state = if abort { 0x26 } else { 0x24 };
                }
            }
        }
    }

    /// Restore committed outcomes into a newly acquired publisher lease.
    /// # Errors
    /// Corrupt database row, missing session or insufficient output.
    pub fn recover_target(
        &mut self,
        sessions: &[Session],
        id: i64,
        stored: &[u8],
        maximum: usize,
        pressure: Option<u64>,
        out: &mut [u8],
    ) -> Result<usize, Error> {
        if id <= 0 || self.target_id != 0 || self.closing || !self.durable_outcomes() {
            return Err(Error::Sequence);
        }
        let mut encoded = [0; 313];
        let n = match self
            .endpoint
            .publisher_mut()
            .ok_or(Error::Sequence)?
            .restore(stored, &mut encoded)
        {
            Ok(n) => n,
            Err(Error::Sequence) => {
                return self.respond(sessions, b"amqp:precondition-failed", out);
            }
            Err(e) => return Err(e),
        };
        let fields = 41
            + usize::from(self.name_len)
            + usize::from(self.address_len)
            + self.terminus_overhead()
            + n;
        if fields + if fields > 254 { 20 } else { 14 } > maximum {
            return self.respond(sessions, b"amqp:resource-limit-exceeded", out);
        }
        self.pressure_until = pressure.map_or(0, |now| now.saturating_add(30_000_000_000));
        self.target_id = id;
        self.publisher_reply(sessions, b"", encoded.get(..n).ok_or(Error::Capacity)?, out)
    }

    pub(super) fn receiver_mode(&mut self, mode: Option<u8>, starting: bool) -> bool {
        let Some(window) = self.endpoint.publisher_mut() else {
            return mode.unwrap_or(0) == 0;
        };
        if starting {
            window.current = true;
        }
        match mode {
            None => true,
            Some(0) => {
                window.current = false;
                true
            }
            Some(1) => window.current,
            _ => false,
        }
    }
}

/// Continue a session-wide disposition after flushing a full output buffer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PublisherCredit {
    channel: u16,
    first: u32,
    span: u32,
    next: usize,
}

impl PublisherCredit {
    fn contains(self, id: u32) -> bool {
        id.wrapping_sub(self.first) <= self.span
    }

    /// Returns bytes written and whether more Flow frames remain. Drain
    /// before processing another frame or reusing any link slots.
    /// # Errors
    /// Invalid session, changed link table or insufficient output.
    pub fn write(
        &mut self,
        sessions: &[Session],
        links: &mut [Option<Link>],
        out: &mut [u8],
    ) -> Result<(usize, bool), Error> {
        let session = sessions
            .get(usize::from(self.channel))
            .ok_or(Error::Sequence)?;
        let mut written = 0;
        for slot in links.get_mut(self.next..).ok_or(Error::Sequence)? {
            if let Some(link) = slot.as_mut().filter(|l| {
                l.channel == self.channel && !l.closing && l.endpoint.sender().is_none()
            }) {
                if link.partial.is_some() && link.delivery.is_some_and(|id| self.contains(id)) {
                    link.delivery = None;
                }
                if let Some(window) = link.endpoint.publisher_mut()
                    && window.ids.iter().flatten().any(|&id| self.contains(id))
                {
                    let tail = out.get_mut(written..).ok_or(Error::Capacity)?;
                    // 14 bytes of framing, four uints and three smalluints.
                    if tail.len() < 40 {
                        if written != 0 {
                            return Ok((written, true));
                        }
                        return Err(Error::Capacity);
                    }
                    window.recovery = Recovery::Dirty;
                    for (id, end) in window.ids.iter_mut().zip(&mut window.deadlines) {
                        if id.is_some_and(|i| self.contains(i)) {
                            *id = None;
                            *end = 0;
                        }
                    }
                    written += link.flow(session, tail)?;
                }
            }
            self.next += 1;
        }
        Ok((written, false))
    }
}

pub(super) fn disposition(
    channel: u16,
    (first, last): (u32, u32),
    mut fields: Fields<'_>,
    sessions: &[Session],
    links: &mut [Option<Link>],
    out: &mut [u8],
) -> Result<Action, Error> {
    let span = last.wrapping_sub(first);
    let settled = fields
        .next()?
        .map(Value::boolean)
        .transpose()?
        .unwrap_or(false);
    if let Some((code, mut state)) = fields.optional_described()? {
        if code == 0x34 {
            transactions::id(state.required()?)?;
            if let Some((code, outcome)) = state.optional_described()? {
                outbound::terminal(code, outcome, None)?;
            }
            state.finish()?;
        } else {
            outbound::terminal(code, state, None)?;
        }
    }
    fields.next()?.map(Value::boolean).transpose()?;
    fields.finish()?;
    if !settled {
        return Ok(Action::Reply(0));
    }
    let mut cursor = PublisherCredit {
        channel,
        first,
        span,
        next: 0,
    };
    let (length, more) = cursor.write(sessions, links, out)?;
    Ok(if more {
        Action::MoreCredit { length, cursor }
    } else {
        Action::Reply(length)
    })
}
