//! Non-durable, link-owned queue termini. Storage ownership is independent
//! of the peer handle, which may change while this link is suspended.
use super::{Error, Fields, Link, Session, Support, Target, Value, types};

// All generated queues implement destructive consumption. Advertise the
// actual mode as a symbol array, independent of the requested encoding.
const fn properties(policy: u8) -> [u8; 59] {
    let mut bytes = *b"@@@A\xc1\x35\x04\xa3\x0flifetime-policy\0S+E\xa3\x14supported-dist-modes\xe0\x07\x01\xa3\x04move";
    bytes[26] = policy;
    bytes
}

pub(super) const fn tail(policy: u8) -> &'static [u8] {
    match policy {
        43 => &const { properties(43) },
        44 => &const { properties(44) },
        45 => &const { properties(45) },
        46 => &const { properties(46) },
        _ => &[],
    }
}

pub(super) fn request(
    dynamic: bool,
    properties: Option<Value<'_>>,
) -> Result<(u8, Support), Error> {
    let Some(map) = properties else {
        return Ok((if dynamic { 0x2b } else { 0 }, Support::Valid));
    };
    map.properties()?;
    if !dynamic {
        return Ok((0, Support::Invalid));
    }
    match lifetime(map) {
        Ok(Some(policy)) => Ok((policy, Support::Valid)),
        Ok(None) => Ok((0, Support::Unsupported)),
        Err(Error::Encoding) => Ok((0, Support::Invalid)),
        Err(error) => Err(error),
    }
}

// The caller has validated the entire map, including nested values.
// Distinguish unsupported requests from malformed standard properties.
fn lifetime(map: Value<'_>) -> Result<Option<u8>, Error> {
    let mut data = map.data;
    let count = types::number(&mut data, map.tag == 0xd1)?;
    let mut policy = None;
    let mut modes = false;
    for _ in 0..count / 2 {
        match types::value(&mut data)?.symbol()? {
            b"lifetime-policy" if policy.is_none() => {
                let (code, fields) = Fields::read(&mut data)?;
                if !(0x2b..=0x2e).contains(&code) {
                    return Err(Error::Encoding);
                }
                fields.finish()?;
                policy = Some(code);
            }
            b"supported-dist-modes" if !modes => {
                if !types::value(&mut data)?.only_symbol(b"move")? {
                    return Ok(None);
                }
                modes = true;
            }
            b"lifetime-policy" | b"supported-dist-modes" => return Err(Error::Encoding),
            _ => return Ok(None),
        }
    }
    Ok(Some(policy.unwrap_or(0x2b)))
}

impl Link {
    #[must_use]
    pub const fn dynamic(&self) -> bool {
        self.lifetime() != 0
    }

    /// The requested descriptor, or zero for an addressed link.
    #[must_use]
    pub const fn lifetime(&self) -> u8 {
        match self.target {
            Target::Dynamic { policy, .. } => policy,
            _ => 0,
        }
    }

    #[must_use]
    pub const fn tracks_dynamic(&self) -> bool {
        matches!(self.target, Target::Dynamic { .. })
    }

    /// A link awaiting closing Detach no longer owns its queue.
    #[must_use]
    pub const fn owns_dynamic(&self) -> bool {
        self.tracks_dynamic() && !self.closing
    }

    pub(super) fn reattach(
        &mut self,
        candidate: &Self,
        address: Option<&[u8]>,
        map: Option<Value<'_>>,
        sessions: &[Session],
        maximum: usize,
        out: &mut [u8],
    ) -> Result<usize, Error> {
        // Preserve the link slot (and thus the database scope) while changing
        // the frame channel for both successful and declined reattachments.
        self.channel = candidate.channel;
        if self.endpoint.sender().is_some() {
            let address = match address {
                Some([]) if self.dynamic() && self.lifetime() == candidate.lifetime() => {
                    self.address.get(..usize::from(self.address_len))
                }
                other if !self.dynamic() && !candidate.dynamic() => other,
                _ => None,
            };
            let valid = address == self.address.get(..usize::from(self.address_len))
                && candidate
                    .endpoint
                    .sender()
                    .is_some_and(|s| s.expiry != super::outbound::Expiry::Detach);
            return self.resume(candidate, valid, map, maximum, out);
        }
        let matches_node = self.lifetime() == candidate.lifetime()
            && address
                == if self.dynamic() {
                    Some(&[][..])
                } else {
                    self.address.get(..usize::from(self.address_len))
                };
        let valid_state = self.target_expiry() == candidate.target_expiry();
        match &mut self.target {
            Target::Dynamic { suspended, .. } | Target::Fixed { suspended, .. } => {
                *suspended = false;
            }
            _ => return Err(Error::Sequence),
        }
        // The new endpoint supplies its own initial delivery count. The
        // generated name, database identity and membership stay with us.
        self.count = candidate.count;
        self.deadline = None;
        self.remote_handle = candidate.remote_handle;
        self.handle = candidate.handle;
        let condition: &[u8] = if matches_node
            && candidate.mode == self.mode
            && candidate.endpoint.publisher().is_some() == self.endpoint.publisher().is_some()
            && valid_state
        {
            b""
        } else {
            b"amqp:precondition-failed"
        };
        if !condition.is_empty() {
            return self.respond(sessions, condition, out);
        }
        let Some(map) = map else {
            if self
                .endpoint
                .publisher()
                .is_some_and(super::publisher::Window::awaiting_map)
            {
                return self.respond(sessions, b"amqp:precondition-failed", out);
            }
            return self.respond(sessions, b"", out);
        };
        // Map32 header and at most eight binary tags with terminal states.
        let mut encoded = [0; 9 + 8 * (2 + 32 + 4)];
        let unsettled = if let Some(window) = self.endpoint.publisher_mut() {
            let Ok(n) = window.reconcile(map, &mut encoded) else {
                return self.respond(sessions, b"amqp:precondition-failed", out);
            };
            encoded.get(..n).ok_or(Error::Capacity)?
        } else if matches!((map.tag, map.data), (0xc1, [0]) | (0xd1, [0, 0, 0, 0])) {
            b"\xc1\x01\0"
        } else {
            return self.respond(sessions, b"amqp:precondition-failed", out);
        };
        let fields = 41
            + usize::from(self.name_len)
            + usize::from(self.address_len)
            + self.terminus_overhead()
            + unsettled.len();
        if fields + if fields > 254 { 20 } else { 14 } > maximum {
            return self.respond(sessions, b"amqp:resource-limit-exceeded", out);
        }
        self.publisher_reply(sessions, b"", unsettled, out)
    }

    /// Reject a failed queue transaction without disclosing its proposed address.
    /// # Errors
    /// Invalid link, session or insufficient output.
    pub fn creation_failed(
        &mut self,
        sessions: &[Session],
        out: &mut [u8],
    ) -> Result<usize, Error> {
        if !self.dynamic() || self.endpoint.sender().is_some() {
            return Err(Error::Sequence);
        }
        self.respond(sessions, b"amqp:internal-error", out)
    }

    /// Form the reserved queue name before checking resource permissions.
    /// The instance and generation are non-repeating broker identifiers.
    /// # Errors
    /// Invalid link, repeated assignment or insufficient space.
    pub fn assign_dynamic(&mut self, instance: i64, generation: u64) -> Result<(), Error> {
        if !self.dynamic()
            || !self.owns_dynamic()
            || instance <= 0
            || generation == 0
            || self.node_len != 0
        {
            return Err(Error::Sequence);
        }
        let mut name = [0u8; 40];
        super::super::copy(&mut name, b"amq.dyn-")?;
        for (pair, byte) in name
            .get_mut(8..)
            .ok_or(Error::Capacity)?
            .chunks_exact_mut(2)
            .zip(
                instance
                    .to_be_bytes()
                    .into_iter()
                    .chain(generation.to_be_bytes()),
            )
        {
            let hex = |n: u8| if n < 10 { b'0' + n } else { b'a' + (n - 10) };
            super::super::copy(pair, &[hex(byte >> 4), hex(byte & 15)])?;
        }
        let mut address = [0; 48];
        super::super::copy(&mut address, b"/queues/")?;
        super::super::copy(address.get_mut(8..).ok_or(Error::Capacity)?, &name)?;
        self.set_node(&address, self.endpoint.sender().is_some())?;
        self.address_len = u8::try_from(super::super::copy(&mut self.address, &address)?)
            .map_err(|_| Error::Capacity)?;
        Ok(())
    }
}
