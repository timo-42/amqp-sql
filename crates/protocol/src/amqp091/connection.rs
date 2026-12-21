//! Server-side AMQP 0-9-1 negotiation. Credentials borrow one receive frame
//! and never become part of the connection state.
use super::{Error, Frame, Kind, PRE_TUNE_MAX};

pub use crate::Access;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Phase {
    StartOk,
    TuneOk,
    Open,
    Ready,
    Closing,
    Done,
}

/// Server and negotiated transport limits.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Tune {
    pub channels: u16,
    pub frame_max: u32,
    pub heartbeat: u16,
}

#[derive(Debug)]
enum Publisher {
    Disabled,
    Eligible,
    Active,
    Blocked(u64),
}

/// Enter at 90% occupancy, resume at or below 70%. Integer comparisons
/// preserve distinct thresholds even for a single configured slot.
#[must_use]
pub fn buffer_pressure(previous: bool, used: u32, capacity: u32) -> bool {
    let used = u64::from(used) * 10;
    let capacity = u64::from(capacity);
    capacity != 0
        && if previous {
            used > capacity * 7
        } else {
            used >= capacity * 9
        }
}

/// Watermarks on publish capacity. One live session can serve all
/// operations. With two or more, leave one free for control traffic.
/// Call only for a configured database pool.
#[must_use]
pub fn database_pressure(previous: bool, online: u32, idle: u32) -> bool {
    let capacity = online.saturating_sub(u32::from(online > 1));
    online == 0 || buffer_pressure(previous, online.saturating_sub(idle), capacity)
}

#[derive(Debug)]
pub struct Session {
    publisher: Publisher,
    phase: Phase,
    tune: Tune,
    user: Option<u32>,
    anonymous: Option<core::num::NonZeroU32>,
    external: bool,
    pub cancel_notify: bool,
}

// Credential extraction skips client properties until after the SASL check.
fn long(input: &[u8]) -> Option<(&[u8], &[u8])> {
    let (len, rest) = input.split_first_chunk::<4>()?;
    rest.split_at_checked(u32::from_be_bytes(*len) as usize)
}
fn short(input: &[u8]) -> Option<(&[u8], &[u8])> {
    let (&len, rest) = input.split_first()?;
    rest.split_at_checked(len as usize)
}
// AMQPLAIN carries two field-table entries without the table length.
// Accept either order. Never skip unknown keys or duplicate credentials.
fn amqplain(response: &[u8]) -> Option<(&[u8], &[u8])> {
    let (first, rest) = short(response)?;
    let (a, rest) = long(rest.strip_prefix(b"S")?)?;
    let (second, rest) = short(rest)?;
    let (b, []) = long(rest.strip_prefix(b"S")?)? else {
        return None;
    };
    for field in [a, b] {
        if field.is_empty() || field.contains(&0) || core::str::from_utf8(field).is_err() {
            return None;
        }
    }
    match (first, second) {
        (b"LOGIN", b"PASSWORD") => Some((a, b)),
        (b"PASSWORD", b"LOGIN") => Some((b, a)),
        _ => None,
    }
}

fn sasl(input: &[u8]) -> Option<(&[u8], &[u8])> {
    let (_, rest) = long(input)?;
    let (mechanism, rest) = short(rest)?;
    let (response, rest) = long(rest)?;
    let (b"en_US", []) = short(rest)? else {
        return None;
    };
    Some((mechanism, response))
}

fn password<'a>((mechanism, response): (&[u8], &'a [u8])) -> Option<(&'a [u8], &'a [u8])> {
    match mechanism {
        b"PLAIN" => crate::plain_response(response),
        b"AMQPLAIN" => amqplain(response),
        _ => None,
    }
}

/// Extract credentials from a complete, channel-zero `StartOk` for asynchronous verification.
#[must_use]
pub fn credentials(input: &[u8]) -> Option<(&[u8], &[u8])> {
    password(login(input)?)
}

/// Accept an empty EXTERNAL authorization identity or the mapped account itself.
#[must_use]
pub fn external(input: &[u8], account: &[u8]) -> bool {
    matches!(login(input),Some((b"EXTERNAL", identity)) if !account.is_empty() && (identity.is_empty() || identity == account))
}

fn login(input: &[u8]) -> Option<(&[u8], &[u8])> {
    let (frame, rest) = Frame::decode(input, PRE_TUNE_MAX).ok()??;
    if frame.kind != Kind::Method || frame.channel != 0 || !rest.is_empty() {
        return None;
    }
    sasl(frame.payload.strip_prefix(&[0, 10, 0, 11])?)
}

fn method(channel: u16, payload: &[u8], out: &mut [u8]) -> Result<usize, Error> {
    Frame {
        kind: Kind::Method,
        channel,
        payload,
    }
    .encode(out, PRE_TUNE_MAX)
}

// Build the field table at compile time so package version changes also
// update both wire lengths. The capability table is common to all logins.
const PROPERTIES: &[u8] =
    b"\x0ccapabilitiesF\0\0\0\xa2\x12publisher_confirmst\x01\x0abasic.nackt\x01\
    \x16consumer_cancel_notifyt\x01\x1aexchange_exchange_bindingst\x01\x13consumer_prioritiest\x01\
    \x1cauthentication_failure_closet\x01\x12connection.blockedt\x01\x07productS\0\0\0\x08amqp-sql\x08platformS\0\0\0\x04Rust\x07versionS";
const VERSION: &[u8] = env!("CARGO_PKG_VERSION").as_bytes();
const AUTH: &[u8] = b"\0\0\0\x0ePLAIN AMQPLAIN\0\0\0\x05en_US";
const EXTERNAL_AUTH: &[u8] = b"\0\0\0\x08EXTERNAL\0\0\0\x05en_US";
const TEST_AUTH: &[u8] = b"\0\0\0\x18PLAIN AMQPLAIN ANONYMOUS\0\0\0\x05en_US";
const TABLE_LEN: usize = PROPERTIES.len() + 4 + VERSION.len();
#[allow(clippy::cast_possible_truncation)] // Both lengths fit in the pre-tune frame (checked below).
const fn start_frame<const N: usize>(mechanisms: &[u8]) -> [u8; N] {
    assert!(N <= PRE_TUNE_MAX as usize);
    let mut frame = [0; N];
    let (prefix, rest) = frame.split_at_mut(3);
    prefix.copy_from_slice(&[Kind::Method as u8, 0, 0]);
    let (length, rest) = rest.split_at_mut(4);
    length.copy_from_slice(&((N - super::OVERHEAD) as u32).to_be_bytes());
    let (method, rest) = rest.split_at_mut(6);
    method.copy_from_slice(b"\0\x0a\0\x0a\0\x09");
    let (length, rest) = rest.split_at_mut(4);
    length.copy_from_slice(&(TABLE_LEN as u32).to_be_bytes());
    let (fields, rest) = rest.split_at_mut(PROPERTIES.len());
    fields.copy_from_slice(PROPERTIES);
    let (length, rest) = rest.split_at_mut(4);
    length.copy_from_slice(&(VERSION.len() as u32).to_be_bytes());
    let (version, rest) = rest.split_at_mut(VERSION.len());
    version.copy_from_slice(VERSION);
    let (auth, end) = rest.split_at_mut(mechanisms.len());
    auth.copy_from_slice(mechanisms);
    end.copy_from_slice(&[super::END]);
    frame
}
const START: [u8; super::OVERHEAD + 10 + TABLE_LEN + AUTH.len()] = start_frame(AUTH);
const EXTERNAL_START: [u8; super::OVERHEAD + 10 + TABLE_LEN + EXTERNAL_AUTH.len()] =
    start_frame(EXTERNAL_AUTH);
const TEST_START: [u8; super::OVERHEAD + 10 + TABLE_LEN + TEST_AUTH.len()] = start_frame(TEST_AUTH);

impl Session {
    /// Write connection.start after protocol detection.
    /// # Errors
    /// Invalid server limits or insufficient send space.
    pub fn start(tune: Tune, out: &mut [u8]) -> Result<(Self, usize), Error> {
        Self::start_with_anonymous(tune, None, out)
    }

    /// Offer ANONYMOUS only when supplied an explicit principal.
    /// # Errors
    /// Invalid server limits or insufficient send space.
    pub fn start_with_anonymous(
        tune: Tune,
        anonymous: Option<core::num::NonZeroU32>,
        out: &mut [u8],
    ) -> Result<(Self, usize), Error> {
        Self::offer(tune, anonymous, false, out)
    }

    /// Offer only SASL EXTERNAL on a certificate-authenticated transport.
    /// # Errors
    /// Invalid limits or insufficient output.
    pub fn start_external(tune: Tune, out: &mut [u8]) -> Result<(Self, usize), Error> {
        Self::offer(tune, None, true, out)
    }

    fn offer(
        tune: Tune,
        anonymous: Option<core::num::NonZeroU32>,
        external: bool,
        out: &mut [u8],
    ) -> Result<(Self, usize), Error> {
        if tune.channels == 0 || tune.frame_max < PRE_TUNE_MAX || tune.heartbeat == 0 {
            return Err(Error::InvalidLength);
        }
        let n = if external {
            *out.first_chunk_mut::<{ EXTERNAL_START.len() }>()
                .ok_or(Error::OutputFull)? = EXTERNAL_START;
            EXTERNAL_START.len()
        } else if anonymous.is_some() {
            *out.first_chunk_mut::<{ TEST_START.len() }>()
                .ok_or(Error::OutputFull)? = TEST_START;
            TEST_START.len()
        } else {
            *out.first_chunk_mut::<{ START.len() }>()
                .ok_or(Error::OutputFull)? = START;
            START.len()
        };
        Ok((
            Self {
                phase: Phase::StartOk,
                tune,
                user: None,
                anonymous,
                external,
                cancel_notify: false,
                publisher: Publisher::Disabled,
            },
            n,
        ))
    }

    #[must_use]
    pub const fn phase(&self) -> Phase {
        self.phase
    }
    #[must_use]
    pub const fn tune(&self) -> Tune {
        self.tune
    }

    /// Mark an open connection when it first sends Basic.Publish.
    pub fn publishing(&mut self) {
        if self.phase == Phase::Ready && matches!(self.publisher, Publisher::Eligible) {
            self.publisher = Publisher::Active;
        }
    }

    /// Emit at most one channel-zero pressure transition. The caller
    /// provides monotonic nanoseconds and drains output before retrying.
    /// # Errors
    /// Insufficient output space for the method.
    pub fn pressure(&mut self, high: bool, now: u64, out: &mut [u8]) -> Result<usize, Error> {
        self.publisher_pressure(high, false, now, out)
    }

    /// Keep a single interval and deadline across overlapping alarms.
    /// # Errors
    /// Insufficient output space for the method.
    pub fn publisher_pressure(
        &mut self,
        buffers: bool,
        database: bool,
        now: u64,
        out: &mut [u8],
    ) -> Result<usize, Error> {
        if self.phase != Phase::Ready {
            return Ok(0);
        }
        match (&self.publisher, buffers || database) {
            (Publisher::Active, true) => {
                let reason: &[u8] = if buffers {
                    b"\0\x0a\0\x3c\x0fmessage buffers"
                } else {
                    b"\0\x0a\0\x3c\x11database capacity"
                };
                let n = method(0, reason, out)?;
                self.publisher = Publisher::Blocked(now.saturating_add(30_000_000_000));
                Ok(n)
            }
            (Publisher::Blocked(_), false) => {
                let n = method(0, b"\0\x0a\0\x3d", out)?;
                self.publisher = Publisher::Active;
                Ok(n)
            }
            (Publisher::Blocked(until), true) if now >= *until => {
                let n = self.close(506, [0; 4], out)?;
                self.phase = Phase::Done;
                Ok(n)
            }
            _ => Ok(0),
        }
    }

    /// Terminate an open connection after losing frame synchronization.
    /// # Errors
    /// The session is not open, the error is unrelated to framing, or the
    /// output buffer cannot hold the close frame.
    pub fn frame_error(&mut self, error: Error, out: &mut [u8]) -> Result<usize, Error> {
        if self.phase != Phase::Ready {
            return Err(error);
        }
        let code = match error {
            Error::InvalidChannel => 505,
            Error::UnknownType
            | Error::InvalidEnd
            | Error::InvalidLength
            | Error::FrameTooLarge => 501,
            _ => return Err(error),
        };
        let n = self.close(code, [0; 4], out)?;
        self.phase = Phase::Done;
        Ok(n)
    }

    /// Emit the final broker shutdown frame.
    /// # Errors
    /// The output buffer must hold the close frame.
    pub fn shutdown(&mut self, out: &mut [u8]) -> Result<usize, Error> {
        let n = self.close(320, [0; 4], out)?;
        self.phase = Phase::Done;
        Ok(n)
    }

    fn close(&mut self, code: u16, failed: [u8; 4], out: &mut [u8]) -> Result<usize, Error> {
        let [hi, lo] = code.to_be_bytes();
        let [class_hi, class_lo, method_hi, method_lo] = failed;
        self.phase = Phase::Closing;
        method(
            0,
            &[
                0, 10, 0, 50, hi, lo, 0, class_hi, class_lo, method_hi, method_lo,
            ],
            out,
        )
    }

    fn authenticate(&self, args: &[u8], access: &impl Access) -> Option<u32> {
        match sasl(args) {
            Some((b"ANONYMOUS", trace)) if crate::valid_trace(trace) => {
                self.anonymous.map(core::num::NonZeroU32::get)
            }
            Some((b"EXTERNAL", identity)) if self.external => access.external(identity),
            Some(_) if self.external => None,
            Some(pair) => password(pair).and_then(|(u, p)| access.authenticate(u, p)),
            None => None,
        }
    }

    /// Process one complete frame. Returns the reply length, zero for no reply.
    /// The caller drains the reply before accepting another frame. Channel
    /// flags are a cleared, per-connection slice from the startup pool.
    ///
    /// # Errors
    /// On framing or buffer errors discard the connection.
    pub fn receive(
        &mut self,
        frame: Frame<'_>,
        access: &impl Access,
        channels: &mut [bool],
        out: &mut [u8],
    ) -> Result<usize, Error> {
        if self.phase == Phase::Done {
            return Err(Error::UnexpectedFrame);
        }
        if self.phase == Phase::Closing {
            return self.receive_closing(frame, out);
        }
        if frame.kind == Kind::Heartbeat
            && frame.channel == 0
            && frame.payload.is_empty()
            && self.phase == Phase::Ready
        {
            return Ok(0);
        }
        if frame.kind != Kind::Method {
            return self.close(505, [0; 4], out);
        }
        let (&id, args) = frame
            .payload
            .split_first_chunk::<4>()
            .ok_or(Error::InvalidLength)?;
        if frame.channel != 0 {
            if self.phase != Phase::Ready
                || frame.channel > self.tune.channels
                || id.starts_with(&[0, 10])
            {
                return self.close(504, id, out);
            }
            return self.channel(frame.channel, id, args, channels, out);
        }
        if id == [0, 10, 0, 50] && valid_close(args) {
            self.phase = Phase::Done;
            return method(0, &[0, 10, 0, 51], out);
        }
        match (self.phase, id) {
            (Phase::StartOk, [0, 10, 0, 11]) => {
                let user = self.authenticate(args, access);
                let flags = long(args)
                    .ok_or(Error::InvalidLength)
                    .and_then(|(properties, _)| super::publish::client_properties(properties));
                let Some(user) = user else {
                    if flags.is_ok_and(|f| f.failure_close) {
                        return self.close(403, id, out);
                    }
                    self.phase = Phase::Done;
                    return Ok(0);
                };
                let flags = flags?;
                self.cancel_notify = flags.cancel_notify;
                if flags.blocked {
                    self.publisher = Publisher::Eligible;
                }
                self.user = Some(user);
                self.phase = Phase::TuneOk;
                let [ch_hi, ch_lo] = self.tune.channels.to_be_bytes();
                let [c, d, e, f] = self.tune.frame_max.to_be_bytes();
                let [hb_hi, hb_lo] = self.tune.heartbeat.to_be_bytes();
                method(
                    0,
                    &[0, 10, 0, 30, ch_hi, ch_lo, c, d, e, f, hb_hi, hb_lo],
                    out,
                )
            }
            (Phase::TuneOk, [0, 10, 0, 31]) => {
                let Some(tune) = self.tune.negotiate(args) else {
                    return self.close(501, id, out);
                };
                self.tune = tune;
                self.phase = Phase::Open;
                Ok(0)
            }
            (Phase::Open, [0, 10, 0, 40]) => {
                // Pika sends the legacy insist bit. Both bit values are valid.
                let Some((vhost, [0, 0 | 1])) = short(args) else {
                    return self.close(502, id, out);
                };
                if !self.user.is_some_and(|user| access.authorize(user, vhost)) {
                    return self.close(530, id, out);
                }
                self.phase = Phase::Ready;
                method(0, &[0, 10, 0, 41, 0], out)
            }
            (Phase::Ready, [0, 10, 0, 70]) => {
                // Both password backends have non-expiring credentials. Updating a
                // session secret cannot rotate an account or renew its grant.
                let Some((reason, [])) = long(args).and_then(|(_, rest)| short(rest)) else {
                    return self.close(502, id, out);
                };
                if reason.contains(&0) || core::str::from_utf8(reason).is_err() {
                    return self.close(502, id, out);
                }
                method(0, &[0, 10, 0, 71], out)
            }
            _ => self.close(503, id, out),
        }
    }

    fn receive_closing(&mut self, frame: Frame<'_>, out: &mut [u8]) -> Result<usize, Error> {
        if frame.kind != Kind::Method || frame.channel != 0 {
            return Ok(0);
        }
        let (&id, args) = frame
            .payload
            .split_first_chunk::<4>()
            .ok_or(Error::InvalidLength)?;
        match id {
            [0, 10, 0, 50] if valid_close(args) => {
                self.phase = Phase::Done;
                method(0, &[0, 10, 0, 51], out)
            }
            [0, 10, 0, 51] if args.is_empty() => {
                self.phase = Phase::Done;
                Ok(0)
            }
            _ => Ok(0),
        }
    }

    fn channel(
        &mut self,
        channel: u16,
        id: [u8; 4],
        args: &[u8],
        channels: &mut [bool],
        out: &mut [u8],
    ) -> Result<usize, Error> {
        let open = channels
            .get_mut(usize::from(channel) - 1)
            .ok_or(Error::InvalidChannel)?;
        match (*open, id, args) {
            (false, [0, 20, 0, 41], []) => Ok(0),
            (false, [0, 20, 0, 10], [0]) => {
                *open = true;
                method(channel, &[0, 20, 0, 11, 0, 0, 0, 0], out)
            }
            (true, [0, 20, 0, 40], _) if valid_close(args) => {
                *open = false;
                method(channel, &[0, 20, 0, 41], out)
            }
            (true, [0, 20, 0, 10], _) | (false, _, _) => self.close(504, id, out),
            (true, _, _) => self.close(540, id, out),
        }
    }
}

fn valid_close(args: &[u8]) -> bool {
    args.get(2..)
        .and_then(short)
        .is_some_and(|(_, tail)| tail.len() == 4)
}

impl Tune {
    fn negotiate(self, args: &[u8]) -> Option<Self> {
        let (channels, rest) = args.split_first_chunk::<2>()?;
        let (size, rest) = rest.split_first_chunk::<4>()?;
        let channels = u16::from_be_bytes(*channels);
        let frame_max = u32::from_be_bytes(*size);
        let heartbeat = u16::from_be_bytes(rest.try_into().ok()?);
        if channels == 0
            || channels > self.channels
            || !(PRE_TUNE_MAX..=self.frame_max).contains(&frame_max)
            || heartbeat == 0
        {
            return None;
        }
        Some(Self {
            channels,
            frame_max,
            heartbeat,
        })
    }
}
