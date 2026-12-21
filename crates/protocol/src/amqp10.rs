//! AMQP 1.0 SASL and transport. One input unit per call, no buffered credentials.
mod link;
mod types;
use crate::{AMQP_1_0, AMQP_1_0_SASL, Access, plain_response};
pub(crate) const BODY_TYPE: &[u8] = b"amqp-1.0";
pub use link::management;
pub use link::{
    Action, Command, FilterKind, Link, Outcome, Payloads, PublisherCredit, command,
    compile_selector, decode_message, decode_with_expiry, validate_body,
};
use types::{Fields, Value};

pub const HEARTBEAT: [u8; 8] = [0, 0, 0, 8, 2, 0, 0, 0];
// Limit the peer's transfer burst. Dispatch still processes frames serially.
const INCOMING_WINDOW: u8 = 8;
pub const IDLE_MS: u32 = 30_000;

// Open fields 4 through 9. Offer anonymous relay. Leave locales and desired capabilities null.
// The fields map has symbol keys and string values, matching the identity
// advertised by Connection.Start on AMQP 0-9-1.
const IDENTITY: &[u8] = b"\xa3\x07product\xa1\x08amqp-sql\
                          \xa3\x08platform\xa1\x04Rust\
                          \xa3\x07version\xa1";
const VERSION: &[u8] = env!("CARGO_PKG_VERSION").as_bytes();
const IDENTITY_LEN: usize = IDENTITY.len() + 1 + VERSION.len();
#[allow(clippy::cast_possible_truncation)] // The list8 bound includes both shorter lengths.
const OPEN_TAIL: [u8; 31 + IDENTITY_LEN] = {
    let mut tail = [0; 31 + IDENTITY_LEN];
    // Count byte and the first four encoded fields occupy 20 bytes.
    assert!(20 + tail.len() <= u8::MAX as usize);
    let (idle, rest) = tail.split_at_mut(5);
    let [a, b, c, d] = IDLE_MS.to_be_bytes();
    idle.copy_from_slice(&[0x70, a, b, c, d]);
    let (caps, rest) = rest.split_at_mut(22);
    caps.copy_from_slice(b"@@\xe0\x12\x01\xa3\x0fANONYMOUS-RELAY");
    let (header, rest) = rest.split_at_mut(4);
    header.copy_from_slice(&[0x40, 0xc1, (1 + IDENTITY_LEN) as u8, 6]);
    let (fields, rest) = rest.split_at_mut(IDENTITY.len());
    fields.copy_from_slice(IDENTITY);
    let (length, value) = rest.split_at_mut(1);
    length.copy_from_slice(&[VERSION.len() as u8]);
    value.copy_from_slice(VERSION);
    tail
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Frame,
    Encoding,
    Capacity,
    Sequence,
}
impl core::fmt::Display for Error {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str(match self {
            Self::Frame => "invalid AMQP 1.0 frame header",
            Self::Encoding => "invalid AMQP 1.0 value",
            Self::Capacity => "AMQP 1.0 transport capacity exhausted",
            Self::Sequence => "invalid AMQP 1.0 performative sequence",
        })
    }
}
impl core::error::Error for Error {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Init,
    Header,
    Open,
    Ready,
    Closing,
    Done,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Session {
    pub remote: Option<u16>,
    pub ending: Option<u64>,
    pub next_incoming: u32,
    pub next_outgoing: u32,
    /// Last next-incoming-id reported by the peer for our Transfer frames.
    pub peer_next_incoming: u32,
    pub next_send_id: u32,
    pub incoming_window: u32,
    /// Already requested a Flow update during this zero-window interval.
    pub window_requested: bool,
    pub outgoing_window: u32,
    pub peer_handle_max: u32,
    pub next_delivery: Option<u32>,
}

#[derive(Debug)]
pub struct Connection {
    phase: Phase,
    session_change: Option<(u16, bool)>,
    user: Option<u32>,
    container: [u8; 255],
    container_len: u8,
    anonymous: Option<core::num::NonZeroU32>,
    external: bool,
    frame_max: u32,
    channel_max: u16,
    link_limit: u32,
    peer_channels: u16,
    peer_frame: u32,
    idle_ms: u32,
}

/// Validate a complete frame header before reading the rest from the peer.
/// # Errors
/// Invalid size, offset, frame type, channel or negotiated limits.
pub fn size(prefix: &[u8], sasl: bool, maximum: u32, channel_max: u16) -> Result<usize, Error> {
    let &[a, b, c, d, offset, kind, hi, lo] = prefix.first_chunk::<8>().ok_or(Error::Frame)?;
    let length = u32::from_be_bytes([a, b, c, d]);
    if length > maximum
        || offset < 2
        || u32::from(offset) * 4 > length
        || kind != u8::from(sasl)
        || u16::from_be_bytes([hi, lo]) > channel_max
    {
        return Err(Error::Frame);
    }
    Ok(length as usize)
}

fn copy(out: &mut [u8], data: &[u8]) -> Result<usize, Error> {
    out.get_mut(..data.len())
        .ok_or(Error::Capacity)?
        .copy_from_slice(data);
    Ok(data.len())
}

// Performative with a compact numeric descriptor and a list8 or list32 of fields.
fn encode(
    out: &mut [u8],
    channel: u16,
    code: u8,
    count: u8,
    parts: &[&[u8]],
) -> Result<usize, Error> {
    let wide = parts
        .iter()
        .try_fold(0usize, |sum, p| sum.checked_add(p.len()))
        .ok_or(Error::Capacity)?
        > 254;
    let mut pos = if wide { 20 } else { 14 };
    for part in parts {
        pos += copy(out.get_mut(pos..).ok_or(Error::Capacity)?, part)?;
    }
    let len = if wide {
        0
    } else {
        u8::try_from(pos - 13).map_err(|_| Error::Capacity)?
    };
    let [a, b, c, d] = u32::try_from(pos)
        .map_err(|_| Error::Capacity)?
        .to_be_bytes();
    let [hi, lo] = channel.to_be_bytes();
    copy(
        out,
        &[
            a,
            b,
            c,
            d,
            2,
            u8::from(code >= 0x40),
            hi,
            lo,
            0,
            0x53,
            code,
            0xc0,
            len,
            count,
        ],
    )?;
    if wide {
        let header = out.get_mut(11..20).ok_or(Error::Capacity)?;
        let size = u32::try_from(pos - 16)
            .map_err(|_| Error::Capacity)?
            .to_be_bytes();
        header.copy_from_slice(&[0xd0, size[0], size[1], size[2], size[3], 0, 0, 0, count]);
    }
    Ok(pos)
}

fn close(out: &mut [u8], condition: &[u8]) -> Result<usize, Error> {
    if condition.is_empty() {
        return encode(out, 0, 0x18, 0, &[]);
    }
    error_frame(out, 0, 0x18, condition)
}

fn error_frame(out: &mut [u8], channel: u16, code: u8, condition: &[u8]) -> Result<usize, Error> {
    let n = u8::try_from(condition.len()).map_err(|_| Error::Capacity)?;
    let size = n.checked_add(3).ok_or(Error::Capacity)?;
    encode(
        out,
        channel,
        code,
        1,
        &[&[0, 0x53, 0x1d, 0xc0, size, 1, 0xa3, n], condition],
    )
}

fn sasl_init(mut fields: Fields<'_>) -> Result<(&[u8], &[u8]), Error> {
    let mechanism = fields.required()?.symbol()?;
    let initial = fields
        .next()?
        .map(Value::binary)
        .transpose()?
        .unwrap_or_default();
    if let Some(host) = fields.next()? {
        host.string()?;
    }
    fields.finish()?;
    Ok((mechanism, initial))
}

/// Extract credentials from a complete SASL Init for asynchronous verification.
#[must_use]
pub fn credentials(input: &[u8]) -> Option<(&[u8], &[u8])> {
    let (b"PLAIN", initial) = login(input)? else {
        return None;
    };
    plain_response(initial)
}

/// Accept an empty EXTERNAL authorization identity or the mapped account itself.
#[must_use]
pub fn external(input: &[u8], account: &[u8]) -> bool {
    matches!(login(input),Some((b"EXTERNAL", identity)) if !account.is_empty() && (identity.is_empty() || identity == account))
}

fn login(input: &[u8]) -> Option<(&[u8], &[u8])> {
    if size(input, true, 512, 0).ok()? != input.len() {
        return None;
    }
    let offset = usize::from(*input.get(4)?) * 4;
    let (0x41, fields) = Fields::decode(input.get(offset..)?).ok()? else {
        return None;
    };
    sasl_init(fields).ok()
}

impl Connection {
    /// Emit the final broker shutdown frame.
    /// # Errors
    /// The output buffer must hold the close frame.
    pub fn shutdown(&mut self, out: &mut [u8]) -> Result<usize, Error> {
        let n = close(out, b"amqp:connection:forced")?;
        self.phase = Phase::Done;
        Ok(n)
    }

    /// Start after the client SASL protocol header. Send the matching
    /// header and mechanisms in one write.
    /// # Errors
    /// Invalid configured limits or short output.
    pub fn start(
        maximum: u32,
        sessions: u16,
        links: u32,
        out: &mut [u8],
    ) -> Result<(Self, usize), Error> {
        Self::start_with_anonymous(maximum, sessions, links, None, out)
    }

    /// Offer SASL ANONYMOUS only when supplied with an explicit principal.
    /// The trace string never supplies a username or password.
    /// # Errors
    /// Invalid configured limits or short output.
    pub fn start_with_anonymous(
        maximum: u32,
        sessions: u16,
        links: u32,
        anonymous: Option<core::num::NonZeroU32>,
        out: &mut [u8],
    ) -> Result<(Self, usize), Error> {
        Self::offer(maximum, sessions, links, anonymous, false, out)
    }

    /// Offer only SASL EXTERNAL on a certificate-authenticated transport.
    /// # Errors
    /// Invalid limits or insufficient output.
    pub fn start_external(
        maximum: u32,
        sessions: u16,
        links: u32,
        out: &mut [u8],
    ) -> Result<(Self, usize), Error> {
        Self::offer(maximum, sessions, links, None, true, out)
    }

    fn offer(
        maximum: u32,
        sessions: u16,
        links: u32,
        anonymous: Option<core::num::NonZeroU32>,
        external: bool,
        out: &mut [u8],
    ) -> Result<(Self, usize), Error> {
        let mut connection = Self::configured(maximum, sessions, links)?;
        connection.anonymous = anonymous;
        connection.external = external;
        let n = copy(out, &AMQP_1_0_SASL)?;
        let m = encode(
            out.get_mut(n..).ok_or(Error::Capacity)?,
            0,
            0x40,
            1,
            &[if external {
                b"\xe0\x0b\x01\xa3\x08EXTERNAL"
            } else if anonymous.is_some() {
                b"\xe0\x12\x02\xa3\x05PLAIN\x09ANONYMOUS"
            } else {
                b"\xe0\x08\x01\xa3\x05PLAIN"
            }],
        )?;
        Ok((connection, n + m))
    }

    /// Accept a direct AMQP header for an explicitly authorized anonymous
    /// principal. The peer must still pass vhost authorization on Open.
    /// # Errors
    /// Invalid configured limits or short output.
    pub fn start_direct(
        maximum: u32,
        sessions: u16,
        links: u32,
        principal: core::num::NonZeroU32,
        out: &mut [u8],
    ) -> Result<(Self, usize), Error> {
        let mut connection = Self::configured(maximum, sessions, links)?;
        connection.user = Some(principal.get());
        connection.phase = Phase::Open;
        Ok((connection, copy(out, &AMQP_1_0)?))
    }

    fn configured(maximum: u32, sessions: u16, links: u32) -> Result<Self, Error> {
        if maximum < 512 || sessions == 0 || links == 0 {
            return Err(Error::Capacity);
        }
        Ok(Self {
            phase: Phase::Init,
            session_change: None,
            user: None,
            container: [0; 255],
            container_len: 0,
            anonymous: None,
            external: false,
            frame_max: maximum,
            channel_max: sessions - 1,
            link_limit: links,
            peer_channels: u16::MAX,
            peer_frame: u32::MAX,
            idle_ms: 0,
        })
    }

    #[must_use]
    pub const fn peer_frame(&self) -> u32 {
        self.peer_frame
    }

    #[must_use]
    pub const fn phase(&self) -> Phase {
        self.phase
    }
    #[must_use]
    pub const fn peer_idle_ms(&self) -> u32 {
        self.idle_ms
    }

    /// # Errors
    /// Invalid frame prefix or protocol header for the current phase.
    pub fn input_size(&self, data: &[u8]) -> Result<usize, Error> {
        match self.phase {
            Phase::Init => size(data, true, 512, 0),
            Phase::Header if data == AMQP_1_0 => Ok(8),
            // Consume a bounded frame before sending a channel framing error.
            Phase::Open => size(data, false, 512, u16::MAX),
            Phase::Ready => size(data, false, self.frame_max, u16::MAX),
            Phase::Closing => size(data, false, self.frame_max, self.channel_max),
            Phase::Done | Phase::Header => Err(Error::Sequence),
        }
    }

    fn authenticate(
        &mut self,
        fields: Fields<'_>,
        access: &impl Access,
        out: &mut [u8],
    ) -> Result<usize, Error> {
        let (mechanism, initial) = sasl_init(fields)?;
        self.user = match mechanism {
            b"EXTERNAL" if self.external => access.external(initial),
            b"PLAIN" if !self.external => plain_response(initial)
                .and_then(|(user, password)| access.authenticate(user, password)),
            b"ANONYMOUS" if crate::valid_trace(initial) => {
                self.anonymous.map(core::num::NonZeroU32::get)
            }
            _ => None,
        };
        let failed = self.user.is_none();
        self.phase = if failed { Phase::Done } else { Phase::Header };
        encode(out, 0, 0x44, 1, &[&[0x50, u8::from(failed)]])
    }

    fn open_reply(&self, out: &mut [u8]) -> Result<usize, Error> {
        encode(
            out,
            0,
            0x10,
            10,
            &[
                b"\xa1\x08amqp-sql\x40\x70",
                &self.frame_max.to_be_bytes(),
                &[0x60],
                &self.channel_max.to_be_bytes(),
                &OPEN_TAIL,
            ],
        )
    }

    fn reject_frame(&mut self, out: &mut [u8], condition: &[u8]) -> Result<usize, Error> {
        let start = match self.phase {
            Phase::Open => self.open_reply(out)?,
            Phase::Ready => 0,
            _ => return Err(Error::Sequence),
        };
        let n = close(out.get_mut(start..).ok_or(Error::Capacity)?, condition)?;
        self.phase = Phase::Closing;
        Ok(start + n)
    }

    /// Report a corrupt frame prefix after Open. The next frame boundary
    /// is unknown, so close the socket after flushing this reply.
    /// # Errors
    /// The connection is outside Ready or the output is too short.
    pub fn framing_error(&mut self, out: &mut [u8]) -> Result<usize, Error> {
        if self.phase != Phase::Ready {
            return Err(Error::Sequence);
        }
        let n = close(out, b"amqp:connection:framing-error")?;
        self.phase = Phase::Done;
        Ok(n)
    }

    /// Reject a malformed performative after the AMQP header exchange.
    /// # Errors
    /// The connection cannot send a Close or the output is too short.
    pub fn decode_error(&mut self, out: &mut [u8]) -> Result<usize, Error> {
        self.reject_frame(out, b"amqp:decode-error")
    }

    /// Empty when the Open identity cannot key a durable source.
    #[must_use]
    pub fn container_id(&self) -> &[u8] {
        self.container
            .get(..usize::from(self.container_len))
            .unwrap_or_default()
    }

    fn open(
        &mut self,
        mut fields: Fields<'_>,
        access: &impl Access,
        out: &mut [u8],
    ) -> Result<usize, Error> {
        let cid = fields.required()?.string()?;
        if let Ok(len) = u8::try_from(cid.len()) {
            copy(&mut self.container, cid)?;
            self.container_len = len;
        }
        let hostname = fields
            .next()?
            .map(Value::string)
            .transpose()?
            .unwrap_or_default();
        let host = hostname.strip_prefix(b"vhost:").unwrap_or(b"/");
        self.peer_frame = fields
            .next()?
            .map(Value::uint)
            .transpose()?
            .unwrap_or(u32::MAX);
        self.peer_channels = fields
            .next()?
            .map(Value::ushort)
            .transpose()?
            .unwrap_or(u16::MAX);
        self.idle_ms = fields.next()?.map(Value::uint).transpose()?.unwrap_or(0);
        for _ in 0..4 {
            if let Some(v) = fields.next()? {
                v.symbols()?;
            }
        }
        if let Some(v) = fields.next()? {
            v.properties()?;
        }
        fields.finish()?;
        let n = self.open_reply(out)?;
        let condition: &[u8] = if !self.user.is_some_and(|id| access.authorize(id, host)) {
            b"amqp:unauthorized-access"
        } else if self.peer_frame < 512 {
            b"amqp:connection:framing-error"
        } else if (1..500).contains(&self.idle_ms) {
            b"amqp:invalid-field"
        } else {
            self.phase = Phase::Ready;
            return Ok(n);
        };
        self.phase = Phase::Closing;
        Ok(n + close(out.get_mut(n..).ok_or(Error::Capacity)?, condition)?)
    }

    fn begin(
        &mut self,
        remote: u16,
        mut fields: Fields<'_>,
        sessions: &mut [Session],
        out: &mut [u8],
    ) -> Result<usize, Error> {
        if fields.next()?.is_some() || sessions.iter().any(|s| s.remote == Some(remote)) {
            return Err(Error::Sequence);
        }
        let session = Session {
            remote: Some(remote),
            ending: None,
            next_delivery: None,
            next_outgoing: 0,
            peer_next_incoming: 0,
            next_send_id: 0,
            next_incoming: fields.required()?.uint()?,
            incoming_window: fields.required()?.uint()?,
            window_requested: false,
            outgoing_window: fields.required()?.uint()?,
            peer_handle_max: fields
                .next()?
                .map(Value::uint)
                .transpose()?
                .unwrap_or(u32::MAX),
        };
        for _ in 0..2 {
            if let Some(v) = fields.next()? {
                v.symbols()?;
            }
        }
        if let Some(v) = fields.next()? {
            v.properties()?;
        }
        fields.finish()?;
        let (index, slot) = sessions
            .iter_mut()
            .take(usize::from(self.peer_channels) + 1)
            .enumerate()
            .find(|(_, s)| s.remote.is_none())
            .ok_or(Error::Capacity)?;
        let local = u16::try_from(index).map_err(|_| Error::Capacity)?;
        let n = encode(
            out,
            local,
            0x11,
            5,
            &[
                &[0x60],
                &remote.to_be_bytes(),
                &[0x43, 0x52, INCOMING_WINDOW, 0x52, 1, 0x70],
                // Handles are opaque labels, never slot indices.
                &u32::MAX.to_be_bytes(),
            ],
        )?;
        *slot = session;
        self.session_change = Some((local, true));
        Ok(n)
    }

    /// Local channel and direction of the last successful Begin or End.
    pub fn take_session_change(&mut self) -> Option<(u16, bool)> {
        self.session_change.take()
    }

    /// Append End to an unflushed Begin when admission fails. Keep the
    /// channel mapped until the peer's End arrives or the deadline passes.
    /// # Errors
    /// Missing session, repeated rejection or insufficient output.
    pub fn reject_session(
        sessions: &mut [Session],
        channel: u16,
        deadline: u64,
        out: &mut [u8],
    ) -> Result<usize, Error> {
        let session = sessions
            .get_mut(usize::from(channel))
            .ok_or(Error::Sequence)?;
        if session.remote.is_none() || session.ending.is_some() {
            return Err(Error::Sequence);
        }
        let n = error_frame(out, channel, 0x17, b"amqp:resource-limit-exceeded")?;
        session.ending = Some(deadline);
        Ok(n)
    }

    /// Arm the peer response deadline after a session-scoped Flow error.
    /// # Errors
    /// The session is absent or has no newly issued End.
    pub fn arm_end(
        &mut self,
        sessions: &mut [Session],
        channel: u16,
        deadline: u64,
    ) -> Result<(), Error> {
        let session = sessions
            .get_mut(usize::from(channel))
            .ok_or(Error::Sequence)?;
        if session.ending != Some(0) || deadline == 0 {
            return Err(Error::Sequence);
        }
        session.ending = Some(deadline);
        self.session_change = Some((channel, false));
        Ok(())
    }

    /// Process one complete header or frame. Keep the same session slots
    /// for the entire connection. Discard the connection on any error.
    /// # Errors
    /// Malformed input, invalid state transition or short output.
    pub fn receive(
        &mut self,
        input: &[u8],
        access: &impl Access,
        sessions: &mut [Session],
        out: &mut [u8],
    ) -> Result<usize, Error> {
        self.session_change = None;
        if self.input_size(input)? != input.len() {
            return Err(Error::Frame);
        }
        if self.phase == Phase::Header {
            self.phase = Phase::Open;
            return copy(out, &AMQP_1_0);
        }
        let &[_, _, _, _, offset, _, hi, lo] = input.first_chunk::<8>().ok_or(Error::Frame)?;
        let channel = u16::from_be_bytes([hi, lo]);
        if (self.phase == Phase::Open && channel != 0) || channel > self.channel_max {
            return self.reject_frame(out, b"amqp:connection:framing-error");
        }
        let body = input.get(usize::from(offset) * 4..).ok_or(Error::Frame)?;
        if body.is_empty() && self.phase != Phase::Init {
            return Ok(0);
        }
        let (code, fields) = Fields::decode(body)?;
        match (self.phase, code, channel) {
            (Phase::Init, 0x41, 0) => self.authenticate(fields, access, out),
            (Phase::Open, 0x10, 0) => {
                sessions.fill(Session::default());
                self.open(fields, access, out)
            }
            (Phase::Ready | Phase::Closing, 0x18, 0) => {
                fields.error()?;
                let reply = self.phase == Phase::Ready;
                self.phase = Phase::Done;
                if reply { close(out, b"") } else { Ok(0) }
            }
            (Phase::Ready, 0x11, _) => self.begin(channel, fields, sessions, out),
            (Phase::Ready, 0x17, _) => {
                fields.error()?;
                let (index, slot) = sessions
                    .iter_mut()
                    .enumerate()
                    .find(|(_, s)| s.remote == Some(channel))
                    .ok_or(Error::Sequence)?;
                let rejected = slot.ending.is_some();
                *slot = Session::default();
                if rejected {
                    return Ok(0);
                }
                self.session_change =
                    Some((u16::try_from(index).map_err(|_| Error::Capacity)?, false));
                encode(
                    out,
                    u16::try_from(index).map_err(|_| Error::Capacity)?,
                    0x17,
                    0,
                    &[],
                )
            }
            (Phase::Ready, _, _) => {
                self.phase = Phase::Closing;
                close(out, b"amqp:not-implemented")
            }
            _ => Err(Error::Sequence),
        }
    }
}
