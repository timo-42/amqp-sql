//! AMQP 0-9-1 frame boundaries and per-channel Basic content sequences.
//! A frame borrows the receive buffer until the caller consumes it.

pub mod connection;
pub mod death;
pub mod delivery;
pub mod distribution;
pub mod headers;
pub mod publish;
pub mod queue;
pub mod topology;

const END: u8 = 0xce;
const OVERHEAD: usize = 8;
/// Maximum total frame size before connection.tune-ok.
pub const PRE_TUNE_MAX: u32 = 4096;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    FrameTooLarge,
    UnknownType,
    InvalidChannel,
    InvalidLength,
    InvalidExpiration,
    InvalidDistribution,
    InvalidEnd,
    OutputFull,
    UnexpectedFrame,
    MessageTooLarge,
}

/// Wire type. Class-specific arguments are decoded separately.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum Kind {
    Method = 1,
    Header = 2,
    Body = 3,
    Heartbeat = 8,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Frame<'a> {
    pub kind: Kind,
    pub channel: u16,
    pub payload: &'a [u8],
}

fn size(kind: Kind, channel: u16, len: usize, max: u32) -> Result<usize, Error> {
    let total = len.checked_add(OVERHEAD).ok_or(Error::FrameTooLarge)?;
    if total > max as usize {
        return Err(Error::FrameTooLarge);
    }
    match kind {
        Kind::Heartbeat if channel != 0 => Err(Error::InvalidChannel),
        Kind::Heartbeat if len != 0 => Err(Error::InvalidLength),
        Kind::Header | Kind::Body if channel == 0 => Err(Error::InvalidChannel),
        Kind::Method if len < 4 => Err(Error::InvalidLength),
        Kind::Header if len < 14 => Err(Error::InvalidLength),
        _ => Ok(total),
    }
}

/// Validate the prefix and return the total wire length before reading the payload.
/// # Errors
/// Invalid type, channel, length or frame limit.
pub fn prefix(input: &[u8], max: u32) -> Result<Option<(Kind, u16, usize)>, Error> {
    let Some((&[tag, hi, lo, a, b, c, d], _)) = input.split_first_chunk::<7>() else {
        return Ok(None);
    };
    let kind = match tag {
        1 => Kind::Method,
        2 => Kind::Header,
        3 => Kind::Body,
        8 => Kind::Heartbeat,
        _ => return Err(Error::UnknownType),
    };
    let channel = u16::from_be_bytes([hi, lo]);
    let len = u32::from_be_bytes([a, b, c, d]) as usize;
    let total = size(kind, channel, len, max)?;
    Ok(Some((kind, channel, total)))
}

impl<'a> Frame<'a> {
    /// Returns one frame and the untouched suffix, or None for a partial read.
    /// The seven-byte prefix suffices to reject an excessive size (I2, I4).
    ///
    /// # Errors
    /// Malformed frame envelope or size above the current limit.
    pub fn decode(input: &'a [u8], max: u32) -> Result<Option<(Self, &'a [u8])>, Error> {
        let Some((kind, channel, total)) = prefix(input, max)? else {
            return Ok(None);
        };
        let Some(rest) = input.get(7..) else {
            return Ok(None);
        };
        let len = total - OVERHEAD;
        let Some((payload, &[end, ref suffix @ ..])) = rest.split_at_checked(len) else {
            return Ok(None);
        };
        if end != END {
            return Err(Error::InvalidEnd);
        }
        Ok(Some((
            Self {
                kind,
                channel,
                payload,
            },
            suffix,
        )))
    }

    /// Writes a complete frame. On failure the destination is unchanged.
    ///
    /// # Errors
    /// Invalid envelope, negotiated limit exceeded or insufficient output space.
    pub fn encode(self, out: &mut [u8], max: u32) -> Result<usize, Error> {
        let total = size(self.kind, self.channel, self.payload.len(), max)?;
        let len = u32::try_from(self.payload.len()).map_err(|_| Error::FrameTooLarge)?;
        let (dst, _) = out.split_at_mut_checked(total).ok_or(Error::OutputFull)?;
        let (prefix, rest) = dst.split_first_chunk_mut::<7>().ok_or(Error::OutputFull)?;
        let (end, payload) = rest.split_last_mut().ok_or(Error::OutputFull)?;
        let [hi, lo] = self.channel.to_be_bytes();
        let [a, b, c, d] = len.to_be_bytes();
        *prefix = [self.kind as u8, hi, lo, a, b, c, d];
        payload.copy_from_slice(self.payload);
        *end = END;
        Ok(total)
    }
}

/// One in-flight basic.publish. Allocate its destination from the message pool
/// after accepting the method. Drop this borrow to cancel on channel close.
#[derive(Debug)]
pub struct Content<'a> {
    state: Assembly,
    buffer: &'a mut [u8],
}

/// Cursor into a message pool slot. Use the same slot for the full sequence.
#[derive(Debug)]
pub struct Assembly {
    channel: u16,
    written: usize,
    properties: usize,
    total: Option<usize>,
}

/// Complete wire content. Validate the Basic properties (including the flag
/// word) before routing. Completion makes no durability promise.
#[derive(Debug, Eq, PartialEq)]
pub struct Message<'a> {
    pub properties: &'a [u8],
    pub body: &'a [u8],
}

impl<'a> Content<'a> {
    /// The supplied slot bounds properties and body together.
    ///
    /// # Errors
    /// Channel zero is reserved for connection methods.
    pub fn new(channel: u16, buffer: &'a mut [u8]) -> Result<Self, Error> {
        Ok(Self {
            state: Assembly::new(channel)?,
            buffer,
        })
    }
    /// # Errors
    /// Invalid content sequence or slot capacity exceeded.
    pub fn push(&mut self, frame: Frame<'_>) -> Result<bool, Error> {
        self.state.push(frame, self.buffer)
    }
    #[must_use]
    pub fn message(&self) -> Option<Message<'_>> {
        self.state.message(self.buffer)
    }
}

impl Assembly {
    /// # Errors
    /// Channel zero cannot carry content.
    pub fn new(channel: u16) -> Result<Self, Error> {
        if channel == 0 {
            return Err(Error::InvalidChannel);
        }
        Ok(Self {
            channel,
            written: 0,
            properties: 0,
            total: None,
        })
    }

    /// Accept the content header followed by exactly the declared body bytes.
    /// Returns true on completion, including for a zero-byte body.
    ///
    /// # Errors
    /// Wrong channel, sequence, class, weight or size. Errors leave the slot unchanged.
    pub fn push(&mut self, frame: Frame<'_>, buffer: &mut [u8]) -> Result<bool, Error> {
        if frame.channel != self.channel {
            return Err(Error::InvalidChannel);
        }
        let (bytes, total) = match (self.total, frame.kind) {
            (None, Kind::Header) => {
                let Some((&[0, 60, 0, 0], rest)) = frame.payload.split_first_chunk::<4>() else {
                    return Err(Error::UnexpectedFrame);
                };
                let (length, props) = rest.split_first_chunk::<8>().ok_or(Error::InvalidLength)?;
                if props.len() < 2 {
                    return Err(Error::InvalidLength);
                }
                let body = usize::try_from(u64::from_be_bytes(*length))
                    .map_err(|_| Error::MessageTooLarge)?;
                let total = body
                    .checked_add(props.len())
                    .filter(|n| *n <= buffer.len())
                    .ok_or(Error::MessageTooLarge)?;
                (props, total)
            }
            (Some(total), Kind::Body) if self.written < total && !frame.payload.is_empty() => {
                (frame.payload, total)
            }
            _ => return Err(Error::UnexpectedFrame),
        };
        let end = self
            .written
            .checked_add(bytes.len())
            .filter(|n| *n <= total)
            .ok_or(Error::InvalidLength)?;
        let dst = buffer
            .get_mut(self.written..end)
            .ok_or(Error::MessageTooLarge)?;
        dst.copy_from_slice(bytes);
        if self.total.is_none() {
            self.properties = end;
        }
        self.written = end;
        self.total = Some(total);
        Ok(end == total)
    }

    /// Borrow the assembled message only once all its bytes have arrived.
    #[must_use]
    pub fn message<'a>(&self, buffer: &'a [u8]) -> Option<Message<'a>> {
        if self.total? != self.written {
            return None;
        }
        let (properties, body) = buffer
            .get(..self.written)?
            .split_at_checked(self.properties)?;
        Some(Message { properties, body })
    }
}

impl core::fmt::Display for Error {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str(match self {
            Self::FrameTooLarge => "frame exceeds frame-max",
            Self::UnknownType => "unknown frame type",
            Self::InvalidChannel => "invalid channel for frame",
            Self::InvalidDistribution => "invalid distribution headers",
            Self::InvalidExpiration => "invalid expiration",
            Self::InvalidLength => "invalid payload length",
            Self::InvalidEnd => "invalid frame terminator",
            Self::OutputFull => "insufficient output capacity",
            Self::UnexpectedFrame => "unexpected frame in content sequence",
            Self::MessageTooLarge => "message exceeds slot capacity",
        })
    }
}
impl core::error::Error for Error {}
