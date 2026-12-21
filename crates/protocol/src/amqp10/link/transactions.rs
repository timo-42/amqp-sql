//! Local transactions use one control link and binary, connection-scoped IDs.
use super::{Error, Fields, Link, Session, Value, encode, number, types};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Command {
    Declare,
    Discharge { id: u64, fail: bool },
}

pub(super) fn id(value: Value<'_>) -> Result<u64, Error> {
    // A foreign binary ID is well-formed, but can never name our batch.
    // Slab capacity is at most u32::MAX, so index u32::MAX cannot be live.
    Ok(value
        .binary()?
        .try_into()
        .map_or(u64::MAX, u64::from_be_bytes))
}

/// Decode one coordinator command, allowing ordered message metadata.
/// # Errors
/// Invalid section sequence, global identifier, unknown command or trailing bytes.
pub fn command(mut data: &[u8]) -> Result<Command, Error> {
    let mut previous = 0;
    for _ in 0..6 {
        let code = Fields::descriptor(&mut data)?;
        if code <= previous {
            return Err(Error::Encoding);
        }
        previous = code;
        if code == 0x77 {
            let (op, mut fields) = Fields::decode(data)?;
            let result = match op {
                0x31 if fields.next()?.is_none() => Command::Declare,
                0x32 => Command::Discharge {
                    id: id(fields.required()?)?,
                    fail: fields
                        .next()?
                        .map(Value::boolean)
                        .transpose()?
                        .unwrap_or(false),
                },
                _ => return Err(Error::Encoding),
            };
            fields.finish()?;
            return Ok(result);
        }
        let v = types::value(&mut data)?;
        match code {
            0x70 | 0x73 => {
                let mut fields = Fields::list(v)?;
                for _ in 0..if code == 0x70 { 5 } else { 13 } {
                    if fields.is_empty() {
                        break;
                    }
                    fields.next()?;
                }
                fields.finish()?;
            }
            0x71 | 0x72 => v.properties()?,
            0x74 => v.application_properties()?,
            _ => return Err(Error::Encoding),
        }
    }
    Err(Error::Encoding)
}

pub(super) fn target<'a>(fields: &mut Fields<'a>) -> Result<(Option<Fields<'a>>, bool), Error> {
    let Some((code, mut target)) = fields.optional_described()? else {
        return Ok((None, false));
    };
    match code {
        0x29 => Ok((Some(target), false)),
        0x30 => {
            if let Some(cap) = target.next()?
                && !cap.has_symbol(b"amqp:local-transactions")?
            {
                return Err(Error::Encoding);
            }
            target.finish()?;
            Ok((None, true))
        }
        _ => Err(Error::Encoding),
    }
}

pub(super) const COORDINATOR: &[u8] =
    b"\x00\x53\x30\xc0\x1d\x01\xe0\x1a\x01\xa3\x17amqp:local-transactions";

impl Link {
    /// Stop a publisher for an unknown transaction and restore its session
    /// window so other links can continue.
    /// # Errors
    /// Missing session, incorrect role or short output.
    pub fn unknown_transaction(
        &mut self,
        sessions: &[Session],
        out: &mut [u8],
    ) -> Result<usize, Error> {
        if self.transaction.take().is_none() {
            return Err(Error::Sequence);
        }
        let session = sessions
            .get(usize::from(self.channel))
            .ok_or(Error::Sequence)?;
        self.stop(session, b"amqp:transaction:unknown-id", out)
    }

    #[must_use]
    pub const fn failed_transaction(&self) -> Option<u64> {
        if self.closing { self.transaction } else { None }
    }

    #[must_use]
    pub const fn transaction_id(&self) -> Option<u64> {
        self.transaction
    }

    #[must_use]
    pub const fn coordinator(&self) -> bool {
        matches!(self.target, super::Target::Coordinator { .. }) && !self.closing
    }

    /// Reply to a declare or discharge after storage resolves its outcome.
    /// # Errors
    /// Invalid coordinator state or short output.
    pub fn controlled(
        &mut self,
        sessions: &[Session],
        result: Result<Option<u64>, &[u8]>,
        out: &mut [u8],
    ) -> Result<usize, Error> {
        if !self.coordinator() {
            return Err(Error::Sequence);
        }
        let session = sessions
            .get(usize::from(self.channel))
            .ok_or(Error::Sequence)?;
        let delivery = number(self.delivery.take().ok_or(Error::Sequence)?);
        let prefix = &[0x40, 0x41, 0, 0x53];
        let n = match result {
            Ok(Some(id)) => encode(
                out,
                self.channel,
                0x15,
                5,
                &[
                    &[0x41],
                    &delivery,
                    prefix,
                    &[0x33, 0xc0, 11, 1, 0xa0, 8],
                    &id.to_be_bytes(),
                ],
            )?,
            Ok(None) => encode(
                out,
                self.channel,
                0x15,
                5,
                &[&[0x41], &delivery, prefix, &[0x24, 0x45]],
            )?,
            Err(condition)
                if matches!(self.target, super::Target::Coordinator { reject: false }) =>
            {
                // Restore the session window when the peer answers Detach.
                self.target = super::Target::AwaitingCoordinatorDetach;
                return self.detach(condition, out);
            }
            Err(condition) => {
                let len = u8::try_from(condition.len()).map_err(|_| Error::Capacity)?;
                let outer = len.checked_add(9).ok_or(Error::Capacity)?;
                encode(
                    out,
                    self.channel,
                    0x15,
                    5,
                    &[
                        &[0x41],
                        &delivery,
                        prefix,
                        &[
                            0x25,
                            0xc0,
                            outer,
                            1,
                            0,
                            0x53,
                            0x1d,
                            0xc0,
                            len + 3,
                            1,
                            0xa3,
                            len,
                        ],
                        condition,
                    ],
                )?
            }
        };
        Ok(n + self.flow(session, out.get_mut(n..).ok_or(Error::Capacity)?)?)
    }
}
