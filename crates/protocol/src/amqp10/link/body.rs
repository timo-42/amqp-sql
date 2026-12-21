//! Preserve typed body sections in the Basic payload. Only the single
//! binary case needs conversion to a plain byte string.
use super::{Error, Fields, types};

/// The caller has consumed the first descriptor. Accept a homogeneous
/// run of data or sequence, or one value, then an optional final footer.
pub(super) fn sections(first: u8, mut data: &[u8]) -> Result<(), Error> {
    if !matches!(first, 0x75..=0x77) {
        return Err(Error::Encoding);
    }
    let mut code = first;
    for index in 0..=256 {
        if code == 0x78 {
            types::body_value(&mut data, code)?;
            return if data.is_empty() {
                Ok(())
            } else {
                Err(Error::Encoding)
            };
        }
        if index == 256 {
            return Err(Error::Capacity);
        }
        if code != first {
            return Err(Error::Encoding);
        }
        if code == 0x75 {
            types::value(&mut data)?.binary()?;
        } else {
            types::body_value(&mut data, code)?;
        }
        if data.is_empty() {
            return Ok(());
        }
        code = Fields::descriptor(&mut data)?;
        if first == 0x77 && code != 0x78 {
            return Err(Error::Encoding);
        }
    }
    Err(Error::Capacity)
}

/// Validate an encoded Basic payload before interpreting it as AMQP sections.
/// # Errors
/// Invalid type, mixed body kinds, malformed nested values or excessive sections.
pub fn validate_body(mut data: &[u8]) -> Result<(), Error> {
    if data.is_empty() {
        return Ok(());
    }
    sections(Fields::descriptor(&mut data)?, data)
}
