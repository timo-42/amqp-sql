//! Erlang phash2 for a proper list of binary routing keys (ADR 0094).
use super::Error;
use core::num::Wrapping as W;

// Jenkins' 32-bit mix. Wraparound is part of the hash definition.
fn mix(mut a: W<u32>, mut b: W<u32>, mut c: W<u32>) -> (W<u32>, W<u32>, W<u32>) {
    for (r, l, s) in [(13, 8, 13), (12, 16, 5), (3, 10, 15)] {
        a = (a - b - c) ^ (c >> r);
        b = (b - c - a) ^ (a << l);
        c = (c - a - b) ^ (b >> s);
    }
    (a, b, c)
}

fn binary(hash: W<u32>, key: &[u8]) -> Result<W<u32>, Error> {
    let len = u8::try_from(key.len()).map_err(|_| Error::Invalid)?;
    let mut c = hash + W(0x08d1_2e65);
    if key.is_empty() {
        return Ok(c);
    }
    let mut a = W(0x9e37_79b9);
    let mut b = a;
    let (blocks, tail) = key.as_chunks::<12>();
    let words = |block: &[u8; 12]| {
        let ([first, second, third], _) = block.as_chunks::<4>() else {
            return Err(Error::Invalid);
        };
        Ok([*first, *second, *third].map(u32::from_le_bytes).map(W))
    };
    for block in blocks {
        let [first, second, third] = words(block)?;
        (a, b, c) = mix(a + first, b + second, c + third);
    }
    // The final block reserves the low byte of the third word for length.
    let mut last = [0; 12];
    last.get_mut(..tail.len())
        .ok_or(Error::Invalid)?
        .copy_from_slice(tail);
    let [first, second, third] = words(&last)?;
    Ok(mix(a + first, b + second, c + (third << 8) + W(u32::from(len))).2)
}

fn routing_hash<'a>(keys: impl Iterator<Item = &'a [u8]>) -> Result<u32, Error> {
    let mut hash = W(0);
    let mut keys = keys.take(crate::amqp091::distribution::EXTRA + 2);
    hash = binary(hash, keys.next().ok_or(Error::Invalid)?)?;
    for (i, key) in keys.enumerate() {
        if i >= crate::amqp091::distribution::EXTRA {
            return Err(Error::Invalid);
        }
        hash = binary(hash, key)?;
    }
    // Hash the terminating nil and reduce to phash2's default range.
    let nil = W(0x3c6e_f372);
    let result = if hash.0 == 0 {
        3_468_870_702
    } else {
        mix(nil + W(2), nil, hash).2.0
    };
    Ok(result & 0x07ff_ffff)
}

/// Select one graph record from the ordered bindings, or none for an empty exchange.
/// # Errors
/// Invalid key list, malformed records or more bindings than configured.
pub fn modulus_target<'a, 'k>(
    rows: &'a [u8],
    keys: impl Iterator<Item = &'k [u8]>,
    limit: u32,
) -> Result<&'a [u8], Error> {
    let (records, rest) = rows.as_chunks::<10>();
    if !rest.is_empty() {
        return Err(Error::Invalid);
    }
    let count = u32::try_from(records.len()).map_err(|_| Error::Capacity)?;
    if count > limit {
        return Err(Error::Capacity);
    }
    let Some(index) = routing_hash(keys)?.checked_rem(count) else {
        return Ok(rows);
    };
    let record = records
        .get(usize::try_from(index).map_err(|_| Error::Capacity)?)
        .ok_or(Error::Invalid)?;
    if !record.ends_with(&[0, 0]) {
        return Err(Error::Invalid);
    }
    Ok(record)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn erlang_vectors() {
        // OTP 29, erlang:phash2([list_to_binary(lists:seq(0,N-1))]).
        let mut bytes = [0; 255];
        for (byte, value) in bytes.iter_mut().zip(0..=254) {
            *byte = value;
        }
        let expected: &[u8; 1024] = include_bytes!("phash2.bin");
        for (len, value) in expected.as_chunks::<4>().0.iter().enumerate() {
            assert_eq!(
                routing_hash(bytes.get(..len).into_iter()),
                Ok(u32::from_be_bytes(*value)),
                "length {len}"
            );
        }
        assert_eq!(
            routing_hash([&b"one"[..], b"two"].into_iter()),
            Ok(132_068_815)
        );
    }
}
