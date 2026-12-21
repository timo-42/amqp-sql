//! Password format for schema 24. Neither SQL nor client data selects the cost.
use argon2::{Algorithm, Argon2, Block, Params, Version};
use zeroize::Zeroize;

const KIB: u32 = 19 * 1024;
pub(crate) const MEMORY_BYTES: usize = KIB as usize * size_of::<Block>();
#[allow(clippy::disallowed_types)] // Startup or the offline account command only.
pub fn memory() -> Option<Vec<Block>> {
    let mut buffer = Vec::new();
    buffer.try_reserve_exact(KIB as usize).ok()?;
    buffer.resize_with(KIB as usize, Block::new);
    Some(buffer)
}

pub fn derive(password: &[u8], salt: &[u8; 16], blocks: &mut [Block]) -> Option<[u8; 32]> {
    let params = Params::new(KIB, 2, 1, Some(32)).ok()?;
    let hasher = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);
    let mut digest = [0; 32];
    let result = hasher.hash_password_into_with_memory(password, salt, &mut digest, &mut *blocks);
    for block in blocks {
        block.zeroize();
    }
    if result.is_err() {
        digest.zeroize();
        return None;
    }
    Some(digest)
}

/// Offline administration only. Returns None for an invalid password or insufficient memory.
#[must_use]
pub fn password_verifier(password: &[u8], salt: &[u8; 16]) -> Option<[u8; 32]> {
    if !(1..=255).contains(&password.len())
        || password.contains(&0)
        || core::str::from_utf8(password).is_err()
    {
        return None;
    }
    derive(password, salt, &mut memory()?)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn interop_argon2id_v19() {
        // Independently computed with argon2-cffi hash_secret_raw, m=19456, t=2, p=1.
        assert_eq!(
            password_verifier(b"broker-interop", b"0123456789abcdef"),
            Some([
                59, 21, 41, 251, 10, 143, 149, 40, 90, 240, 200, 243, 190, 90, 88, 234, 130, 9,
                182, 16, 244, 47, 36, 8, 94, 196, 253, 78, 214, 201, 180, 73
            ])
        );
    }
}
