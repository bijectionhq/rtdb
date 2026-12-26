//! Thread-scoped draws for callers with no injected port (UUIDs, test fixtures): the active deterministic thread's
//! seeded stream inside [`crate::deterministic::DeterministicEffects::block_on`], the host CSPRNG otherwise. The port
//! itself is `bijection_effects::Entropy`.

use bijection_effects::Entropy as _;
use self::layout::uuid_v4;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod layout;

/// Returns `true` when executing inside a [`crate::deterministic::DeterministicEffects::block_on`]
/// thread scope.
pub fn is_deterministic_thread() -> bool {
    #[cfg(any(test, feature = "deterministic"))]
    {
        crate::deterministic::is_thread_entropy_active()
    }
    #[cfg(not(any(test, feature = "deterministic")))]
    {
        false
    }
}

/// Fills `dest` using the active deterministic simulation thread's seeded entropy when running
/// inside [`crate::deterministic::DeterministicEffects::block_on`], or the host CSPRNG otherwise.
pub fn fill_random_bytes(dest: &mut [u8]) {
    #[cfg(any(test, feature = "deterministic"))]
    if crate::deterministic::try_fill_thread_entropy(dest) {
        return;
    }
    #[allow(clippy::expect_used, reason = "An identifier made from a buffer that was not filled would be given twice, so the caller must stop.")]
    crate::system::entropy()
        .fill_bytes(dest)
        .expect("system entropy is available");
}

/// Returns 16 random bytes formatted as an RFC 4122 version-4 UUID, drawn deterministically
/// when running inside [`crate::deterministic::DeterministicEffects::block_on`] and from the
/// host CSPRNG otherwise.
pub fn random_uuid_bytes() -> [u8; 16] {
    let mut bytes = [0u8; 16];
    fill_random_bytes(&mut bytes);
    uuid_v4(bytes)
}

/// Draw from the caller's port even outside the simulation executor.
pub fn uuid_from(entropy: &dyn bijection_effects::Entropy) -> Result<[u8; 16], bijection_effects::EntropyFailed> {
    let mut bytes = [0; 16];
    entropy.fill_bytes(&mut bytes)?;
    Ok(uuid_v4(bytes))
}

#[cfg(test)]
mod tests {
    use super::uuid_v4;

    #[test]
    fn version_and_variant_leave_all_payload_bits_intact() {
        for byte in 0..=u8::MAX {
            let input = [byte; 16];
            let output = uuid_v4(input);
            assert_eq!(output[6] >> 4, 4);
            assert_eq!(output[8] >> 6, 2);
            let mut payload = output;
            payload[6] = (output[6] & 15) | (byte & 0xf0);
            payload[8] = (output[8] & 63) | (byte & 0xc0);
            assert_eq!(payload, input);
        }
    }
}
