//! Thread-scoped draws for callers with no injected port (UUIDs, test fixtures): the active deterministic thread's
//! seeded stream inside [`crate::deterministic::DeterministicEffects::block_on`], the host CSPRNG otherwise. The port
//! itself is `logkeeper_contract::effects::Entropy`.

use logkeeper_contract::effects::Entropy as _;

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
pub fn uuid_from(entropy: &dyn logkeeper_contract::effects::Entropy) -> Result<[u8; 16], logkeeper_contract::effects::EntropyFailed> {
    let mut bytes = [0; 16];
    entropy.fill_bytes(&mut bytes)?;
    Ok(uuid_v4(bytes))
}

fn uuid_v4(mut bytes: [u8; 16]) -> [u8; 16] {
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    bytes
}
