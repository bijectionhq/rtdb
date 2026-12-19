use std::sync::Arc;

use rtdb_value::error::Result;

/// Passive port drawing random bits.
pub trait Entropy: Send + Sync {
    fn fill_bytes(&self, dest: &mut [u8]) -> Result<()>;

    fn draw_u64(&self) -> Result<u64> {
        let mut bytes = [0u8; 8];
        self.fill_bytes(&mut bytes)?;
        Ok(u64::from_le_bytes(bytes))
    }
}

impl<E: Entropy + ?Sized> Entropy for &E {
    fn fill_bytes(&self, dest: &mut [u8]) -> Result<()> {
        (**self).fill_bytes(dest)
    }

    fn draw_u64(&self) -> Result<u64> {
        (**self).draw_u64()
    }
}

impl<E: Entropy + ?Sized> Entropy for Arc<E> {
    fn fill_bytes(&self, dest: &mut [u8]) -> Result<()> {
        (**self).fill_bytes(dest)
    }

    fn draw_u64(&self) -> Result<u64> {
        (**self).draw_u64()
    }
}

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
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    bytes
}
