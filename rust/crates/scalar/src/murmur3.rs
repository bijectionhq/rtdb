#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod murmur3_step;

/// MurmurHash3 x86 32-bit, matching `xtdb.util.Hasher.Murmur3` when `seed` is zero.
pub fn murmur3_32(bytes: &[u8], seed: u32) -> u32 {
    let (chunks, remainder) = bytes.as_chunks::<4>();
    let hash = chunks.iter().fold(seed, |hash, chunk| murmur3_step::stepped(hash, u32::from_le_bytes(*chunk)));
    murmur3_step::finished(murmur3_step::with_tail(hash, remainder), bytes.len() as u32)
}
