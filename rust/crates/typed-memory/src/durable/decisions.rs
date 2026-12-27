//! Local keeper attachments and the family image codec.
use std::io;

mod attachment;
pub use attachment::AttachmentJournal;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decisions_w41_step;
use decisions_w41_step::{fits, front_bytes, most_restored};

use super::{invalid, local::family::delta};

/// The opaque host evidence and image from the same atomic decision.
pub struct RestoredImage<'a> {
    pub evidence: &'a [u8],
    pub bytes: Vec<u8>,
}

/// Use the family image codec before applying any host custody transform.
/// The host can authenticate this whole body using the predecessor stamp.
pub fn difference(previous: &[u8], current: &[u8], evidence: &[u8]) -> io::Result<Vec<u8>> {
    require!(fits(previous.len(), current.len()), "decision image too large");
    let mut bytes = delta::encode(previous, current);
    let prefix = front_bytes(evidence.len())
        .ok_or_else(|| invalid("decision evidence too large"))?;
    bytes.try_reserve_exact(prefix).map_err(io::Error::other)?;
    bytes.extend_from_slice(&(evidence.len() as u64).to_le_bytes());
    bytes.extend_from_slice(evidence);
    bytes.rotate_right(prefix);
    Ok(bytes)
}

/// Recover exactly one image, rejecting invalid copy spans and excess expansion.
pub fn restore<'a>(
    previous: &[u8],
    change: &'a [u8],
    limit: usize,
) -> io::Result<RestoredImage<'a>> {
    let (length, rest) = change
        .split_first_chunk::<8>()
        .ok_or_else(|| invalid("missing decision evidence"))?;
    let count = usize::try_from(u64::from_le_bytes(*length))
        .map_err(|_| invalid("oversize decision evidence"))?;
    let (evidence, encoded) = rest
        .split_at_checked(count)
        .ok_or_else(|| invalid("short decision evidence"))?;
    let bytes = delta::apply(previous, encoded, most_restored(limit))?;
    Ok(RestoredImage { evidence, bytes })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn changed_images_restore_only_within_the_limit() {
        let delta = difference(b"old value", b"new value", b"opaque").unwrap();
        let recovered = restore(b"old value", &delta, 9).unwrap();
        assert_eq!(recovered.bytes, b"new value");
        assert_eq!(recovered.evidence, b"opaque");
        assert!(restore(b"old value", &delta[..10], 9).is_err());
        assert!(restore(b"old value", &delta, 8).is_err());
    }
}
