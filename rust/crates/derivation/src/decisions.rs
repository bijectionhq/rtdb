//! Immutable archive segments. A stamp checks continuity within an
//! extent. It supplies no publication authority or authentication.
use std::io::{self, Read};

use sha2::{Digest as _, Sha256};

use crate::frame::{self, Stamp};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decisions_step;
use decisions_step::Link;

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

/// The commitment of the next decided body, independent of file segmentation.
pub(super) fn successor(prior: Stamp, body: &[u8]) -> io::Result<Stamp> {
    let position = decisions_step::next_position(prior.position)
        .ok_or_else(|| invalid("decision overflow"))?;
    let digest = Sha256::new()
        .chain_update(b"rtdb/decisions/v1\0")
        .chain_update(prior.digest)
        .chain_update(position.to_le_bytes())
        .chain_update(body)
        .finalize()
        .into();
    Ok(Stamp { position, digest })
}

fn initial(seed: [u8; 32]) -> Stamp {
    Stamp {
        position: 0,
        digest: seed,
    }
}

/// Encode one immutable segment. No durability is implied until the caller
/// publishes the entire object.
pub(super) fn segment(
    seed: [u8; 32],
    bodies: impl IntoIterator<Item = impl AsRef<[u8]>>,
) -> io::Result<Vec<u8>> {
    let mut stamp = initial(seed);
    let mut bytes = Vec::new();
    for body in bodies {
        let body = body.as_ref();
        stamp = successor(stamp, body)?;
        bytes.extend_from_slice(&frame::prefix(stamp, body));
        bytes.extend_from_slice(body);
    }
    Ok(bytes)
}

/// Replay an immutable extent. Apply only to scratch state and discard it
/// on failure. The callback receives the predecessor for custody binding.
pub(super) fn read<E: From<io::Error>>(
    mut input: impl Read,
    mut length: u64,
    seed: [u8; 32],
    mut apply: impl FnMut(Stamp, &[u8]) -> Result<(), E>,
) -> Result<Stamp, E> {
    let mut stamp = initial(seed);
    let mut body = Vec::new();
    while decisions_step::holds_frame(length) {
        let framed = frame::read(&mut input, length, &mut body)?;
        let next = successor(stamp, &body)?;
        let stated = framed.stamp;
        match decisions_step::link(stated.position, next.position, stated.position, next.digest == stated.digest) {
            Link::Follows => {}
            Link::Skips => return Err(invalid("nonconsecutive decision segment").into()),
            Link::Diverges => return Err(invalid("divergent durable decision").into()),
        }
        apply(stamp, &body)?;
        stamp = next;
        length = decisions_step::left_behind(length, framed.bytes).ok_or_else(|| invalid("invalid segment length"))?;
    }
    Ok(stamp)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn archive_rejects_reordering_wrong_root_and_short_tail() {
        let first = segment([1; 32], [b"one"]).unwrap();
        let both = segment([1; 32], [b"one", b"two"]).unwrap();
        let check =
            |seed, bytes: &[u8]| read::<io::Error>(bytes, bytes.len() as u64, seed, |_, _| Ok(()));
        assert_eq!(check([1; 32], &both).unwrap().position, 2);
        assert!(check([2; 32], &both).is_err());
        assert!(check([1; 32], &both[first.len()..]).is_err());
        assert!(check([1; 32], &both[..both.len() - 1]).is_err());
        let mut damaged = both;
        *damaged.last_mut().unwrap() ^= 1;
        assert!(check([1; 32], &damaged).is_err());
    }
}
