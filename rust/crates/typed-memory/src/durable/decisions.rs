//! Passive journal for already-decided opaque images and immutable archives.
//! The caller owns custody, the checkpoint, the writer lock and publication.
//! Every stream starts at its checkpoint digest and uses relative positions.
//! A digest checks continuity. It supplies no authority or authentication.
use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom},
};

use sha2::{Digest as _, Sha256};

use super::{Stamp, head, invalid, local::family::delta, replay, wal::Log, writer};

/// The commitment of the next decided body, independent of file segmentation.
pub fn successor(prior: Stamp, body: &[u8]) -> io::Result<Stamp> {
    let position = prior
        .position
        .checked_add(1)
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

/// Use the family image codec before applying any host custody transform.
pub fn difference(previous: &[u8], current: &[u8]) -> io::Result<Vec<u8>> {
    require!(
        previous.len().max(current.len()) < u32::MAX as usize,
        "decision image too large"
    );
    Ok(delta::encode(previous, current))
}

/// Recover exactly one image, rejecting invalid copy spans and excess expansion.
pub fn restore(previous: &[u8], change: &[u8], limit: usize) -> io::Result<Vec<u8>> {
    delta::apply(previous, change, limit.min(u32::MAX as usize - 1))
}

/// Encode one immutable segment. No durability is implied until the caller
/// publishes the entire object.
pub fn segment(
    seed: [u8; 32],
    bodies: impl IntoIterator<Item = impl AsRef<[u8]>>,
) -> io::Result<Vec<u8>> {
    let mut stamp = initial(seed);
    let mut bytes = Vec::new();
    for body in bodies {
        let body = body.as_ref();
        stamp = successor(stamp, body)?;
        bytes.extend_from_slice(&head(stamp.position, stamp.position, stamp.digest, body));
        bytes.extend_from_slice(body);
    }
    Ok(bytes)
}

fn scan<E: From<io::Error>>(
    input: impl Read,
    length: u64,
    seed: [u8; 32],
    mut apply: impl FnMut(Stamp, &[u8]) -> Result<(), E>,
) -> Result<(Stamp, u64), E> {
    let mut stamp = initial(seed);
    let recovered = replay::<E>(input, length, 0, |body| {
        let next = successor(stamp, body)?;
        apply(stamp, body)?;
        stamp = next;
        Ok(stamp)
    })?;
    Ok((stamp, recovered.live.end))
}

/// Replay an immutable extent. Apply only to scratch state and discard it
/// on failure. The callback receives the predecessor for custody binding.
pub fn read<E: From<io::Error>>(
    input: impl Read,
    length: u64,
    seed: [u8; 32],
    apply: impl FnMut(Stamp, &[u8]) -> Result<(), E>,
) -> Result<Stamp, E> {
    let (stamp, live) = scan(input, length, seed, apply)?;
    require!(live == length, "torn decision segment");
    Ok(stamp)
}

#[derive(Clone, Copy)]
pub enum Tail {
    /// An interrupted append may be removed from the live file.
    Recover,
    /// Appending requires a complete prefix.
    RequireComplete,
}

pub struct Journal {
    log: Log<File>,
    stamp: Stamp,
}

impl Journal {
    /// The caller holds the exclusive writer lock until this journal drops.
    /// No incomplete suffix is removed on a replay error.
    pub fn open<E: From<io::Error>>(
        mut file: File,
        offset: u64,
        seed: [u8; 32],
        tail: Tail,
        apply: impl FnMut(Stamp, &[u8]) -> Result<(), E>,
    ) -> Result<(Self, u64), E> {
        let length = file
            .metadata()?
            .len()
            .checked_sub(offset)
            .ok_or_else(|| invalid("missing checkpoint"))?;
        file.seek(SeekFrom::Start(offset))?;
        let (stamp, live) = scan(&mut file, length, seed, apply)?;
        let torn = length - live;
        if torn != 0 {
            require!(
                matches!(tail, Tail::Recover),
                "open to recover torn decision segment"
            );
            file.set_len(offset + live)?;
        }
        // A previous process may have failed its last barrier after a full write.
        file.sync_all()?;
        file.seek(SeekFrom::Start(offset + live))?;
        Ok((
            Self {
                log: Log::opened(file, stamp.position),
                stamp,
            },
            torn,
        ))
    }

    pub fn stamp(&self) -> Stamp {
        self.stamp
    }

    /// The stamp advances only on a successful barrier. An uncertain write
    /// stops the native log until the caller reopens the file.
    pub fn append(&mut self, body: &[u8]) -> io::Result<()> {
        let next = successor(self.stamp, body)?;
        self.log.decide(next, body).map_err(writer::stopped)?;
        self.stamp = next;
        Ok(())
    }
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

    #[test]
    fn changed_images_restore_only_within_the_limit() {
        let delta = difference(b"old value", b"new value").unwrap();
        assert_eq!(restore(b"old value", &delta, 9).unwrap(), b"new value");
        assert!(restore(b"old value", &delta, 8).is_err());
    }
}
