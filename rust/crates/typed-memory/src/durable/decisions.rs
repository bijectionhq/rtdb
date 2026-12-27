//! Passive journal for already-decided opaque images and immutable archives.
//! The caller owns custody, the checkpoint, the writer lock and publication.
//! Every stream starts at its checkpoint digest and uses relative positions.
//! A digest checks continuity. It supplies no authority or authentication.
use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom},
};

use logkeeper_durable::segment::{append, prefix};
use sha2::{Digest as _, Sha256};

use super::{Stamp, invalid, local::family::delta, replay};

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

/// The opaque host evidence and image from the same atomic decision.
pub struct RestoredImage<'a> {
    pub evidence: &'a [u8],
    pub bytes: Vec<u8>,
}

/// Use the family image codec before applying any host custody transform.
/// The host can authenticate this whole body using the predecessor stamp.
pub fn difference(previous: &[u8], current: &[u8], evidence: &[u8]) -> io::Result<Vec<u8>> {
    require!(
        previous.len().max(current.len()) < u32::MAX as usize,
        "decision image too large"
    );
    let mut bytes = delta::encode(previous, current);
    let prefix = evidence
        .len()
        .checked_add(8)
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
    let bytes = delta::apply(previous, encoded, limit.min(u32::MAX as usize - 1))?;
    Ok(RestoredImage { evidence, bytes })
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
        bytes.extend_from_slice(&prefix(stamp.position, stamp, body));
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
    file: File,
    // Taken before the first write. Uncertain appends require recovery.
    settled_end: Option<u64>,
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
                file,
                settled_end: Some(offset + live),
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
        let end = self.settled_end.take().ok_or_else(|| invalid("reopen the stopped decision segment"))?;
        self.settled_end = Some(append(&mut self.file, end, next.position, next, body)?);
        self.stamp = next;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn changed_end_fences_even_after_the_original_end_returns() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let file = File::options().create_new(true).read(true).write(true).open(&path)?;
        let other = file.try_clone()?;
        let (mut journal, _) = Journal::open::<io::Error>(
            file, 0, [1; 32], Tail::RequireComplete, |_, _| Ok(()),
        )?;
        journal.append(b"first")?;
        let end = other.metadata()?.len();
        let first = journal.stamp();
        other.set_len(end + 1)?;
        assert!(journal.append(b"second").is_err());
        other.set_len(end)?;
        assert!(journal.append(b"second").is_err());
        assert_eq!(journal.stamp(), first);
        drop(journal);
        let (mut recovered, torn) = Journal::open::<io::Error>(
            other, 0, [1; 32], Tail::Recover, |_, body| {
                assert_eq!(body, b"first");
                Ok(())
            },
        )?;
        assert_eq!(torn, 0);
        assert_eq!(recovered.stamp(), first);
        recovered.append(b"second")?;
        drop(recovered);
        std::fs::remove_file(path)
    }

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
        let delta = difference(b"old value", b"new value", b"opaque").unwrap();
        let recovered = restore(b"old value", &delta, 9).unwrap();
        assert_eq!(recovered.bytes, b"new value");
        assert_eq!(recovered.evidence, b"opaque");
        assert!(restore(b"old value", &delta[..10], 9).is_err());
        assert!(restore(b"old value", &delta, 8).is_err());
    }
}
