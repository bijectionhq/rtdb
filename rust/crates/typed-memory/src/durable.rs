//! Passive single-writer journal, shared by standalone and hosted-in-process databases.
//! A sequence counts decisions, including decisions that leave the cut unchanged.
use std::io::{self, Write};

use rtdb_value::codec::{CanonicalCodec, image};

#[path = "durable/checkpoint/checkpoint_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod checkpoint_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod wal;

/// The IEEE CRC-32 of `bytes` behind the bytes whose checksum is `seed`. The checksum of nothing is 0.
#[allow(clippy::indexing_slicing, reason = "The low byte indexes a table of 256 entries.")]
fn crc(seed: u32, bytes: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut table = [0; 256];
        let mut index = 0;
        while index < 256 {
            let mut entry = index as u32;
            let mut bit = 0;
            while bit < 8 {
                entry = if entry & 1 == 1 { (entry >> 1) ^ 0xedb8_8320 } else { entry >> 1 };
                bit += 1;
            }
            table[index] = entry;
            index += 1;
        }
        table
    };
    !bytes.iter().fold(!seed, |sum, byte| (sum >> 8) ^ TABLE[usize::from(sum as u8 ^ byte)])
}

/// A position in a chain of decisions, and the digest of the chain up to it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Stamp {
    pub position: u64,
    pub digest: [u8; 32],
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

macro_rules! require {
    ($condition:expr, $message:literal $(,)?) => {
        if !$condition { return Err(invalid($message).into()); }
    };
}

mod checkpoint;
pub mod transitions;
pub mod decisions;
pub use checkpoint::{AnswerEpoch, Installation, InstalledSession, ReceiptFailure, Rotation, RotationError};
use checkpoint::{Opening, Restored};
mod writer;
pub use writer::{
    DecisionOutcome, GroupCompletion, GroupFailure, Installed, LocalSubmission, PendingReply, Projection, Published, Recovery, DurableSession, ReplyTurn,
    Submission, SubmissionKind, Transition,
};
mod maintenance;
pub use maintenance::{ExpiryPage, SweepFailure, Swept};
mod local;
pub use local::{DEFAULT_IMAGE_LIMIT, DurableRead, LocalDatabase, LocalRead, MAX_IMAGE_LIMIT, SubmissionFailure, WitnessedSubmission};
pub use local::family::{
    FamilyCommit, FamilyDirectory, FamilyError, FamilyMaintenance, FamilyMetadata, FamilyState, LocalFamily, ManagedCheckpoint,
    ManagedFamilyDirectory,
};

impl<F: wal::Medium> wal::Log<F> {
    /// A record is the stamp of its decision and the sealed entry. The log authenticates the record and its position, so the
    /// record repeats neither a checksum nor its sequence.
    pub fn decide(&mut self, stamp: Stamp, entry: &[u8]) -> Result<(), wal::Stop<F::Error>> {
        let mut record = image(&stored::DecisionStamp {
            position: checkpoint_step::stamped(stamp.position), digest: stamp.digest,
        });
        record.extend_from_slice(entry);
        self.record(record)
    }
}

/// What [`wal::Log::decide`] puts in front of an entry.
const STAMP_BYTES: usize = 40;

/// The stamp of a record, and its sealed entry.
fn stamped(record: &[u8]) -> io::Result<(Stamp, &[u8])> {
    let (stamp, entry) = stored::DecisionStamp::restore(record).map_err(|_| invalid("incomplete durable decision"))?;
    Ok((Stamp { position: checkpoint_step::unstamped(stamp.position), digest: stamp.digest }, entry))
}

fn require_stamped(stamp: Stamp, frame: Stamp) -> io::Result<()> {
    require!(
        wal::stamp_matches(stamp.position, stamp.digest, frame.position, frame.digest),
        "divergent durable decision"
    );
    Ok(())
}

/// The host owns the checkpoint tag and opaque metadata. The standalone
/// profile leaves the host key field empty and obtains its key from the caller.
pub struct Checkpoint<'a> {
    pub database: [u8; 16],
    pub host_key: [u8; 32],
    pub metadata: &'a [u8],
    pub image: &'a [u8],
}

impl<'a> Checkpoint<'a> {
    pub fn write(&self, format: &[u8; 8], mut output: impl Write) -> io::Result<()> {
        let header = image(&stored::CheckpointHeader {
            format: *format, database: self.database, host_key: self.host_key,
            metadata_size: (self.metadata.len() as u64).to_le_bytes(),
        });
        let mut checksum = 0;
        for part in [header.as_slice(), self.metadata, self.image] {
            checksum = crc(checksum, part);
            output.write_all(part)?;
        }
        output.write_all(&checksum.to_le_bytes())
    }

    pub fn read(format: &[u8; 8], bytes: &'a [u8]) -> io::Result<Self> {
        let end = checkpoint_step::after(bytes.len(), bytes.starts_with(format))
            .ok_or_else(|| invalid("invalid durable checkpoint"))?;
        let (body, footer) = bytes.split_at(end);
        require!(crc(0, body).to_le_bytes() == footer, "invalid checkpoint CRC");
        let (header, body) = stored::CheckpointHeader::restore(body).map_err(|_| invalid("invalid checkpoint header"))?;
        let stored::CheckpointHeader { database, host_key, metadata_size, .. } = header;
        let size = u64::from_le_bytes(metadata_size);
        let length = usize::try_from(size).map_err(|_| invalid("checkpoint metadata too large"))?;
        let (metadata, image) = body.split_at_checked(length).ok_or_else(|| invalid("incomplete checkpoint"))?;
        Ok(Self { database, host_key, metadata, image })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durable_prefixes_have_exact_width_and_preserve_the_tail() -> io::Result<()> {
        let stamp = stored::CheckpointSequence { sequence: checkpoint_step::stamped(0x8877_6655_4433_2211) };
        let mut metadata = image(&stamp);
        assert_eq!(metadata, 0x8877_6655_4433_2211_u64.to_le_bytes());
        for n in 0..8 {
            assert!(stored::CheckpointSequence::restore(&metadata[..n]).is_err());
        }
        metadata.extend_from_slice(&[42, 43]);
        let (sequence, tail) = stored::CheckpointSequence::restore(&metadata).unwrap();
        assert_eq!(checkpoint_step::unstamped(sequence.sequence), 0x8877_6655_4433_2211);
        assert_eq!(tail, &[42, 43]);

        let checkpoint = Checkpoint { database: [2; 16], host_key: [3; 32], metadata: &[4, 5], image: &[6] };
        let mut bytes = Vec::new();
        checkpoint.write(&[1; 8], &mut bytes)?;
        assert_eq!(&bytes[..64], &[&[1; 8][..], &[2; 16], &[3; 32], &2u64.to_le_bytes()].concat());
        let restored = Checkpoint::read(&[1; 8], &bytes)?;
        assert_eq!(restored.metadata, checkpoint.metadata);
        assert_eq!(restored.image, checkpoint.image);
        assert!(stored::CheckpointHeader::restore(&bytes[..63]).is_err());

        let stamp = stored::DecisionStamp { position: checkpoint_step::stamped(9), digest: [8; 32] };
        let record = [image(&stamp).as_slice(), &[1, 2]].concat();
        assert_eq!(record, [&9u64.to_le_bytes()[..], &[8; 32], &[1, 2]].concat());
        let (found, entry) = stamped(&record)?;
        assert_eq!((found.position, found.digest, entry), (9, [8; 32], &[1, 2][..]));
        assert_eq!(stamped(&record[..STAMP_BYTES])?.1, &[] as &[u8]);
        assert!(stamped(&record[..STAMP_BYTES - 1]).is_err());
        Ok(())
    }

    #[test]
    fn standalone_checkpoints_exclude_foreign_owners_and_host_state() {
        let id = [1; 16];
        let mut other = id;
        other[15] ^= 1;
        let mut hosted = [0; 32];
        hosted[31] = 1;
        assert!(wal::local_checkpoint(id, id, [0; 32], 0));
        assert!(!wal::local_checkpoint(other, id, [0; 32], 0));
        assert!(!wal::local_checkpoint(id, id, hosted, 0));
        assert!(!wal::local_checkpoint(id, id, [0; 32], 1));
        assert!(!wal::same_database(other, id));
    }

    #[test]
    fn replay_requires_the_position_and_digest_of_every_live_frame() {
        let expected = Stamp { position: 7, digest: [1; 32] };
        assert!(require_stamped(expected, expected).is_ok());
        assert!(require_stamped(expected, Stamp { position: 8, ..expected }).is_err());
        assert!(require_stamped(expected, Stamp { digest: [2; 32], ..expected }).is_err());
    }
}
