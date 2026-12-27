//! A single opaque host attachment and its ordered suffix, under the same
//! local keeper barrier as an installed family. The owner supplies a full
//! image at creation and compaction and consumes each decision on recovery.
//! Checkpoints never consume a logical turn.
use std::io;

use rtdb_effects::journal::{
    AnswerGuard, CommitError, Expectation, Held, Journal, JournalDirectory, Kind, Position, Settlement,
    Write,
};

use super::{decisions_w32_step, invalid};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod attachment_step;

const MAGIC: &[u8] = b"rtdb/attachment/v1\0";
const HEADER: usize = MAGIC.len() + 16;

fn root(generation: u64, through: u64, image: &[u8]) -> io::Result<Vec<u8>> {
    let len = attachment_step::root_bytes(HEADER, image.len()).ok_or_else(|| invalid("attachment size overflow"))?;
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(len).map_err(io::Error::other)?;
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&generation.to_le_bytes());
    bytes.extend_from_slice(&through.to_le_bytes());
    bytes.extend_from_slice(image);
    Ok(bytes)
}

/// One passive owner of a selected checkpoint and its complete consecutive
/// decision suffix. A publication error stops this handle until reopening.
pub struct AttachmentJournal {
    lease: Lease,
    storage: Box<dyn Journal>,
    generation: u64,
    #[cfg(feature = "test-support")]
    test_limit: usize,
    #[cfg(feature = "test-support")]
    lose_reply: Option<Position>,
}

// Borrowed views and cached host state remain protected between turns.
// Replay and commits take the exclusive keeper lock, so release the
// answer guard only under &mut self and reacquire it before delivery.
enum Lease {
    Recovering { _guard: AnswerGuard },
    Live { _guard: AnswerGuard },
    Stopped,
}

impl AttachmentJournal {
    pub fn create(
        dir: impl JournalDirectory, id: [u8; 16], key: [u8; 32], image: &[u8],
    ) -> io::Result<Self> {
        let storage = dir.create(Kind::Attachment, id, key, &root(1, 0, image)?)?;
        Self::admit(storage)
    }

    pub fn open(dir: impl JournalDirectory, id: [u8; 16], key: [u8; 32]) -> io::Result<Self> {
        Self::admit(dir.open(Kind::Attachment, id, key)?)
    }

    fn admit(storage: Box<dyn Journal>) -> io::Result<Self> {
        let guard = storage.answer_guard()?;
        let (through, root) = storage.root();
        let (generation, rest) = root.strip_prefix(MAGIC).and_then(|b| b.split_first_chunk::<8>())
            .ok_or_else(|| invalid("missing attachment root"))?;
        let generation = u64::from_le_bytes(*generation);
        let (expected, _) = rest.split_first_chunk::<8>().ok_or_else(|| invalid("short attachment root"))?;
        let end = storage.end();
        require!(attachment_step::admits_root(generation, through, u64::from_le_bytes(*expected), end),
            "attachment root at a different position");
        let lease = if attachment_step::owes_replay(through, end) {
            Lease::Recovering { _guard: guard }
        } else {
            Lease::Live { _guard: guard }
        };
        Ok(Self {
            storage, generation, lease,
            #[cfg(feature = "test-support")]
            test_limit: usize::MAX,
            #[cfg(feature = "test-support")]
            lose_reply: None,
        })
    }

    fn resume(&mut self) -> io::Result<()> {
        self.lease = Lease::Live { _guard: self.storage.answer_guard()? };
        Ok(())
    }

    /// The root was admitted on opening. Use only as a recovery candidate
    /// until replay completes. A successor checkpoint replaces it atomically.
    pub fn root(&self) -> io::Result<&[u8]> {
        require!(!matches!(self.lease, Lease::Stopped), "reopen stopped attachment");
        Ok(self.storage.root().1.split_at(HEADER).1)
    }
    /// The keeper chooses this birth independently of name, key and directory.
    /// A journal taken over or moved keeps it. A newly created one does not.
    pub fn incarnation(&self) -> [u8; 16] { self.storage.incarnation() }

    pub fn generation(&self) -> u64 { self.generation }
    pub fn through(&self) -> u64 { self.storage.root().0 }
    pub fn records(&self) -> u64 { attachment_step::suffix(self.through(), self.storage.end()) }

    /// Apply to a detached candidate. Preserve the host error verbatim.
    pub fn replay<E: From<io::Error>>(&mut self, mut apply: impl FnMut(&[u8]) -> Result<(), E>) -> Result<(), E> {
        require!(!matches!(self.lease, Lease::Stopped), "reopen stopped attachment");
        self.lease = Lease::Stopped;
        let mut at = self.through();
        let mut refused = None;
        let result = self.storage.replay(&mut |ordinal, bytes| {
            require!(decisions_w32_step::continues(at, ordinal), "attachment decision gap");
            if let Err(error) = apply(bytes) {
                refused = Some(error);
                return Err(invalid("attachment refused"));
            }
            at = ordinal;
            Ok(())
        });
        if let Some(error) = refused { return Err(error); }
        result?;
        require!(attachment_step::is_whole(at, self.storage.end()), "incomplete attachment history");
        self.resume()?;
        Ok(())
    }

    fn live(&self) -> io::Result<()> {
        require!(matches!(self.lease, Lease::Live { .. }), "attachment requires recovery");
        Ok(())
    }

    /// Exercise capacity refusal without allocating a keeper-sized image.
    #[cfg(feature = "test-support")]
    pub fn simulate_limit(&mut self, limit: usize) {
        self.test_limit = limit;
    }

    /// Withhold one successful delivery after the actual keeper barrier.
    #[cfg(feature = "test-support")]
    pub fn lose_reply_at(&mut self, position: Position) {
        self.lose_reply = Some(position);
    }

    /// The host counts the entire successor image, including any bytes
    /// absent from this delta. RTDB owns the outer checkpoint envelope.
    /// Hosts can check before retiring any dependent cache entries.
    pub fn check_append(&self, body_len: usize, checkpoint_bytes: usize) -> Result<(), CommitError> {
        self.live().map_err(CommitError::Refused)?;
        let limit = self.storage.object_limit();
        #[cfg(feature = "test-support")]
        let limit = limit.min(self.test_limit);
        if !attachment_step::fits(body_len, attachment_step::root_bytes(HEADER, checkpoint_bytes), limit) {
            return Err(CommitError::Refused(io::ErrorKind::FileTooLarge.into()));
        }
        Ok(())
    }

    pub fn append(&mut self, body: &[u8], checkpoint_bytes: usize) -> Result<Expectation, CommitError> {
        self.check_append(body.len(), checkpoint_bytes)?;
        let end = decisions_w32_step::next_position(self.storage.end())
            .ok_or_else(|| CommitError::Refused(invalid("attachment sequence exhausted")))?;
        self.publish(Write { position: Position::Decision(end), bytes: body })
    }

    /// On successful return the keeper has retired the covered objects.
    pub fn checkpoint(&mut self, image: &[u8]) -> Result<Expectation, CommitError> {
        self.check_append(0, image.len())?;
        let next = decisions_w32_step::next_position(self.generation)
            .ok_or_else(|| CommitError::Refused(invalid("attachment generation exhausted")))?;
        let at = self.storage.end();
        let bytes = root(next, at, image).map_err(CommitError::Refused)?;
        let receipt = self.publish(Write { position: Position::Checkpoint(at), bytes: &bytes })?;
        self.generation = next;
        Ok(receipt)
    }

    fn publish(&mut self, write: Write<'_>) -> Result<Expectation, CommitError> {
        self.lease = Lease::Stopped;
        let Held(receipt) = self.storage.commit(write)?;
        #[cfg(feature = "test-support")]
        if self.lose_reply == Some(receipt.position) {
            return Err(CommitError::Unknown(receipt, io::ErrorKind::Interrupted.into()));
        }
        let (at, image_held) = match write.position {
            Position::Decision(at) => (at, true),
            Position::Checkpoint(at) => (at, self.storage.root() == (at, write.bytes)),
        };
        if !attachment_step::is_published(at, self.storage.end(), image_held, receipt.position == write.position) {
            return Err(CommitError::Unknown(receipt, invalid("wrong attachment publication")));
        }
        self.resume().map_err(|error| CommitError::Unknown(receipt, error))?;
        Ok(receipt)
    }

    /// Settle only physical publication, after admitting the recovered suffix.
    /// Retired evidence cannot be used to infer that a turn was excluded.
    pub fn settle(&self, expected: Expectation) -> io::Result<Settlement> {
        self.live()?;
        self.storage.settle(expected)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_embedded::Directory;

    #[test]
    fn attachment_excludes_a_second_writer_and_replays_only_uncovered_turns() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let open = || AttachmentJournal::open(Directory::new(&path), [1; 16], [2; 32]);
        let mut writer = AttachmentJournal::create(Directory::new(&path), [1; 16], [2; 32], b"birth")?;
        assert!(open().is_err());
        let first = writer.append(b"first", 9).map_err(io::Error::other)?;
        writer.append(b"second", 11).map_err(io::Error::other)?;
        let checkpoint = writer.checkpoint(b"through two").map_err(io::Error::other)?;
        let third = writer.append(b"third", 13).map_err(io::Error::other)?;
        drop(writer);
        let mut reopened = open()?;
        assert_eq!((reopened.generation(), reopened.through(), reopened.records()), (2, 2, 1));
        assert_eq!(reopened.root()?, b"through two");
        assert!(reopened.append(b"unrecovered", 16).is_err());
        assert!(reopened.checkpoint(b"unrecovered").is_err());
        assert!(reopened.settle(third).is_err());
        let mut seen = Vec::new();
        reopened.replay::<io::Error>(|bytes| { seen.extend_from_slice(bytes); Ok(()) })?;
        assert_eq!(seen, b"third");
        assert_eq!(reopened.settle(first)?, Settlement::Retired);
        assert_eq!(reopened.settle(checkpoint)?, Settlement::Held(Held(checkpoint)));
        assert_eq!(reopened.settle(third)?, Settlement::Held(Held(third)));
        let mut other = third;
        other.digest[0] ^= 1;
        assert_eq!(reopened.settle(other)?, Settlement::Excluded);
        other.incarnation[0] ^= 1;
        assert!(reopened.settle(other).is_err());
        assert!(reopened.replay::<io::Error>(|_| Err(io::Error::other("rejected attachment"))).is_err());
        assert!(reopened.root().is_err());
        assert!(reopened.append(b"after failure", 16).is_err());
        drop(reopened);
        assert!(AttachmentJournal::open(Directory::new(&path), [1; 16], [3; 32]).is_err());
        assert_eq!(open()?.records(), 1);
        std::fs::remove_dir_all(path)
    }

    #[test]
    fn oversized_checkpoint_or_turn_leaves_attachment_live() -> io::Result<()> {
        let path = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let mut writer = AttachmentJournal::create(Directory::new(&path), [1; 16], [2; 32], b"birth")?;
        let limit = writer.storage.object_limit();
        writer.check_append(limit, limit - HEADER).map_err(io::Error::other)?;
        assert!(writer.check_append(limit + 1, 0).is_err());
        for len in [limit - HEADER + 1, usize::MAX] {
            assert!(matches!(writer.append(b"small", len), Err(CommitError::Refused(error))
                if error.kind() == io::ErrorKind::FileTooLarge));
        }
        assert_eq!((writer.records(), writer.root()?), (0, b"birth".as_slice()));
        writer.append(b"fits", 4).map_err(io::Error::other)?;
        writer.checkpoint(b"fits").map_err(io::Error::other)?;
        assert_eq!(writer.through(), 1);
        drop(writer);
        std::fs::remove_dir_all(path)
    }
}
