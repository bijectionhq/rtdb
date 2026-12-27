//! A single opaque host attachment and its ordered suffix, under the same
//! local keeper barrier as an installed family. The owner supplies a full
//! image at creation and compaction and consumes each decision on recovery.
//! Checkpoints never consume a logical turn.
use std::io;

use rtdb_effects::journal::{Journal, JournalDirectory, Kind};

use super::invalid;

const MAGIC: &[u8] = b"rtdb/attachment/v1\0";
const HEADER: usize = MAGIC.len() + 16;

fn root(generation: u64, through: u64, image: &[u8]) -> io::Result<Vec<u8>> {
    let len = HEADER.checked_add(image.len()).ok_or_else(|| invalid("attachment size overflow"))?;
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
    storage: Box<dyn Journal>,
    generation: u64,
    stopped: bool,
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
        drop(storage.answer_guard()?);
        let (through, root) = storage.root();
        let (generation, rest) = root.strip_prefix(MAGIC).and_then(|b| b.split_first_chunk::<8>())
            .ok_or_else(|| invalid("missing attachment root"))?;
        let generation = u64::from_le_bytes(*generation);
        let (expected, _) = rest.split_first_chunk::<8>().ok_or_else(|| invalid("short attachment root"))?;
        require!(generation > 0 && through == u64::from_le_bytes(*expected) && through <= storage.end(),
            "attachment root at a different position");
        Ok(Self { storage, generation, stopped: false })
    }

    pub fn ensure_current(&self) -> io::Result<()> {
        require!(!self.stopped, "reopen after uncertain attachment publication");
        self.storage.answer_guard().map(drop)
    }

    /// The root was admitted on opening. Use only as a recovery candidate
    /// until replay completes. A successor checkpoint replaces it atomically.
    pub fn root(&self) -> &[u8] { self.storage.root().1.split_at(HEADER).1 }
    pub fn generation(&self) -> u64 { self.generation }
    pub fn through(&self) -> u64 { self.storage.root().0 }
    pub fn records(&self) -> u64 { self.storage.end() - self.through() }

    /// Apply to a detached candidate. Preserve the host error verbatim.
    pub fn replay<E: From<io::Error>>(&self, mut apply: impl FnMut(&[u8]) -> Result<(), E>) -> Result<(), E> {
        self.ensure_current()?;
        let mut at = self.through();
        let mut refused = None;
        let result = self.storage.replay(&mut |ordinal, bytes| {
            require!(at.checked_add(1) == Some(ordinal), "attachment decision gap");
            if let Err(error) = apply(bytes) {
                refused = Some(error);
                return Err(invalid("attachment refused"));
            }
            at = ordinal;
            Ok(())
        });
        if let Some(error) = refused { return Err(error); }
        result?;
        require!(at == self.storage.end(), "incomplete attachment history");
        self.ensure_current()?;
        Ok(())
    }

    pub fn append(&mut self, body: &[u8]) -> io::Result<()> {
        self.ensure_current()?;
        let end = self.storage.end().checked_add(1).ok_or_else(|| invalid("attachment sequence exhausted"))?;
        self.stopped = true;
        self.storage.append(body)?;
        require!(self.storage.end() == end, "wrong attachment decision position");
        self.stopped = false;
        Ok(())
    }

    /// On successful return the keeper has retired the covered objects.
    pub fn checkpoint(&mut self, image: &[u8]) -> io::Result<()> {
        self.ensure_current()?;
        let next = self.generation.checked_add(1).ok_or_else(|| invalid("attachment generation exhausted"))?;
        let at = self.storage.end();
        let bytes = root(next, at, image)?;
        self.stopped = true;
        self.storage.checkpoint(at, &bytes)?;
        require!(self.storage.root() == (at, bytes.as_slice()) && self.storage.end() == at,
            "wrong attachment checkpoint");
        self.generation = next;
        self.stopped = false;
        Ok(())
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
        writer.append(b"first")?;
        writer.append(b"second")?;
        writer.checkpoint(b"through two")?;
        writer.append(b"third")?;
        drop(writer);
        let reopened = open()?;
        assert_eq!((reopened.generation(), reopened.through(), reopened.records()), (2, 2, 1));
        assert_eq!(reopened.root(), b"through two");
        let mut seen = Vec::new();
        reopened.replay::<io::Error>(|bytes| { seen.extend_from_slice(bytes); Ok(()) })?;
        assert_eq!(seen, b"third");
        assert!(reopened.replay::<io::Error>(|_| Err(io::Error::other("rejected attachment"))).is_err());
        drop(reopened);
        assert!(AttachmentJournal::open(Directory::new(&path), [1; 16], [3; 32]).is_err());
        assert_eq!(open()?.records(), 1);
        std::fs::remove_dir_all(path)
    }
}
