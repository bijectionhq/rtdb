//! A passive writer receives a journal from its host. The host chooses the
//! installation and media. The journal orders opaque decisions and completes
//! physical retirement before acknowledging the replacement checkpoint.
//! A standalone database keeps typed decisions through `rtdb_frame_evidence::decision_log` instead.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

use std::io;

use rtdb_value::timestamp::Timestamp;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[path = "journal_step.rs"]
mod journal_step;

#[derive(Clone, Copy)]
pub enum Kind { Family, Installation, Attachment }

pub trait JournalDirectory {
    fn create(self, kind: Kind, id: [u8; 16], key: [u8; 32], image: &[u8]) -> io::Result<Box<dyn Journal>>;
    fn open(self, kind: Kind, id: [u8; 16], key: [u8; 32]) -> io::Result<Box<dyn Journal>>;
}

pub type Replay<'a> = dyn FnMut(u64, &[u8]) -> io::Result<()> + 'a;

/// Keeps a validated local generation live through the last copy of an
/// answer. Drop it before opening or mutating this installation.
#[must_use = "keep the guard until the answer has been copied out"]
pub struct AnswerGuard {
    _held: Box<dyn Send + Sync>,
}

impl AnswerGuard {
    pub fn new(guard: impl Send + Sync + 'static) -> Self {
        Self { _held: Box::new(guard) }
    }
}

pub trait Journal: Send + Sync {
    /// Birth of this keeper store. Stable across takeover and compaction.
    /// Must be the same identity carried by settlement expectations.
    fn incarnation(&self) -> [u8; 16];
    /// Refuse a cached observation after another opening takes over.
    fn answer_guard(&self) -> io::Result<AnswerGuard>;
    /// Maximum encoded bytes for one decision or one complete checkpoint.
    fn object_limit(&self) -> usize;
    fn root(&self) -> (u64, &[u8]);
    fn end(&self) -> u64;
    /// One complete sealed decision or an image covering an exact prefix.
    fn commit(&mut self, write: Write<'_>) -> Result<Held, CommitError>;
    /// Query the recovered generation without resubmitting the operation.
    fn settle(&self, expected: Expectation) -> io::Result<Settlement>;
    fn replay(&self, apply: &mut Replay<'_>) -> io::Result<()>;
    /// The time that this journal goes by. It never goes back, also not across
    /// openings. A medium without a clock answers `Unsupported`.
    fn clock(&self) -> io::Result<Timestamp>;
    /// What the host's clock reads, if that is too far ahead of [`Self::clock`]
    /// to be taken for elapsed time.
    fn withheld_clock(&self) -> io::Result<Option<Timestamp>>;
    /// Go by the host's clock again if it is near `about`, and return whether
    /// the journal does. `about` never comes from the host's own clock. After
    /// an error nothing was confirmed.
    fn confirm_clock(&self, about: Timestamp) -> io::Result<bool>;
    /// Replace the key that opens this journal. The caller stores `key` first,
    /// and drops the old one only after success.
    fn rekey(&mut self, key: [u8; 32]) -> Result<(), RekeyError>;
}

/// Which key opens a journal whose rekey did not succeed.
#[derive(Debug)]
pub enum RekeyError {
    /// The old key.
    Refused(io::Error),
    /// Open with the new key, which finishes the rekey. If that key is refused,
    /// the rekey never began and the old one opens the journal.
    Unknown(io::Error),
}

impl std::fmt::Display for RekeyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(error) => write!(f, "journal refused the new key: {error}"),
            Self::Unknown(error) => write!(f, "reopen with the new key to finish the rekey: {error}"),
        }
    }
}

impl std::error::Error for RekeyError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self { Self::Refused(error) | Self::Unknown(error) => error })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Position {
    Decision(u64),
    Checkpoint(u64),
}

#[derive(Clone, Copy)]
pub struct Write<'a> {
    pub position: Position,
    pub bytes: &'a [u8],
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Expectation {
    pub installation: [u8; 16],
    /// Persistent keeper store identity across writer generations.
    pub incarnation: [u8; 16],
    pub position: Position,
    pub digest: [u8; 32],
}

/// Checkpoint success includes physical retirement through the named position.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Held(pub Expectation);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Settlement {
    Held(Held),
    Excluded,
    /// Exact retry evidence has expired. Never infer absence or data loss.
    Retired,
}

#[derive(Debug)]
pub enum CommitError {
    Refused(io::Error),
    Unknown(Expectation, io::Error),
}

impl std::fmt::Display for CommitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(error) => write!(f, "journal refused the operation: {error}"),
            Self::Unknown(expected, error) => write!(f, "reopen to settle {:?}: {error}", expected.position),
        }
    }
}

impl std::error::Error for CommitError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self { Self::Refused(error) | Self::Unknown(_, error) => error })
    }
}

/// Whether a write is a checkpoint, and its position.
fn place(position: Position) -> (bool, u64) {
    match position {
        Position::Decision(at) => (false, at),
        Position::Checkpoint(through) => (true, through),
    }
}

impl dyn Journal + '_ {
    pub fn append(&mut self, body: &[u8]) -> io::Result<()> {
        let next = journal_step::next_decision(self.end()).ok_or(io::ErrorKind::InvalidData)?;
        self.publish(Write { position: Position::Decision(next), bytes: body })?;
        if !journal_step::ends_with(self.end(), next) { return Err(io::ErrorKind::InvalidData.into()); }
        Ok(())
    }

    pub fn checkpoint(&mut self, through: u64, image: &[u8]) -> io::Result<()> {
        let end = self.end();
        self.publish(Write { position: Position::Checkpoint(through), bytes: image })?;
        let (root, held) = self.root();
        if !journal_step::holds_checkpoint(root, through, held == image, end, self.end()) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(())
    }

    fn publish(&mut self, write: Write<'_>) -> io::Result<()> {
        let Held(receipt) = self.commit(write).map_err(io::Error::other)?;
        if !journal_step::names_write(place(receipt.position), place(write.position)) { return Err(io::ErrorKind::InvalidData.into()); }
        Ok(())
    }
}
