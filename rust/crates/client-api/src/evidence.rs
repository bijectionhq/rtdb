//! What a client has verified of an answer, apart from what the server says of it.
//!
//! A handle carries the conclusion and no proof. Its caller names no segment, seal, frame or key, and can keep the digest of the
//! record to compare two handles. The constructors are for an implementation of [`crate::Database`] that has done the checks,
//! and nobody else has a reason to call them.
use rtdb_history::writer_evidence::CommitEvidence;
use rtdb_value::{coord::TimedCut, hash::Digest};

/// What a read asks to have verified of its cut.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Verify {
    #[default]
    No,
    /// The record at the cut, by a writer that the handle believes: one that the cell certified, or the database of this
    /// process itself. [`VerifiedCut::writer`] says which.
    Record,
    /// The same, and only by a writer that a cell certified. A database of this process has none and refuses it as unsupported.
    Certified,
}

/// Who wrote the record at a verified cut.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CutWriter {
    /// A cell certified it for this database.
    Certified,
    /// The database of this process, under its own key. It proves nothing to anyone else.
    Own,
}

/// Which record of the log stands at a cut.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CutRecord {
    /// The database is empty there, and no record exists.
    Empty,
    /// The record of the cut, by the digest of its header. A record without a transaction signs no time, and then the time
    /// of the cut is the word of the server. The digest at the marker of a restore names the cut that it went back to.
    Frame { digest: Digest, signs_time: bool },
    /// The cut is the one at which this database began with the history of another one. The record is that of its birth.
    Birth { digest: Digest },
}

/// The cut of a page: the [writer](Self::writer) of this database made the record that stands there.
///
/// It says nothing of the rows. That they are the ones of the database at the cut, and that none is missing, is the word of
/// the server.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VerifiedCut {
    cut: TimedCut,
    record: CutRecord,
    committed: bool,
    writer: CutWriter,
}

impl VerifiedCut {
    /// For an implementation of [`crate::Database`]. `committed` says that a certified writer signed that its log was committed
    /// at or after the cut.
    pub fn new(cut: TimedCut, record: CutRecord, committed: bool) -> Self { Self { cut, record, committed, writer: CutWriter::Certified } }

    /// For a database of this process, which answers only at a cut that its own log committed.
    pub fn of_own_log(cut: TimedCut, record: CutRecord) -> Self { Self { cut, record, committed: true, writer: CutWriter::Own } }

    pub fn writer(&self) -> CutWriter { self.writer }

    pub fn cut(&self) -> TimedCut { self.cut }

    pub fn record(&self) -> CutRecord { self.record }

    /// Whether the writer shows that the cut was committed. Without that the server says so. A copy that follows the writer
    /// holds no such signature for a cut that the caller named.
    pub fn is_committed(&self) -> bool { self.committed }
}

/// A recorded decision: a writer that the cell certified signed that this request of this caller was decided as the answer
/// says, at this cut.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CommitReceipt {
    cut: TimedCut,
    record: Digest,
    evidence: CommitEvidence,
}

impl CommitReceipt {
    /// For an implementation of [`crate::Database`].
    pub fn new(cut: TimedCut, record: Digest, evidence: CommitEvidence) -> Self { Self { cut, record, evidence } }

    pub fn cut(&self) -> TimedCut { self.cut }

    /// The digest of the header of the record that holds the decision.
    pub fn record(&self) -> Digest { self.record }

    pub fn evidence(&self) -> CommitEvidence { self.evidence }

    /// Whether the evidence shows that the record was committed. Only a repeat of an earlier answer can lack that.
    pub fn is_committed(&self) -> bool { self.evidence.is_committed() }
}
