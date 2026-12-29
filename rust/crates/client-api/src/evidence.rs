//! What a client has verified of an answer, apart from what the server says of it.
//!
//! A handle carries the conclusion and no proof. Its caller names no segment, seal, frame or key, and can keep the digest of the
//! record to compare two handles. The constructors are for an implementation of [`crate::Database`] that has done the checks,
//! and nobody else has a reason to call them.
//!
//! What a caller keeps to show later is an envelope, such as [`ErasureProof`]: bytes that only RTDB reads. An envelope proves
//! nothing by itself. `rtdb_client::evidence::EvidenceVerifier` reads one under the trust anchors of a cell and gives the
//! conclusion, which is a type whose name begins with `Verified`.
use rtdb_frame_evidence::writer_evidence::CommitEvidence;
use rtdb_storage_encoding::{coord::Version, hash::Digest};

/// A live operation may still settle. A refusal or an unverifiable answer is an error in either state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum EvidenceSettlement<T> {
    Pending,
    Settled(T),
}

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
    /// The record binds the timestamp at this position.
    Frame { digest: Digest },
    /// The cut is the one at which this database began with the history of another one. The record is that of its birth.
    Birth { digest: Digest },
}

/// The cut of a page: the [writer](Self::writer) of this database made the record that stands there.
///
/// It says nothing of the rows. That they are the ones of the database at the cut, and that none is missing, is the word of
/// the server.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VerifiedCut {
    cut: crate::Cut,
    record: CutRecord,
    committed: bool,
    writer: CutWriter,
}

impl VerifiedCut {
    /// For an implementation of [`crate::Database`]. `committed` says that a certified writer signed that its log was committed
    /// at or after the cut.
    pub fn new(cut: crate::Cut, record: CutRecord, committed: bool) -> Self { Self { cut, record, committed, writer: CutWriter::Certified } }

    /// For a database of this process, which answers only at a cut that its own log committed.
    pub fn of_own_log(cut: crate::Cut, record: CutRecord) -> Self { Self { cut, record, committed: true, writer: CutWriter::Own } }

    pub fn writer(&self) -> CutWriter { self.writer }

    pub fn cut(&self) -> crate::Cut { self.cut }

    pub fn record(&self) -> CutRecord { self.record }

    /// Whether the writer shows that the cut was committed. Without that the server says so. A copy that follows the writer
    /// holds no such signature for a cut that the caller named.
    pub fn is_committed(&self) -> bool { self.committed }
}

/// A recorded decision: a writer that the cell certified signed that this request of this caller was decided as the answer
/// says, at this cut.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CommitReceipt {
    cut: crate::Cut,
    record: Digest,
    evidence: CommitEvidence,
    proof: CommitProof,
}

impl CommitReceipt {
    /// For an implementation of [`crate::Database`].
    pub fn new(cut: crate::Cut, record: Digest, evidence: CommitEvidence, proof: CommitProof) -> Self {
        Self { cut, record, evidence, proof }
    }

    pub fn proof(&self) -> &CommitProof { &self.proof }

    pub fn cut(&self) -> crate::Cut { self.cut }

    /// The digest of the header of the record that holds the decision.
    pub fn record(&self) -> Digest { self.record }

    pub fn evidence(&self) -> CommitEvidence { self.evidence }

    /// Whether the evidence shows that the record was committed. Only a repeat of an earlier answer can lack that.
    pub fn is_committed(&self) -> bool { self.evidence.is_committed() }
}

macro_rules! envelopes {
    ($($(#[$doc:meta])* $name:ident;)*) => {$(
        $(#[$doc])*
        #[derive(Clone, Debug, Eq, PartialEq)]
        pub struct $name(Vec<u8>);

        impl $name {
            /// Takes the bytes as they were kept. Nothing is checked before a verifier reads them.
            pub fn from_bytes(bytes: Vec<u8>) -> Self { Self(bytes) }

            pub fn as_bytes(&self) -> &[u8] { &self.0 }

            pub fn into_bytes(self) -> Vec<u8> { self.0 }
        }
    )*};
}

envelopes! {
    /// Self-contained RTDB evidence, interpreted only against independent trust and a requested coordinate.
    CommitProof;
    /// The sealed erasure status, with the births that lead to the database that issued it.
    ErasureProof;
}

/// A pool attestation at the erase commit time, with its opaque proof of origin.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ErasureCertificate {
    pub erasure_id: [u8; 16],
    pub erased_at_micros: i64,
    pub status: ErasureStatus,
    pub proof: ErasureProof,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ErasureStatus {
    Pending,
    Destroyed,
}

/// Transferable evidence of a particular version. The verifying handle supplies the database and trust.
#[async_trait::async_trait]
pub trait CommitProver: Send + Sync {
    async fn commit_proof(&self, version: Version) -> Result<CommitProof, rtdb_value::error::Anomaly>;
    fn verify_commit(&self, version: Version, proof: &CommitProof) -> Result<VerifiedCut, rtdb_value::error::Anomaly>;
}
