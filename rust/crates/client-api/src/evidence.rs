//! What a client has verified of an answer, apart from what the server says of it.
//!
//! A handle carries the conclusion and no proof. Its caller names no segment, seal, frame or key, and can keep the digest of the
//! record to compare two handles. The constructors are for an implementation of [`crate::Database`] that has done the checks,
//! and nobody else has a reason to call them.
//!
//! What a caller keeps to show later is an envelope, such as [`PurgeReceipt`]: bytes that only RTDB reads. An envelope proves
//! nothing by itself. `rtdb_client::evidence::EvidenceVerifier` reads one under the trust anchors of a cell and gives the
//! conclusion, which is a type whose name begins with `Verified`.
use rtdb_frame_evidence::writer_evidence::CommitEvidence;
use rtdb_value::{coord::{DatabaseId, TimedCut, Version}, hash::Digest, timestamp::Timestamp};

mod evidence_w40_step;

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
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CommitReceipt {
    cut: TimedCut,
    record: Digest,
    evidence: CommitEvidence,
    proof: CommitProof,
}

impl CommitReceipt {
    /// For an implementation of [`crate::Database`].
    pub fn new(cut: TimedCut, record: Digest, evidence: CommitEvidence, proof: CommitProof) -> Self {
        Self { cut, record, evidence, proof }
    }

    pub fn proof(&self) -> &CommitProof { &self.proof }

    pub fn cut(&self) -> TimedCut { self.cut }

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
    /// The sealed proof that an erase was carried out, with the births that lead to the database that issued it.
    PurgeReceipt;
    /// What a pool stated of how a database ended.
    DatabaseEnd;
    /// The sealed floors of a database, each a cut that a restore can still reach.
    FloorStatement;
    /// The signed birth of a database and its signed restores.
    LineageEnvelope;
    /// What the Control of a cell signed about the databases that it took over from a lost cell.
    RecoveryCertificate;
}

macro_rules! conclusions {
    ($($(#[$doc:meta])* $name:ident of $facts:ident;)*) => {$(
        $(#[$doc])*
        #[derive(Clone, Debug, Eq, PartialEq)]
        pub struct $name($facts);

        impl $name {
            /// For a verifier that has done the checks.
            pub fn new(facts: $facts) -> Self { Self(facts) }

            pub fn facts(&self) -> &$facts { &self.0 }

            pub fn into_facts(self) -> $facts { self.0 }
        }
    )*};
}

conclusions! {
    /// The signer of a pool stated that this erase is carried out everywhere, over attested key custody.
    ///
    /// Where another database issued the erase, certified writers signed the births that lead to it. The receipt names the erase
    /// and not its units: the caller that ordered it knows them.
    VerifiedPurgeReceipt of Purge;
    /// The signer of a pool stated this end of this birth of the database.
    ///
    /// It is no permission to delete. A key can leak and a node can read wrongly, so whoever deletes data because a database
    /// ended also reads the end on the head of the database, with credentials of its own.
    VerifiedDatabaseEnd of Ending;
    /// The signer of a pool stated these floors in one look at the head of the database.
    VerifiedFloorInventory of FloorInventory;
    /// Certified writers of the database signed its birth and each of these restores, and no restore between two of them is
    /// missing.
    ///
    /// That the first one is the newest, and that a restore was committed, is the word of the server.
    VerifiedLineage of Lineage;
    /// The Control of the replacement cell signed that each of these takeovers of a lost cell has its end.
    ///
    /// It says how far each database came back, and not that the replacement still serves.
    VerifiedRecoveryCertificate of Recovery;
}

/// An erase that is carried out.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Purge {
    /// The database that was asked about.
    pub database: DatabaseId,
    /// The database that issued the erase: the same one, or an ancestor.
    pub issuer: DatabaseId,
    pub erasure: [u8; 16],
    /// The cut of `issuer` at which the erase was committed.
    pub erased: TimedCut,
    /// When the erasure was asked for, if the submission said so.
    pub requested_at: Option<Timestamp>,
    pub purged_at: Timestamp,
    /// By when it had to be carried out.
    pub erase_by: Timestamp,
    /// Every database that the purge covers, `issuer` first.
    pub databases: Vec<DatabaseId>,
    /// The copies that a legal hold keeps.
    pub held: u64,
    /// The regions whose copies count as gone because an operator stated their storage destroyed.
    pub regions_stated_destroyed: Vec<String>,
    /// The floor below which the history of the erase itself was retired.
    pub retired_floor: Option<Version>,
    /// Names the receipt.
    pub digest: Digest,
}

impl Purge {
    pub fn is_late(&self) -> bool { evidence_w40_step::is_late(self.purged_at.0, self.erase_by.0) }
}

/// How a database ended, as a pool stated it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Ending {
    pub database: DatabaseId,
    pub cause: EndCause,
    /// The version of the head that holds the end, and the last position of the log. A reader of the head compares both.
    pub head_version: u64,
    pub position: u64,
    /// When the end was recorded. Absent before the database was disposed of.
    pub recorded_at: Option<Timestamp>,
    /// The clock of the signer when it looked.
    pub observed_at: Timestamp,
}

/// A fact that nobody recorded is absent.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EndCause {
    Dropped {
        /// By when its data is unreadable.
        unreadable_by: Option<Timestamp>,
        /// The drop was admitted then or later.
        dropped_at: Option<Timestamp>,
    },
    /// Other databases carry the data on.
    Ended,
    /// Declared lost. `successor` has every version up to `shared`.
    Lost { successor: DatabaseId, shared: Option<Version> },
}

/// What a restore of a database can still reach.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FloorInventory {
    pub database: DatabaseId,
    /// The oldest version that the database retains.
    pub retained: Version,
    /// The oldest version of the present history that a restore reaches. It lies below `retained` only while a descendant keeps it.
    pub restorable: Version,
    /// The histories that a restore undid, the newest first.
    pub undone: Vec<UndoneFloor>,
    /// The databases that were born from this one and keep a floor of it.
    pub descendants: Vec<DatabaseId>,
}

/// A history that a restore undid, which can be restored from `floor` to `through`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct UndoneFloor {
    pub floor: Version,
    /// The last version of it that the restore kept.
    pub through: Version,
}

/// Where a database comes from.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Lineage {
    pub database: DatabaseId,
    pub ancestry: Ancestry,
    /// Whether the birth allows no fork, no restore and no succession for good.
    pub immutable: bool,
    /// The version of the record of the birth, and the digest of its header.
    pub born_at: Version,
    pub birth: Digest,
    /// The newest first.
    pub restores: Vec<PastRestore>,
    /// The version below which the server shows no more restores. Absent where `restores` goes back to the birth.
    pub restores_known_from: Option<Version>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Ancestry {
    /// Born empty.
    Created,
    /// A branch of a database that goes on.
    Forked { from: Inherited },
    /// The successor of a database that was declared lost. `from` is absent where nothing of it survived.
    Succeeds { lost: DatabaseId, from: Option<Inherited> },
}

/// The cut at which a database took over the history of another one.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Inherited {
    pub database: DatabaseId,
    pub version: Version,
    /// Absent where no batch up to the version has a time.
    pub time: Option<Timestamp>,
    /// Whether a filter leaves rows of the source out.
    pub filtered: bool,
}

/// A restore in place that a database went through.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PastRestore {
    /// The version of the record of the restore.
    pub at: Version,
    /// The last version that it kept.
    pub through: Version,
    /// The time of the data at `through`, if it has one.
    pub time: Option<Timestamp>,
    pub restored_at: Timestamp,
}

/// Which databases a cell took over from a lost one.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Recovery {
    /// Names the loss. A cell is lost once.
    pub loss: [u8; 16],
    pub lost_cell: String,
    pub replacement_cell: String,
    /// The region whose images the replacement read.
    pub partner_region: String,
    /// The digest of the certified cut that the databases were taken over from.
    pub cut: Digest,
    /// Until when the replacement cell may read the images of the lost one. Each order about the loss moves it.
    pub images_readable_until: Timestamp,
    /// In the order in which they were named.
    pub databases: Vec<Recovered>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Recovered {
    pub lost: DatabaseId,
    pub replacement: DatabaseId,
    pub end: RecoveryEnd,
}

/// What the takeover of one database came to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecoveryEnd {
    /// The replacement was born. It has the lost database up to this version, and what came after it is lost.
    Serves { covered: Version },
    /// The id of the replacement was spent before its birth. The lost database can be taken over under another id.
    IdSpent,
}

/// Transferable evidence of a particular version. The verifying handle supplies the database and trust.
#[async_trait::async_trait]
pub trait CommitProver: Send + Sync {
    async fn commit_proof(&self, version: Version) -> Result<CommitProof, rtdb_value::error::Anomaly>;
    fn verify_commit(&self, version: Version, proof: &CommitProof) -> Result<VerifiedCut, rtdb_value::error::Anomaly>;
}
