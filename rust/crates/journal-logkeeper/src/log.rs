//! The log and its head register (IDEAL draft 4 §2), as Logkeeper's phase 1+2 API names them.
//!
//! A database is a chain of segments; `head/<pool>/<db>` says which segment, if any, is being written.
//! [`Log::seal`] is the one handover act: it fences the current segment, prepares `next` and compares-and-sets the head.
//! A writer appends only to the segment of a `Hot` head it installed itself, and only after observing that CAS.

use bytes::Bytes;

pub use journal_contract::{BoxFuture, Lsn, NodeId, Page, PoolId, Record};

/// A database: one history, born `Cold` and ended by `End`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DbId(pub uuid::Uuid);

/// One segment of a database's log, with one writer and fixed membership.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SegmentId(pub u128);

/// The key keepers accept appends from: SHA-256 of the writer's SPKI.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WriterKey(pub [u8; 32]);

/// A keeper's id (the UUID of its certificate).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KeeperId(pub u128);

/// What a segment continues (SPEC r4 §2.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Predecessor {
    /// A parked root, by the SHA-256 of its bytes ([`root_digest`]): `base = through + 1`.
    Root { digest: [u8; 32], through: Lsn },
    /// A sealed segment and its recorded end: `base = end + 1`.
    Segment { id: SegmentId, end: Lsn },
}

/// A segment's genesis, created at its members before any head names it (SPEC r4 §2.1).
/// A failover walks `predecessor` from the `Hot` segment down to a root to find the records above that root.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Genesis {
    pub db: DbId,
    /// The only key whose appends the members admit.
    pub writer: WriterKey,
    /// The position of the segment's first record.
    pub base: Lsn,
    pub predecessor: Predecessor,
    /// Fixed for the segment's life.
    pub members: Vec<KeeperId>,
    /// `last_masking` of the history at `base − 1`.
    pub masking_base: Lsn,
}

/// The digest a [`Predecessor::Root`] names a root by.
pub fn root_digest(root: &[u8]) -> [u8; 32] {
    use sha2::Digest as _;
    sha2::Sha256::digest(root).into()
}

/// The version of a head register, the CAS's expected value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HeadVersion(pub u64);

/// The value of `head/<pool>/<db>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Head {
    /// Awake: `writer` alone appends to `segment`, whose genesis the head carries so that a failover reads it with the
    /// head; [`Log::genesis`] reads older segments' while it walks their predecessors.
    Hot { segment: SegmentId, writer: WriterKey, genesis: Genesis },
    /// Parked: no keeper holds anything for the database; its image is `root`, exact at `through`.
    Cold { root: Bytes, through: Lsn },
    /// Dropped (`successor: None`), moved to another pool, or declared lost.
    ///
    /// `end` is the recovered end `E` (SPEC r4 §3.2 S7). `root`, when present, is the database's image exact at `end`:
    /// a pool move's successor pool rebuilds its own head `Cold{root, through: end}` from this value alone, since
    /// IAM lets it read but not write the old pool's head (§9 Q10). A declared loss names its successor `D′` here, and
    /// erasure scope follows that link.
    End { end: Lsn, root: Option<Bytes>, successor: Option<(PoolId, DbId)>, lost: bool },
}

/// A head as read, with the version a seal over it expects.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Versioned {
    pub version: HeadVersion,
    pub head: Head,
}

/// What a seal installs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Next {
    /// Wake or move: a new segment, created before the CAS, appended to by `writer`.
    Hot { writer: WriterKey },
    /// Park, or re-root a parked database. From `Hot`, `through` must equal the recovered end of the segment being
    /// fenced. From `Cold`, it must pass the current `through`: a catalog-only root folds records, as a cold restore
    /// folds its one `Restored`, and two roots never claim one position.
    Cold { root: Bytes, through: Lsn },
    /// `root`, when given, must be exact at the recovered end (a pool move flushes first, as a park does).
    End { root: Option<Bytes>, successor: Option<(PoolId, DbId)>, lost: bool },
}

/// A quorum's answer about one segment (IDEAL §2.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Query {
    pub fenced: bool,
    /// The highest accepted position: a fresh read waits until local state reaches it.
    pub target: Lsn,
    /// The highest committed position.
    pub commit: Lsn,
    /// The position of the last masking record at or below `target`; `Lsn(0)` if none.
    pub last_masking: Lsn,
}

impl Query {
    /// A fresh read may answer at a local position `local`: the segment is unfenced, local state covers the target
    /// and the target is committed. A fenced segment sends the reader back to the head.
    pub fn answers_at(&self, local: Lsn) -> bool {
        !self.fenced && local >= self.target && self.commit >= self.target
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogError {
    /// The head is no longer at the expected version; `current` is what it holds now.
    Moved { current: Versioned },
    /// A `Cold` seal from `Hot` named a `through` below the fenced segment's recovered end `end` (SPEC r4 §3.2 S6).
    /// The sealer folds the records up to `end` into its root and seals again.
    TailBeyondRoot { end: Lsn },
    /// A `Cold` seal from `Hot` named a `through` past the recovered end `end`, or one from `Cold` named a `through`
    /// at or below the current one, `end`.
    RootBeyondTail { end: Lsn },
    /// The segment is fenced, or the caller is not its writer.
    Fenced,
    /// An append's position is not the segment's next position.
    Conflict { head: Lsn },
    /// The database already exists (`create`) or does not (`head`, `seal`).
    Exists,
    Unknown,
    Ended,
    Unauthorized,
    Unavailable,
}

pub type LogResult<T> = std::result::Result<T, LogError>;

/// The log layer RTDB codes against. It mirrors Logkeeper's phase 1+2 API; once Logkeeper ships it, the adapter
/// implementing this trait passes straight through.
pub trait Log: Send + Sync {
    /// A linearizable read of the head register.
    fn head(&self, db: DbId) -> BoxFuture<'_, LogResult<Versioned>>;
    /// Creates the head as `Cold { root, through: 0 }`: a database is born parked.
    fn create(&self, db: DbId, root: Bytes) -> BoxFuture<'_, LogResult<Versioned>>;
    /// Creates the head as `Cold { root, through }`, create-only: a pool move's successor pool rebuilding its head
    /// from the old pool's `End{root}` (SPEC r4 §3.3 pool move step 3), where `through` is that `End`'s `end`.
    /// `Exists` when the head is already there, which a repair forward treats as done.
    fn adopt(&self, db: DbId, root: Bytes, through: Lsn) -> BoxFuture<'_, LogResult<Versioned>>;
    /// Refuses a known different head version before fencing its segment.
    /// Otherwise fences the segment named by `expected`, prepares `next` at the recovered end, and CASes the head.
    fn seal(&self, db: DbId, expected: HeadVersion, next: Next) -> BoxFuture<'_, LogResult<Versioned>>;
    /// Appends a contiguous batch at `at`; the writer key alone may, and only until the segment is fenced.
    fn append(&self, segment: SegmentId, at: Lsn, records: Vec<Record>) -> BoxFuture<'_, LogResult<Lsn>>;
    fn query(&self, segment: SegmentId) -> BoxFuture<'_, LogResult<Query>>;
    /// The segment's genesis, as a quorum of its members holds it.
    fn genesis(&self, segment: SegmentId) -> BoxFuture<'_, LogResult<Genesis>>;
    fn read(&self, segment: SegmentId, from: Lsn, max: usize) -> BoxFuture<'_, LogResult<Page>>;
    /// Lets keepers forget the records at or below `through`, the `through` of a root (writer only).
    fn trim(&self, segment: SegmentId, through: Lsn) -> BoxFuture<'_, LogResult<()>>;
    /// Stops appends at a quorum and returns the recovered end, replicated back to a quorum.
    fn fence(&self, segment: SegmentId) -> BoxFuture<'_, LogResult<Lsn>>;
}

#[cfg(any(test, feature = "testing"))]
pub mod memory;
