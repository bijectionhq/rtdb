//! The log and its head register (IDEAL draft 4 §2), as Logkeeper's r4 contract names them (`next::log`, `e296a974`).
//!
//! A database is a chain of segments; `head/<pool>/<db>` says which segment, if any, is being written.
//! [`Log::seal`] is the one handover act: it fences the current segment, prepares `next` and compares-and-sets the head.
//! A writer appends only to the segment of a `Hot` head it installed itself, and only after observing that CAS.
//!
//! RTDB's handle is bound to one cell and pool, so a database is addressed by its [`DbId`] alone; the adapter to
//! Logkeeper's `LogApi` supplies the `DbRef` around it.

use bytes::Bytes;
use sha2::Digest as _;

pub use journal_contract::{BoxFuture, Lsn, NodeId, PoolId, Record};

/// The format of segment geneses and head values this build writes and reads (L8).
pub const LOG_FORMAT: u16 = 1;

/// A segment's member count: one keeper per zone.
pub const MEMBERS: usize = 3;

/// A quorum of a segment: any two of its three members.
pub const QUORUM: usize = 2;

/// A database: one history, born `Cold` and ended by `End`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DbId(pub uuid::Uuid);

/// One segment of a database's log: the first 16 bytes of SHA-256 over its genesis, so it commits to every field.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SegmentId(pub u128);

/// The key keepers accept appends from: SHA-256 of the writer's SPKI.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WriterKey(pub [u8; 32]);

/// A keeper's id (the UUID of its certificate).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KeeperId(pub u128);

/// One member of a segment, with the zone its certificate names.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Member {
    pub keeper: KeeperId,
    pub zone: String,
}

/// What a segment continues (SPEC r4 §2.1).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Predecessor {
    /// The first segment of a database woken from `Cold{empty}`.
    Empty,
    /// A parked root, by the SHA-256 of its bytes ([`root_digest`]): `base = through + 1`.
    Root { digest: [u8; 32], through: Lsn },
    /// A sealed segment and its recorded end: `base = end + 1`. Its members let a reader of the old segment find it.
    Segment { id: SegmentId, end: Lsn, members: Vec<Member> },
}

/// A segment's genesis, created at its members before any head names it (SPEC r4 §2.1).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SegmentGenesis {
    pub format: u16,
    pub db: DbId,
    /// The only key whose appends the members admit.
    pub writer: WriterKey,
    /// The writer's node, a redirect hint that decides nothing.
    pub writer_node: NodeId,
    /// The position of the segment's first record.
    pub base: Lsn,
    pub predecessor: Predecessor,
    /// Exactly three, in three distinct zones. Fixed for the segment's life.
    pub members: Vec<Member>,
    /// `last_masking` of the history at `base − 1`.
    pub masking_base: Lsn,
    /// Makes the id unique when two sealers prepare the same continuation.
    pub nonce: u128,
}

impl SegmentGenesis {
    /// The segment's id: the digest of every field.
    pub fn id(&self) -> SegmentId {
        let mut hasher = sha2::Sha256::new();
        let members = |hasher: &mut sha2::Sha256, members: &[Member]| {
            hasher.update([u8::try_from(members.len()).unwrap_or(u8::MAX)]);
            for member in members {
                hasher.update(member.keeper.0.to_be_bytes());
                hasher.update([u8::try_from(member.zone.len()).unwrap_or(u8::MAX)]);
                hasher.update(member.zone.as_bytes());
            }
        };
        hasher.update(b"logkeeper/segment/v5\0");
        hasher.update(self.format.to_be_bytes());
        hasher.update(self.db.0.as_bytes());
        hasher.update(self.writer.0);
        hasher.update(self.writer_node.0.to_be_bytes());
        hasher.update(self.base.0.to_be_bytes());
        match &self.predecessor {
            Predecessor::Empty => hasher.update([0]),
            Predecessor::Root { digest, through } => {
                hasher.update([1]);
                hasher.update(digest);
                hasher.update(through.0.to_be_bytes());
            }
            Predecessor::Segment { id, end, members: before } => {
                hasher.update([2]);
                hasher.update(id.0.to_be_bytes());
                hasher.update(end.0.to_be_bytes());
                members(&mut hasher, before);
            }
        }
        members(&mut hasher, &self.members);
        hasher.update(self.masking_base.0.to_be_bytes());
        hasher.update(self.nonce.to_be_bytes());
        let digest = hasher.finalize();
        SegmentId(u128::from_be_bytes(digest[..16].try_into().expect("a SHA-256 digest is longer than 16 bytes")))
    }

    /// The highest position a fence can find on an empty segment.
    pub fn floor(&self) -> Lsn {
        Lsn(self.base.0.saturating_sub(1))
    }
}

/// A segment named by its genesis. The id is derived, never trusted.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SegmentRef {
    pub id: SegmentId,
    pub genesis: SegmentGenesis,
}

impl SegmentRef {
    pub fn new(genesis: SegmentGenesis) -> Self {
        Self { id: genesis.id(), genesis }
    }

    pub fn members(&self) -> &[Member] {
        &self.genesis.members
    }
}

/// The digest a [`Predecessor::Root`] names a root by.
pub fn root_digest(root: &[u8]) -> [u8; 32] {
    sha2::Sha256::digest(root).into()
}

/// The version of a head register, the CAS's expected value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HeadVersion(pub u64);

/// The value of `head/<pool>/<db>`.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Head {
    /// Awake: one segment, one writer. The head carries the segment's genesis, so a failover reads its base, members,
    /// predecessor and `masking_base` with one GET; `segment == genesis.id()` and `writer == genesis.writer`.
    Hot { segment: SegmentId, writer: WriterKey, genesis: SegmentGenesis },
    /// Parked: no keeper holds anything for the database. Its image is the opaque `root`, exact at `through`, and
    /// `last_masking` is the history's at `through`.
    Cold { root: Bytes, through: Lsn, last_masking: Lsn },
    /// Terminal. `end` is the recorded end of the history; `root`, when present, is the image exact at `end`, from which
    /// a pool move's successor pool rebuilds its own head. `successor` names the database that continues the history (a
    /// pool move or a declared loss); `lost` marks a declared loss, a CAS without a quorum fence. `last_masking` is the
    /// history's at `end`, from which a pool move's successor adopts its own.
    End { end: Lsn, root: Option<Bytes>, successor: Option<(PoolId, DbId)>, lost: bool, last_masking: Lsn },
}

impl Head {
    /// The hot value for a segment.
    pub fn hot(genesis: SegmentGenesis) -> Self {
        Head::Hot { segment: genesis.id(), writer: genesis.writer, genesis }
    }

    /// The hot segment, if any.
    pub fn segment(&self) -> Option<SegmentRef> {
        match self {
            Head::Hot { genesis, .. } => Some(SegmentRef::new(genesis.clone())),
            _ => None,
        }
    }

    /// The position the history has reached as far as this value records: `through` when cold, `end` when ended, the
    /// segment's `base − 1` when hot.
    pub fn recorded(&self) -> Lsn {
        match self {
            Head::Hot { genesis, .. } => genesis.floor(),
            Head::Cold { through, .. } => *through,
            Head::End { end, .. } => *end,
        }
    }
}

/// The keepers' wall clocks as they acknowledged one append: each acking keeper's local time `τ_k` in microseconds,
/// and their minimum and maximum. Proposed shape, pending Logkeeper's SHA.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TimeWitness {
    pub lo: i64,
    pub hi: i64,
    pub acks: Vec<(KeeperId, i64)>,
}

/// A committed append: its last position, and the times its acking quorum witnessed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Appended {
    pub end: Lsn,
    pub witnessed: TimeWitness,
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
    /// A new segment with `base = E + 1`. `writer` must be the sealer's own key (`NotWriter` otherwise): a planned move
    /// has the old writer fence its segment, after which the new writer seals at once.
    Hot { writer: WriterKey },
    /// Park, or re-root a parked database. From `Hot`, `through` must equal the recovered end exactly
    /// (`TailBeyondRoot` or `RootBeyondTail`). From `Cold{R}`, it must pass `R.through` (`StaleRoot`): a catalog-only
    /// root folds `n ≥ 1` records no segment holds, so `through = R.through + n`, the caller's invariant.
    /// `last_masking` is the history's at `through`; the register keeps the larger of it and what recovery found.
    Cold { root: Bytes, through: Lsn, last_masking: Lsn },
    /// Terminal, with `end = E`. `root`, when given, must be exact at `E`; from `Cold{R}` an absent root records `R`.
    /// `lost` needs `evidence`, and evidence needs `lost` (`UnprovenLoss`). The seal still tries the quorum fence first;
    /// only when that reaches a minority, and the evidence names at least two distinct members of the segment, does it
    /// record `end = base − 1` and CAS without one.
    End { root: Option<Bytes>, successor: Option<(PoolId, DbId)>, lost: bool, evidence: Option<LossEvidence> },
}

/// Termination evidence for a declared loss: the keepers the operator declares destroyed, and its own record of why.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct LossEvidence {
    pub keepers: Vec<KeeperId>,
    pub statement: Bytes,
}

impl LossEvidence {
    /// Whether the evidence covers enough of `members` that no quorum of them can still answer.
    pub fn covers(&self, members: &[Member]) -> bool {
        let named: std::collections::BTreeSet<KeeperId> = self.keepers.iter().copied()
            .filter(|keeper| members.iter().any(|member| member.keeper == *keeper))
            .collect();
        named.len() > MEMBERS - QUORUM
    }
}

/// A quorum's answer about one segment (IDEAL §2.1).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Query {
    pub fenced: bool,
    /// The highest accepted position: a fresh read waits until local state reaches it.
    pub target: Lsn,
    /// The highest committed position.
    pub commit: Lsn,
    /// The position of the last masking record at or below `target`, or the genesis's `masking_base`.
    pub last_masking: Lsn,
}

impl Query {
    /// `target` is committed and the quorum was unfenced: the one query a reader may answer on.
    pub fn committed(&self) -> bool {
        !self.fenced && self.commit >= self.target
    }

    /// A fresh read may answer at a local position `local`: the target is committed and local state covers it.
    pub fn answers_at(&self, local: Lsn) -> bool {
        self.committed() && local >= self.target
    }
}

/// One fresh read's outcome ([`Log::fresh`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fresh {
    /// Awake: answer at `query.target` once local state has applied it. `query` came from an all-unfenced quorum after
    /// the read began and shows `commit ≥ target`.
    Hot { head: Versioned, segment: SegmentRef, query: Query },
    /// Parked (answer at `through` from the root) or ended.
    Settled(Versioned),
}

/// A page of committed records of one segment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page {
    /// Records in position order, starting at the requested `from`.
    pub records: Vec<(Lsn, Record)>,
    /// The highest position known committed in the segment when the page was read: the recorded end once sealed.
    pub committed: Lsn,
    /// The segment is sealed and `committed` is its recorded end.
    pub sealed: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LogError {
    /// The segment is fenced.
    Fenced,
    /// The caller's key is not the segment's writer, or `Next::Hot` names another key.
    NotWriter,
    /// A non-writer fence before the writer was silent for `q` at a keeper.
    NotSilent { remaining_ms: u64 },
    /// The caller is outside the database's `{cell, pool}`.
    NotInScope,
    /// `at` is not the next position.
    Gap { accepted: Lsn },
    /// A keeper is past its quota.
    Full,
    NotFound,
    /// `create` or `adopt` on a database whose head exists.
    Exists,
    FormatUnsupported,
    /// The head is not at the expected version; `current` is what it holds.
    Moved { current: Box<Versioned> },
    /// The head is `End`: no seal follows.
    Ended,
    /// Park: the recovered end is above the root's `through`. Fold `(through, end]` into a new root and retry (Q3).
    TailBeyondRoot { end: Lsn },
    /// Park: the root claims positions the history does not hold.
    RootBeyondTail { end: Lsn },
    /// `End{lost}` without evidence, evidence without `lost`, or evidence that does not cover a lost quorum.
    UnprovenLoss,
    /// Cold re-root: the new root must move past `through`.
    StaleRoot { through: Lsn },
    /// Below the segment's trim floor.
    Trimmed { floor: Lsn },
    TooLarge { max: usize },
    /// Retryable throttling (SlowDown, 503, 429, 409): queue and retry.
    Busy,
    /// No quorum answered, or an outcome is unknown: a mutation may have taken effect.
    Unavailable,
    Corrupted,
}

pub type LogResult<T> = std::result::Result<T, LogError>;

/// The log layer RTDB codes against, mirroring Logkeeper's `Log`; the adapter implementing it passes straight through.
pub trait Log: Send + Sync {
    /// A linearizable read of the head register. `NotFound` if never created.
    fn head(&self, db: DbId) -> BoxFuture<'_, LogResult<Versioned>>;
    /// Creates the head as `Cold { root, through: 0, last_masking: 0 }`, create-only: a database is born parked.
    fn create(&self, db: DbId, root: Bytes) -> BoxFuture<'_, LogResult<Versioned>>;
    /// Creates the head as `Cold { root, through, last_masking }`, create-only: a pool move's successor rebuilt from the
    /// old pool's `End{root, end}`, or a fork. `Exists` when a head is there, which a repair forward treats as done.
    fn adopt(&self, db: DbId, root: Bytes, through: Lsn, last_masking: Lsn) -> BoxFuture<'_, LogResult<Versioned>>;
    /// Fence the current segment and recover its end, prepare `next`, then CAS the head from `expected`.
    fn seal(&self, db: DbId, expected: HeadVersion, next: Next) -> BoxFuture<'_, LogResult<Versioned>>;
    /// The writer's self-seal: if the head names a segment of this key, seal it onto fresh members with this key as
    /// writer. `NotWriter` otherwise.
    fn reseal(&self, db: DbId) -> BoxFuture<'_, LogResult<Versioned>>;
    /// Whether the writer must self-seal `segment`: a member fenced it or was lost.
    fn needs_reseal(&self, segment: SegmentId) -> bool;
    /// Appends a contiguous batch at `at`; the writer key alone may, and only until the segment is fenced.
    fn append<'a>(&'a self, segment: &'a SegmentRef, at: Lsn, records: Vec<Record>) -> BoxFuture<'a, LogResult<Appended>>;
    /// One fresh-read query.
    fn query<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<Query>>;
    /// The fresh-read loop (SPEC r4 §4.1): re-read the head, query its segment, re-read on `fenced`, re-query until one
    /// query from an all-unfenced quorum shows `commit ≥ target`.
    fn fresh(&self, db: DbId) -> BoxFuture<'_, LogResult<Fresh>>;
    /// A segment's genesis as its members hold it, checked against its id: for walking older predecessors.
    fn genesis<'a>(&'a self, segment: SegmentId, members: &'a [Member]) -> BoxFuture<'a, LogResult<SegmentRef>>;
    /// The segment `segment` continues, or `None` after a root.
    fn predecessor<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<Option<SegmentRef>>>;
    /// Committed records from `from`, at most `max`. `Trimmed` below the segment's floor.
    fn read<'a>(&'a self, segment: &'a SegmentRef, from: Lsn, max: usize) -> BoxFuture<'a, LogResult<Page>>;
    /// Fence at a quorum, recover the end and re-replicate it to a quorum. A minority refuses (`Unavailable`).
    fn fence<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<Lsn>>;
    /// Writer only: keepers may forget records at or below `through`, a root's `through`. `last_masking` survives.
    fn trim<'a>(&'a self, segment: &'a SegmentRef, through: Lsn) -> BoxFuture<'a, LogResult<()>>;
    /// Drops a fenced segment that no head names (hygiene).
    fn drop_segment<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<()>>;
}

#[cfg(any(test, feature = "testing"))]
pub mod memory;
