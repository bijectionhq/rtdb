//! The log and its head register (IDEAL draft 4 §2), as Logkeeper's r4 contract names them (`next::log`, `82749f98`).
//!
//! A database is a chain of segments; `head/<pool>/<hh>/<db>` says which segment, if any, is being written.
//! [`Log::seal`] is the one handover act: it fences the current segment, prepares `next` and compares-and-sets the head.
//! A writer appends only to the segment of a `Hot` head it installed itself, and only after observing that CAS.
//!
//! RTDB's handle is bound to one cell and pool, so a database is addressed by its [`DbId`] alone; the adapter to
//! Logkeeper's `LogApi` ([`logkeeper`]) supplies the `DbRef` around it.
//!
//! Segment geneses, their ids and the values that name segments are Logkeeper's own types, re-exported: a segment id is
//! the digest of Logkeeper's canonical genesis bytes, so the id RTDB holds is the id keepers hold.

use bytes::Bytes;

pub use journal_contract::{BoxFuture, Lsn, NodeId, PoolId, Record};
pub use journal_contract::next::log::{
    Appended, BatchSeal, CellId, DbRef, Digest32, EMPTY_CHAIN, FenceCertificate, ForkFrom, IdentitySignature, IdentitySigner,
    IdentityVerifier, KeeperId, LOG_FORMAT, LossEvidence, MEMBERS, Member, Predecessor, QUORUM, RootBasis, RootPrev,
    SegmentGenesis, SegmentId, SegmentRef, SignedFenced, Signer, TimeWitness, chain_base, chain_fold, chain_fold_leaves,
    chain_link, chain_step, identity, leaf_digest, root_digest, verify_signature,
};
pub use journal_history::{FetchedRoot, RootFetch};
pub use signed_logkeeper::stream::log::{
    epoch::{EpochKey, EpochKeyError, EpochKeys, EpochScope},
    keeper::seal_verifies,
};

/// Where `db` lives in `pool` of `cell`, as Logkeeper names it.
pub fn db_ref(cell: CellId, pool: PoolId, db: DbId) -> DbRef {
    DbRef { cell, pool, db: journal_contract::next::log::DbId(db.0.as_u128()) }
}

/// Whether `predecessor`, as a successor's genesis names it, is what `older`'s writer signed at its end and what a
/// quorum of its keepers held when it was fenced: the chain digest and the seal of the batch ending there, or the empty
/// chain at `base − 1` when it appended nothing, and a fence certificate whose max `accepted` is that end with that
/// chain, each reply under a keeper identity `verifier` admits. This is the check Logkeeper's new writer runs on its
/// own predecessor (phase 2 step 0), for a reader walking further back.
pub fn continues(older: &SegmentRef, predecessor: &Predecessor, verifier: &dyn IdentityVerifier) -> bool {
    let Predecessor::Segment { id, base, end, chain, seal, fence, .. } = predecessor else { return false };
    *id == older.id
        && *base == older.genesis.base
        && fence.admits(older, *end, chain, false, verifier).is_ok()
        && match seal {
            None => *end == older.genesis.floor() && *chain == chain_base(older.id),
            Some(seal) => seal.last == *end && seal.chain == *chain && seal_verifies(&older.genesis, older.id, seal),
        }
}

/// Microseconds in an epoch: keepers seal records at rest under one key per day.
pub const DAY_MICROS: i64 = 86_400_000_000;

/// The epoch of a wall-clock instant in microseconds since the Unix epoch.
pub fn day_of(micros: i64) -> u32 {
    u32::try_from(micros.max(0) / DAY_MICROS).unwrap_or(u32::MAX)
}

/// A database: one history, born `Cold` and ended by `End`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DbId(pub uuid::Uuid);

/// The cell's limits a node writes its pool's databases under, as the node is configured with them: Logkeeper's head
/// register and segment geneses name none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogLimits {
    /// `q`: how long keepers wait on a silent writer before admitting another's fence. Writers and keepers share it.
    pub quiet_ms: u64,
    /// The retained bytes one database may hold.
    pub quota_bytes: u64,
    /// The largest record a database appends; funded envelopes fit under it.
    pub max_record_bytes: u32,
    /// The application journal timed Store appends are checked against.
    pub journal: journal_contract::JournalId,
}

/// The key keepers accept appends from: SHA-256 of the writer's SPKI.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WriterKey(pub [u8; 32]);

/// The version of a head register, the CAS's expected value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HeadVersion(pub u64);

/// The value of `head/<pool>/<hh>/<db>`.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Head {
    /// Awake: one segment, one writer. The head carries the segment's genesis, so a failover reads its base, members,
    /// predecessor and `masking_base` with one GET; `segment == genesis.id()` and `writer == genesis.writer`.
    Hot { segment: SegmentId, writer: WriterKey, genesis: SegmentGenesis },
    /// Parked: no keeper holds anything for the database. Its image is the opaque `root`, exact at `through`, and
    /// `last_masking` is the history's at `through`. `chain` is the history's chain digest at `through`, and `basis`
    /// what makes both checkable ([`Head::check_basis`]): the segment a park from `Hot` fenced with its quorum
    /// certificate, the previous root and the leaves a cold re-root folded, or `Empty` after a create or a fork.
    /// RTDB's root bytes carry neither: Logkeeper's value is the one copy.
    Cold { root: Bytes, through: Lsn, chain: Digest32, basis: RootBasis, last_masking: Lsn },
    /// Terminal. `end` is the recorded end of the history; `root`, when present, is the image exact at `end`, from which
    /// a pool move's successor pool rebuilds its own head. `successor` names the database that continues the history (a
    /// pool move or a declared loss); `lost` marks a declared loss, a CAS without a quorum fence. `last_masking` is the
    /// history's at `end`, from which a pool move's successor adopts its own. `chain` is the history's chain digest at
    /// `end`, and `basis` the fenced segment with its certificate (a minority one, with the loss evidence, exactly when
    /// `lost`), or the parked root's.
    End {
        end: Lsn,
        root: Option<Bytes>,
        chain: Digest32,
        basis: RootBasis,
        successor: Option<(PoolId, DbId)>,
        lost: bool,
        last_masking: Lsn,
    },
}

impl Head {
    /// The hot value for a segment.
    pub fn hot(genesis: SegmentGenesis) -> Self {
        Head::Hot { segment: genesis.id(), writer: WriterKey(genesis.writer), genesis }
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

    /// Logkeeper's `Head::check_basis`: a `Cold` or `End` value's basis admits the position and chain it records
    /// ([`RootBasis::check`], under `verifier`), and an `End` is `lost` exactly when its basis is a declared loss's
    /// (`UnprovenLoss` otherwise). `Hot` passes: keepers and walkers check its genesis.
    pub fn check_basis(&self, verifier: &dyn IdentityVerifier) -> LogResult<()> {
        match self {
            Head::Hot { .. } => Ok(()),
            Head::Cold { through, chain, basis, .. } => basis.check(*through, chain, verifier).map_err(logkeeper::error),
            Head::End { end, chain, basis, lost, .. } => {
                if *lost != basis.is_lost() {
                    return Err(LogError::UnprovenLoss);
                }
                basis.check(*end, chain, verifier).map_err(logkeeper::error)
            }
        }
    }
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
    /// (`TailBeyondRoot` or `RootBeyondTail`), `chain` the recovered chain at `E` (`ChainMismatch`) and `leaves` be
    /// empty (`InvalidBasis`). From `Cold{R}`, it must pass `R.through` (`StaleRoot`): a catalog-only root folds
    /// `n ≥ 1` records no segment holds, whose leaf digests ([`leaf_digest`]) are `leaves`, so `through = R.through +
    /// n` (`InvalidBasis`) and `chain = chain_fold_leaves(R.chain, leaves)` (`ChainMismatch`). `last_masking` is the
    /// history's at `through`; the register keeps the larger of it and what recovery found.
    Cold { root: Bytes, through: Lsn, chain: Digest32, leaves: Vec<Digest32>, last_masking: Lsn },
    /// Terminal, with `end = E`. `root`, when given, must be exact at `E`; from `Cold{R}` an absent root records `R`.
    /// `lost` needs `evidence`, and evidence needs `lost` (`UnprovenLoss`); a loss is declared of a `Hot` head only
    /// (`UnprovenLoss` from `Cold`). The seal still tries the quorum fence first: when that reaches a quorum, nothing
    /// was lost and it records the recovered end with `lost: false`. Only when it reaches a minority, and the evidence
    /// names at least two distinct members of the segment, does it record `end = base − 1` and CAS without one.
    End { root: Option<Bytes>, successor: Option<(PoolId, DbId)>, lost: bool, evidence: Option<LossEvidence> },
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
    /// Park from `Hot`: `Next::Cold.chain` is not the recovered chain digest at `E`, which is `chain`.
    ChainMismatch { chain: Digest32 },
    /// A fence certificate does not hold: a reply whose identity signature the cell CA does not admit for its member,
    /// from a non-member or repeated, fewer than a quorum outside a declared loss, or an end or chain other than its max
    /// `accepted`'s.
    InvalidFence,
    /// A root basis does not admit the `through` and chain a root claims: `Empty` off zero, a re-root that folds no
    /// leaf or a count of leaves other than the positions it moves, or a chain other than the fold.
    InvalidBasis,
    ForkParent,
    RootUnavailable,
    ChainTooLong { links: u32, max: u32 },
    /// `End{lost}` without evidence, evidence without `lost`, evidence that does not cover a lost quorum, or a loss
    /// declared of a head that is not `Hot`.
    UnprovenLoss,
    /// `End{lost: true}` whose fence reached a quorum: nothing is lost, so nothing is written. The segment is fenced;
    /// the caller seals or fails over the same database instead.
    NotLost,
    /// Cold re-root: the new root must move past `through`.
    StaleRoot { through: Lsn },
    /// Below the segment's trim floor: `floor` is the first position a read still returns.
    Trimmed { floor: Lsn },
    /// `drop_segment` of a segment that is not fenced.
    NotFenced,
    /// `drop_segment` of a segment the database still needs: the head names it, its predecessor chain reaches it before
    /// a root, or the newest root's `through` is below the segment's end.
    Needed { through: Lsn },
    /// The members dropped the segment: a keeper expired it, with nothing appended, or never held it. For its writer it
    /// is a fence with nothing at risk (`needs_reseal` turns true): self-seal onto a fresh segment.
    Expired,
    TooLarge { max: usize },
    /// The records asked for were sealed at rest under an epoch key since forgotten, at every member that answered:
    /// their bytes are gone from the keepers. A writer trims past a day before its key is forgotten, so they are in a
    /// root; read them there, as below a trim floor.
    Punctured,
    /// Retryable throttling (SlowDown, 503, 429, 409): queue and retry.
    Busy,
    /// No quorum answered, or an outcome is unknown: a mutation may have taken effect.
    Unavailable,
    Corrupted,
}

pub type LogResult<T> = std::result::Result<T, LogError>;

/// The log layer RTDB codes against, mirroring Logkeeper's `Log`; the adapter implementing it passes straight through.
pub trait Log: Send + Sync {
    /// The cell's limits this handle writes under; `None` when the node was given none.
    fn limits(&self) -> Option<LogLimits>;
    /// A linearizable read of the head register. `NotFound` if never created.
    fn head(&self, db: DbId) -> BoxFuture<'_, LogResult<Versioned>>;
    /// Creates the head as `Cold { root, through: 0, chain: EMPTY_CHAIN, basis: Empty, last_masking: 0 }` at version 1,
    /// create-only: a database is born parked.
    fn create(&self, db: DbId, root: Bytes) -> BoxFuture<'_, LogResult<Versioned>>;
    /// Creates the head as `Cold { root, through, chain, basis, last_masking }` at version `after + 1`, create-only: a
    /// pool move's successor rebuilt from the old pool's `End{root, end, chain, basis}`, `after` that `End`'s version so
    /// the database's versions run on; or, with `RootBasis::Empty` at zero and `after` `HeadVersion(0)`, a new history.
    /// `basis` must admit `through` and `chain` (`InvalidFence`, `InvalidBasis`, `UnprovenLoss`). `Exists` when a head
    /// is there, which a repair forward treats as done.
    #[allow(clippy::too_many_arguments)]
    fn adopt(&self, db: DbId, root: Bytes, through: Lsn, chain: Digest32, basis: RootBasis, last_masking: Lsn, after: HeadVersion)
        -> BoxFuture<'_, LogResult<Versioned>>;
    /// The verifier of keepers' CA-bound identities this handle checks fence certificates with: every reader of a head
    /// it returns checks the head's basis under it ([`Head::check_basis`]).
    fn verifier(&self) -> &dyn IdentityVerifier;
    /// Fence the current segment and recover its end, prepare `next`, then CAS the head from `expected`.
    fn seal(&self, db: DbId, expected: HeadVersion, next: Next) -> BoxFuture<'_, LogResult<Versioned>>;
    /// The writer's self-seal: if the head names a segment of this key, seal it onto fresh members with this key as
    /// writer. `NotWriter` otherwise.
    fn reseal(&self, db: DbId) -> BoxFuture<'_, LogResult<Versioned>>;
    /// Whether the writer must self-seal `segment`: a member fenced or expired it, or was lost.
    fn needs_reseal(&self, segment: SegmentId) -> bool;
    /// The oldest epoch, a day since the Unix epoch by the keepers' clocks ([`day_of`]), of a record this writer
    /// appended to `segment` and has not trimmed (Q20). Keepers cannot forget that day's key while a record of it is
    /// held, so a writer whose answer is before today flushes and trims. `None` when nothing untrimmed was appended
    /// there, or this process does not write `segment`.
    fn oldest_epoch_held(&self, segment: SegmentId) -> Option<u32>;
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
    /// Fence at a quorum, recover the end and re-replicate it to a quorum, answering the quorum's signed fence replies:
    /// the recovered end and its chain are their [`FenceCertificate::end`]. A minority refuses (`Unavailable`).
    fn fence<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<FenceCertificate>>;
    /// Writer only: keepers may forget records at or below `through`, a root's `through`. `last_masking` survives.
    fn trim<'a>(&'a self, segment: &'a SegmentRef, through: Lsn) -> BoxFuture<'a, LogResult<()>>;
    /// Any in-scope node: attests the floor of the segment a parked or ended head's basis sealed, for a writer that died
    /// between its parking CAS and its own trim, signed with this node's identity. Idempotent; `Ok` with nothing to
    /// attest.
    fn seal_floor(&self, db: DbId) -> BoxFuture<'_, LogResult<()>>;
    /// Hygiene: the members drop a sealed segment to a tombstone. Refused, with nothing dropped, unless the segment is
    /// fenced (`NotFenced`) and the database no longer needs it (`Needed`).
    fn drop_segment<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<()>>;

    /// A change feed's next step from `from` (SPEC r4 §8.1): walks the head's segment chain back to the segment that
    /// holds `from`. A position below the chain, behind a root, or trimmed is answered [`Feed::History`].
    fn feed(&self, db: DbId, from: Lsn, max: usize) -> BoxFuture<'_, LogResult<Feed>> {
        Box::pin(async move {
            let mut segment = match self.head(db).await?.head {
                Head::Hot { genesis, .. } => SegmentRef::new(genesis),
                Head::Cold { through, .. } | Head::End { end: through, .. } => {
                    return Ok(if from <= through {
                        Feed::History { floor: through }
                    } else {
                        Feed::Records { records: Vec::new(), committed: through }
                    });
                }
            };
            while from < segment.genesis.base {
                match self.predecessor(&segment).await? {
                    Some(older) => segment = older,
                    None => return Ok(Feed::History { floor: segment.genesis.floor() }),
                }
            }
            match self.read(&segment, from, max).await {
                Ok(page) => Ok(Feed::Records { records: page.records, committed: page.committed }),
                Err(LogError::Trimmed { floor }) => Ok(Feed::History { floor: Lsn(floor.0.saturating_sub(1)) }),
                // A punctured read names no floor; `from` is at or below a root, which the history resumes past.
                Err(LogError::Punctured) => Ok(Feed::History { floor: from }),
                Err(error) => Err(error),
            }
        })
    }
}

/// One step of a change feed over the write-batch history (the roots RTDB writes) and the segment chain on keepers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Feed {
    /// Committed records from the requested position, in order, with the highest position known committed when they
    /// were read.
    Records { records: Vec<(Lsn, Record)>, committed: Lsn },
    /// No keeper holds the requested position, which is at or below `floor`: read `(from, floor]` from the write-batch
    /// history, then resume the feed at `floor + 1`.
    History { floor: Lsn },
}

pub mod logkeeper;
#[cfg(any(test, feature = "testing"))]
pub mod memory;
#[cfg(any(test, feature = "testing"))]
pub mod recording;
