//! The log and its head register (IDEAL §0, §2), as Logkeeper's §0 contract names them (`next::log`, `d23ae830`).
//!
//! A database is a chain of segments; `head/<pool>/<hh>/<db>` says which segment, if any, is being written.
//! [`Log::seal`] is the one handover act: it fences the current segment, prepares `next` and compares-and-sets the head.
//! A writer appends only to the segment of a `Hot` head it installed itself, and only after observing that CAS.
//!
//! Every statement that history up to a position is durable in a root is one [`Checkpoint`] (§0.2), and every root
//! names its [`RootBasis`]. Every segment's payloads are sealed under its own key `K_S` by the log client (§0.1): RTDB
//! hands the log plaintext records and never holds a log key.
//!
//! RTDB's handle is bound to one cell and pool, so a database is addressed by its [`DbId`] alone; the adapter to
//! Logkeeper's `LogApi` ([`logkeeper`]) supplies the `DbRef` around it.

use bytes::Bytes;

pub use logkeeper_contract::{BoxFuture, Lsn, NodeId, PoolId, Record};
pub use logkeeper_contract::next::log::{
    Checkpoint, CheckpointError, CheckpointEvidence, D_SEG, DurablePoint, FetchedRoot, Key32, L_KEY, LogApi,
    MAX_SEGMENT_RECORDS, NoRoots, Predecessor, RootBasis, RootFetch, SegmentGenesis, SegmentHeader, SegmentKey,
    SegmentKeyError, SegmentKeys, SegmentRef, SignKind, check_drop, ciphertext_leaf, drop_admitted, fork_chain, kek_path,
    LOG_FORMAT, MemorySegmentKeys, open_record_payload, roll_due, root_digest, seal_record_payload, segment_key_path,
    Appended, BatchSeal, CellId, DbRef, Digest32, EMPTY_CHAIN, FenceCertificate, IdentitySignature, IdentitySigner,
    IdentityVerifier, KeeperId, LossEvidence, MEMBERS, Member, QUORUM, SegmentId, Signature, SignedFenced, Signer,
    SignedWitness, TimeWitness, Witnessed, chain_base, chain_fold, chain_fold_leaves, chain_link, chain_step, identity, leaf_digest,
    verify_signature,
};

/// Where `db` lives in `pool` of `cell`, as Logkeeper names it.
pub fn db_ref(cell: CellId, pool: PoolId, db: DbId) -> DbRef {
    DbRef { cell, pool, db: logkeeper_contract::next::log::DbId(db.0.as_u128()) }
}

/// The `Hot` head a fork child or a created database wakes to continues a root whose basis is `basis`, at `through`
/// with `chain`, exactly as [`RootBasis::check`] admits it: the chain a fork child starts at its genesis, seeded by its
/// parent checkpoint and cap (§0.2, Logkeeper's ruling 1), and the last masking position it inherits, the lower of the
/// parent checkpoint's and the cap (ruling 2).
pub fn fork_child(parent: &Checkpoint, cap: Lsn) -> (Lsn, Digest32, Lsn) {
    (cap, fork_chain(parent, cap), Lsn(parent.last_masking.0.min(cap.0)))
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
    /// The application log timed Store appends are checked against.
    pub db_log: crate::LogId,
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
    /// what makes both checkable ([`Head::check_basis`]): the `Sealed` checkpoint a park from `Hot` fenced, the previous
    /// checkpoint and the leaves a cold re-root folded, `Empty` after a create, or `Fork` after a fork.
    Cold { root: Bytes, through: Lsn, chain: Digest32, basis: RootBasis, last_masking: Lsn },
    /// Terminal. `end` is the recorded end of the history; `root`, when present, is the image exact at `end`, from which
    /// a pool move's successor pool rebuilds its own head. `successor` names the database that continues the history (a
    /// pool move or a declared loss); `lost` marks a declared loss, a CAS without a quorum fence. `last_masking` is the
    /// history's at `end`, from which a pool move's successor adopts its own. `chain` is the history's chain digest at
    /// `end`, and `basis` the fenced segment's `Sealed` checkpoint, the parked root's, or, exactly when `lost`, the
    /// declared loss's durable point with its evidence.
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
            Head::Hot { genesis, .. } => genesis.predecessor_end(),
            Head::Cold { through, .. } => *through,
            Head::End { end, .. } => *end,
        }
    }

    /// Logkeeper's `Head::check_basis` for `db`: a `Cold` or `End` value's basis admits the position, chain, last
    /// masking position and root it records ([`RootBasis::check`], under `verifier`, each checkpoint's evidence checked
    /// and, with `fetch`, its root fetched), and an `End` is `lost` exactly when its basis is a declared loss's
    /// (`UnprovenLoss` otherwise). `Hot` passes: keepers and walkers check its genesis.
    pub fn check_basis(&self, db: &DbRef, verifier: &dyn IdentityVerifier, fetch: Option<&dyn RootFetch>) -> LogResult<()> {
        match self {
            Head::Hot { .. } => Ok(()),
            Head::Cold { root, through, chain, basis, last_masking } => {
                basis.check(db, *through, chain, *last_masking, Some(root), verifier, fetch).map_err(logkeeper::error)
            }
            Head::End { end, root, chain, basis, lost, last_masking, .. } => {
                if *lost != basis.is_lost() {
                    return Err(LogError::UnprovenLoss);
                }
                basis.check(db, *end, chain, *last_masking, root.as_deref(), verifier, fetch).map_err(logkeeper::error)
            }
        }
    }

    /// The checkpoint a `Cold` or `End` head's basis carries, if any.
    pub fn checkpoint(&self) -> Option<&Checkpoint> {
        match self {
            Head::Cold { basis, .. } | Head::End { basis, .. } => basis.checkpoint(),
            Head::Hot { .. } => None,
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
    /// has the old writer fence its segment, after which the new writer seals at once. `checkpoint` is the handover
    /// checkpoint (Logkeeper's ruling 3): the predecessor segment's newest checkpoint, or `None` when it had no flush;
    /// it must be of this database at or below the recovered `E` (`InvalidBasis`).
    Hot { writer: WriterKey, checkpoint: Option<Checkpoint> },
    /// Park, or re-root a parked database. From `Hot`, `through` must equal the recovered end exactly
    /// (`TailBeyondRoot` or `RootBeyondTail`), `chain` the recovered chain at `E` (`ChainMismatch`) and `leaves` be
    /// empty (`InvalidBasis`); the basis is the fence's `Sealed` checkpoint. From `Cold{R}`, it must pass `R.through`
    /// (`StaleRoot`): a catalog-only root folds `n ≥ 1` records no segment holds, whose leaf digests ([`leaf_digest`])
    /// are `leaves`, so `through = R.through + n` (`InvalidBasis`) and `chain = chain_fold_leaves(R.chain, leaves)`
    /// (`ChainMismatch`); the basis is `Reroot` over `R`'s checkpoint, refused (`InvalidBasis`) when `R`'s basis has
    /// none (`Empty`, `Fork`). `last_masking` is the history's at `through`.
    Cold { root: Bytes, through: Lsn, chain: Digest32, leaves: Vec<Digest32>, last_masking: Lsn },
    /// Terminal, with `end = E`. `root`, when given, must be exact at `E`; from `Cold{R}` an absent root records `R`.
    /// `lost` needs `evidence`, and evidence needs `lost` (`UnprovenLoss`). The seal still tries the quorum fence first:
    /// when that reaches a quorum, nothing was lost (`NotLost`). A declared loss is never refused for want of a
    /// checkpoint (ruling 5): its durable point is `durable`, the newest checkpoint, with `root` that checkpoint's root
    /// bytes, or, with `durable` `None`, the birth basis (`Empty` for a created database, `Fork` for a fork child), and
    /// `end` is that point's `through`.
    End {
        root: Option<Bytes>,
        successor: Option<(PoolId, DbId)>,
        lost: bool,
        evidence: Option<LossEvidence>,
        durable: Option<Checkpoint>,
    },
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
    Hot { head: Box<Versioned>, segment: SegmentRef, query: Query },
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
    /// The log's ciphertext chain digest through the page's last record: the log client seals each record under `K_S`
    /// with a fresh nonce, so no reader can derive it from plaintext.
    pub chain: Digest32,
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
    /// `End{lost}` without evidence, evidence without `lost`, evidence that does not cover a lost quorum, or a loss
    /// declared of a head that is not `Hot`.
    UnprovenLoss,
    /// `End{lost: true}` whose fence reached a quorum: nothing is lost, so nothing is written. The segment is fenced;
    /// the caller seals or fails over the same database instead.
    NotLost,
    /// Cold re-root: the new root must move past `through`.
    StaleRoot { through: Lsn },
    /// `drop_segment` of a segment that is not fenced.
    NotFenced,
    /// `drop_segment` of a segment the database still needs: the head names it, or the coverage checkpoint's `through`
    /// is below the segment's end, which is `through` ([`drop_admitted`]).
    Needed { through: Lsn },
    /// The members dropped the segment: a keeper expired it, with nothing appended, or never held it. For its writer it
    /// is a fence with nothing at risk (`needs_reseal` turns true): self-seal onto a fresh segment.
    Expired,
    TooLarge { max: usize },
    /// The segment's key `K_S` was deleted: the segment was dropped under a checkpoint whose `through` covers it, so
    /// its records are in that checkpoint's root; read them there.
    Punctured,
    /// A read below the segment's retained `base`: a trim under a covering checkpoint took what lies below, which is in
    /// that checkpoint's root.
    Trimmed { base: Lsn },
    /// Retryable throttling (SlowDown, 503, 429, 409): queue and retry.
    Busy,
    /// No quorum answered, or an outcome is unknown: a mutation may have taken effect.
    Unavailable,
    Corrupted,
}

pub type LogResult<T> = std::result::Result<T, LogError>;

/// How long before its segment's lifetime a writer rolls: a writer tick (`AgentOptions::reseal_every`) and as much
/// again as a margin. Logkeeper refuses a segment's appends `Expired` once it reaches its lifetime, so a writer that
/// rolled only then would have its writes refused until the next tick rolled it.
pub const ROLL_LEAD: std::time::Duration = std::time::Duration::from_secs(2);

/// [`ROLL_LEAD`] for a segment of `lifetime`, at most a quarter of it.
pub fn roll_lead(lifetime: std::time::Duration) -> std::time::Duration { ROLL_LEAD.min(lifetime / 4) }

/// The log layer RTDB codes against, mirroring Logkeeper's `IdealLogApi`; the adapter implementing it passes straight
/// through.
pub trait Log: Send + Sync {
    /// The cell's limits this handle writes under; `None` when the node was given none.
    fn limits(&self) -> Option<LogLimits>;
    /// Where `db` lives, as the `DbRef` this handle's `{cell, pool}` names it.
    fn db_ref(&self, db: DbId) -> DbRef;
    /// A linearizable read of the head register. `NotFound` if never created.
    fn head(&self, db: DbId) -> BoxFuture<'_, LogResult<Versioned>>;
    /// Creates the head as `Cold { root, through: 0, chain: EMPTY_CHAIN, basis: Empty, last_masking: 0 }` at version 1,
    /// create-only: a database is born parked.
    fn create(&self, db: DbId, root: Bytes) -> BoxFuture<'_, LogResult<Versioned>>;
    /// Creates the head as `Cold { root, through, chain, basis, last_masking }` at version `after + 1`, create-only: a
    /// fork child on `RootBasis::Fork` ([`fork_child`]), a declared-loss successor on the lost database's checkpoint, or
    /// a pool move's successor rebuilt from the old pool's `End`, `after` that `End`'s version so the database's
    /// versions run on. `basis` must admit `through`, `chain`, `last_masking` and `root` ([`RootBasis::check`], each
    /// checkpoint's root fetched through the [`RootFetch`] set by [`Log::set_root_fetch`]). `Exists` when a head is
    /// there, which a repair forward treats as done.
    #[allow(clippy::too_many_arguments)]
    fn adopt(&self, db: DbId, root: Bytes, through: Lsn, chain: Digest32, basis: RootBasis, last_masking: Lsn, after: HeadVersion)
        -> BoxFuture<'_, LogResult<Versioned>>;
    /// The verifier of keepers' CA-bound identities this handle checks fence certificates with: every reader of a head
    /// it returns checks the head's basis under it ([`Log::check_head`]).
    fn verifier(&self) -> &dyn IdentityVerifier;
    /// Sets the hook [`Checkpoint::verify`] fetches roots through: installed once, at log connect.
    fn set_root_fetch(&self, roots: std::sync::Arc<dyn RootFetch>);
    /// Checks a head of `db` as read ([`Head::check_basis`]), each checkpoint's evidence under [`Log::verifier`]. The
    /// head carries its own root bytes, which the basis names by digest, so nothing is fetched.
    fn check_head(&self, db: DbId, head: &Head) -> LogResult<()> {
        head.check_basis(&self.db_ref(db), self.verifier(), None)
    }
    /// Fence the current segment and recover its end, prepare `next`, then CAS the head from `expected`.
    fn seal(&self, db: DbId, expected: HeadVersion, next: Next) -> BoxFuture<'_, LogResult<Versioned>>;
    /// The writer's self-seal: if the head names a segment of this key, seal it onto fresh members, a fresh `K_S` and a
    /// fresh writer key, carrying `checkpoint`, the old segment's newest checkpoint or `None` when it had no flush
    /// (ruling 3). `NotWriter` otherwise. Hygiene, never a second reader rule.
    fn reseal(&self, db: DbId, checkpoint: Option<Checkpoint>) -> BoxFuture<'_, LogResult<Versioned>>;
    /// Whether the writer must self-seal `segment`: a member fenced or expired it, or was lost, or the segment's age
    /// is within [`roll_lead`] of its lifetime ([`roll_due`]), or it nears the record count its AEAD allows under one
    /// key.
    fn needs_reseal(&self, segment: SegmentId) -> bool;
    /// Resolves once an append through this handle was refused `Expired`, so the writer tick rolls the segment at once
    /// rather than at its next period. A handle that never reports one stays pending.
    fn roll_wanted(&self) -> BoxFuture<'_, ()> { Box::pin(std::future::pending()) }
    /// Appends a contiguous batch at `at`; the writer key alone may, and only until the segment is fenced. The log
    /// client seals each payload under the segment's `K_S` before it leaves the process.
    fn append<'a>(&'a self, segment: &'a SegmentRef, at: Lsn, records: Vec<Record>) -> BoxFuture<'a, LogResult<Appended>>;
    /// One fresh-read query.
    fn query<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<Query>>;
    /// The fresh-read loop under the one reader rule (§0.3 rule 1): re-read the head, query its segment, and answer only
    /// from a response received after the read began, from a quorum that is all unfenced and shows `commit ≥ target`.
    fn fresh(&self, db: DbId) -> BoxFuture<'_, LogResult<Fresh>>;
    /// The segment `segment` continues, or `None` after a root or checkpoint.
    fn predecessor<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<Option<SegmentRef>>>;
    /// A segment's genesis as its members hold it, checked against its id: what a segment timer fences by.
    fn genesis<'a>(&'a self, segment: SegmentId, members: &'a [Member]) -> BoxFuture<'a, LogResult<SegmentRef>>;
    /// Committed records from `from`, at most `max`, opened under the segment's `K_S`. `Punctured` once it was dropped.
    fn read<'a>(&'a self, segment: &'a SegmentRef, from: Lsn, max: usize) -> BoxFuture<'a, LogResult<Page>>;
    /// Fence at a quorum, recover the end and re-replicate it to a quorum, answering the quorum's signed fence replies:
    /// the recovered end and its chain are their [`FenceCertificate::end`]. A minority refuses (`Unavailable`).
    fn fence<'a>(&'a self, segment: &'a SegmentRef) -> BoxFuture<'a, LogResult<FenceCertificate>>;
    /// Writer only: a `Committed` checkpoint ([`Checkpoint::committed`]) at `through`, a committed batch end of
    /// `segment`, for the root object digesting to `root` ([`root_digest`]) with `last_masking` the history's there.
    /// `NotWriter` unless this handle writes `segment`, `NotFound` if `through` is no batch end it holds, `Unavailable`
    /// while uncommitted.
    fn checkpoint(&self, segment: &SegmentRef, through: Lsn, root: Digest32, last_masking: Lsn) -> LogResult<Checkpoint>;
    /// Writer only: the seal [`Self::checkpoint`] would put in `Committed` evidence for the batch end `through` of
    /// `segment`, which any later writer turns into that checkpoint with [`Checkpoint::committed_from`]. Refuses as
    /// [`Self::checkpoint`] does.
    fn committed_seal(&self, segment: &SegmentRef, through: Lsn) -> LogResult<BatchSeal>;
    /// Deletes the segment's `K_S`, then asks the members to drop its bytes. Refused, with nothing dropped, unless the
    /// segment is fenced (`NotFenced`), the head does not name it, and `coverage` is a checkpoint of the database whose
    /// `through` reaches the segment's end (`Needed`, [`check_drop`]).
    fn drop_segment<'a>(&'a self, segment: &'a SegmentRef, coverage: &'a Checkpoint) -> BoxFuture<'a, LogResult<()>>;
    /// Keeper-witnessed wall time for this log's cell, with no write and no segment: signed answers for `nonce` from
    /// keepers in at least [`QUORUM`] distinct zones, which [`Witnessed::check`] verifies.
    fn witness(&self, nonce: [u8; 32]) -> BoxFuture<'_, LogResult<Witnessed>>;

    /// A change feed's next step from `from` (SPEC r4 §8.1): walks the head's segment chain back to the segment that
    /// holds `from`. A position below the chain, behind a root, or trimmed is answered [`Feed::History`].
    fn feed(&self, db: DbId, from: Lsn, max: usize) -> BoxFuture<'_, LogResult<Feed>> {
        Box::pin(async move {
            let mut segment = match self.head(db).await?.head {
                Head::Hot { genesis, .. } => SegmentRef::new(genesis),
                Head::Cold { through, .. } | Head::End { end: through, .. } => {
                    return Ok(if from <= through {
                        Feed::History { through }
                    } else {
                        Feed::Records { records: Vec::new(), committed: through }
                    });
                }
            };
            while from < segment.genesis.base {
                match self.predecessor(&segment).await? {
                    Some(older) => segment = older,
                    None => return Ok(Feed::History { through: segment.genesis.predecessor_end() }),
                }
            }
            match self.read(&segment, from, max).await {
                Ok(page) => Ok(Feed::Records { records: page.records, committed: page.committed }),
                // A dropped segment's records are in the checkpoint that covered its drop, through its end at least.
                Err(LogError::Punctured) => Ok(Feed::History { through: from }),
                // The keepers retain the segment from `base` only: what lies below is in the root a trim was covered by.
                Err(LogError::Trimmed { base }) => Ok(Feed::History { through: Lsn(base.0.saturating_sub(1)) }),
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
    /// No keeper holds the requested position, which is at or below `through`: read `(from, through]` from the
    /// write-batch history, then resume the feed at `through + 1`.
    History { through: Lsn },
}

pub mod logkeeper;
#[cfg(any(test, feature = "testing"))]
pub mod memory;
