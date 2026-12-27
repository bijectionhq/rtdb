//! What a refusal is: its family and leaf, and what follows from them for the caller. A refusal's category, its retry
//! advice and whether the attempt may have applied are functions of its [`Kind`] alone.
//!
//! `verification/verus/anomaly_kind` mounts this file.

#![allow(unexpected_cfgs)]

use crate::outcome::{OutcomeEffect, Retry};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "kebab-case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum ReservationStock {
    Count,
    LeaseTime,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct ReservationStockExhaustion {
    pub stock: ReservationStock,
}

/// The top level of `Kind`: a view derived by `Kind::category()`, never stored in an `Anomaly` and never an input to
/// building one.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "kebab-case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum AnomalyCategory {
    Incorrect,
    Unsupported,
    NotFound,
    Forbidden,
    Conflict,
    Busy,
    Unavailable,
    Interrupted,
    Fault,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AnomalyCategory {
    /// Whether a check that ended this way was not made, so it says nothing about what it was asked to check. A caller
    /// that is told its credential is bad throws a good one away.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self is Busy || self is Unavailable || self is Interrupted || self is Fault),
    ))]
    pub fn leaves_unjudged(self) -> bool {
        match self {
            Self::Busy | Self::Unavailable | Self::Interrupted | Self::Fault => true,
            Self::Incorrect | Self::Unsupported | Self::NotFound | Self::Forbidden | Self::Conflict => false,
        }
    }
}

/// Closed enum of resource and structural limits (Amendment 9: no limit meaning carried in free strings).
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "kebab-case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum LimitKind {
    MemoryBudget,
    Configuration,
    Program,
    MessageSize,
    RequestSize,
    QuerySpill,
    BatchSize,
    KeySize,
    RowCount,
    /// The log record of the decision is larger than one append of the log carries. The request can be within its own
    /// envelope: a record also holds what the decision derived, such as the copies of an erase under a hold.
    RecordSize,
    /// A row carries more row deadlines than its head holds.
    RowDeadlines,
    /// The instant series of the database take as much of its root as they may, and the write puts more samples.
    SeriesBytes,
    PinRead,
    PinDurable,
    PinSystem,
    PinAccount,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "kebab-case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum IncorrectKind {
    Invalid,
    ProtocolViolation,
    TransactionCharacteristicsFixed,
    NumericValueOutOfRange,
    InputOutOfOrder,
    InvalidEntityId,
    UnindexedTx,
    InvalidArgText,
    InvalidArgBinary,
    UnknownBasis,
    LimitExceeded(LimitKind),
    /// A typed read's or guard's predicate does not check against its table's definition.
    InvalidPredicate,
    /// The work to resolve a row window exceeds one read's storage allowance.
    RowPageUnbounded,
    /// A derived read witness is malformed, foreign to the read scope or expired.
    InvalidReadWitness,
    /// A kept summary reads application fields an erasable unit covers.
    ErasedAggregateField,
    /// A pin's name is held at another time, or a feed pin's id names a different cursor.
    PinConflict,
    /// A pin's expiry is absent or beyond the history window.
    OutOfWindow,
    /// A disposal step names a database id that is not disposed yet: the step waits for its disposal.
    NotDisposed,
    /// A database's log has not ended in a drop, so it is not disposed.
    NotEnded,
    /// An erasure unit id must contain the eight bytes of its anchor cell.
    UnitIdTooShort,
    /// Cell member networking refuses IPv4 and IPv4-mapped IPv6.
    MemberIpv4,
    KeyColumnChanged,
    /// Application DDL names a stored system column reserved for the engine.
    ReservedColumn,
    PublicationWrongDatabase,
    /// A founder's stale-work bound is declared and the requested replacement is smaller.
    StaleWorkBoundLowered,
    /// A committed founder or its signing authority cannot be authenticated.
    FounderAuthorityIntegrity,
    NotAFounder,
    ClientAdmissionTagInvalid,
    ClientAdmissionTagTooLarge,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "kebab-case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum UnsupportedKind {
    Unsupported,
    /// The request needs a persisted schema this node cannot read yet: a node that reads it takes the request.
    BehindSchema,
    ReservationDisabled,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "kebab-case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum NotFoundKind {
    /// Something other than the database is not here. It never says that the database does not exist.
    NotFound,
    /// The named founder has no committed declaration entry.
    FounderUndeclared,
    /// No fence rebuild with this identity exists in this Cell, or the named database is not in its census.
    FenceRebuildUnknown,
    /// The database an act names has ended or was destroyed, or the name binds none, as its own record says.
    Database,
    Table,
    MissingObject,
    /// A retry key was answered once, but its receipt is no longer retained: the request is not run again.
    KeyExpired,
    /// A read names a position below the database's published history floor.
    CutRetired,
    /// The position, basis, root or cursor a read names is not retained here. The database itself may well be served.
    NotRetained,
    /// A cut has no committed frame in the database's log, so no Exact seal names it.
    CutUnsealable,
    /// The history a read names is incomplete here: a frame it needs is not available.
    IncompleteHistory,
    /// A read of the head register found no head for the database an act names: it does not exist.
    NoHead,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "kebab-case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum ForbiddenKind {
    PermissionDenied,
    AuthenticationFailed,
    NoMatchingRule,
    /// The request's target lies outside what its caller may act on, whatever its authority: a family erase from a
    /// database other than its lineage root, or a database id another deployment holds.
    OutOfScope,
    /// Another birth holds the database id of this one.
    IdTaken,
    /// The database's lineage policy refuses the request.
    ImmutableLineage,
    /// The answering node does not own what the request names (a register disposal whose invitation it no longer
    /// arms): the caller asks the owner instead.
    NotOwner,
    GrantRootRotationNotAuthorized,
    ProtectedRowUnreadable,
    /// The caller cannot observe the domain of an ordered constraint.
    ConstraintAboveWriter,
    FenceEnrolledCellMove,
    ReactionAuthorityRevoked,
    /// The principal has no stable actor, so it may not act where an act is owned by its actor (a fence write, a
    /// fence-actor read). Definite: the same principal is refused again.
    NoStableActor,
    /// The answering node's configured access policy differs from the cell's recorded revision. Definite: nothing was
    /// applied and the deployment, not the request, must change.
    ConfigurationDrift,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "kebab-case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum PublicationMoveCause {
    Manifest,
    Root,
    Placement,
    Lease,
}

#[derive(Clone)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "kebab-case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum ConflictKind {
    Conflict,
    OptimisticConflict,
    SerializationFailure,
    AssertFailed,
    PreparedQueryOutOfDate,
    RankedContinuationStale,
    FusionImageConflict,
    ReadExpired,
    KeyConflict,
    PublicationMoved { cause: PublicationMoveCause },
    PublicationAbandoned { position: u64, released_bytes: u64 },
    StagedErased { position: u64, released_bytes: Option<u64> },
    StagedRestored { position: u64, cap: u64, released_bytes: u64 },
    RetryUnverifiable { position: u64 },
    RetryBirthRebound,
    /// The key's original birth ended in a declared loss, and the history that survived holds no receipt for it. The
    /// write may have applied in the part that was lost.
    RetryHistoryLost,
    /// The request names another receipt anchor than the key's. Nothing was looked up or decided at the anchor it names,
    /// and the write may have applied at the key's own.
    RetryAnotherPlace,
    Suspended,
    HeadMoved,
    CutUndone,
    /// A newer writer epoch fenced the writer binding the call or append was made under: the current writer may take it.
    Fenced,
    /// The call named a writer epoch other than the current scope's.
    WriterEpochStale,
    /// A writer equivocated: the database is quarantined until an operator resolves it.
    Quarantined,
    /// The name binds another database.
    NameTaken,
    /// This request found no matching preparation. A concurrent Fork can still prepare it.
    ForkReservationMissing,
    /// The fork's disposition already attached it.
    ForkAttachSelected,
    /// The fork's disposition already discarded it.
    ForkDiscardSelected,
    /// The child id of a fork is spent: no fork exists under it and none ever will. The caller plans another id.
    ForkIdSpent,
    /// The birth that this caller reserved ended before its database was born. Nothing exists under the id and nothing ever
    /// will. The caller creates under another id.
    BirthEndedUnborn,
    /// An earlier attempt of this caller reserved its birth in a pool that the grant it shows now does not cover. The birth
    /// may stand. The caller repeats the request with a grant that covers the pool of that attempt.
    BirthPoolUncovered,
    /// A declared loss gave up this restore. It undid nothing and never will. The caller restores under a new key.
    RestoreGivenUp,
    /// A derived publication was planned before an entry an erase ledger of its lineage chain now holds: it is planned
    /// again.
    LedgerOvertaken,
    /// An adapter submission's requested time cannot be assigned by the database's clock.
    ClockRefused,
    /// A leaf gained a successor since an erasure pass read it: the pass rebuilds its swap over the new view.
    SuccessorMoved,
    /// A declared loss whose segment a quorum still answers: nothing was lost, and the prepared successor is ended.
    LossRefuted,
    /// The database's standing state does not admit the act: it has ended, or is not in the state the act needs.
    StandingState,
    /// The write lands a row whose units include `unit`, which an erase at or before the write's position closed: an
    /// erased unit is never written again.
    Erased { unit: Vec<u8> },
    /// A wrapping generation falls below the floor at commit.
    GenerationBelowFloor,
    /// An erase invalidated the write's decision before append. Plan again under the new mask.
    UnitErasedSinceDecision,
    /// The operation needs an erase ledger entry that has retired. Re-plan at a current basis.
    EraseRetired,
    /// The write lands a row already expired at its commit time; commit time only rises, so it is refused again.
    Expired,
    /// The batch arms a row deadline on a row absent at its commit time (never put, removed, or expired): no deadline
    /// outlives its row, so none is armed without one.
    RowAbsent,
    /// An ordered unique index tuple has more than one live holder.
    Duplicate,
    /// An ordered capacity condition has no room for this batch.
    CapacityExceeded,
    /// A reservation exceeded the holder-label or database tier stock.
    ReservationStockExhausted(ReservationStockExhaustion),
    GenerationEnded,
    /// A route register entry still names the pool requested for retirement.
    PoolNotEmpty,
    /// A route admission targets a pool that has closed permanently.
    PoolClosed,
    GrantRootRotationStale,
        /// Home refused a shard's batch that missed its admission deadline; nothing of it was applied.
    ShardLate,
    FenceValueChanged,
    FencesUnconfirmed,
    IncarnationChanged,
    FenceLineageSuperseded,
    GlobalChanged,
    ReactionFiringNotPending,
    /// The owner retired refused sources from a firing. The wakeup must re-evaluate its effects.
    ReactionSourcesRetired,
    LayoutGenerationStale,
    /// A descendant coordinator’s commit writes a unit protected by a family hold.
    HoldGated,
    /// The fence rebuild identity or member disposal is already bound to other coordinates.
    FenceRebuildConflict,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "kebab-case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum BusyKind {
    Busy,
    Overloaded(Overload),
    ResourceExhausted,
    StagingExhausted,
    BasisAhead,
    ErasurePending,
    /// Physical removal is behind its deadline. Back off and retry the write.
    ErasureBehind,
    /// Staging or its payload key custody still holds the purge receipt. Retry the receipt read.
    EraseStagingHeld,
    /// An open family retention-hold fence prevents the operation from committing.
    ErasureFenced,
    /// The writer's unflushed log bytes are at its flush threshold: it flushes before it admits more.
    FlushPressure,
    /// The log refused an append because the database's log quota is full.
    LogFull,
    /// A decision reads beyond its prefetched read set: the writer reads the missing rows and decides again.
    NeedReads,
    /// A collection's coverage is not certified yet: the disposal waits for its certificate.
    UncertifiedCoverage,
    /// A park found a timed write with no terminal record on its segment: the park seals onward instead.
    ParkUnsettled,
    FencesUnenrolled,
    FenceRegistersUnavailable,
    FenceRegisterBehind,
    FenceRegisterRebuilt,
    /// A fence census member cannot be settled yet: its directory is unreadable or its birth is in flight.
    FenceCensusUnsettled,
    SpanBusy,
    /// No pool that the caller's grant covers can take a new database now. The answer never says why, or which pools exist.
    NoBirthPool,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "kebab-case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum UnavailableKind {
    Unavailable,
    Stopping,
    PeerIo,
    TerminalUnsealed,
    ReadRestartsExhausted,
    VectorUncalibrated,
    /// A unit's key is not held yet: the reader decides whether an erase explains the absence.
    KeyMissing,
    /// A register compare-and-set may or may not have landed; the register is read again before it is retried.
    OutcomeUnknown,
    /// The log did not answer, or a read found records above its commit that name no head yet.
    LogUnavailable,
    /// The log refused an append, appending nothing, because its segment reached its lifetime: a retry lands on a
    /// fresh segment.
    SegmentExpired,
    /// Another replication policy than this node's wrote the log of the database. Its records are whole. No later try on a node
    /// with this policy reads them: another node may, or an operator has to act.
    ReplicationDiffers,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "kebab-case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum InterruptedKind {
    Cancelled,
    /// The writer discarded a speculative decision whose append definitely did not land.
    Withdrawn,
    DeadlineExceeded,
    CompletionUnknown,
    /// A keeper answered the writer's append as equivocation: two processes may hold one writer key, an incident.
    Equivocated,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "kebab-case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum FaultKind {
    Internal,
    CorruptObject,
    /// A unit's key is gone, punctured or missing: the reader decides whether an erase explains the loss.
    KeyLost,
    /// The log's history moved backwards under the writer's.
    Regressed,
    /// A decrypted record differs from its signed plaintext commitment.
    PlainCommitment,
    /// A suspended database's log holds a record other than an erasure where only erasures may follow the fence.
    NonEraseRecord,
    /// A disposed database id is no longer marked disposed.
    DisposedMarkLost,
    /// An erasure pass missed erasure deadlines: the incident is raised.
    ErasureIncident,
    /// The writer cannot record a decision, before any append: its own check refuses the record, or an erase reads more than one
    /// may. Nothing of it applied, and the request is not at fault: the incident is raised.
    UnrecordableDecision,
}

/// The only payload-bearing anomaly kind, carrying Foundation routing values only.
#[derive(Clone)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "kebab-case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum RouteRefusal {
    /// The database ended, or the name no longer binds it: re-resolve the name.
    Gone,
    /// The database left the addressed pool: `pool` holds it now, at RTDB's route generation `generation`, read from
    /// the cell's `route/` register, the only authority for a database's pool. A pool hint stamped with a lower
    /// generation is replaced by this one; a higher one is kept.
    Moved { pool: String, generation: u64 },
    NotHere { redirect: Option<String> },
    WriterClosing,
    NoWriter,
    NotSeat,
}

/// The dimension of the one overload class (Logkeeper endgame SPEC §11.1): which admission limit refused.
/// Each admitting owner raises its own dimension; the dimension, not the code text, names it to every reader.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "kebab-case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum Overload {
    AwakeState,
    WakesInFlight,
    Forks,
    Connections,
    ShareStreams,
    ShareBytes,
    UnpublishedBytes,
    CompactionBacklog,
    IoLane,
    Erase,
    Pins,
    WatchSessionBytes,
    ChangeFeedBytes,
}

/// Closed hierarchical Foundation anomaly kind.
/// Category, retry action, and default outcome effect are total derived functions of `Kind`.
#[derive(Clone)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "kebab-case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum Kind {
    Incorrect(IncorrectKind),
    Unsupported(UnsupportedKind),
    NotFound(NotFoundKind),
    Forbidden(ForbiddenKind),
    Conflict(ConflictKind),
    Busy(BusyKind),
    Unavailable(UnavailableKind),
    Interrupted(InterruptedKind),
    Fault(FaultKind),
    Route(RouteRefusal),
}

#[cfg(verus_keep_ghost)]
verus! {

impl Kind {
    /// The database ended or moved: the address names nothing any more.
    pub open spec fn left(self) -> bool {
        self matches Kind::Route(route) && (route is Gone || route is Moved)
    }

    /// The attempt, or an earlier one under its key, may have applied, and nothing but its receipt says so.
    pub open spec fn only_a_receipt_settles(self) -> bool {
        ||| self matches Kind::Conflict(conflict) && (conflict is RetryUnverifiable || conflict is RetryAnotherPlace)
        ||| self matches Kind::Interrupted(interrupted) && interrupted is CompletionUnknown
    }

    pub open spec fn may_have_applied(self) -> bool {
        ||| self.only_a_receipt_settles()
        ||| self matches Kind::Fault(fault) && !(fault is UnrecordableDecision)
        ||| self matches Kind::Unavailable(unavailable) && !(unavailable is VectorUncalibrated)
        ||| self matches Kind::Conflict(conflict) && (conflict is RetryHistoryLost || conflict is BirthPoolUncovered)
        ||| self matches Kind::Interrupted(interrupted) && interrupted is Equivocated
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Kind {
    /// A family is its own category. A route that left for good is not found, and any other is unavailable.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        *self is Incorrect ==> out is Incorrect, *self is Unsupported ==> out is Unsupported,
        *self is NotFound || self.left() ==> out is NotFound, *self is Forbidden ==> out is Forbidden,
        *self is Conflict ==> out is Conflict, *self is Busy ==> out is Busy,
        *self is Unavailable || (*self is Route && !self.left()) ==> out is Unavailable,
        *self is Interrupted ==> out is Interrupted, *self is Fault ==> out is Fault,
    ))]
    pub fn category(&self) -> AnomalyCategory {
        match self {
            Self::Incorrect(_) => AnomalyCategory::Incorrect,
            Self::Unsupported(_) => AnomalyCategory::Unsupported,
            Self::NotFound(_) => AnomalyCategory::NotFound,
            Self::Forbidden(_) => AnomalyCategory::Forbidden,
            Self::Conflict(_) => AnomalyCategory::Conflict,
            Self::Busy(_) => AnomalyCategory::Busy,
            Self::Unavailable(_) => AnomalyCategory::Unavailable,
            Self::Interrupted(_) => AnomalyCategory::Interrupted,
            Self::Fault(_) => AnomalyCategory::Fault,
            Self::Route(RouteRefusal::Gone | RouteRefusal::Moved { .. }) => AnomalyCategory::NotFound,
            Self::Route(RouteRefusal::NotHere { .. } | RouteRefusal::WriterClosing | RouteRefusal::NoWriter | RouteRefusal::NotSeat) => {
                AnomalyCategory::Unavailable
            }
        }
    }

    /// A caller is told to resolve an attempt exactly where only its receipt can settle it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is ResolveFirst <==> self.only_a_receipt_settles(),
        *self is Incorrect || *self is Unsupported || *self is NotFound || *self is Forbidden || *self is Fault ==> out is Never,
        *self is Busy ==> out is Later || out is Now,
        *self is Route ==> out is Never || out is Now,
    ))]
    pub fn retry(&self) -> Retry {
        match self {
            Self::Incorrect(_) | Self::Unsupported(_) | Self::NotFound(_) | Self::Forbidden(_) | Self::Fault(_) => Retry::Never,
            Self::Conflict(ConflictKind::SerializationFailure | ConflictKind::OptimisticConflict | ConflictKind::ReadExpired) => {
                Retry::Later
            }
            // Another writer epoch holds the database now: the request goes to it.
            Self::Conflict(ConflictKind::Fenced) => Retry::Now,
            Self::Conflict(ConflictKind::RetryUnverifiable { .. } | ConflictKind::RetryAnotherPlace) => Retry::ResolveFirst,
            Self::Conflict(
                ConflictKind::Conflict
                | ConflictKind::AssertFailed
                | ConflictKind::PreparedQueryOutOfDate
                | ConflictKind::RankedContinuationStale
                | ConflictKind::FusionImageConflict
                | ConflictKind::KeyConflict
                | ConflictKind::RetryBirthRebound
                | ConflictKind::RetryHistoryLost
                | ConflictKind::PublicationMoved { .. }
                | ConflictKind::PublicationAbandoned { .. }
                | ConflictKind::StagedErased { .. }
                | ConflictKind::StagedRestored { .. }
                | ConflictKind::Suspended
                | ConflictKind::HeadMoved
                | ConflictKind::CutUndone
                | ConflictKind::WriterEpochStale
                | ConflictKind::Quarantined
                | ConflictKind::NameTaken
                | ConflictKind::ForkReservationMissing
                | ConflictKind::ForkAttachSelected
                | ConflictKind::ForkDiscardSelected
                | ConflictKind::ForkIdSpent
                | ConflictKind::BirthEndedUnborn
                | ConflictKind::BirthPoolUncovered
                | ConflictKind::RestoreGivenUp
                | ConflictKind::LedgerOvertaken
                | ConflictKind::ClockRefused
                | ConflictKind::SuccessorMoved
                | ConflictKind::LossRefuted
                | ConflictKind::StandingState
                | ConflictKind::Erased { .. }
                | ConflictKind::GenerationBelowFloor
                | ConflictKind::UnitErasedSinceDecision
                | ConflictKind::EraseRetired
                | ConflictKind::Expired
                | ConflictKind::RowAbsent
                | ConflictKind::Duplicate
                | ConflictKind::CapacityExceeded
                | ConflictKind::ReservationStockExhausted(_)
                | ConflictKind::GenerationEnded
                | ConflictKind::PoolNotEmpty
                | ConflictKind::PoolClosed
                | ConflictKind::GrantRootRotationStale
                | ConflictKind::ShardLate
                | ConflictKind::HoldGated
                | ConflictKind::FenceRebuildConflict
                | ConflictKind::FenceValueChanged
                | ConflictKind::FencesUnconfirmed
                | ConflictKind::IncarnationChanged
                | ConflictKind::FenceLineageSuperseded
                | ConflictKind::GlobalChanged
                | ConflictKind::ReactionFiringNotPending
                | ConflictKind::ReactionSourcesRetired
                | ConflictKind::LayoutGenerationStale,
            ) => Retry::Never,
            Self::Busy(BusyKind::Overloaded(_)) => Retry::Now,
            Self::Busy(
                BusyKind::Busy
                | BusyKind::ResourceExhausted
                | BusyKind::StagingExhausted
                | BusyKind::BasisAhead
                | BusyKind::ErasurePending
                | BusyKind::ErasureBehind
                | BusyKind::EraseStagingHeld
                | BusyKind::ErasureFenced
                | BusyKind::FlushPressure
                | BusyKind::LogFull
                | BusyKind::NeedReads
                | BusyKind::UncertifiedCoverage
                | BusyKind::ParkUnsettled
                | BusyKind::FencesUnenrolled
                | BusyKind::FenceRegistersUnavailable
                | BusyKind::FenceRegisterBehind
                | BusyKind::FenceRegisterRebuilt
                | BusyKind::FenceCensusUnsettled
                | BusyKind::SpanBusy
                | BusyKind::NoBirthPool,
            ) => Retry::Later,
            // A positive absence is final for this key. It cannot settle an earlier write.
            Self::Unavailable(UnavailableKind::KeyMissing) => Retry::Never,
            // A node keeps its replication policy.
            Self::Unavailable(UnavailableKind::ReplicationDiffers) => Retry::Never,
            Self::Unavailable(UnavailableKind::Stopping | UnavailableKind::PeerIo | UnavailableKind::TerminalUnsealed) => {
                Retry::Now
            }
            Self::Unavailable(
                UnavailableKind::Unavailable
                | UnavailableKind::ReadRestartsExhausted
                | UnavailableKind::VectorUncalibrated
                | UnavailableKind::OutcomeUnknown
                | UnavailableKind::LogUnavailable
                | UnavailableKind::SegmentExpired,
            ) => Retry::Later,
            Self::Interrupted(InterruptedKind::Cancelled | InterruptedKind::Withdrawn | InterruptedKind::Equivocated) => Retry::Never,
            Self::Interrupted(InterruptedKind::DeadlineExceeded) => Retry::Later,
            Self::Interrupted(InterruptedKind::CompletionUnknown) => Retry::ResolveFirst,
            Self::Route(RouteRefusal::Gone) => Retry::Never,
            // The pool the refusal names takes the request.
            Self::Route(
                RouteRefusal::Moved { .. } | RouteRefusal::NotHere { .. } | RouteRefusal::WriterClosing | RouteRefusal::NoWriter | RouteRefusal::NotSeat,
            ) => Retry::Now,
        }
    }

    /// What a refusal of this kind says of its own attempt, where the attempt itself adds nothing. Every kind is listed, so a
    /// new one is judged here. A site that refuses after a hand-off, or for a key that an earlier attempt used, adds that the
    /// attempt may have applied. Nothing takes it away again.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is MayHaveApplied <==> self.may_have_applied(),
    ))]
    pub fn effect(&self) -> OutcomeEffect {
        match self {
            // The receipt that would settle the attempt is lost, unreadable or elsewhere, or an earlier birth may stand.
            Self::Conflict(
                ConflictKind::RetryUnverifiable { .. }
                | ConflictKind::RetryHistoryLost
                | ConflictKind::RetryAnotherPlace
                | ConflictKind::BirthPoolUncovered,
            ) => OutcomeEffect::MayHaveApplied,
            // The decision refused the request, or lost its compare to another one, before it changed anything.
            Self::Conflict(
                ConflictKind::Conflict
                | ConflictKind::OptimisticConflict
                | ConflictKind::SerializationFailure
                | ConflictKind::AssertFailed
                | ConflictKind::PreparedQueryOutOfDate
                | ConflictKind::RankedContinuationStale
                | ConflictKind::FusionImageConflict
                | ConflictKind::ReadExpired
                | ConflictKind::KeyConflict
                | ConflictKind::PublicationMoved { .. }
                | ConflictKind::PublicationAbandoned { .. }
                | ConflictKind::StagedErased { .. }
                | ConflictKind::StagedRestored { .. }
                | ConflictKind::RetryBirthRebound
                | ConflictKind::Suspended
                | ConflictKind::HeadMoved
                | ConflictKind::CutUndone
                | ConflictKind::Fenced
                | ConflictKind::WriterEpochStale
                | ConflictKind::Quarantined
                | ConflictKind::NameTaken
                | ConflictKind::ForkReservationMissing
                | ConflictKind::ForkAttachSelected
                | ConflictKind::ForkDiscardSelected
                | ConflictKind::ForkIdSpent
                | ConflictKind::BirthEndedUnborn
                | ConflictKind::RestoreGivenUp
                | ConflictKind::LedgerOvertaken
                | ConflictKind::ClockRefused
                | ConflictKind::SuccessorMoved
                | ConflictKind::LossRefuted
                | ConflictKind::StandingState
                | ConflictKind::Erased { .. }
                | ConflictKind::GenerationBelowFloor
                | ConflictKind::UnitErasedSinceDecision
                | ConflictKind::EraseRetired
                | ConflictKind::Expired
                | ConflictKind::RowAbsent
                | ConflictKind::Duplicate
                | ConflictKind::CapacityExceeded
                | ConflictKind::ReservationStockExhausted(_)
                | ConflictKind::GenerationEnded
                | ConflictKind::PoolNotEmpty
                | ConflictKind::PoolClosed
                | ConflictKind::GrantRootRotationStale
                | ConflictKind::ShardLate
                | ConflictKind::FenceValueChanged
                | ConflictKind::FencesUnconfirmed
                | ConflictKind::IncarnationChanged
                | ConflictKind::FenceLineageSuperseded
                | ConflictKind::GlobalChanged
                | ConflictKind::ReactionFiringNotPending
                | ConflictKind::ReactionSourcesRetired
                | ConflictKind::LayoutGenerationStale
                | ConflictKind::HoldGated
                | ConflictKind::FenceRebuildConflict,
            ) => OutcomeEffect::NotApplied,
            // An equivocated append's own batch may be held: Logkeeper's definite form stored nothing of it, but its
            // positions may hold the other signer's records, and its unknown form may hold the batch itself.
            Self::Interrupted(InterruptedKind::CompletionUnknown | InterruptedKind::Equivocated) => OutcomeEffect::MayHaveApplied,
            Self::Interrupted(InterruptedKind::Cancelled | InterruptedKind::Withdrawn | InterruptedKind::DeadlineExceeded) => {
                OutcomeEffect::NotApplied
            }
            // The answer is missing, and the attempt may have landed.
            Self::Unavailable(
                UnavailableKind::Unavailable
                | UnavailableKind::Stopping
                | UnavailableKind::PeerIo
                | UnavailableKind::TerminalUnsealed
                | UnavailableKind::ReadRestartsExhausted
                | UnavailableKind::KeyMissing
                | UnavailableKind::OutcomeUnknown
                | UnavailableKind::LogUnavailable
                | UnavailableKind::SegmentExpired
                | UnavailableKind::ReplicationDiffers,
            ) => OutcomeEffect::MayHaveApplied,
            // Only a read is ranked by a vector index.
            Self::Unavailable(UnavailableKind::VectorUncalibrated) => OutcomeEffect::NotApplied,
            Self::Fault(
                FaultKind::Internal
                | FaultKind::CorruptObject
                | FaultKind::KeyLost
                | FaultKind::Regressed
                | FaultKind::PlainCommitment
                | FaultKind::NonEraseRecord
                | FaultKind::DisposedMarkLost
                | FaultKind::ErasureIncident,
            ) => OutcomeEffect::MayHaveApplied,
            Self::Fault(FaultKind::UnrecordableDecision) => OutcomeEffect::NotApplied,
            // An admission limit or a wait refused the request before its decision.
            Self::Busy(
                BusyKind::Busy
                | BusyKind::Overloaded(_)
                | BusyKind::ResourceExhausted
                | BusyKind::StagingExhausted
                | BusyKind::BasisAhead
                | BusyKind::ErasurePending
                | BusyKind::ErasureBehind
                | BusyKind::EraseStagingHeld
                | BusyKind::ErasureFenced
                | BusyKind::FlushPressure
                | BusyKind::LogFull
                | BusyKind::NeedReads
                | BusyKind::UncertifiedCoverage
                | BusyKind::ParkUnsettled
                | BusyKind::FencesUnenrolled
                | BusyKind::FenceRegistersUnavailable
                | BusyKind::FenceRegisterBehind
                | BusyKind::FenceRegisterRebuilt
                | BusyKind::FenceCensusUnsettled
                | BusyKind::SpanBusy
                | BusyKind::NoBirthPool,
            ) => OutcomeEffect::NotApplied,
            // The addressed node took nothing.
            Self::Route(
                RouteRefusal::Gone
                | RouteRefusal::Moved { .. }
                | RouteRefusal::NotHere { .. }
                | RouteRefusal::WriterClosing
                | RouteRefusal::NoWriter
                | RouteRefusal::NotSeat,
            ) => OutcomeEffect::NotApplied,
            // What the request names is absent. A dropped receipt of the key is told by the site that finds the drop.
            Self::NotFound(
                NotFoundKind::NotFound
                | NotFoundKind::FounderUndeclared
                | NotFoundKind::FenceRebuildUnknown
                | NotFoundKind::Database
                | NotFoundKind::Table
                | NotFoundKind::MissingObject
                | NotFoundKind::KeyExpired
                | NotFoundKind::CutRetired
                | NotFoundKind::NotRetained
                | NotFoundKind::CutUnsealable
                | NotFoundKind::IncompleteHistory
                | NotFoundKind::NoHead,
            ) => OutcomeEffect::NotApplied,
            // The request or its caller is refused, whatever it asks for.
            Self::Forbidden(
                ForbiddenKind::PermissionDenied
                | ForbiddenKind::AuthenticationFailed
                | ForbiddenKind::NoMatchingRule
                | ForbiddenKind::OutOfScope
                | ForbiddenKind::IdTaken
                | ForbiddenKind::ImmutableLineage
                | ForbiddenKind::NotOwner
                | ForbiddenKind::GrantRootRotationNotAuthorized
                | ForbiddenKind::ProtectedRowUnreadable
                | ForbiddenKind::ConstraintAboveWriter
                | ForbiddenKind::FenceEnrolledCellMove
                | ForbiddenKind::ReactionAuthorityRevoked
                | ForbiddenKind::NoStableActor
                | ForbiddenKind::ConfigurationDrift,
            )
            | Self::Unsupported(
                UnsupportedKind::Unsupported
                | UnsupportedKind::BehindSchema
                | UnsupportedKind::ReservationDisabled,
            )
            | Self::Incorrect(
                IncorrectKind::Invalid
                | IncorrectKind::ProtocolViolation
                | IncorrectKind::TransactionCharacteristicsFixed
                | IncorrectKind::NumericValueOutOfRange
                | IncorrectKind::InputOutOfOrder
                | IncorrectKind::InvalidEntityId
                | IncorrectKind::UnindexedTx
                | IncorrectKind::InvalidArgText
                | IncorrectKind::InvalidArgBinary
                | IncorrectKind::UnknownBasis
                | IncorrectKind::LimitExceeded(_)
                | IncorrectKind::InvalidPredicate
                | IncorrectKind::RowPageUnbounded
                | IncorrectKind::InvalidReadWitness
                | IncorrectKind::ErasedAggregateField
                | IncorrectKind::PinConflict
                | IncorrectKind::OutOfWindow
                | IncorrectKind::NotDisposed
                | IncorrectKind::NotEnded
                | IncorrectKind::UnitIdTooShort
                | IncorrectKind::MemberIpv4
                | IncorrectKind::KeyColumnChanged
                | IncorrectKind::ReservedColumn
                | IncorrectKind::PublicationWrongDatabase
                | IncorrectKind::StaleWorkBoundLowered
                | IncorrectKind::FounderAuthorityIntegrity
                | IncorrectKind::NotAFounder
                | IncorrectKind::ClientAdmissionTagInvalid
                | IncorrectKind::ClientAdmissionTagTooLarge,
            ) => OutcomeEffect::NotApplied,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match *self {
            Self::Incorrect(IncorrectKind::LimitExceeded(limit)) => Some(limit),
            Self::Busy(BusyKind::ResourceExhausted) => Some(LimitKind::MemoryBudget),
            _ => None,
        },
    ))]
    pub fn limit(&self) -> Option<LimitKind> {
        match self {
            Self::Incorrect(IncorrectKind::LimitExceeded(limit)) => Some(*limit),
            Self::Busy(BusyKind::ResourceExhausted) => Some(LimitKind::MemoryBudget),
            _ => None,
        }
    }

    /// Whether a memory budget had no room. Work that can do without the memory, or with less of it, goes on; every
    /// other refusal ends it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self == Kind::Busy(BusyKind::ResourceExhausted))))]
    pub fn is_memory_exhausted(&self) -> bool {
        matches!(self, Self::Busy(BusyKind::ResourceExhausted))
    }
}
