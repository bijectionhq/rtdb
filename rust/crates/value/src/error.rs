use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, fmt, time::Duration};

mod diagnostics;
pub use diagnostics::Diagnostics;

pub type Result<T> = std::result::Result<T, Anomaly>;

/// The code of the refusal that says the named database or database id no longer exists here: the caller
/// re-resolves the name (Logkeeper endgame SPEC §9.2 `Gone`).
pub const GONE: &str = "rtdb/gone";

/// The code of the refusal that says the database left the addressed pool: the typed `Moved` payload names the pool
/// that holds it now and RTDB's route generation for that placement (round 28 G3). The caller re-pins and retries.
pub const MOVED: &str = "rtdb/moved";

/// The database's head cut does not match the caller's expected head.
pub const HEAD_MOVED: &str = "rtdb/head-moved";

/// An adapter submission's writer binding was superseded before its append; the `epoch` context names the current
/// writer epoch, when this database holds one.
pub const ADAPTER_FENCED: &str = "rtdb.adapter/fenced";

/// A call named a different writer epoch from the current scope.
pub const WRITER_EPOCH_STALE: &str = "rtdb/writer-epoch-stale";

/// The database is suspended: it admits no commit, and no call bound to a writer epoch, until a resume. The context
/// names the suspended scope (`database` in hex, `writer-epoch`) and, once the suspension is decided, its fence cut
/// (`fence-position`, `fence-time`).
pub const SUSPENDED: &str = "rtdb/suspended";

/// A write lands a row whose units include a unit an erase closed ([`ConflictKind::Erased`]).
pub const ERASED_UNIT: &str = "rtdb/erased-unit";

/// A writer equivocated and the database is awaiting operator resolution.
pub const WRITER_QUARANTINED: &str = "rtdb/writer-quarantined";

/// A terminal decision is waiting for evidence of its cut.
pub const TERMINAL_UNSEALED: &str = "rtdb/terminal-unsealed";

/// The code a placed node refuses a command with when it no longer holds the command's database.
pub const NOT_HELD: &str = "rtdb.node/database-not-held";

/// A read below the history window its database retains.
pub const HISTORY_WINDOW: &str = "rtdb/history-window";

/// An adapter point read named a position below the published history floor.
pub const CUT_RETIRED: &str = "rtdb.adapter/cut-retired";

/// An adapter cut has no committed frame in this database's log and cannot acquire an Exact seal.
pub const CUT_UNSEALABLE: &str = "rtdb.adapter/cut-unsealable";

/// A read, change feed or fork named a position strictly inside `(cap, marker)` of an in-place restore.
pub const CUT_UNDONE: &str = "rtdb.adapter/cut-undone";

/// A pin's expiry is absent or beyond the history window.
pub const PIN_OUT_OF_WINDOW: &str = "rtdb/pin-out-of-window";

/// A pin's name is held at another time, or a feed pin's id names a different cursor.
pub const PIN_CONFLICT: &str = "rtdb/pin-conflict";

/// The top level of `Kind`: a view derived by `Kind::category()`, never stored in an `Anomaly` and never an input to
/// building one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReservationStock {
    Count,
    LeaseTime,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReservationStockExhaustion {
    pub stock: ReservationStock,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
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

impl AnomalyCategory {
    /// Whether a check that ended this way was not made, so it says nothing about what it was asked to check. A caller
    /// that is told its credential is bad throws a good one away.
    pub fn leaves_unjudged(self) -> bool {
        match self {
            Self::Busy | Self::Unavailable | Self::Interrupted | Self::Fault => true,
            Self::Incorrect | Self::Unsupported | Self::NotFound | Self::Forbidden | Self::Conflict => false,
        }
    }
}

/// Closed, payload-free action an automatic, key-agnostic retrier takes from `Kind` alone.
/// Never transmitted on a wire; clients compute it from the typed `Kind`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Retry {
    /// Definite refusal or client-requested stop: do not retry automatically.
    Never,
    /// Re-run after caller backoff, floored by any diagnosed `retry_after`, within caller budget.
    Later,
    /// Outcome is unknown: do not re-run blindly; re-run under a held `Client` key, read status by key, or reconcile.
    ResolveFirst,
    /// Another node of the pool may take this request now; try the next candidate without reading `retry_after`.
    Now,
}

/// Whether a refused or interrupted operation may have mutated durable state (Amendment 9).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OutcomeEffect {
    NotApplied,
    MayHaveApplied,
}

/// Closed enum of resource and structural limits (Amendment 9: no limit meaning carried in free strings).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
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
    PinRead,
    PinDurable,
    PinSystem,
    PinAccount,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum UnsupportedKind {
    Unsupported,
    /// The request needs a persisted schema this node cannot read yet: a node that reads it takes the request.
    BehindSchema,
    ReservationDisabled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ForbiddenKind {
    PermissionDenied,
    AuthenticationFailed,
    NoMatchingRule,
    /// The request's target lies outside what its caller may act on, whatever its authority: a family erase from a
    /// database other than its lineage root, or a database id another deployment holds.
    OutOfScope,
    /// The database's class refuses the request.
    LedgerClass,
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PublicationMoveCause {
    Manifest,
    Root,
    Placement,
    Lease,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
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
    /// The fork was never admitted.
    ForkNeverAdmitted,
    /// The fork's disposition already attached it.
    ForkAttachSelected,
    /// The fork's disposition already discarded it.
    ForkDiscardSelected,
    /// The child id of a fork is spent: no fork exists under it and none ever will. The caller plans another id.
    ForkIdSpent,
    /// A declared loss gave up this restore. It undid nothing and never will. The caller restores under a new key.
    RestoreGivenUp,
    /// The census read fence advanced past a batch's commit time: the writer resolves the batch again.
    ReadFenceAdvanced,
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
    /// The owner retired refused sources from a firing. The reaction must re-evaluate its effects.
    ReactionSourcesRetired,
    LayoutGenerationStale,
    /// A descendant coordinator’s commit writes a unit protected by a family hold.
    HoldGated,
    /// The fence rebuild identity or member disposal is already bound to other coordinates.
    FenceRebuildConflict,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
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
    /// An open family legal-hold fence prevents the operation from committing.
    ErasureFenced,
    /// The erase that a legal hold keeps is not decided yet. This attempt stored a further part of the held copies, so the
    /// next one has less to do: repeat it at once. An attempt that advances nothing is refused otherwise.
    EraseAdvanced,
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
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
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
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum InterruptedKind {
    Cancelled,
    /// The writer discarded a speculative decision whose append definitely did not land.
    Withdrawn,
    DeadlineExceeded,
    CompletionUnknown,
    /// A keeper answered the writer's append as equivocation: two processes may hold one writer key, an incident.
    Equivocated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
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
}

/// The only payload-bearing anomaly kind, carrying Foundation routing values only.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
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

impl RouteRefusal {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Gone => GONE,
            Self::Moved { .. } => MOVED,
            Self::NotHere { .. } => NOT_HELD,
            Self::WriterClosing => "rtdb.session/writer-closing",
            Self::NoWriter => "rtdb/no-writer",
            Self::NotSeat => "rtdb/not-seat",
        }
    }
}

/// The dimension of the one overload class (Logkeeper endgame SPEC §11.1): which admission limit refused.
/// Each admitting owner raises its own dimension; the dimension, not the code text, names it to every reader.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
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

impl Overload {
    /// The dimension's error code, `rtdb/overloaded-<dimension>`.
    pub const fn code(self) -> &'static str {
        match self {
            Self::AwakeState => "rtdb/overloaded-awake-state",
            Self::WakesInFlight => "rtdb/overloaded-wakes-in-flight",
            Self::Forks => "rtdb/overloaded-forks",
            Self::Connections => "rtdb/overloaded-connections",
            Self::ShareStreams => "rtdb/overloaded-share-streams",
            Self::ShareBytes => "rtdb/overloaded-share-bytes",
            Self::UnpublishedBytes => "rtdb/overloaded-unpublished-bytes",
            Self::CompactionBacklog => "rtdb/overloaded-compaction-backlog",
            Self::IoLane => "rtdb/overloaded-io-lane",
            Self::Erase => "rtdb/overloaded-erase",
            Self::Pins => "rtdb/overloaded-pins",
            Self::WatchSessionBytes => "rtdb/overloaded-watch-session-bytes",
            Self::ChangeFeedBytes => "rtdb/overloaded-change-feed-bytes",
        }
    }
}

/// Closed hierarchical Foundation anomaly kind.
/// Category, retry action, and default outcome effect are total derived functions of `Kind`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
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

impl Kind {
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
                | ConflictKind::ForkNeverAdmitted
                | ConflictKind::ForkAttachSelected
                | ConflictKind::ForkDiscardSelected
                | ConflictKind::ForkIdSpent
                | ConflictKind::RestoreGivenUp
                | ConflictKind::ReadFenceAdvanced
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
            Self::Busy(BusyKind::EraseAdvanced) => Retry::Now,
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
                | BusyKind::SpanBusy,
            ) => Retry::Later,
            // A positive absence is final for this key. It cannot settle an earlier write.
            Self::Unavailable(UnavailableKind::KeyMissing) => Retry::Never,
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

    pub fn effect(&self) -> OutcomeEffect {
        match self {
            Self::Unavailable(UnavailableKind::VectorUncalibrated) => OutcomeEffect::NotApplied,
            // An equivocated append's own batch may be held: Logkeeper's definite form stored nothing of it, but its
            // positions may hold the other signer's records, and its unknown form may hold the batch itself.
            Self::Interrupted(InterruptedKind::CompletionUnknown | InterruptedKind::Equivocated) | Self::Unavailable(_) | Self::Fault(_)
            | Self::Conflict(ConflictKind::RetryUnverifiable { .. } | ConflictKind::RetryHistoryLost | ConflictKind::RetryAnotherPlace) => {
                OutcomeEffect::MayHaveApplied
            }
            Self::Incorrect(_)
            | Self::Unsupported(_)
            | Self::NotFound(_)
            | Self::Forbidden(_)
            | Self::Conflict(_)
            | Self::Busy(_)
            | Self::Interrupted(InterruptedKind::Cancelled | InterruptedKind::Withdrawn | InterruptedKind::DeadlineExceeded)
            | Self::Route(_) => OutcomeEffect::NotApplied,
        }
    }

    pub fn limit(&self) -> Option<LimitKind> {
        match self {
            Self::Incorrect(IncorrectKind::LimitExceeded(limit)) => Some(*limit),
            Self::Busy(BusyKind::ResourceExhausted) => Some(LimitKind::MemoryBudget),
            _ => None,
        }
    }

    /// The kind's own code name, `rtdb.error/<family>-<leaf>`: the one code name that crosses a process boundary. A
    /// route's and an overload dimension's code is its own (`rtdb/gone`, `rtdb/overloaded-<dimension>`, ...).
    pub fn name(&self) -> &'static str {
        match self {
            Self::Incorrect(IncorrectKind::Invalid) => "rtdb.error/incorrect-invalid",
            Self::Incorrect(IncorrectKind::ProtocolViolation) => "rtdb.error/incorrect-protocol-violation",
            Self::Incorrect(IncorrectKind::TransactionCharacteristicsFixed) => "rtdb.error/incorrect-transaction-characteristics-fixed",
            Self::Incorrect(IncorrectKind::NumericValueOutOfRange) => "rtdb.error/incorrect-numeric-value-out-of-range",
            Self::Incorrect(IncorrectKind::InputOutOfOrder) => "rtdb.error/incorrect-input-out-of-order",
            Self::Incorrect(IncorrectKind::InvalidEntityId) => "rtdb.error/incorrect-invalid-entity-id",
            Self::Incorrect(IncorrectKind::UnindexedTx) => "rtdb.error/incorrect-unindexed-tx",
            Self::Incorrect(IncorrectKind::InvalidArgText) => "rtdb.error/incorrect-invalid-arg-text",
            Self::Incorrect(IncorrectKind::InvalidArgBinary) => "rtdb.error/incorrect-invalid-arg-binary",
            Self::Incorrect(IncorrectKind::UnknownBasis) => "rtdb.error/incorrect-unknown-basis",
            Self::Incorrect(IncorrectKind::UnitIdTooShort) => "rtdb.error/incorrect-unit-id-too-short",
            Self::Incorrect(IncorrectKind::InvalidPredicate) => "rtdb.error/incorrect-invalid-predicate",
            Self::Incorrect(IncorrectKind::InvalidReadWitness) => "rtdb.error/incorrect-invalid-read-witness",
            Self::Incorrect(IncorrectKind::ErasedAggregateField) => "rtdb.error/incorrect-erased-aggregate-field",
            Self::Incorrect(IncorrectKind::PinConflict) => "rtdb.error/incorrect-pin-conflict",
            Self::Incorrect(IncorrectKind::OutOfWindow) => "rtdb.error/incorrect-out-of-window",
            Self::Incorrect(IncorrectKind::NotDisposed) => "rtdb.error/incorrect-not-disposed",
            Self::Incorrect(IncorrectKind::NotEnded) => "rtdb.error/incorrect-not-ended",
            Self::Incorrect(IncorrectKind::LimitExceeded(LimitKind::MemoryBudget)) => "rtdb.error/incorrect-limit-exceeded-memory-budget",
            Self::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Configuration)) => "rtdb.error/incorrect-limit-exceeded-configuration",
            Self::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)) => "rtdb.error/incorrect-limit-exceeded-program",
            Self::Incorrect(IncorrectKind::LimitExceeded(LimitKind::MessageSize)) => "rtdb.error/incorrect-limit-exceeded-message-size",
            Self::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RequestSize)) => "rtdb.error/incorrect-limit-exceeded-request-size",
            Self::Incorrect(IncorrectKind::LimitExceeded(LimitKind::QuerySpill)) => "rtdb.error/incorrect-limit-exceeded-query-spill",
            Self::Incorrect(IncorrectKind::LimitExceeded(LimitKind::BatchSize)) => "rtdb.error/incorrect-limit-exceeded-batch-size",
            Self::Incorrect(IncorrectKind::LimitExceeded(LimitKind::KeySize)) => "rtdb.error/incorrect-limit-exceeded-key-size",
            Self::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount)) => "rtdb.error/incorrect-limit-exceeded-row-count",
            Self::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RecordSize)) => "rtdb.error/incorrect-limit-exceeded-record-size",
            Self::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowDeadlines)) => "rtdb.error/incorrect-limit-exceeded-row-deadlines",
            Self::Incorrect(IncorrectKind::LimitExceeded(LimitKind::PinRead)) => "rtdb.error/incorrect-limit-exceeded-pin-read",
            Self::Incorrect(IncorrectKind::LimitExceeded(LimitKind::PinDurable)) => "rtdb.error/incorrect-limit-exceeded-pin-durable",
            Self::Incorrect(IncorrectKind::LimitExceeded(LimitKind::PinSystem)) => "rtdb.error/incorrect-limit-exceeded-pin-system",
            Self::Incorrect(IncorrectKind::LimitExceeded(LimitKind::PinAccount)) => "rtdb.error/incorrect-limit-exceeded-pin-account",
            Self::Unsupported(UnsupportedKind::Unsupported) => "rtdb.error/unsupported",
            Self::Unsupported(UnsupportedKind::ReservationDisabled) => "rtdb.error/reservation-disabled",
            Self::Unsupported(UnsupportedKind::BehindSchema) => "rtdb.error/unsupported-behind-schema",
            Self::NotFound(NotFoundKind::NotFound) => "rtdb.error/not-found",
            Self::NotFound(NotFoundKind::FounderUndeclared) => "rtdb.error/not-found-founder-undeclared",
            Self::NotFound(NotFoundKind::FenceRebuildUnknown) => "rtdb/fence-rebuild-unknown",
            Self::NotFound(NotFoundKind::Database) => "rtdb.error/not-found-database",
            Self::NotFound(NotFoundKind::Table) => "rtdb.error/not-found-table",
            Self::NotFound(NotFoundKind::MissingObject) => "rtdb.error/not-found-missing-object",
            Self::NotFound(NotFoundKind::KeyExpired) => "rtdb.error/not-found-key-expired",
            Self::NotFound(NotFoundKind::CutRetired) => "rtdb.error/not-found-cut-retired",
            Self::NotFound(NotFoundKind::NotRetained) => "rtdb.error/not-found-not-retained",
            Self::NotFound(NotFoundKind::CutUnsealable) => "rtdb.error/not-found-cut-unsealable",
            Self::NotFound(NotFoundKind::IncompleteHistory) => "rtdb.error/not-found-incomplete-history",
            Self::NotFound(NotFoundKind::NoHead) => "rtdb.error/not-found-no-head",
            Self::Forbidden(ForbiddenKind::PermissionDenied) => "rtdb.error/forbidden-permission-denied",
            Self::Forbidden(ForbiddenKind::AuthenticationFailed) => "rtdb.error/forbidden-authentication-failed",
            Self::Forbidden(ForbiddenKind::NoMatchingRule) => "rtdb.error/forbidden-no-matching-rule",
            Self::Forbidden(ForbiddenKind::OutOfScope) => "rtdb.error/forbidden-out-of-scope",
            Self::Forbidden(ForbiddenKind::LedgerClass) => "rtdb.error/forbidden-ledger-class",
            Self::Forbidden(ForbiddenKind::NotOwner) => "rtdb.error/forbidden-not-owner",
            Self::Forbidden(ForbiddenKind::GrantRootRotationNotAuthorized) => "rtdb.error/forbidden-grant-root-rotation-not-authorized",
            Self::Forbidden(ForbiddenKind::ProtectedRowUnreadable) => "rtdb.error/forbidden-protected-row-unreadable",
            Self::Forbidden(ForbiddenKind::ConstraintAboveWriter) => "rtdb.error/forbidden-constraint-above-writer",
            Self::Conflict(ConflictKind::Conflict) => "rtdb.error/conflict",
            Self::Conflict(ConflictKind::OptimisticConflict) => "rtdb.error/conflict-optimistic-conflict",
            Self::Conflict(ConflictKind::SerializationFailure) => "rtdb.error/conflict-serialization-failure",
            Self::Conflict(ConflictKind::AssertFailed) => "rtdb.error/conflict-assert-failed",
            Self::Conflict(ConflictKind::PreparedQueryOutOfDate) => "rtdb.error/conflict-prepared-query-out-of-date",
            Self::Incorrect(IncorrectKind::KeyColumnChanged) => "rtdb.reaction/key-column-changed",
            Self::Incorrect(IncorrectKind::ReservedColumn) => "rtdb.error/reserved-column",
            Self::Incorrect(IncorrectKind::PublicationWrongDatabase) => "rtdb.error/incorrect-publication-wrong-database",
            Self::Incorrect(IncorrectKind::StaleWorkBoundLowered) => "rtdb.error/incorrect-stale-work-bound-lowered",
            Self::Incorrect(IncorrectKind::FounderAuthorityIntegrity) => "rtdb.error/incorrect-founder-authority-integrity",
            Self::Incorrect(IncorrectKind::NotAFounder) => "rtdb.error/incorrect-not-a-founder",
            Self::Incorrect(IncorrectKind::ClientAdmissionTagInvalid) => "rtdb.error/incorrect-client-admission-tag-invalid",
            Self::Incorrect(IncorrectKind::ClientAdmissionTagTooLarge) => "rtdb.error/incorrect-client-admission-tag-too-large",
            Self::Incorrect(IncorrectKind::MemberIpv4) => "rtdb.net/member-ipv4",
            Self::Conflict(ConflictKind::RankedContinuationStale) => "rtdb.error/conflict-ranked-continuation-stale",
            Self::Conflict(ConflictKind::FusionImageConflict) => "rtdb.error/conflict-fusion-image",
            Self::Conflict(ConflictKind::ReadExpired) => "rtdb.error/conflict-read-expired",
            Self::Conflict(ConflictKind::KeyConflict) => "rtdb.error/conflict-key-conflict",
            Self::Conflict(ConflictKind::Suspended) => "rtdb.error/conflict-suspended",
            Self::Conflict(ConflictKind::HeadMoved) => "rtdb.error/conflict-head-moved",
            Self::Conflict(ConflictKind::CutUndone) => "rtdb.error/conflict-cut-undone",
            Self::Conflict(ConflictKind::Fenced) => "rtdb.error/conflict-fenced",
            Self::Conflict(ConflictKind::FenceValueChanged) => "rtdb/fenced",
            Self::Conflict(ConflictKind::FencesUnconfirmed) => "rtdb/fences-unconfirmed",
            Self::Busy(BusyKind::FencesUnenrolled) => "rtdb/fences-unenrolled",
            Self::Conflict(ConflictKind::IncarnationChanged) => "rtdb/incarnation-changed",
            Self::Conflict(ConflictKind::FenceLineageSuperseded) => "rtdb/fence-lineage-superseded",
            Self::Busy(BusyKind::FenceRegistersUnavailable) => "rtdb/fence-registers-unavailable",
            Self::Busy(BusyKind::FenceRegisterBehind) => "rtdb/fence-register-behind",
            Self::Busy(BusyKind::FenceRegisterRebuilt) => "rtdb/fence-register-rebuilt",
            Self::Busy(BusyKind::FenceCensusUnsettled) => "rtdb/fence-census-unsettled",
            Self::Busy(BusyKind::SpanBusy) => "rtdb.shard/span-busy",
            Self::Forbidden(ForbiddenKind::FenceEnrolledCellMove) => "rtdb/fence-enrolled-cell-move",
            Self::Forbidden(ForbiddenKind::ReactionAuthorityRevoked) => "rtdb.error/forbidden-reaction-authority-revoked",
            Self::Forbidden(ForbiddenKind::NoStableActor) => "rtdb.auth/no-stable-actor",
            Self::Forbidden(ForbiddenKind::ConfigurationDrift) => "rtdb.authz/configuration-drift",
            Self::Conflict(ConflictKind::WriterEpochStale) => "rtdb.error/conflict-writer-epoch-stale",
            Self::Conflict(ConflictKind::Quarantined) => "rtdb.error/conflict-quarantined",
            Self::Conflict(ConflictKind::NameTaken) => "rtdb.error/conflict-name-taken",
            Self::Conflict(ConflictKind::ForkNeverAdmitted) => "rtdb.error/conflict-fork-never-admitted",
            Self::Conflict(ConflictKind::ForkAttachSelected) => "rtdb.error/conflict-fork-attach-selected",
            Self::Conflict(ConflictKind::ForkDiscardSelected) => "rtdb.error/conflict-fork-discard-selected",
            Self::Conflict(ConflictKind::ForkIdSpent) => "rtdb.error/conflict-fork-id-spent",
            Self::Conflict(ConflictKind::RestoreGivenUp) => "rtdb.error/conflict-restore-given-up",
            Self::Conflict(ConflictKind::ReadFenceAdvanced) => "rtdb.error/conflict-read-fence-advanced",
            Self::Conflict(ConflictKind::LedgerOvertaken) => "rtdb.error/conflict-ledger-overtaken",
            Self::Conflict(ConflictKind::ClockRefused) => "rtdb.error/conflict-clock-refused",
            Self::Conflict(ConflictKind::SuccessorMoved) => "rtdb.error/conflict-successor-moved",
            Self::Conflict(ConflictKind::LossRefuted) => "rtdb.error/conflict-loss-refuted",
            Self::Conflict(ConflictKind::StandingState) => "rtdb.error/conflict-standing-state",
            Self::Conflict(ConflictKind::Erased { .. }) => "rtdb.error/conflict-erased",
            Self::Conflict(ConflictKind::GenerationBelowFloor) => "rtdb.error/conflict-generation-below-floor",
            Self::Conflict(ConflictKind::UnitErasedSinceDecision) => "rtdb.error/conflict-unit-erased-since-decision",
            Self::Conflict(ConflictKind::EraseRetired) => "rtdb.error/conflict-erase-retired",
            Self::Conflict(ConflictKind::Expired) => "rtdb.error/conflict-expired",
            Self::Conflict(ConflictKind::RowAbsent) => "rtdb.error/conflict-row-absent",
            Self::Conflict(ConflictKind::GenerationEnded) => "rtdb.error/conflict-generation-ended",
            Self::Conflict(ConflictKind::Duplicate) => "rtdb.error/conflict-duplicate",
            Self::Conflict(ConflictKind::CapacityExceeded) => "rtdb.error/conflict-capacity-exceeded",
            Self::Conflict(ConflictKind::ReservationStockExhausted(_)) => "rtdb.error/conflict-reservation-stock-exhausted",
            Self::Conflict(ConflictKind::PublicationMoved { .. }) => "rtdb.error/conflict-publication-moved",
            Self::Conflict(ConflictKind::PublicationAbandoned { .. }) => "rtdb.error/conflict-publication-abandoned",
            Self::Conflict(ConflictKind::StagedErased { .. }) => "rtdb.error/conflict-staged-erased",
            Self::Conflict(ConflictKind::StagedRestored { .. }) => "rtdb.error/conflict-staged-restored",
            Self::Conflict(ConflictKind::RetryUnverifiable { .. }) => "rtdb/retry-unverifiable",
            Self::Conflict(ConflictKind::RetryBirthRebound) => "rtdb.error/conflict-retry-birth-rebound",
            Self::Conflict(ConflictKind::RetryHistoryLost) => "rtdb.error/conflict-retry-history-lost",
            Self::Conflict(ConflictKind::RetryAnotherPlace) => "rtdb.error/conflict-retry-another-place",
            Self::Conflict(ConflictKind::PoolNotEmpty) => "rtdb.error/conflict-pool-not-empty",
            Self::Conflict(ConflictKind::PoolClosed) => "rtdb.error/conflict-pool-closed",
            Self::Conflict(ConflictKind::GrantRootRotationStale) => "rtdb.error/conflict-grant-root-rotation-stale",
            Self::Conflict(ConflictKind::ShardLate) => "rtdb.error/conflict-shard-late",
            Self::Conflict(ConflictKind::HoldGated) => "rtdb/hold-gated",
            Self::Conflict(ConflictKind::FenceRebuildConflict) => "rtdb/fence-rebuild-conflict",
            Self::Conflict(ConflictKind::LayoutGenerationStale) => "rtdb.reaction/layout-generation-stale",
            Self::Conflict(ConflictKind::ReactionFiringNotPending) => "rtdb.error/conflict-reaction-firing-not-pending",
            Self::Conflict(ConflictKind::ReactionSourcesRetired) => "rtdb.reaction/sources-retired",
            Self::Conflict(ConflictKind::GlobalChanged) => "rtdb/global-changed",
            Self::Busy(BusyKind::Busy) => "rtdb.error/busy",
            Self::Busy(BusyKind::ResourceExhausted) => "rtdb.error/busy-resource-exhausted",
            Self::Busy(BusyKind::StagingExhausted) => "rtdb.error/busy-staging-exhausted",
            Self::Busy(BusyKind::BasisAhead) => "rtdb.error/busy-basis-ahead",
            Self::Busy(BusyKind::ErasurePending) => "rtdb.error/busy-erasure-pending",
            Self::Busy(BusyKind::ErasureBehind) => "rtdb.error/busy-erasure-behind",
            Self::Busy(BusyKind::EraseStagingHeld) => "rtdb.error/busy-erase-staging-held",
            Self::Busy(BusyKind::ErasureFenced) => "rtdb.error/busy-erasure-fenced",
            Self::Busy(BusyKind::EraseAdvanced) => "rtdb.error/busy-erase-advanced",
            Self::Busy(BusyKind::FlushPressure) => "rtdb.error/busy-flush-pressure",
            Self::Busy(BusyKind::LogFull) => "rtdb.error/busy-log-full",
            Self::Busy(BusyKind::NeedReads) => "rtdb.error/busy-need-reads",
            Self::Busy(BusyKind::UncertifiedCoverage) => "rtdb.error/busy-uncertified-coverage",
            Self::Busy(BusyKind::ParkUnsettled) => "rtdb.error/busy-park-unsettled",
            Self::Busy(BusyKind::Overloaded(dimension)) => dimension.code(),
            Self::Unavailable(UnavailableKind::Unavailable) => "rtdb.error/unavailable",
            Self::Unavailable(UnavailableKind::VectorUncalibrated) => "rtdb.error/unavailable-vector-uncalibrated",
            Self::Unavailable(UnavailableKind::Stopping) => "rtdb.error/unavailable-stopping",
            Self::Unavailable(UnavailableKind::PeerIo) => "rtdb.error/unavailable-peer-io",
            Self::Unavailable(UnavailableKind::TerminalUnsealed) => "rtdb.error/unavailable-terminal-unsealed",
            Self::Unavailable(UnavailableKind::ReadRestartsExhausted) => "rtdb.error/unavailable-read-restarts-exhausted",
            Self::Unavailable(UnavailableKind::KeyMissing) => "rtdb.error/unavailable-key-missing",
            Self::Unavailable(UnavailableKind::OutcomeUnknown) => "rtdb.error/unavailable-outcome-unknown",
            Self::Unavailable(UnavailableKind::LogUnavailable) => "rtdb.error/unavailable-log-unavailable",
            Self::Unavailable(UnavailableKind::SegmentExpired) => "rtdb.error/unavailable-segment-expired",
            Self::Interrupted(InterruptedKind::Cancelled) => "rtdb.error/interrupted-cancelled",
            Self::Interrupted(InterruptedKind::Withdrawn) => "rtdb.error/interrupted-withdrawn",
            Self::Interrupted(InterruptedKind::DeadlineExceeded) => "rtdb.error/interrupted-deadline-exceeded",
            Self::Interrupted(InterruptedKind::CompletionUnknown) => "rtdb.error/interrupted-completion-unknown",
            Self::Interrupted(InterruptedKind::Equivocated) => "rtdb.error/interrupted-equivocated",
            Self::Fault(FaultKind::Internal) => "rtdb.error/fault-internal",
            Self::Fault(FaultKind::CorruptObject) => "rtdb.error/fault-corrupt-object",
            Self::Fault(FaultKind::KeyLost) => "rtdb.error/fault-key-lost",
            Self::Fault(FaultKind::Regressed) => "rtdb.error/fault-regressed",
            Self::Fault(FaultKind::PlainCommitment) => "rtdb.error/fault-plain-commitment",
            Self::Fault(FaultKind::NonEraseRecord) => "rtdb.error/fault-non-erase-record",
            Self::Fault(FaultKind::DisposedMarkLost) => "rtdb.error/fault-disposed-mark-lost",
            Self::Fault(FaultKind::ErasureIncident) => "rtdb.error/fault-erasure-incident",
            Self::Route(route) => route.code(),
        }
    }

    /// The code an anomaly decoded from its kind alone holds: the kind's own name, bound to the kind.
    pub fn code(&self) -> Code {
        Code::new(self.name(), self.clone())
    }
}

/// An owner-declared error code bound to its `Kind` at declaration time.
/// A decoded anomaly's `Code` is its kind's own, [`Kind::code`]. A Busy refusal may also carry
/// the producer's name for display and forwarding through another protocol.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Code {
    pub name: &'static str,
    pub kind: Kind,
}

impl Code {
    pub const fn new(name: &'static str, kind: Kind) -> Self {
        Self { name, kind }
    }
}

impl fmt::Display for Code {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(self.name) }
}

impl Serialize for Diagnostics {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let carry_prior = !serializer.is_human_readable() || self.prior_use_unknown;
        let mut fields = serializer.serialize_struct("Diagnostics", 1 + usize::from(carry_prior))?;
        fields.serialize_field("retry_after", &self.retry_after)?;
        if carry_prior {
            fields.serialize_field("prior_use_unknown", &self.prior_use_unknown)?;
        }
        fields.end()
    }
}

impl Diagnostics {
    /// Heap bytes held by the diagnostic payload.
    pub fn retained_bytes(&self) -> usize {
        self.busy_code.as_ref().map_or(0, String::capacity)
    }
}

/// The public root named by a refused capability chain, and the fresh admitted version if known.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RejectedGrantRoot<'a> {
    pub id: &'a str,
    pub version: u64,
    pub current_version: Option<u64>,
    pub pool: Option<&'a str>,
}

/// An anomaly: its kind is the client contract, its code and message are diagnostic.
/// The kind supplies the default effect and retry action. A keyed refusal can also attest that prior use is unknown.
/// `code` is the declared code it was raised from, whose kind is `kind` (a route or overload code carries the route's
/// payload or the dimension in it). A decoded anomaly holds its kind's own code ([`Kind::code`]).
/// The declared Busy code can travel as a diagnostic without becoming a local `Code`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(into = "Carried", from = "Carried")]
pub struct Anomaly {
    pub kind: Kind,
    pub code: Code,
    pub message: Option<String>,
    pub context: BTreeMap<String, Value>,
    pub diagnostics: Diagnostics,
}

/// The serde carriage of an anomaly. `code` carries the producer's Busy diagnostic or the kind's own name.
#[derive(Serialize, Deserialize)]
struct Carried {
    kind: Kind,
    #[serde(default)]
    code: String,
    message: Option<String>,
    #[serde(with = "context")]
    context: BTreeMap<String, Value>,
    #[serde(default)]
    diagnostics: Diagnostics,
}

impl From<Anomaly> for Carried {
    fn from(anomaly: Anomaly) -> Self {
        Self { code: anomaly.busy_code().unwrap_or_else(|| anomaly.kind.name()).to_owned(),
            kind: anomaly.kind, message: anomaly.message, context: anomaly.context,
            diagnostics: anomaly.diagnostics }
    }
}

impl From<Carried> for Anomaly {
    fn from(carried: Carried) -> Self {
        Self { code: carried.kind.code(), kind: carried.kind, message: carried.message, context: carried.context,
            diagnostics: carried.diagnostics }.with_busy_code(carried.code)
    }
}

/// A JSON value decodes only from a self-describing format, so a binary
/// encoding carries each context value as its JSON text.
mod context {
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};
    use serde_json::Value;
    use std::collections::BTreeMap;

    pub fn serialize<S: Serializer>(context: &BTreeMap<String, Value>, serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() { return context.serialize(serializer); }
        serializer.collect_map(context.iter().map(|(key, value)| (key, value.to_string())))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<BTreeMap<String, Value>, D::Error> {
        if deserializer.is_human_readable() { return BTreeMap::deserialize(deserializer); }
        BTreeMap::<String, String>::deserialize(deserializer)?.into_iter()
            .map(|(key, text)| serde_json::from_str(&text).map(|value| (key, value)).map_err(D::Error::custom))
            .collect()
    }
}

impl Anomaly {
    pub fn publication_moved(cause: PublicationMoveCause, message: impl Into<String>) -> Self {
        Self::from_code(Kind::Conflict(ConflictKind::PublicationMoved { cause }).code(), message)
    }

    /// One typed construction point binding an owner-declared `Code` (and its fixed `Kind`) to a message.
    pub fn from_code(code: Code, message: impl Into<String>) -> Self {
        Self { kind: code.kind.clone(), code, message: Some(message.into()), context: BTreeMap::new(),
            diagnostics: Diagnostics::default() }
    }

    /// Constructs a routing refusal anomaly with its fixed code and payload-bearing `RouteRefusal`.
    pub fn route(route: RouteRefusal, message: impl Into<String>) -> Self {
        Self::from_code(Kind::Route(route).code(), message)
    }

    /// Constructs an overload refusal: its kind carries the dimension and its code is the dimension's code.
    pub fn overloaded(dimension: Overload, message: impl Into<String>) -> Self {
        Self::from_code(Kind::Busy(BusyKind::Overloaded(dimension)).code(), message)
    }

    /// The producer's name for a non-overload Busy refusal, including when forwarded by a peer.
    pub fn busy_code(&self) -> Option<&str> {
        match self.kind {
            Kind::Busy(BusyKind::Overloaded(_)) => None,
            Kind::Busy(_) => Some(self.diagnostics.busy_code.as_deref().unwrap_or(self.code.name)),
            _ => None,
        }
    }

    /// Retain the diagnostic code received with a Busy kind. It cannot change the kind or its policy.
    pub fn with_busy_code(mut self, code: String) -> Self {
        if self.busy_code().is_some() && code != self.code.name && !code.is_empty() && !code.contains('\0') {
            self.diagnostics.busy_code = Some(code);
        }
        self
    }

    pub fn diagnostic_code(&self) -> &str {
        self.busy_code().unwrap_or(self.code.name)
    }

    /// The fit or full result of an ordered constraint, without occupancy or domain details.
    pub fn capacity_exceeded() -> Self {
        Self::from_code(Kind::Conflict(ConflictKind::CapacityExceeded).code(), "Capacity exceeded")
    }

    pub fn invalid_entity_id(message: impl Into<String>) -> Self {
        Self::from_code(crate::errors::INVALID_ENTITY_ID, message)
    }

    pub fn ended() -> Self {
        Self::gone("The database has ended").with_context("cause", "ended".into())
    }

    /// The named database or database id no longer exists here; the caller re-resolves the name.
    pub fn gone(message: impl Into<String>) -> Self {
        Self::route(RouteRefusal::Gone, message)
    }

    /// The database left the addressed pool: `pool` holds it now, at route generation `generation`.
    pub fn moved(pool: impl Into<String>, generation: u64) -> Self {
        let pool = pool.into();
        let message = format!("The database moved to pool {pool} (route generation {generation})");
        Self::route(RouteRefusal::Moved { pool, generation }, message)
    }

    /// The write lands a row whose units include `unit`, which an erase at or before its position closed.
    pub fn erased(unit: Vec<u8>) -> Self {
        let hex: String = unit.iter().map(|byte| format!("{byte:02x}")).collect();
        let message = format!("The unit {hex} was erased; no write may land a row carrying it");
        Self::from_code(Code::new(ERASED_UNIT, Kind::Conflict(ConflictKind::Erased { unit })), message)
    }

    /// The unit an `Erased` refusal names.
    pub fn erased_unit(&self) -> Option<&[u8]> {
        match &self.kind {
            Kind::Conflict(ConflictKind::Erased { unit }) => Some(unit),
            _ => None,
        }
    }

    pub fn with_rejected_grant_root(mut self, root: RejectedGrantRoot<'_>) -> Self {
        self = self.with_context("root-id", root.id.into()).with_context("root-version", root.version.into());
        if let Some(version) = root.current_version {
            self = self.with_context("current-root-version", version.into());
        }
        if let Some(pool) = root.pool {
            self = self.with_context("root-pool", pool.into());
        }
        self
    }

    pub fn rejected_grant_root(&self) -> Option<RejectedGrantRoot<'_>> {
        if !matches!(self.kind, Kind::Forbidden(ForbiddenKind::PermissionDenied | ForbiddenKind::AuthenticationFailed)) {
            return None;
        }
        Some(RejectedGrantRoot {
            id: self.context.get("root-id")?.as_str()?,
            version: self.context.get("root-version")?.as_u64()?,
            current_version: self.context.get("current-root-version").and_then(Value::as_u64),
            pool: self.context.get("root-pool").and_then(Value::as_str),
        })
    }

    /// The omitted-distance bound a vector refusal requires, when the producer diagnosed one.
    pub fn expected_calibration_bound(&self) -> Option<f64> {
        if !self.admits_calibration_bound() { return None; }
        self.context.get("expected-calibration-bound")?.as_f64()
    }

    pub fn admits_calibration_bound(&self) -> bool {
        matches!(self.kind, Kind::Unavailable(UnavailableKind::VectorUncalibrated)
            | Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount)))
    }

    pub fn with_expected_calibration_bound(self, bound: f64) -> Self {
        match serde_json::Number::from_f64(bound) {
            Some(bound) => self.with_context("expected-calibration-bound", Value::Number(bound)),
            None => self,
        }
    }

    /// The pool and route generation of a `Moved` refusal.
    pub fn moved_to(&self) -> Option<(&str, u64)> {
        match &self.kind {
            Kind::Route(RouteRefusal::Moved { pool, generation }) => Some((pool, *generation)),
            _ => None,
        }
    }

    /// The database `database` is suspended under `writer_epoch`, fenced at `fence` (position and recorded time) once
    /// the suspension is decided.
    pub fn suspended(database: [u8; 16], writer_epoch: u64, fence: Option<(u64, Option<i64>)>) -> Self {
        let hex: String = database.iter().map(|byte| format!("{byte:02x}")).collect();
        let suspended = Self::from_code(
            Code::new(SUSPENDED, Kind::Conflict(ConflictKind::Suspended)),
            "The database is suspended until a resume",
        )
        .with_context("database", hex.into())
        .with_context("writer-epoch", writer_epoch.into());
        match fence {
            Some((position, time)) => suspended
                .with_context("fence-position", position.into())
                .with_context("fence-time", time.map_or(Value::Null, Value::from)),
            None => suspended,
        }
    }

    pub fn head_moved(
        database: [u8; 16], position: u64, time: Option<i64>, head_version: u64,
        held: Option<(u64, &[u8], &str, &str)>,
    ) -> Self {
        let hex: String = database.iter().map(|byte| format!("{byte:02x}")).collect();
        let moved = Self::from_code(
            Code::new(HEAD_MOVED, Kind::Conflict(ConflictKind::HeadMoved)),
            "The database head moved past the expected cut",
        )
        .with_context("database", hex.into())
        .with_context("head-position", position.into())
        .with_context("head-time", time.map_or(Value::Null, Value::from))
        .with_context("head-version", head_version.into());
        match held {
            Some((writer_epoch, retry_key, pool, cell)) => {
                let key_hex: String = retry_key.iter().map(|byte| format!("{byte:02x}")).collect();
                moved
                    .with_context("writer-epoch", writer_epoch.into())
                    .with_context("suspension-retry-key", key_hex.into())
                    .with_context("pool", pool.into())
                    .with_context("cell", cell.into())
            }
            None => moved,
        }
    }

    pub fn cut_undone(database: [u8; 16], marker: u64, cap: u64, cap_time: Option<i64>) -> Self {
        Self::undone_by(
            Code::new(CUT_UNDONE, Kind::Conflict(ConflictKind::CutUndone)),
            "The requested position was undone by an in-place restore", database, marker, cap, cap_time,
        )
    }

    /// A refusal of the `CutUndone` kind under its own `code` (SHARD-v2 R60 §3): what an in-place restore whose marker is
    /// `marker`, at the cut `cap` (time `cap_time`) of `database`, undid, with the context the typed `Undone` refusal names.
    pub fn undone_by(code: Code, message: impl Into<String>, database: [u8; 16], marker: u64, cap: u64, cap_time: Option<i64>) -> Self {
        debug_assert!(matches!(code.kind, Kind::Conflict(ConflictKind::CutUndone)), "an undone refusal is of the CutUndone kind");
        let hex: String = database.iter().map(|byte| format!("{byte:02x}")).collect();
        let cap_time = (cap > 0).then_some(cap_time).flatten();
        Self::from_code(code, message)
        .with_context("database", hex.into())
        .with_context("restored-marker", marker.into())
        .with_context("cap-position", cap.into())
        .with_context("cap-time", cap_time.map_or(Value::Null, Value::from))
    }

    pub fn is_gone(&self) -> bool {
        matches!(self.kind, Kind::Route(RouteRefusal::Gone))
    }

    /// This node does not hold the database the call names; another node may take the call.
    pub fn is_not_here(&self) -> bool {
        matches!(self.kind, Kind::Route(RouteRefusal::NotHere { .. }))
    }

    /// The overload dimension that refused this call, if it is an overload refusal.
    pub fn overload(&self) -> Option<Overload> {
        match self.kind {
            Kind::Busy(BusyKind::Overloaded(dimension)) => Some(dimension),
            _ => None,
        }
    }

    pub fn is_overloaded(&self) -> bool {
        self.overload().is_some()
    }

    pub fn with_context(mut self, key: impl Into<String>, value: Value) -> Self {
        self.context.insert(key.into(), value);
        self
    }

    /// Sets the diagnosed minimum delay floor for a `Retry::Later` retrier.
    pub fn with_retry_after(mut self, retry_after: Duration) -> Self {
        self.diagnostics.retry_after = Some(retry_after);
        self
    }

    pub fn is(&self, kind: &Kind) -> bool { &self.kind == kind }

    pub fn category(&self) -> AnomalyCategory {
        self.kind.category()
    }

    pub fn retry(&self) -> Retry {
        if self.prior_use_unknown() { Retry::ResolveFirst } else { self.kind.retry() }
    }

    pub fn prior_use_unknown(&self) -> bool {
        self.diagnostics.prior_use_unknown()
    }

    /// Preserves the refusal's reason and marks the outcome of the key indeterminate.
    pub fn with_prior_use_unknown(mut self) -> Self {
        self.diagnostics.mark_prior_use_unknown();
        self
    }

    pub fn retry_after(&self) -> Option<Duration> {
        self.diagnostics.retry_after
    }

    pub fn effect(&self) -> OutcomeEffect {
        if self.prior_use_unknown() { OutcomeEffect::MayHaveApplied } else { self.kind.effect() }
    }

    pub fn limit(&self) -> Option<LimitKind> {
        self.kind.limit()
    }

    pub fn is_caller_error(&self) -> bool {
        matches!(self.kind.category(), AnomalyCategory::Incorrect | AnomalyCategory::Unsupported
            | AnomalyCategory::NotFound | AnomalyCategory::Forbidden | AnomalyCategory::Conflict)
    }
}

impl fmt::Display for Anomaly {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.diagnostic_code())?;
        if let Some(message) = &self.message { write!(f, ": {message}")?; }
        Ok(())
    }
}

impl std::error::Error for Anomaly {}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_FAULT: Code = Code::new("test/error", Kind::Fault(FaultKind::Internal));
    const TEST_EXHAUSTED: Code = Code::new("test/exhausted", Kind::Busy(BusyKind::ResourceExhausted));
    const TEST_ROW_LIMIT: Code = Code::new("test/row-limit", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount)));
    const TEST_CORRUPT: Code = Code::new("test/corrupt", Kind::Fault(FaultKind::CorruptObject));

    /// The leaf each family's codes most often declare, so a test can tell a decision leaf from it.
    fn family_default(category: AnomalyCategory) -> Kind {
        match category {
            AnomalyCategory::Incorrect => Kind::Incorrect(IncorrectKind::Invalid),
            AnomalyCategory::Unsupported => Kind::Unsupported(UnsupportedKind::Unsupported),
            AnomalyCategory::NotFound => Kind::NotFound(NotFoundKind::NotFound),
            AnomalyCategory::Forbidden => Kind::Forbidden(ForbiddenKind::PermissionDenied),
            AnomalyCategory::Conflict => Kind::Conflict(ConflictKind::Conflict),
            AnomalyCategory::Busy => Kind::Busy(BusyKind::Busy),
            AnomalyCategory::Unavailable => Kind::Unavailable(UnavailableKind::Unavailable),
            AnomalyCategory::Interrupted => Kind::Interrupted(InterruptedKind::Cancelled),
            AnomalyCategory::Fault => Kind::Fault(FaultKind::Internal),
        }
    }

    #[test]
    fn constructors_preserve_present_empty_and_absent_messages() {
        assert_eq!(Anomaly::from_code(TEST_FAULT, "").message.as_deref(), Some(""));
        for message in [None, Some(String::new()), Some("detail".into())] {
            let error = Anomaly { message: message.clone(), ..Anomaly::from_code(TEST_FAULT, "") };
            assert_eq!(error.message, message);
            assert_eq!(error.clone(), error);
        }
        assert_ne!(Anomaly { message: None, ..Anomaly::from_code(TEST_FAULT, "") }, Anomaly::from_code(TEST_FAULT, ""));
    }

    #[test]
    fn positional_diagnostics_preserve_prior_use_and_the_following_field() {
        for unknown in [false, true] {
            let error = Anomaly::from_code(TEST_FAULT, "detail");
            let error = if unknown { error.with_prior_use_unknown() } else { error };
            let json = serde_json::to_value(&error).unwrap();
            assert_eq!(json["diagnostics"].get("prior_use_unknown"), unknown.then_some(&Value::Bool(true)));
            assert_eq!(serde_json::from_value::<Anomaly>(json).unwrap().prior_use_unknown(), unknown);
            let bytes = bincode::serialize(&(&error, 0x7f_u8)).unwrap();
            let (decoded, tail): (Anomaly, u8) = bincode::deserialize(&bytes).unwrap();
            assert_eq!(tail, 0x7f);
            assert_eq!(decoded.prior_use_unknown(), unknown);
            assert_eq!(decoded.retry(), error.retry());
            assert_eq!(decoded.effect(), error.effect());
        }
    }

    #[test]
    fn a_code_binds_its_kind_and_the_kind_alone_is_stored() {
        let exhausted = Anomaly::from_code(TEST_EXHAUSTED, "detail");
        assert!(exhausted.is(&Kind::Busy(BusyKind::ResourceExhausted)));
        assert_eq!(exhausted.category(), AnomalyCategory::Busy);
        assert_eq!(exhausted.limit(), Some(LimitKind::MemoryBudget));
        let json = serde_json::to_value(&exhausted).unwrap();
        assert_eq!(json["kind"], serde_json::json!({"busy": "resource-exhausted"}));
        for retired in ["category", "typed_kind"] {
            assert!(json.get(retired).is_none(), "{retired}");
        }
        assert!(json["diagnostics"].get("limit").is_none());
        assert!(json["diagnostics"].get("effect").is_none());
    }

    #[test]
    fn a_codes_kind_carries_its_category_limit_and_effect() {
        let limited = Anomaly::from_code(TEST_ROW_LIMIT, "detail");
        assert_eq!(limited.category(), AnomalyCategory::Incorrect);
        assert_eq!(limited.limit(), Some(LimitKind::RowCount));
        assert_eq!(limited.effect(), OutcomeEffect::NotApplied);
        let corrupt = Anomaly::from_code(TEST_CORRUPT, "detail");
        assert_eq!(corrupt.category(), AnomalyCategory::Fault);
        assert_eq!(corrupt.limit(), None);
        assert_eq!(corrupt.effect(), OutcomeEffect::MayHaveApplied);
    }

    #[test]
    fn hierarchical_kind_derives_category_retry_and_outcome_effect() {
        let cancelled = Anomaly::from_code(
            Code::new("rtdb.session/cancelled", Kind::Interrupted(InterruptedKind::Cancelled)),
            "cancelled",
        );
        assert_eq!(cancelled.category(), AnomalyCategory::Interrupted);
        assert_eq!(cancelled.retry(), Retry::Never);
        assert_eq!(cancelled.effect(), OutcomeEffect::NotApplied);

        let deadline = Anomaly::from_code(
            Code::new("rtdb.session/deadline-exceeded", Kind::Interrupted(InterruptedKind::DeadlineExceeded)),
            "budget exhausted before write decided",
        )
        .with_retry_after(Duration::from_millis(25));
        assert_eq!(deadline.category(), AnomalyCategory::Interrupted);
        assert_eq!(deadline.retry(), Retry::Later);
        assert_eq!(deadline.effect(), OutcomeEffect::NotApplied);
        assert_eq!(deadline.retry_after(), Some(Duration::from_millis(25)));
        assert!(!deadline.context.contains_key("retry_after_micros"));
        assert!(!deadline.context.contains_key("retry-after-millis"));

        let unknown = Anomaly::from_code(
            Code::new("rtdb.session/completion-unknown", Kind::Interrupted(InterruptedKind::CompletionUnknown)),
            "send fate unknown",
        );
        assert_eq!(unknown.category(), AnomalyCategory::Interrupted);
        assert_eq!(unknown.retry(), Retry::ResolveFirst);
        assert_eq!(unknown.effect(), OutcomeEffect::MayHaveApplied);

        let not_here = Anomaly::route(RouteRefusal::NotHere { redirect: Some("node-2".into()) }, "moved");
        assert_eq!(not_here.category(), AnomalyCategory::Unavailable);
        assert_eq!(not_here.retry(), Retry::Now);
        assert_eq!(not_here.effect(), OutcomeEffect::NotApplied);

        let gone = Anomaly::route(RouteRefusal::Gone, "gone");
        assert!(gone.is_gone());
        assert_eq!(gone.category(), AnomalyCategory::NotFound);
        assert_eq!(gone.retry(), Retry::Never);
        assert_eq!(gone.effect(), OutcomeEffect::NotApplied);

        let moved = Anomaly::moved("pool-b", 3);
        assert!(!moved.is_gone(), "a moved database is not gone");
        assert_eq!(moved.code, Kind::Route(RouteRefusal::Moved { pool: "pool-b".into(), generation: 3 }).code());
        assert_eq!(moved.code.name, MOVED);
        assert_eq!(moved.moved_to(), Some(("pool-b", 3)));
        assert_eq!(moved.category(), AnomalyCategory::NotFound);
        assert_eq!(moved.retry(), Retry::Now, "the named pool takes the request");
        assert_eq!(moved.effect(), OutcomeEffect::NotApplied);
        let json = serde_json::to_value(&moved.kind).unwrap();
        assert_eq!(serde_json::from_value::<Kind>(json).unwrap(), moved.kind);
    }

    #[test]
    fn an_erased_refusal_names_its_unit_in_its_kind_and_is_never_retried() {
        let erased = Anomaly::erased(b"subject".to_vec());
        assert_eq!(erased.code.name, ERASED_UNIT);
        assert_eq!(erased.erased_unit(), Some(&b"subject"[..]));
        assert_eq!((erased.category(), erased.retry(), erased.effect()), (AnomalyCategory::Conflict, Retry::Never, OutcomeEffect::NotApplied));
        assert!(erased.is_caller_error(), "a decision records an erased refusal as the request's refused outcome");
        assert_eq!(Anomaly::erased(b"other".to_vec()).erased_unit(), Some(&b"other"[..]));
        assert_eq!(Anomaly::gone("ended").erased_unit(), None);
        let json = serde_json::to_value(&erased.kind).unwrap();
        assert_eq!(serde_json::from_value::<Kind>(json).unwrap(), erased.kind);
    }

    #[test]
    fn decision_leaves_keep_their_family_category_and_take_no_automatic_retry() {
        let leaves = [
            Kind::Incorrect(IncorrectKind::InvalidPredicate),
            Kind::Incorrect(IncorrectKind::PinConflict),
            Kind::Incorrect(IncorrectKind::OutOfWindow),
            Kind::Incorrect(IncorrectKind::StaleWorkBoundLowered),
            Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowDeadlines)),
            Kind::NotFound(NotFoundKind::KeyExpired),
            Kind::NotFound(NotFoundKind::CutRetired),
            Kind::NotFound(NotFoundKind::NotRetained),
            Kind::NotFound(NotFoundKind::CutUnsealable),
            Kind::NotFound(NotFoundKind::IncompleteHistory),
            Kind::Forbidden(ForbiddenKind::OutOfScope),
            Kind::Forbidden(ForbiddenKind::LedgerClass),
            Kind::Forbidden(ForbiddenKind::NotOwner),
            Kind::Forbidden(ForbiddenKind::ConstraintAboveWriter),
            Kind::Conflict(ConflictKind::WriterEpochStale),
            Kind::Conflict(ConflictKind::Quarantined),
            Kind::Conflict(ConflictKind::NameTaken),
            Kind::Conflict(ConflictKind::ForkNeverAdmitted),
            Kind::Conflict(ConflictKind::ForkAttachSelected),
            Kind::Conflict(ConflictKind::ForkDiscardSelected),
            Kind::Conflict(ConflictKind::ForkIdSpent),
            Kind::Conflict(ConflictKind::RestoreGivenUp),
            Kind::Unsupported(UnsupportedKind::BehindSchema),
        ];
        for leaf in leaves {
            assert_eq!(leaf.retry(), Retry::Never, "{leaf:?}");
            assert_eq!(leaf.effect(), OutcomeEffect::NotApplied, "{leaf:?}");
            assert_ne!(leaf, family_default(leaf.category()), "{leaf:?} is a leaf, not its family's default");
            let json = serde_json::to_value(&leaf).unwrap();
            assert_eq!(serde_json::from_value::<Kind>(json).unwrap(), leaf);
        }
        assert_eq!(Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowDeadlines)).limit(), Some(LimitKind::RowDeadlines));
        for leaf in [FaultKind::KeyLost, FaultKind::Regressed] {
            let fault = Kind::Fault(leaf);
            assert_eq!((fault.category(), fault.retry(), fault.effect()), (AnomalyCategory::Fault, Retry::Never, OutcomeEffect::MayHaveApplied));
        }
        let missing = Kind::Unavailable(UnavailableKind::KeyMissing);
        assert_eq!((missing.retry(), missing.effect()), (Retry::Never, OutcomeEffect::MayHaveApplied));
        for (leaf, was) in [
            (Kind::Unavailable(UnavailableKind::OutcomeUnknown), Kind::Unavailable(UnavailableKind::Unavailable)),
            (Kind::Incorrect(IncorrectKind::NotDisposed), Kind::Incorrect(IncorrectKind::Invalid)),
            (Kind::Incorrect(IncorrectKind::NotEnded), Kind::Incorrect(IncorrectKind::Invalid)),
            (Kind::NotFound(NotFoundKind::NoHead), Kind::NotFound(NotFoundKind::NotFound)),
            (Kind::Conflict(ConflictKind::ReadFenceAdvanced), Kind::Conflict(ConflictKind::Conflict)),
            (Kind::Conflict(ConflictKind::LedgerOvertaken), Kind::Conflict(ConflictKind::Conflict)),
            (Kind::Conflict(ConflictKind::ClockRefused), Kind::Conflict(ConflictKind::Conflict)),
            (Kind::Conflict(ConflictKind::SuccessorMoved), Kind::Conflict(ConflictKind::Conflict)),
            (Kind::Conflict(ConflictKind::LossRefuted), Kind::Conflict(ConflictKind::Conflict)),
            (Kind::Conflict(ConflictKind::StandingState), Kind::Conflict(ConflictKind::Conflict)),
            (Kind::Conflict(ConflictKind::Erased { unit: b"u".to_vec() }), Kind::Conflict(ConflictKind::Conflict)),
            (Kind::Conflict(ConflictKind::Expired), Kind::Conflict(ConflictKind::Conflict)),
            (Kind::Conflict(ConflictKind::RowAbsent), Kind::Conflict(ConflictKind::Conflict)),
            (Kind::Conflict(ConflictKind::CapacityExceeded), Kind::Conflict(ConflictKind::Conflict)),
            (Kind::Conflict(ConflictKind::ShardLate), Kind::Conflict(ConflictKind::Conflict)),
            (Kind::Forbidden(ForbiddenKind::NotOwner), Kind::Forbidden(ForbiddenKind::PermissionDenied)),
            (Kind::Forbidden(ForbiddenKind::NoStableActor), Kind::Forbidden(ForbiddenKind::PermissionDenied)),
            (Kind::Forbidden(ForbiddenKind::ConfigurationDrift), Kind::Forbidden(ForbiddenKind::PermissionDenied)),
            (Kind::Busy(BusyKind::FlushPressure), Kind::Busy(BusyKind::Busy)),
            (Kind::Busy(BusyKind::LogFull), Kind::Busy(BusyKind::Busy)),
            (Kind::Busy(BusyKind::NeedReads), Kind::Busy(BusyKind::Busy)),
            (Kind::Busy(BusyKind::UncertifiedCoverage), Kind::Busy(BusyKind::Busy)),
            (Kind::Busy(BusyKind::ParkUnsettled), Kind::Busy(BusyKind::Busy)),
            (Kind::Unavailable(UnavailableKind::LogUnavailable), Kind::Unavailable(UnavailableKind::Unavailable)),
            (Kind::Unavailable(UnavailableKind::SegmentExpired), Kind::Unavailable(UnavailableKind::Unavailable)),
            (Kind::Fault(FaultKind::PlainCommitment), Kind::Fault(FaultKind::Internal)),
            (Kind::Fault(FaultKind::NonEraseRecord), Kind::Fault(FaultKind::Internal)),
            (Kind::Fault(FaultKind::DisposedMarkLost), Kind::Fault(FaultKind::Internal)),
            (Kind::Fault(FaultKind::ErasureIncident), Kind::Fault(FaultKind::Internal)),
        ] {
            assert_eq!((leaf.category(), leaf.retry(), leaf.effect()), (was.category(), was.retry(), was.effect()), "{leaf:?}");
            assert_ne!(leaf, was, "{leaf:?} is a leaf, not its family's default");
            let json = serde_json::to_value(&leaf).unwrap();
            assert_eq!(serde_json::from_value::<Kind>(json).unwrap(), leaf);
        }
        let fenced = Kind::Conflict(ConflictKind::Fenced);
        assert_eq!((fenced.retry(), fenced.effect()), (Retry::Now, OutcomeEffect::NotApplied), "the current writer takes a fenced request");
        let equivocated = Kind::Interrupted(InterruptedKind::Equivocated);
        assert_eq!((equivocated.category(), equivocated.retry(), equivocated.effect()),
            (AnomalyCategory::Interrupted, Retry::Never, OutcomeEffect::MayHaveApplied),
            "an equivocation incident never retries and never claims its batch absent");
        let json = serde_json::to_value(&equivocated).unwrap();
        assert_eq!(serde_json::from_value::<Kind>(json).unwrap(), equivocated);
    }

    #[test]
    fn overload_and_gone_predicates_read_the_kind() {
        let overloaded = Anomaly::overloaded(Overload::UnpublishedBytes, "full");
        assert_eq!((overloaded.overload(), overloaded.code.name), (Some(Overload::UnpublishedBytes), "rtdb/overloaded-unpublished-bytes"));
        assert_eq!(overloaded.retry(), Retry::Now);
        let advanced = Kind::Busy(BusyKind::EraseAdvanced);
        assert_eq!((advanced.retry(), advanced.effect()), (Retry::Now, OutcomeEffect::NotApplied), "the next attempt has less to do");
        assert_eq!(Kind::Busy(BusyKind::ErasureFenced).retry(), Retry::Later, "a fence says nothing about progress");
        assert!(!Anomaly::from_code(Code::new("rtdb/overloaded-unpublished-bytes", Kind::Busy(BusyKind::Busy)), "").is_overloaded());
        let gone = Anomaly::gone("ended");
        assert!(gone.is_gone());
        assert_eq!(gone.code, Kind::Route(RouteRefusal::Gone).code());
        assert_eq!(gone.code.name, GONE);
        let not_held = Anomaly::from_code(Code::new(NOT_HELD, Kind::Route(RouteRefusal::NotHere { redirect: None })), "moved on");
        assert!(not_held.is_not_here() && !not_held.is_gone());
        assert_eq!(not_held.retry(), Retry::Now);
        assert!(!Anomaly::from_code(Code::new(NOT_HELD, Kind::Unavailable(UnavailableKind::Unavailable)), "").is_not_here(), "the code text names no route");
        assert!(!Anomaly::from_code(Code::new(GONE, Kind::NotFound(NotFoundKind::NotFound)), "").is_gone(), "the code text names no route");
    }

    #[test]
    fn display_omits_the_separator_only_for_absent_messages() {
        assert_eq!(Anomaly { message: None, ..Anomaly::from_code(TEST_FAULT, "") }.to_string(), "test/error");
        assert_eq!(Anomaly::from_code(TEST_FAULT, "").to_string(), "test/error: ");
        assert_eq!(Anomaly::from_code(TEST_FAULT, "detail").to_string(), "test/error: detail");
    }

    #[test]
    fn a_raised_anomaly_holds_its_declared_code_and_that_codes_kind() {
        let raised = Anomaly::from_code(TEST_EXHAUSTED, "detail");
        assert_eq!(raised.code, TEST_EXHAUSTED);
        assert_eq!(raised.kind, TEST_EXHAUSTED.kind);
        let not_here = Anomaly::route(RouteRefusal::NotHere { redirect: Some("node-2".into()) }, "elsewhere");
        assert_eq!((not_here.code.name, &not_here.code.kind), (NOT_HELD, &not_here.kind));
    }

    #[test]
    fn a_decoded_anomaly_keeps_the_busy_diagnostic_without_changing_its_local_code() {
        let raised = Anomaly::from_code(TEST_EXHAUSTED, "detail")
            .with_context("table", "docs".into())
            .with_retry_after(Duration::from_millis(5));
        let json = serde_json::to_value(&raised).unwrap();
        assert_eq!(json["code"], TEST_EXHAUSTED.name);
        let decoded = serde_json::from_value::<Anomaly>(json).unwrap();
        assert_eq!(decoded.kind, raised.kind);
        assert_eq!((decoded.message.as_deref(), decoded.context.get("table")), (Some("detail"), Some(&Value::from("docs"))));
        assert_eq!(decoded.retry_after(), Some(Duration::from_millis(5)));
        assert_eq!(decoded.code, Kind::Busy(BusyKind::ResourceExhausted).code());
        assert_eq!(decoded.code.name, "rtdb.error/busy-resource-exhausted");
        assert_eq!(decoded.busy_code(), Some(TEST_EXHAUSTED.name));
        assert_eq!(serde_json::to_value(&decoded).unwrap(), serde_json::to_value(&raised).unwrap());
        let recorded = serde_json::json!({"kind": Kind::Fault(FaultKind::Internal), "code": "rtdb.any/recorded-code", "message": "older record", "context": {}});
        assert_eq!(serde_json::from_value::<Anomaly>(recorded).unwrap().code, Kind::Fault(FaultKind::Internal).code(),
            "a non-Busy kind holds only its own code");
        let absent = Anomaly { message: None, ..Anomaly::from_code(TEST_FAULT, "") };
        assert_eq!(serde_json::from_str::<Anomaly>(&serde_json::to_string(&absent).unwrap()).unwrap().message, None);
    }

    #[test]
    fn every_kind_names_one_code_of_its_own() {
        let mut kinds = vec![
            Kind::Route(RouteRefusal::Gone),
            Kind::Route(RouteRefusal::Moved { pool: "p".into(), generation: 1 }),
            Kind::Route(RouteRefusal::NotHere { redirect: None }),
            Kind::Route(RouteRefusal::WriterClosing),
            Kind::Route(RouteRefusal::NoWriter),
            Kind::Unsupported(UnsupportedKind::Unsupported),
            Kind::Unsupported(UnsupportedKind::BehindSchema),
        ];
        for limit in [LimitKind::MemoryBudget, LimitKind::Configuration, LimitKind::Program, LimitKind::MessageSize,
            LimitKind::RequestSize, LimitKind::QuerySpill, LimitKind::BatchSize, LimitKind::KeySize, LimitKind::RowCount,
            LimitKind::RecordSize, LimitKind::RowDeadlines, LimitKind::PinRead, LimitKind::PinDurable, LimitKind::PinSystem, LimitKind::PinAccount] {
            kinds.push(Kind::Incorrect(IncorrectKind::LimitExceeded(limit)));
        }
        for dimension in [Overload::AwakeState, Overload::WakesInFlight, Overload::Forks, Overload::Connections,
            Overload::ShareStreams, Overload::ShareBytes, Overload::UnpublishedBytes, Overload::CompactionBacklog,
            Overload::IoLane, Overload::Erase, Overload::Pins, Overload::WatchSessionBytes, Overload::ChangeFeedBytes] {
            kinds.push(Kind::Busy(BusyKind::Overloaded(dimension)));
        }
        kinds.extend([
            Kind::Incorrect(IncorrectKind::Invalid), Kind::Conflict(ConflictKind::Conflict), Kind::Conflict(ConflictKind::Fenced),
            Kind::NotFound(NotFoundKind::NotFound), Kind::Busy(BusyKind::Busy), Kind::Unavailable(UnavailableKind::Unavailable),
            Kind::Interrupted(InterruptedKind::CompletionUnknown), Kind::Fault(FaultKind::Internal),
            Kind::Forbidden(ForbiddenKind::PermissionDenied),
        ]);
        let mut names = std::collections::BTreeSet::new();
        for kind in kinds {
            let code = kind.code();
            assert_eq!(code.kind, kind);
            assert!(names.insert(code.name), "{} names one kind", code.name);
        }
        assert_eq!(Kind::Conflict(ConflictKind::Fenced).name(), "rtdb.error/conflict-fenced");
        assert_eq!(Kind::Conflict(ConflictKind::Conflict).name(), "rtdb.error/conflict");
        assert_eq!(Kind::Busy(BusyKind::Overloaded(Overload::Pins)).name(), "rtdb/overloaded-pins");
        assert_eq!(Kind::Route(RouteRefusal::NotHere { redirect: Some("n".into()) }).name(), NOT_HELD);
    }
}
