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
    /// A reduction exceeds its stored value byte limit or a write exceeds the retained series metadata budget.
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
    NumericValueOutOfRange,
    LimitExceeded(LimitKind),
    /// The work to resolve a row window exceeds one read's storage allowance.
    RowPageUnbounded,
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
    /// The database an act names has ended or was destroyed, or the name binds none, as its own record says.
    Database,
    /// A retry key was answered once, but its receipt is no longer retained: the request is not run again.
    KeyExpired,
    /// The position, basis, root or cursor a read names is not retained here. The database itself may well be served.
    NotRetained,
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
    RankedContinuationStale,
    ReadExpired,
    PublicationMoved { cause: PublicationMoveCause },
    PublicationAbandoned { position: u64, released_bytes: u64 },
    StagedErased { position: u64, released_bytes: Option<u64> },
    StagedRestored { position: u64, cap: u64, released_bytes: u64 },
    RetryUnverifiable { position: u64 },
    /// The key's original birth ended in a declared loss, and the history that survived holds no receipt for it. The
    /// write may have applied in the part that was lost.
    RetryHistoryLost,
    /// The request names another receipt anchor than the key's. Nothing was looked up or decided at the anchor it names,
    /// and the write may have applied at the key's own.
    RetryAnotherPlace,
    CutUndone,
    /// A newer writer epoch fenced the writer binding the call or append was made under: the current writer may take it.
    Fenced,
    /// An earlier attempt of this caller reserved its birth in a pool that the grant it shows now does not cover. The birth
    /// may stand. The caller repeats the request with a grant that covers the pool of that attempt.
    BirthPoolUncovered,
    /// The write lands a row whose units include `unit`, which an erase at or before the write's position closed: an
    /// erased unit is never written again.
    Erased { unit: Vec<u8> },
    /// The operation needs an erase ledger entry that has retired. Re-plan at a current basis.
    EraseRetired,
    /// A reservation exceeded the holder-label or database tier stock.
    ReservationStockExhausted(ReservationStockExhaustion),
    IncarnationChanged,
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
    VectorUncalibrated,
    /// A unit's key is not held yet: the reader decides whether an erase explains the absence.
    KeyMissing,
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
    /// The writer cannot record a decision, before any append: its own check refuses the record, or an erase reads more than one
    /// may. Nothing of it applied, and the request is not at fault: the incident is raised.
    UnrecordableDecision,
}

/// A route refusal carries only Foundation routing values.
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
        *self == Kind::Busy(BusyKind::Busy) ==> out is Later,
        *self == Kind::Conflict(ConflictKind::Conflict) ==> out is Never,
        *self == Kind::Unavailable(UnavailableKind::Unavailable) ==> out is Later,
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
                | ConflictKind::RankedContinuationStale
                | ConflictKind::RetryHistoryLost
                | ConflictKind::PublicationMoved { .. }
                | ConflictKind::PublicationAbandoned { .. }
                | ConflictKind::StagedErased { .. }
                | ConflictKind::StagedRestored { .. }
                | ConflictKind::CutUndone
                | ConflictKind::BirthPoolUncovered
                | ConflictKind::Erased { .. }
                | ConflictKind::EraseRetired
                | ConflictKind::ReservationStockExhausted(_)
                | ConflictKind::IncarnationChanged,
            ) => Retry::Never,
            Self::Busy(BusyKind::Overloaded(_)) => Retry::Now,
            Self::Busy(BusyKind::Busy | BusyKind::ResourceExhausted) => Retry::Later,
            // A positive absence is final for this key. It cannot settle an earlier write.
            Self::Unavailable(UnavailableKind::KeyMissing) => Retry::Never,
            // A node keeps its replication policy.
            Self::Unavailable(UnavailableKind::ReplicationDiffers) => Retry::Never,
            Self::Unavailable(UnavailableKind::Stopping | UnavailableKind::PeerIo | UnavailableKind::TerminalUnsealed) => {
                Retry::Now
            }
            Self::Unavailable(UnavailableKind::Unavailable | UnavailableKind::VectorUncalibrated) => Retry::Later,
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
                | ConflictKind::RankedContinuationStale
                | ConflictKind::ReadExpired
                | ConflictKind::PublicationMoved { .. }
                | ConflictKind::PublicationAbandoned { .. }
                | ConflictKind::StagedErased { .. }
                | ConflictKind::StagedRestored { .. }
                | ConflictKind::CutUndone
                | ConflictKind::Fenced
                | ConflictKind::Erased { .. }
                | ConflictKind::EraseRetired
                | ConflictKind::ReservationStockExhausted(_)
                | ConflictKind::IncarnationChanged,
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
                | UnavailableKind::KeyMissing
                | UnavailableKind::ReplicationDiffers,
            ) => OutcomeEffect::MayHaveApplied,
            // Only a read is ranked by a vector index.
            Self::Unavailable(UnavailableKind::VectorUncalibrated) => OutcomeEffect::NotApplied,
            Self::Fault(FaultKind::Internal) => OutcomeEffect::MayHaveApplied,
            Self::Fault(FaultKind::UnrecordableDecision) => OutcomeEffect::NotApplied,
            Self::Busy(BusyKind::Busy | BusyKind::Overloaded(_) | BusyKind::ResourceExhausted)
            | Self::Route(_)
            | Self::NotFound(_)
            | Self::Forbidden(_)
            | Self::Unsupported(_)
            | Self::Incorrect(_) => OutcomeEffect::NotApplied,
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
