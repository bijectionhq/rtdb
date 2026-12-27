use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, fmt, time::Duration};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod code;
pub use code::Code;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod diagnostics;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod carriage_step;
pub use diagnostics::Diagnostics;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod kind;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key;
pub use key::Key;
mod after_apply;
pub use after_apply::{AfterApply, MayStand, behind_what_stands};
mod write_end;
pub use write_end::WriteEnd;
mod facts;
mod pool_need;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reading;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod same_kind;
use same_kind::same_kind;
#[cfg(verus_keep_ghost)]
use same_kind::{a_clone_is_of_one_kind, one_kind};
use facts::ROOT_VERSION;
pub use facts::{CurrentLineage, HeldScope, HeldSuspension, MovedHead, UndoneBy};
pub use pool_need::{PoolNeed, PoolWork};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cure;
mod remedy;
pub use cure::{Remedy, Repeat};
mod storage;
pub use storage::{Failure, OutcomeClass, StorageRefusal};
pub use kind::{
    AnomalyCategory, BusyKind, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind,
    LimitKind, NotFoundKind, Overload, PublicationMoveCause, ReservationStock, ReservationStockExhaustion,
    RouteRefusal, UnavailableKind, UnsupportedKind,
};
pub use crate::outcome::{OutcomeEffect, Retry};
use crate::{ending::{Stop, StopReason, WriteState}, outcome::Fate};

pub type Result<T> = std::result::Result<T, Anomaly>;

/// The code of the refusal that says the named database or database id no longer exists here: the caller
/// re-resolves the name (Logkeeper endgame SPEC §9.2 `Gone`).
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const GONE: &str = "rtdb/gone";

/// The code of the refusal that says the database left the addressed pool: the typed `Moved` payload names the pool
/// that holds it now and RTDB's route generation for that placement (round 28 G3). The caller re-pins and retries.
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const MOVED: &str = "rtdb/moved";

/// A valid read exceeded its row storage allowance.
#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const ROW_PAGE_UNBOUNDED: &str = "rtdb.read/row-page-unbounded";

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
#[cfg_attr(verus_keep_ghost, verus_spec)]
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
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

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Kind {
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
            Self::Incorrect(IncorrectKind::RowPageUnbounded) => ROW_PAGE_UNBOUNDED,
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
            Self::Incorrect(IncorrectKind::LimitExceeded(LimitKind::SeriesBytes)) => "rtdb.error/incorrect-limit-exceeded-series-bytes",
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
            Self::Forbidden(ForbiddenKind::IdTaken) => "rtdb.error/forbidden-id-taken",
            Self::Forbidden(ForbiddenKind::ImmutableLineage) => "rtdb.error/forbidden-immutable-lineage",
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
            Self::Busy(BusyKind::NoBirthPool) => "rtdb.error/busy-no-birth-pool",
            Self::Forbidden(ForbiddenKind::FenceEnrolledCellMove) => "rtdb/fence-enrolled-cell-move",
            Self::Forbidden(ForbiddenKind::ReactionAuthorityRevoked) => "rtdb.error/forbidden-reaction-authority-revoked",
            Self::Forbidden(ForbiddenKind::NoStableActor) => "rtdb.auth/no-stable-actor",
            Self::Forbidden(ForbiddenKind::ConfigurationDrift) => "rtdb.authz/configuration-drift",
            Self::Conflict(ConflictKind::WriterEpochStale) => "rtdb.error/conflict-writer-epoch-stale",
            Self::Conflict(ConflictKind::Quarantined) => "rtdb.error/conflict-quarantined",
            Self::Conflict(ConflictKind::NameTaken) => "rtdb.error/conflict-name-taken",
            Self::Conflict(ConflictKind::ForkReservationMissing) => "rtdb.error/conflict-fork-reservation-missing",
            Self::Conflict(ConflictKind::ForkAttachSelected) => "rtdb.error/conflict-fork-attach-selected",
            Self::Conflict(ConflictKind::ForkDiscardSelected) => "rtdb.error/conflict-fork-discard-selected",
            Self::Conflict(ConflictKind::ForkIdSpent) => "rtdb.error/conflict-fork-id-spent",
            Self::Conflict(ConflictKind::BirthEndedUnborn) => "rtdb.error/conflict-birth-ended-unborn",
            Self::Conflict(ConflictKind::BirthPoolUncovered) => "rtdb.error/conflict-birth-pool-uncovered",
            Self::Conflict(ConflictKind::RestoreGivenUp) => "rtdb.error/conflict-restore-given-up",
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
            Self::Unavailable(UnavailableKind::ReplicationDiffers) => "rtdb.error/unavailable-replication-differs",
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
            Self::Fault(FaultKind::UnrecordableDecision) => "rtdb.error/fault-unrecordable-decision",
            Self::Route(route) => route.code(),
        }
    }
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
        let carry_prior = carriage_step::carries_doubt(serializer.is_human_readable(), self.prior_use_unknown);
        let mut fields = serializer.serialize_struct("Diagnostics", carriage_step::diagnostic_fields(carry_prior))?;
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
        carriage_step::name_bytes(self.busy_code.as_ref().map(String::capacity))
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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify(external_derive(Clone), external_derive(Serialize), external_derive(Deserialize)))]
pub struct Anomaly {
    pub kind: Kind,
    pub code: Code,
    pub message: Option<String>,
    pub context: BTreeMap<String, Value>,
    pub diagnostics: Diagnostics,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Anomaly {
    /// It says what `code` says: the code, its kind, and nothing that a caller would have to resolve. The words of the
    /// message are for people, and nothing is claimed of them.
    pub open spec fn raised_by(self, code: Code) -> bool {
        &&& self.refuses_with(code)
        &&& self.context@ == Map::<String, Value>::empty()
    }

    /// As [`Self::raised_by`], whatever its context holds.
    pub open spec fn refuses_with(self, code: Code) -> bool {
        &&& self.code == code
        &&& one_kind(code.kind, self.kind)
        &&& self.waits_for_nothing()
        &&& self.without_doubt()
    }

    /// It names no time after which to try again.
    pub closed spec fn waits_for_nothing(self) -> bool { self.diagnostics.retry_after is None }

    /// Somebody doubts an earlier use of the key.
    pub closed spec fn is_doubted(self) -> bool { self.diagnostics.prior_use_unknown }

    /// Its reader has to take the attempt, or an earlier one under the key, for one that may have applied.
    pub closed spec fn leaves_open(self) -> bool { self.diagnostics.prior_use_unknown || self.kind.may_have_applied() }

    /// Nobody doubts an earlier use of the key, and no other producer named the refusal.
    pub closed spec fn without_doubt(self) -> bool {
        !self.diagnostics.prior_use_unknown && self.diagnostics.busy_code is None
    }
}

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
        Self { code: anomaly.name_told(anomaly.kind.name()).to_owned(),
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
        if !super::carriage_step::context_as_text(serializer.is_human_readable()) { return context.serialize(serializer); }
        serializer.collect_map(context.iter().map(|(key, value)| (key, value.to_string())))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<BTreeMap<String, Value>, D::Error> {
        if !super::carriage_step::context_as_text(deserializer.is_human_readable()) { return BTreeMap::deserialize(deserializer); }
        BTreeMap::<String, String>::deserialize(deserializer)?.into_iter()
            .map(|(key, text)| serde_json::from_str(&text).map(|value| (key, value)).map_err(D::Error::custom))
            .collect()
    }
}

/// A text, borrowed or owned: what a refusal says, or a name. Only strings have it, so no conversion with a decision of its
/// own runs between a caller and the text it gives.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Wording {
    fn worded(self) -> String;
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Wording for String {
    fn worded(self) -> String { self }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Wording for &String {
    fn worded(self) -> String { self.clone() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Wording for &str {
    fn worded(self) -> String { self.to_owned() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Anomaly {
    /// One typed construction point binding an owner-declared `Code` (and its fixed `Kind`) to a message.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(code), out.message is Some))]
    pub fn from_code(code: Code, message: impl Wording) -> Self {
        let kind = code.kind.clone();
        #[cfg(verus_keep_ghost)]
        proof! { a_clone_is_of_one_kind(code.kind, kind); }
        Self { kind, code, message: Some(message.worded()), context: BTreeMap::new(),
            diagnostics: Diagnostics { retry_after: None, prior_use_unknown: false, busy_code: None } }
    }

    /// A fact beside the message. It changes nothing of what is refused.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.kind == self.kind, out.code == self.code, out.message == self.message,
        out.waits_for_nothing() == self.waits_for_nothing(), out.without_doubt() == self.without_doubt(),
    ))]
    pub fn with_context(mut self, key: impl Wording, value: Value) -> Self {
        self.context.insert(key.worded(), value);
        self
    }
}

impl Anomaly {
    pub fn publication_moved(cause: PublicationMoveCause, message: impl Wording) -> Self {
        Self::from_code(Kind::Conflict(ConflictKind::PublicationMoved { cause }).code(), message)
    }

    /// Constructs a routing refusal anomaly with its fixed code and payload-bearing `RouteRefusal`.
    pub fn route(route: RouteRefusal, message: impl Wording) -> Self {
        Self::from_code(Kind::Route(route).code(), message)
    }

    /// Constructs an overload refusal: its kind carries the dimension and its code is the dimension's code.
    pub fn overloaded(dimension: Overload, message: impl Wording) -> Self {
        Self::from_code(Kind::Busy(BusyKind::Overloaded(dimension)).code(), message)
    }

    /// The producer's name for a non-overload Busy refusal, including when forwarded by a peer.
    pub fn busy_code(&self) -> Option<&str> {
        self.kind.busy_name(self.diagnostics.busy_code.as_deref(), self.code.name)
    }

    /// Retain the diagnostic code received with a Busy kind. It cannot change the kind or its policy.
    pub fn with_busy_code(mut self, code: String) -> Self {
        let held = std::mem::take(&mut self.diagnostics.busy_code);
        self.diagnostics.busy_code = self.kind.kept_name(self.code.name, held, code);
        self
    }

    pub fn diagnostic_code(&self) -> &str { self.name_told(self.code.name) }

    /// The producer's name for a Busy refusal, and `otherwise` for any other.
    fn name_told<'a>(&'a self, otherwise: &'a str) -> &'a str {
        self.kind.told_name(self.diagnostics.busy_code.as_deref(), self.code.name, otherwise)
    }

    /// The fit or full result of an ordered constraint, without occupancy or domain details.
    pub fn capacity_exceeded() -> Self {
        Self::from_code(Kind::Conflict(ConflictKind::CapacityExceeded).code(), "Capacity exceeded")
    }

    pub fn invalid_entity_id(message: impl Wording) -> Self {
        Self::from_code(crate::errors::INVALID_ENTITY_ID, message)
    }

    pub fn ended() -> Self {
        Self::gone("The database has ended").with_context("cause", "ended".into())
    }

    /// The named database or database id no longer exists here; the caller re-resolves the name.
    pub fn gone(message: impl Wording) -> Self {
        Self::route(RouteRefusal::Gone, message)
    }

    /// The database left the addressed pool: `pool` holds it now, at route generation `generation`.
    pub fn moved(pool: impl Wording, generation: u64) -> Self {
        let pool = pool.worded();
        let message = format!("The database moved to pool {pool} (route generation {generation})");
        Self::route(RouteRefusal::Moved { pool, generation }, message)
    }

    /// The write lands a row whose units include `unit`, which an erase at or before its position closed.
    pub fn erased(unit: Vec<u8>) -> Self {
        let hex = crate::ordered_hex::hex_bytes(&unit);
        let message = format!("The unit {hex} was erased; no write may land a row carrying it");
        Self::from_code(Code::new(ERASED_UNIT, Kind::Conflict(ConflictKind::Erased { unit })), message)
    }

    /// The unit an `Erased` refusal names.
    pub fn erased_unit(&self) -> Option<&[u8]> { self.kind.erased_unit() }

    pub fn with_rejected_grant_root(self, root: RejectedGrantRoot<'_>) -> Self {
        self.with_context("root-id", root.id.into()).with_context("root-version", root.version.into())
            .with_known(ROOT_VERSION, root.current_version.map(|version| version.into()))
            .with_known("root-pool", root.pool.map(|pool| pool.into()))
    }

    pub fn rejected_grant_root(&self) -> Option<RejectedGrantRoot<'_>> {
        if !self.kind.judges_grant_root() { return None; }
        Some(RejectedGrantRoot {
            id: self.context.get("root-id")?.as_str()?,
            version: self.context.get("root-version")?.as_u64()?,
            current_version: self.current_root_version(),
            pool: self.context.get("root-pool").and_then(Value::as_str),
        })
    }

    /// The omitted-distance bound a vector refusal requires, when the producer diagnosed one.
    pub fn expected_calibration_bound(&self) -> Option<f64> {
        if !self.admits_calibration_bound() { return None; }
        self.context.get("expected-calibration-bound")?.as_f64()
    }

    pub fn admits_calibration_bound(&self) -> bool { self.kind.admits_calibration_bound() }

    pub fn with_expected_calibration_bound(self, bound: f64) -> Self {
        match serde_json::Number::from_f64(bound) {
            Some(bound) => self.with_context("expected-calibration-bound", Value::Number(bound)),
            None => self,
        }
    }

    /// The pool and route generation of a `Moved` refusal.
    pub fn moved_to(&self) -> Option<(&str, u64)> { self.kind.moved_to() }

    pub fn cut_undone(database: [u8; 16], marker: u64, cap: u64, cap_time: Option<i64>) -> Self {
        Self::undone_by(
            Code::new(CUT_UNDONE, Kind::Conflict(ConflictKind::CutUndone)),
            "The requested position was undone by an in-place restore", database, marker, cap, cap_time,
        )
    }

    /// A refusal of the `CutUndone` kind under the name of `code` (SHARD-v2 R60 §3): what an in-place restore whose marker is
    /// `marker`, at the cut `cap` (time `cap_time`) of `database`, undid, with the context the typed `Undone` refusal names.
    pub fn undone_by(code: Code, message: impl Wording, database: [u8; 16], marker: u64, cap: u64, cap_time: Option<i64>) -> Self {
        Self::from_code(Code::new(code.name, Kind::Conflict(ConflictKind::CutUndone)), message).with_undone(UndoneBy { database, marker, cap, cap_time_micros: cap_time })
    }

    pub fn is_gone(&self) -> bool { self.kind.is_gone() }

    /// This node does not hold the database the call names; another node may take the call.
    pub fn is_not_here(&self) -> bool { self.kind.is_not_here() }

    /// The overload dimension that refused this call, if it is an overload refusal.
    pub fn overload(&self) -> Option<Overload> { self.kind.overload() }

    /// Adds what is known under `key`, and no entry where nothing is.
    fn with_known(mut self, key: &str, known: Option<Value>) -> Self {
        self.context.extend(known.map(|value| (key.to_owned(), value)));
        self
    }

    /// Sets the diagnosed minimum delay floor for a `Retry::Later` retrier.
    pub fn with_retry_after(mut self, retry_after: Duration) -> Self {
        self.diagnostics.retry_after = Some(retry_after);
        self
    }

    pub fn is(&self, kind: &Kind) -> bool { same_kind(&self.kind, kind) }

    /// Whether a memory budget had no room ([`Kind::is_memory_exhausted`]).
    pub fn is_memory_exhausted(&self) -> bool { self.kind.is_memory_exhausted() }

    pub fn category(&self) -> AnomalyCategory {
        self.kind.category()
    }

    pub fn retry(&self) -> Retry {
        self.kind.retry_under(self.prior_use_unknown())
    }

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Anomaly {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.is_doubted()))]
    pub fn prior_use_unknown(&self) -> bool {
        self.diagnostics.prior_use_unknown()
    }

    /// Preserves the refusal's reason and marks the outcome of the key indeterminate.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_doubted(), out.leaves_open(), out.kind == self.kind, out.code == self.code, out.message == self.message,
        out.context == self.context, out.waits_for_nothing() == self.waits_for_nothing(),
    ))]
    pub fn with_prior_use_unknown(mut self) -> Self {
        self.diagnostics.mark_prior_use_unknown();
        self
    }

    /// This refusal as the end of a request whose key stands at `key`: marked exactly where nobody compared it. It takes no
    /// mark away.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        key is Uncompared ==> out.is_doubted() && out.leaves_open(),
        !(key is Uncompared) ==> out == self,
        out.kind == self.kind, out.code == self.code, out.message == self.message, out.context == self.context,
    ))]
    pub fn with_key(self, key: Key) -> Self {
        key.left(self, Self::with_prior_use_unknown)
    }

    /// This refusal in the place of `refusal`, which the writer answered: whoever hears it learns as much of the key.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        refusal.is_doubted() ==> out.is_doubted(),
        !refusal.is_doubted() ==> out == self,
        out.kind == self.kind, out.code == self.code, out.message == self.message, out.context == self.context,
    ))]
    pub fn in_place_of(self, refusal: &Self) -> Self {
        self.with_key(Key::after(refusal.prior_use_unknown()))
    }

    /// The end of a write that was sent to one place after another: this end, and then `later`. The caller hears the reason of
    /// the later one. What an earlier place may have done is not taken back by what a later one says, so the write is told as
    /// not applied only where both ends say so. Every loop that sends one write on joins its ends here.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.leaves_open() <==> self.leaves_open() || later.leaves_open(),
        !self.leaves_open() ==> out == later,
        out.kind == later.kind, out.code == later.code, out.message == later.message, out.context == later.context,
    ))]
    pub fn then(self, later: Self) -> Self {
        match self.effect() {
            OutcomeEffect::MayHaveApplied => later.with_prior_use_unknown(),
            OutcomeEffect::NotApplied => later,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is MayHaveApplied <==> self.leaves_open()))]
    pub fn effect(&self) -> OutcomeEffect {
        self.kind.effect_under(self.prior_use_unknown())
    }
}

impl Anomaly {

    /// The end of a call that `stop` ended while its write stood at `write`. `told` gives the front end's words.
    pub fn stopped(stop: Stop, write: WriteState, told: impl FnOnce(StopReason) -> Self) -> Self {
        let (error, effect): (Self, OutcomeEffect) = reading::told_end(stop, write, told);
        error.with_effect(effect)
    }

    /// The error as the end of a call whose write stood at `write`: it keeps its reason.
    pub fn with_write(self, write: WriteState) -> Self {
        self.with_effect(write.effect())
    }

    /// The error as the end of a load that commits batch by batch, once `rows` rows of whole batches had committed. It keeps
    /// its reason and tells the count, since the caller sends only the rest again. A batch whose own write is in doubt is named.
    pub fn after_committed_rows(mut self, rows: u64) -> Self {
        let in_doubt = self.prior_use_unknown();
        let message = std::mem::take(&mut self.message);
        let told = reading::words(message, self.diagnostic_code());
        let batch = reading::batch_doubt(in_doubt);
        self.message = Some(format!("{told} (committed rows of the batches before: {rows}{batch})"));
        self.with_context("committed-rows", rows.into())
            .with_context("batch-in-doubt", in_doubt.into())
            .with_write(WriteState::Committed)
    }

    /// Raises the effect to `effect`, and never lowers it.
    fn with_effect(mut self, effect: OutcomeEffect) -> Self {
        self.diagnostics.prior_use_unknown = reading::doubt_after(self.prior_use_unknown(), effect);
        self
    }

    pub fn retry_after(&self) -> Option<Duration> {
        self.diagnostics.retry_after
    }

    /// What the error says of its request, where it ended the request.
    pub fn fate(&self) -> Fate {
        self.kind.fate_under(self.prior_use_unknown())
    }

    /// What the error says of a request that was sent, as the reply to it. A cancellation or a deadline that the other
    /// side reports does not say whether it had already handed the request on.
    pub fn fate_after_send(&self) -> Fate {
        self.kind.fate_of_reply(self.prior_use_unknown())
    }

    pub fn limit(&self) -> Option<LimitKind> {
        self.kind.limit()
    }

    pub fn is_caller_error(&self) -> bool { self.kind.is_caller_error() }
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

    /// (Unrun.) The first place sent the write and then lost its right to it, and the last one refuses it for another reason.
    #[test]
    fn no_later_place_takes_back_what_an_earlier_one_may_have_done() {
        let refused = || Anomaly::from_code(TEST_ROW_LIMIT, "refused");
        let doubted = || refused().with_prior_use_unknown();
        for (end, effect) in [
            (refused().then(refused()), OutcomeEffect::NotApplied),
            (doubted().then(refused()), OutcomeEffect::MayHaveApplied),
            (refused().then(doubted()), OutcomeEffect::MayHaveApplied),
            (refused().then(doubted()).then(refused()).then(refused()), OutcomeEffect::MayHaveApplied),
        ] {
            assert_eq!(end.effect(), effect);
        }
    }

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
    fn the_end_of_a_call_keeps_its_reason_and_never_lowers_an_effect() {
        const STOPPED: Code = Code::new("test/stopped", Kind::Interrupted(InterruptedKind::Cancelled));
        let ended = |write| Anomaly::stopped(Stop::Cancel, write, |reason| {
            assert_eq!(reason, StopReason::Cancelled);
            Anomaly::from_code(STOPPED, "stopped")
        });
        for write in [WriteState::Reads, WriteState::NotSent] {
            assert_eq!(ended(write).effect(), OutcomeEffect::NotApplied);
            assert!(ended(WriteState::Committed).with_write(write).prior_use_unknown());
        }
        for write in [WriteState::MaybeHeld, WriteState::Committed] {
            assert_eq!(ended(write).code, STOPPED);
            assert_eq!(ended(write).fate(), Fate::Unknown { recourse: crate::outcome::Recourse::Resolve });
        }
    }

    #[test]
    fn a_load_that_stopped_after_committed_batches_tells_their_rows() {
        let refused = Anomaly::from_code(TEST_ROW_LIMIT, "bad batch").after_committed_rows(7);
        assert_eq!(refused.code, TEST_ROW_LIMIT);
        assert_eq!(refused.effect(), OutcomeEffect::MayHaveApplied);
        assert_eq!(refused.message.as_deref(), Some("bad batch (committed rows of the batches before: 7)"));
        assert_eq!((&refused.context["committed-rows"], &refused.context["batch-in-doubt"]), (&Value::from(7), &Value::from(false)));
        let lost = Anomaly::from_code(TEST_ROW_LIMIT, "lost").with_write(WriteState::MaybeHeld).after_committed_rows(7);
        assert_eq!(lost.context["batch-in-doubt"], Value::from(true));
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
            Kind::Incorrect(IncorrectKind::RowPageUnbounded),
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
            Kind::Forbidden(ForbiddenKind::IdTaken),
            Kind::Forbidden(ForbiddenKind::ImmutableLineage),
            Kind::Forbidden(ForbiddenKind::NotOwner),
            Kind::Forbidden(ForbiddenKind::ConstraintAboveWriter),
            Kind::Conflict(ConflictKind::WriterEpochStale),
            Kind::Conflict(ConflictKind::Quarantined),
            Kind::Conflict(ConflictKind::NameTaken),
            Kind::Conflict(ConflictKind::ForkReservationMissing),
            Kind::Conflict(ConflictKind::ForkAttachSelected),
            Kind::Conflict(ConflictKind::ForkDiscardSelected),
            Kind::Conflict(ConflictKind::ForkIdSpent),
            Kind::Conflict(ConflictKind::BirthEndedUnborn),
            Kind::Conflict(ConflictKind::RestoreGivenUp),
            Kind::Unsupported(UnsupportedKind::BehindSchema),
            Kind::Fault(FaultKind::UnrecordableDecision),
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
        let uncovered = Kind::Conflict(ConflictKind::BirthPoolUncovered);
        assert_eq!((uncovered.retry(), uncovered.effect()), (Retry::Never, OutcomeEffect::MayHaveApplied), "the earlier birth may stand");
        for lasting in [UnavailableKind::KeyMissing, UnavailableKind::ReplicationDiffers].map(Kind::Unavailable) {
            assert_eq!((lasting.retry(), lasting.effect()), (Retry::Never, OutcomeEffect::MayHaveApplied), "{lasting:?}");
        }
        for (leaf, was) in [
            (Kind::Unavailable(UnavailableKind::OutcomeUnknown), Kind::Unavailable(UnavailableKind::Unavailable)),
            (Kind::Incorrect(IncorrectKind::NotDisposed), Kind::Incorrect(IncorrectKind::Invalid)),
            (Kind::Incorrect(IncorrectKind::NotEnded), Kind::Incorrect(IncorrectKind::Invalid)),
            (Kind::NotFound(NotFoundKind::NoHead), Kind::NotFound(NotFoundKind::NotFound)),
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
            (Kind::Busy(BusyKind::NoBirthPool), Kind::Busy(BusyKind::Busy)),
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
        assert_eq!(Anomaly::from_code(Code::new("rtdb/overloaded-unpublished-bytes", Kind::Busy(BusyKind::Busy)), "").overload(), None);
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
            LimitKind::RecordSize, LimitKind::RowDeadlines, LimitKind::SeriesBytes, LimitKind::PinRead, LimitKind::PinDurable, LimitKind::PinSystem, LimitKind::PinAccount] {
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

/// A reopened selection has a different erasure basis.
pub const ERASED_SINCE_BASIS: Code = Code::new("rtdb/erased-since-basis", Kind::Busy(BusyKind::Busy));
