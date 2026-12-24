//! Control-plane register families declared as values over [`rtdb_store::register`]
//! (Pass C §1.1, §1.9, §3.1, §3.5, §3.6, T2, T6, T24, T34, T37, T45–T47, Amendment 7).
//!
//! Every control-plane family is one variant of [`ControlFamily`] with one exhaustive
//! [`ControlFamily::declaration`] match and one macro-built [`Owner`]. Its constructors are the
//! sole key builders, emitting `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/...` with no
//! format-version segment (each record's format lives only in its register envelope).

use crate::standing::ReceiptKey;
use logkeeper_contract::effects::Monotonic;
use rtdb_database::attached::TenantAccess;
use rtdb_history::lineage::{AudienceDigest, BirthStatement, BirthTerms, DatabaseClass};
use rtdb_identity::issuer_records::PoolDomainRecord;
use rtdb_tx::ledger::DEFAULT_MAX_RETRY_WINDOW;
use std::collections::{BTreeSet, VecDeque};
use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::Duration;

use futures::{StreamExt, TryStreamExt, stream::{self, FuturesUnordered}};
pub use rtdb_store::register::{Cell, Db, Pool};
use rtdb_store::register::{Millis, NodeId};
use rtdb_store::register::{
    DEFAULT_CAS_BUDGET, DeleteSendOutcome, DeleteSettlement, GrantClass, Owner, Register,
    RegisterFamily, RegisterKey, RegisterPrefix, RegisterStore, SendOutcome, Tagged, UpdateAction,
    UpdateOutcome, WriteDiscipline, WriteSettlement,
};
use rtdb_blob::{ChildCursor, ChildRequest, ChildTail, RegisterSpace, Tag};
use rtdb_store::register::{CasOutcome, RegisterRead};
use rtdb_value::coord::Version;
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::standing::{KeptSeal, SuspensionCut, SuspensionId};
use crate::pool_class::PoolClass;
use crate::timing::ReadBefore;

mod control_members;
pub use control_members::{ControlRoster, MemberStanding};
mod authority_cut;
pub use authority_cut::AuthorityEpoch;
mod drop;
mod ended;
mod fork;
pub mod fork_step;
mod founder_authority;
pub use founder_authority::{ControlStatementCheck, FounderRaise, OpenedFounder};
mod history_window;
mod domain_media;
mod keeper_release;
pub use keeper_release::{DestroyedKeeperStore, HeldPoolSegments, MAX_DESTROYED_STORE_STATEMENT, PoolSegmentHold};
mod loss;
mod names;
mod principal_receipt_births;
pub use principal_receipt_births::{
    BirthFloorAdvance, BirthFloorAdvanceEvidence, MAX_RECEIPT_BIRTH_SWEEP_PAGE, ReceiptBirth,
    ReceiptBirthOwner, ReceiptBirthSnapshot, ReceiptBirthSweepLease, ReceiptBirthSweepOutcome, ReceiptBirthSweepPass,
    ReceiptBirthSweepTenure, not_admitted as birth_not_admitted, unknown_birth,
};
mod receipt_clock;
pub use receipt_clock::ReceiptLeader;
mod receipt_reclamation;
pub use receipt_reclamation::{
    MAX_RECEIPT_RECLAIM_PAGE, MAX_RECEIPT_RECLAIM_POOLS_PAGE, PoolBacklogBatch, PoolBacklogCursor,
    PoolBacklogPhase, PoolReceiptSweepLease, PoolReceiptSweepPass, ReceiptReclaimOutcome,
    ReceiptSweepTenure, WatermarkAdvanceEvidence,
};
mod quarantine;
mod rebuildable;
mod reads;
pub use reads::RecordReads;
pub use rebuildable::Rebuildable;
mod restore;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(crate) mod restore_step;
pub use restore_step::{AdmittedRestore, RestoreRefusal, SuspensionOrder};
mod reservation_limits;
pub use reservation_limits::{ReservationLimitEdit, ReservationLimitRecord};
mod pool_kek;
pub use pool_kek::{OperatorRequest, PoolKekOrder};
mod store_admission;
pub use store_admission::{STORE_ADMISSION_TERM_MICROS, StoreAdmissionEdit, StoreAdmissionRecord};
pub use drop::{DropHolds, DropOrigin, DropRecord, FenceTold, HoldDecision, HoldStatement, MAX_DROP_CALLER_LABEL_BYTES};
pub use ended::{DatabaseEnd, EndedAccess, EndedAt, EndedDatabase, UnbornBirth};
pub use fork::{DiscardedBirth, ENDED_ATTACH_KEPT_MILLIS, ForkDiscard, ForkDiscardFence, ForkDiscardTarget, ForkDisposition, attach_start, attach_told};
pub use loss::{LostHome, LossCut, LossRecord, LossStage, SurvivingCut, UndoneInterval};
pub use quarantine::{QuarantineBound, QuarantineEvidenceRecord, QuarantineRecord, QuarantineStatus};
pub use restore::{RestoreBasis, RestoreReceipt, RestoreStatement, RestoredCut, later_commit};
mod routes;
mod terminal_principal_revocations;
pub(crate) use terminal_principal_revocations::AcceptedRevocations;
mod terminal_evidence_cutover;
pub use names::{Departure, NamePlace, RouteClaim, under_way};
pub use routes::{
    ClosedRoutePool, MoveAuthority, MoveGuard, ROUTE_JOURNAL_RETAINED, RouteChange, RouteChanges, RouteEntry, RouteEvent, RouteJournalBounds, RouteJournalPage, RouteMoveAdmission, RoutePosition,
    PoolReference, RouteSlot, RouteSnapshot,
};
pub use routes::appender::{AppendDispatch, JournalReply, JournalRequest, RouteAppendAuthority, RouteAppender, RouteAppends};
pub use names::RoutePublication;
pub use routes::{AttachRecoveryPage, MoveAdmission, MovePhase, MoveRecoveryPage, MoveReservation, NamedMove, Relocation, UnfinishedMove};
pub use rtdb_writer::{ScopeRef, WriterAdmission};

const OWNER: Owner = rtdb_store::register_owner!(persisted "rtdb-cell");

/// Byte limit for one register-derived field in a cell directory continuation.
pub const MAX_CURSOR_FIELD_BYTES: usize = rtdb_store::register::MAX_REGISTER_KEY_BYTES;

/// Most member-record reads in flight at once while listing a pool's members.
pub const MEMBER_READS: usize = 32;
/// How long one exact member-key read may take before it settles nothing.
pub const MEMBER_READ_WITHIN: Duration = Duration::from_secs(5);

/// An initial Create inspects at most this many member keys before waiting for a published view.
#[allow(clippy::unwrap_used, reason = "The compiler evaluates it, so a zero page does not build.")]
const MEMBER_PAGE_LIMIT: NonZeroUsize = NonZeroUsize::new(128).unwrap();

/// Scope for control-plane register families whose grant class is structurally create-only for
/// pool nodes (`cell-create` or `pool-create`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CreateOnlyScope {
    Cell,
    Pool,
}

/// The append records and checkpoint shards retained by one pool membership history.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MembershipHistory {
    Delta,
    Checkpoint,
}

/// Every control-plane register family owned by `rtdb-cell` (T2, T46).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ControlFamily {
    /// Cell-scoped database placement, written only by settling a route journal entry.
    Route,
    /// Cell-scoped optional name binding independent of database placement.
    RouteName,
    /// The immutable placement class declared when a pool opens.
    PoolClass,
    /// One tenure and durable move intent per placement class.
    PoolClassBalance,
    /// Create-only route journal partitioned by pool, at consecutive positions within a partition.
    RouteJournal,
    /// Control-owned route journal CAS tip and retention floor for each pool.
    RouteJournalBounds,
    /// The permanent cell-scoped projection of a pool closure.
    RoutePoolClosure,
    /// The permanent admission fence set before draining a pool.
    RoutePoolDrain,
    /// Pool-local index of routes and admitted relocations for retirement and snapshots.
    RoutePoolReference,
    /// The control-owned commissioning record of one named genesis database.
    GenesisDatabase,
    /// Pool-scoped name state (`Bound | Dropped | Moved | Retiring`).
    Name,
    /// Cell-scoped create-only name/birth binding.
    NameBinding,
    /// Cell-scoped evidence published after a declared-loss seal.
    DeclaredLoss,
    /// Pool-scoped create-only drop evidence (its existence replaces `Sealed -> Dropped`).
    DropEvidence,
    /// Cell-scoped create-only terminal-seal evidence keyed by database and predecessor head version.
    TerminalSealEvidence,
    /// Cell-scoped create-only quarantine evidence referenced by `Standing`.
    QuarantineEvidence,
    /// Pool-scoped member record (`member/<node>`, no `alias/`), written by its own process. Control writes it once more,
    /// to settle a process that an operator states has ended.
    Member,
    /// Cell control replicas share one conditional roster in their reserved pool.
    ControlMembers,
    /// Pool-scoped membership history retained under the published summary's floors.
    MembershipHistory(MembershipHistory),
    /// Pool-scoped membership summary: the log head, the newest checkpoint, and every member's lease and load.
    MembershipSummary,
    /// Pool-scoped per-database due report record (`{position, set}` authority, T11a-I).
    DueReport,
    /// Pool-scoped due time index projection stamped with `ReportPosition`.
    DueTimeIndex,
    /// Pool-scoped due shard topology.
    DueBuckets,
    /// Pool-scoped due item execution / `Escalated` state (T34).
    DueItemState,
    /// Pool-scoped index of fired, unclaimed row deadlines, by (table, purpose, row key) and by database (wave 46 R7).
    FiredRowDues,
    /// Pool-scoped unified lifecycle receipt ordered by `issued_at` (T37).
    Receipt,
    /// Pool-scoped single `expired_through` receipt watermark (T37).
    ReceiptWatermark,
    /// Control-owned durable tenure, cursor, and backlog state for bounded pool receipt reclamation.
    ReceiptSweep,
    /// Pool-scoped fork attachment / discard disposition (T9).
    ForkDisposition,
    /// Cell-scoped monotone keeper-witnessed census read fence.
    CensusFence,
    /// Cell-scoped evidence of a database's newest parked end.
    ParkedSeal,
    /// Cell-scoped create-only reverse index `(db -> pool/name)` used by register disposal.
    NameIndex,
    /// Cell-scoped mutable writer equivocation quarantine record (`Pending | Verified | Accepted`).
    Quarantine,
    /// The cell's grant root set: one register every pool admits chains under, written only by the control process.
    GrantRoots,
    /// Immutable terminal trust facts, keyed by authenticated Submit principal.
    TerminalPrincipalRevocation,
    /// Control's original birth for one full retry key in an authenticated principal's namespace.
    PrincipalReceiptBirth,
    /// Control's monotone keeper-witnessed lower bound for safe reclamation of expired bounded receipt births.
    PrincipalReceiptBirthFloor,
    /// The nondeletable authority cut and its verified closure evidence for one cell.
    AuthorityCut,
    /// Control-signed authority for a founder family.
    FounderAuthority,
    FounderTrust,
    ReservationLimits,
    /// A pool's activated signer slot, which only that pool trusts.
    PoolSigner,
    /// Pool-scoped lifecycle request retry receipt.
    LifecycleRetry,
    /// One installation's enrollment of a database for a ledger identity.
    FenceEnrollment,
    /// One installation's current fence lineage and its sealed predecessors.
    FenceLineage,
    /// The one-time installation admission, outside the lost lineage objects.
    FenceInstallation,
    /// Control-owned fence recovery progress, outside the fence installation's lost prefix.
    FenceRebuild,
    /// A replacement Cell's claims for one declared regional loss import: the source database's import record and the
    /// replacement database's source mapping.
    RegionImport,
    /// The RTDB builds that may write in one cell, by generation.
    StoreAdmission,
    /// Pool-scoped record that a moved database may still have segments on this pool's keepers.
    PoolSegmentHold,
    /// Cell-scoped operator statement that one keeper's store is destroyed.
    DestroyedKeeperStore,
    /// Cell-scoped end of a database whose birth record disposal deleted.
    EndedDatabase,
    /// Cell-scoped trace of a birth that ended before its database was born.
    UnbornBirth,
    /// Who ordered the replacement of one KEK generation of a pool. Control alone reads and writes it.
    PoolKekOrder,
    /// What Control waits for in one pool before it deletes expired receipts, copied to where nodes may read it.
    PoolClockStatement,
}

impl ControlFamily {
    pub const ALL: [Self; 56] = [
        Self::Route,
        Self::RouteName,
        Self::PoolClass,
        Self::PoolClassBalance,
        Self::RouteJournal,
        Self::RouteJournalBounds,
        Self::RoutePoolClosure,
        Self::RoutePoolDrain,
        Self::RoutePoolReference,
        Self::GenesisDatabase,
        Self::Name,
        Self::NameBinding,
        Self::DeclaredLoss,
        Self::DropEvidence,
        Self::TerminalSealEvidence,
        Self::QuarantineEvidence,
        Self::Member,
        Self::ControlMembers,
        Self::MembershipHistory(MembershipHistory::Delta),
        Self::MembershipHistory(MembershipHistory::Checkpoint),
        Self::MembershipSummary,
        Self::DueReport,
        Self::DueTimeIndex,
        Self::DueBuckets,
        Self::DueItemState,
        Self::FiredRowDues,
        Self::Receipt,
        Self::ReceiptWatermark,
        Self::ReceiptSweep,
        Self::ForkDisposition,
        Self::CensusFence,
        Self::ParkedSeal,
        Self::NameIndex,
        Self::Quarantine,
        Self::GrantRoots,
        Self::TerminalPrincipalRevocation,
        Self::PrincipalReceiptBirth,
        Self::PrincipalReceiptBirthFloor,
        Self::AuthorityCut,
        Self::FounderAuthority,
        Self::FounderTrust,
        Self::ReservationLimits,
        Self::PoolSigner,
        Self::LifecycleRetry,
        Self::FenceEnrollment,
        Self::FenceLineage,
        Self::FenceInstallation,
        Self::FenceRebuild,
        Self::RegionImport,
        Self::StoreAdmission,
        Self::PoolSegmentHold,
        Self::DestroyedKeeperStore,
        Self::EndedDatabase,
        Self::UnbornBirth,
        Self::PoolKekOrder,
        Self::PoolClockStatement,
    ];

    /// Constructs a node-create-only [`RegisterFamily`] whose [`GrantClass`] is structurally
    /// derived from `scope` (`CellCreateOnly` or `PoolCreateOnly`) so protected families such as
    /// `route` and `name-binding` cannot be declared mutable by editing one field.
    pub const fn create_only(
        scope: CreateOnlyScope,
        write_discipline: WriteDiscipline,
        family: &'static str,
        format: u32,
    ) -> RegisterFamily {
        let grant_class = match scope {
            CreateOnlyScope::Cell => GrantClass::CellCreateOnly,
            CreateOnlyScope::Pool => GrantClass::PoolCreateOnly,
        };
        RegisterFamily::new(grant_class, write_discipline, OWNER, family, format)
    }

    /// Exhaustive declaration mapping every control family to its [`RegisterFamily`].
    pub const fn declaration(self) -> RegisterFamily {
        match self {
            Self::Route => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::CasThenDelete, OWNER, "route", 6),
            Self::RouteName => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "route-name", 1),
            Self::RouteJournal => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::CreateThenDelete, OWNER, "route-journal", 4),
            Self::PoolClass => Self::create_only(CreateOnlyScope::Pool, WriteDiscipline::CreateOnly, "pool-class", 1),
            Self::PoolClassBalance => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "pool-class-balance", 1),
            Self::RoutePoolReference => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::CreateThenDelete, OWNER, "route-pool-reference", 2),
            Self::RoutePoolClosure => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::CreateOnly, OWNER, "route-pool-closure", 2),
            Self::RoutePoolDrain => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::CreateOnly, OWNER, "route-pool-drain", 1),
            Self::GenesisDatabase => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "genesis-database", 3),
            Self::RouteJournalBounds => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "route-journal-bounds", 6),
            Self::Name => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, OWNER, "name", 2),
            Self::NameBinding => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateThenDelete, "name-binding", 11),
            Self::DeclaredLoss => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateThenDelete, "declared-loss", 1),
            Self::DropEvidence => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::CreateThenDelete, OWNER, "dropped", 1),
            Self::TerminalSealEvidence => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateThenDelete, "terminal-seal", 2),
            Self::QuarantineEvidence => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateOnly, "quarantine-evidence", 2),
            Self::Member => RegisterFamily::new(GrantClass::SelfOwned, WriteDiscipline::CasThenDelete, OWNER, "member", 3),
            Self::ControlMembers => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::Cas, OWNER, "control-members", 1),
            Self::MembershipHistory(history) => {
                let family = match history {
                    MembershipHistory::Delta => "membership-log",
                    MembershipHistory::Checkpoint => "membership-view",
                };
                RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::CreateThenDelete, OWNER, family, 1)
            }
            Self::MembershipSummary => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::Cas, OWNER, "membership-summary", 2),
            Self::DueReport => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, OWNER, "due-report", 1),
            Self::DueTimeIndex => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::CreateThenDelete, OWNER, "due-time", 1),
            Self::DueBuckets => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::Cas, OWNER, "due-shards", 1),
            Self::DueItemState => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, OWNER, "due-item", 1),
            Self::FiredRowDues => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::CreateThenDelete, OWNER, "row-due-fired", 1),
            Self::Receipt => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, OWNER, "receipt", 2),
            Self::ReceiptWatermark => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::Cas, OWNER, "receipt-watermark", 1),
            Self::ReceiptSweep => RegisterFamily::new(
                GrantClass::CellControlOnly, WriteDiscipline::Cas, OWNER, "receipt-sweep", 3,
            ),
            Self::ForkDisposition => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, OWNER, "fork-disposition", 11),
            Self::CensusFence => RegisterFamily::new(GrantClass::CellMutable, WriteDiscipline::CasThenDelete, OWNER, "census-fence", 1),
            Self::ParkedSeal => RegisterFamily::new(GrantClass::CellMutable, WriteDiscipline::CasThenDelete, OWNER, "parked-seal", 2),
            Self::NameIndex => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateThenDelete, "name-index", 1),
            Self::Quarantine => RegisterFamily::new(GrantClass::CellMutable, WriteDiscipline::CasThenDelete, OWNER, "quarantine", 1),

            Self::GrantRoots => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "grant-roots", 9),
            Self::TerminalPrincipalRevocation => RegisterFamily::new(
                GrantClass::CellTrustCreateOnly, WriteDiscipline::CreateOnly, OWNER, "terminal-principal-revocation", 1,
            ),
            Self::PrincipalReceiptBirth => RegisterFamily::new(
                GrantClass::CellControlOnly, WriteDiscipline::CreateThenDelete, OWNER, "principal-receipt-birth", 6,
            ),
            Self::PrincipalReceiptBirthFloor => RegisterFamily::new(
                GrantClass::CellControlOnly, WriteDiscipline::Cas, OWNER, "principal-receipt-birth-floor", 4,
            ),
            Self::AuthorityCut => RegisterFamily::new(
                GrantClass::CellControlOnly, WriteDiscipline::Cas, OWNER, "authority-cut", 1,
            ),
            Self::FounderAuthority => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "founder-authority", 3),
            Self::FounderTrust => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "founder-trust", 1),
            Self::PoolSigner => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::Cas, OWNER, "pool-signer", 1),
            Self::LifecycleRetry => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, OWNER, "lifecycle-retry", 5),
            Self::FenceEnrollment => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateThenDelete, "fence-enrollment", 1),
            Self::FenceLineage => RegisterFamily::new(GrantClass::CellMutable, WriteDiscipline::Cas, OWNER, "fence-lineage", 1),
            Self::FenceInstallation => RegisterFamily::new(GrantClass::CellMutable, WriteDiscipline::Cas, OWNER, "fence-installation", 1),
            Self::ReservationLimits => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "reservation-limits", 2),
            Self::FenceRebuild => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "fence-rebuild", 1),
            Self::RegionImport => RegisterFamily::new(GrantClass::CellControlOnly, WriteDiscipline::Cas, OWNER, "region-import", 2),
            Self::StoreAdmission => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "store-admission", 1),
            Self::PoolSegmentHold => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, OWNER, "pool-segment-hold", 1),
            Self::DestroyedKeeperStore => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::CreateOnly, OWNER, "destroyed-keeper-store", 1),
            Self::EndedDatabase => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateOnly, "ended-database", 1),
            Self::UnbornBirth => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateOnly, "unborn-birth", 1),
            Self::PoolKekOrder => RegisterFamily::new(GrantClass::CellControlOnly, WriteDiscipline::Cas, OWNER, "pool-kek-order", 1),
            Self::PoolClockStatement => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "pool-clock-statement", 1),
        }
    }

    pub fn key(self, scope: &str, suffix: &[&str]) -> Result<RegisterKey> {
        self.declaration().key(scope, suffix)
    }

    pub fn prefix(self, scope: &str, suffix: &[&str]) -> Result<RegisterPrefix> {
        self.declaration().prefix(scope, suffix)
    }
}

/// The history windows that a pool lets a database have, and the one of a new database that names none (Pass C §3.1, T6).
/// Each is at least the longest horizon of a retry key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HistoryPolicy {
    default_window: Duration,
    max_window: Duration,
}

impl Default for HistoryPolicy {
    fn default() -> Self {
        Self {
            // A release that changes this must first finish or end every open Create: its repeat resolves the window again, and the
            // store refuses a birth root with other bytes.
            default_window: Duration::from_secs(7 * 86_400),
            max_window: rtdb_history::history_pin::MAX_HISTORY_WINDOW,
        }
    }
}

impl HistoryPolicy {
    pub fn new(default_window: Duration, max_window: Duration) -> Result<Self> {
        let most = rtdb_history::history_pin::MAX_HISTORY_WINDOW;
        if !history_window::bounds_admitted(
            DEFAULT_MAX_RETRY_WINDOW.as_nanos(), most.as_nanos(), default_window.as_nanos(), max_window.as_nanos(),
        ) {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::HISTORY_WINDOW, "Invalid pool HistoryPolicy bounds"));
        }
        Ok(Self { default_window, max_window })
    }

    pub fn max_window(&self) -> Duration { self.max_window }

    /// Refuses a requested history window outside this pool's policy. A database that already keeps a shorter window than
    /// the policy admits goes on with it: only setting one is refused.
    pub fn check(&self, window: Duration) -> Result<()> {
        if !history_window::window_admitted(
            DEFAULT_MAX_RETRY_WINDOW.as_nanos(), self.max_window.as_nanos(), window.as_nanos(),
        ) {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::HISTORY_WINDOW, format!(
                "A history window is at least {} s, the longest horizon of a retry key, and at most {} s in this pool; {:?} was asked",
                DEFAULT_MAX_RETRY_WINDOW.as_secs(), self.max_window.as_secs(), window,
            )));
        }
        Ok(())
    }

    /// The window a fork, or the copy a restore keeps, was asked for. With none asked it keeps its parent's, which its
    /// birth reads: the default of a pool says nothing about a history that is already kept.
    pub fn asked(&self, asked: Option<Duration>) -> Result<Option<Duration>> {
        if let Some(window) = asked {
            self.check(window)?;
        }
        Ok(asked)
    }

    /// The window of a new database: validates `asked`, else returns `default_window`.
    pub fn resolve(&self, asked: Option<Duration>) -> Result<Duration> {
        match asked {
            Some(window) => {
                self.check(window)?;
                Ok(window)
            }
            None => Ok(self.default_window),
        }
    }
}

/// The route generation: which placement of a route a reader saw. It starts at 1 when the route is claimed and
/// advances by one when a move publishes or abandons its selected source, so a client's pool hint is replaced only by a
/// higher one and a lazy correction never regresses (round 28 G3).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RouteGeneration(pub u64);

impl RouteGeneration {
    pub const FIRST: Self = Self(1);

    /// The generation after this one; 2^64 pool changes of one route are out of reach.
    pub fn next(self) -> Self { Self(self.0.saturating_add(1)) }
}

/// One state of a route: the claim it belongs to (`incarnation`, fresh at every claim of a vacant route) and its
/// placement within that claim (`generation`). A route is forgotten only at the state its disposer observed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteStamp {
    pub incarnation: Uuid,
    pub generation: RouteGeneration,
}

/// One route (`route/<cell>/<db>`): the database and the pool that holds it, with no `Tier`, window
/// or access (I01-02, I05-03). With the pool's `head/` registers it is the only authority for which pool holds a
/// database (round 28 G3). The journal position belongs to the pool that wrote the placement.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteRecord {
    pub pool: Pool,
    pub database: Db,
    pub incarnation: Uuid,
    pub generation: RouteGeneration,
    pub position: RoutePosition,
}

impl RouteRecord {
    pub fn stamp(&self) -> RouteStamp { RouteStamp { incarnation: self.incarnation, generation: self.generation } }
}

/// Pool-scoped name state (`ControlFamily::Name`): what a name is in that pool.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum NameRecord {
    Bound {
        /// The fork depth is not here: its only copy is the root encoding, which storage's `fork_cold` checks.
        db: Db,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        share: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        read_fanout: Option<u32>,
    },
    Dropped { db: Db },
    /// The database moved to `pool`; the route says so too once the control plane updates it.
    Moved { db: Db, pool: Pool },
    Retiring { db: Db, route: Option<RouteStamp> },
}

impl NameRecord {
    pub fn bound(db: Db) -> Self { Self::Bound { db, share: None, read_fanout: None } }

    /// The database a bound name serves.
    pub fn serving(&self) -> Option<Db> {
        match self {
            Self::Bound { db, .. } => Some(*db),
            _ => None,
        }
    }

    pub fn database(&self) -> Db {
        match self {
            Self::Bound { db, .. } | Self::Dropped { db } | Self::Moved { db, .. } | Self::Retiring { db, .. } => *db,
        }
    }
}

/// Monotone keeper-witnessed census read fence per database (`ControlFamily::CensusFence`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CensusFenceRecord {
    pub as_of_micros: i64,
}

/// Birth name and reservation (`ControlFamily::NameBinding`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedRecord {
    pub ordering: rtdb_typed::reservation::DatabaseOrdering,
    pub name: Option<String>,
    pub feed_key: Vec<u8>,
    /// The class the database was created with, fixed at birth. A record without one does not decode.
    pub class: DatabaseClass,
    /// What the database's signed birth states, fixed at birth. `None` only for an id discarded before any birth.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub statement: Option<BirthStatement>,
    /// The audience digest a reserved fork's birth signed. Attach binds only an audience with this digest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prepared_audience: Option<AudienceDigest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provisioned: Option<Provisioned>,
    /// Tenant access decided with an ordinary named birth.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub birth_access: Option<TenantAccess>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_source: Option<ForkSource>,
    /// The pool that owns the two-phase fork's publication and discard decision.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_reservation_pool: Option<Pool>,
    /// For a loss successor, the database it succeeds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub succeeds: Option<Db>,
    /// For a loss successor, the version of the lost head that its loss seal replaces. Once that head is at a later
    /// version, no seal to this successor can land. A regional replacement records none: its source is in another Cell.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub succeeds_at: Option<u64>,
}

impl NamedRecord {
    pub fn new(name: impl Into<String>, statement: BirthStatement) -> Self {
        Self::at_birth(Some(name.into()), Some(statement))
    }

    pub fn at_birth(name: Option<String>, statement: Option<BirthStatement>) -> Self {
        Self {
            ordering: rtdb_typed::reservation::DatabaseOrdering::Shared,
            name,
            feed_key: Vec::new(),
            class: DatabaseClass::Data,
            statement,
            prepared_audience: None,
            provisioned: None,
            birth_access: None,
            fork_source: None,
            fork_reservation_pool: None,
            succeeds: None,
            succeeds_at: None,
        }
    }

    /// What the birth of `db` signs: the statement of this record, and the digest of the access it stores.
    /// A prepared fork stores no access yet, and signs the digest its caller sent.
    pub fn terms(&self, db: Db) -> Result<BirthTerms> {
        let statement = self.statement.ok_or_else(|| unrecorded_statement(db))?;
        Ok(match self.prepared_audience {
            Some(audience) => BirthTerms { statement, audience },
            None => statement.over(TenantAccess::stored(self.birth_access.as_ref())),
        })
    }

    pub fn inherits_founder(&self) -> bool {
        self.fork_source.is_some() || self.fork_reservation_pool.is_some() || self.succeeds.is_some()
    }
}

/// Birth metadata together with its effective publication state and principal grants.
pub struct DatabaseBinding {
    pub birth: NamedRecord,
    pub access: rtdb_database::serving::AttachmentAccess,
}

impl DatabaseBinding {
    /// What the database's signed birth binds: its statement and the digest of the audience it is served to.
    /// A reserved fork is served to no one until Attach, so before then this is not what its birth signed.
    pub fn terms(&self, db: Db) -> Result<BirthTerms> {
        Ok(self.birth.statement.ok_or_else(|| unrecorded_statement(db))?.over(self.access.audience()))
    }
}

/// A caller-reserved database and the decision that owns its birth.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Provisioned {
    pub owner: RetryId,
    pub request: String,
    pub pool: Pool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale_work_bound_micros: Option<u64>,
    /// The caller chose the id, so it can come again for this birth under a later retry key, and the unborn id is kept for it
    /// until this instant. Absent where every attempt plans a new id, because then nobody asks for this one again.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held_until_micros: Option<i64>,
}

/// How long an unborn id that its caller chose is kept, from the first request on.
const UNBORN_HELD: std::time::Duration = std::time::Duration::from_secs(7 * 24 * 60 * 60);

impl Provisioned {
    /// Whether an order of `owner` goes on with this birth. A retry key lives for a day and a birth may take longer, so the
    /// caller that reserved the birth continues it under every later key. The caller of this compares the request.
    pub fn owned_by(&self, owner: &RetryId) -> bool {
        self.owner == *owner || (self.held_until_micros.is_some() && self.owner.principal == owner.principal)
    }

    /// Until when an id that its caller chose is kept, where the first request came at `now_millis`.
    pub fn held_from(now_millis: i64) -> i64 {
        now_millis.saturating_mul(1_000).saturating_add(i64::try_from(UNBORN_HELD.as_micros()).unwrap_or(i64::MAX))
    }

    /// When the first request for an id that its caller chose came, in microseconds.
    pub fn asked_at_micros(&self) -> Option<i64> {
        self.held_until_micros.map(|until| until.saturating_sub(i64::try_from(UNBORN_HELD.as_micros()).unwrap_or(i64::MAX)))
    }

    /// Whether `self` reserves the same birth as `asked`, whoever of the same caller's keys came first.
    pub fn same_birth(&self, asked: &Self) -> bool {
        self.owned_by(&asked.owner) && self.request == asked.request && self.pool == asked.pool
            && self.stale_work_bound_micros == asked.stale_work_bound_micros
            && self.held_until_micros.is_some() == asked.held_until_micros.is_some()
    }
}

/// A reserved fork's first attachment, owned by its preparation receipt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForkPublication {
    pub name: Option<String>,
    pub audience: rtdb_domain::tenant::TenantSelectors,
    /// The publication's explicit Erase and Export extensions for stable assigned keys of `audience`.
    #[serde(default, skip_serializing_if = "rtdb_domain::tenant::ExplicitCeilings::is_empty")]
    pub ceilings: rtdb_domain::tenant::ExplicitCeilings,
    pub owner: ReceiptKey,
    /// The pool that the attach puts the fork in. It stands here before the attach changes anything, so whoever finds the
    /// claim can finish it without the caller ([`ControlRecords::open_attaches_page`]).
    pub placement: Pool,
    pub birth_bytes: Vec<u8>,
    pub export: Option<ExportedSource>,
}

/// Authenticated with the exact first publication and its immutable audience.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExportedSource {
    pub source: ForkSource,
    pub birth_key: Vec<u8>,
    pub pool: Pool,
    pub provenance: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkSource {
    pub parent: Db,
    pub cut: rtdb_value::coord::TerminalCut,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServingScope {
    pub r#ref: ScopeRef,
    pub pool: Pool,
    pub cell: Cell,
}

/// Evidence retained at a database's newest parked head epoch (`ControlFamily::ParkedSeal`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ParkedSeal {
    Exact { writer_epoch: u64, sealed: Vec<u8> },
    FenceBacked(rtdb_log::fence_backed::FenceBacked),
}

impl ParkedSeal {
    pub fn writer_epoch(&self) -> u64 {
        match self {
            Self::Exact { writer_epoch, .. } => *writer_epoch,
            Self::FenceBacked(evidence) => evidence.writer_epoch,
        }
    }
}

fn is_zero_u64(v: &u64) -> bool { *v == 0 }

pub fn terminal_predecessor(end_version: u64) -> Result<u64> {
    end_version.checked_sub(1).filter(|predecessor| *predecessor != 0).ok_or_else(|| {
        Anomaly::from_code(crate::errors::TERMINAL_SEAL, "The terminal End has no predecessor version")
    })
}

/// Create-only terminal-seal evidence written before the `End{Terminal}` or `End{Split}` seal
/// (`ControlFamily::TerminalSealEvidence`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TerminalSealEvidenceRecord {
    pub database: Db,
    pub successor: Uuid,
    /// The version of the final cut. The End stands at a log position, which [`Self::sealed_batch`] states.
    pub cut_version: Version,
    pub cut_time_micros: Option<i64>,
    pub capture_digest: [u8; 32],
    /// The writer's exact seal of the batch that holds the cut, and the frame at the cut. The node that ends the database finds
    /// and records them. Only version zero has none.
    pub sealed_batch: Option<KeptSeal>,
    /// Ordered `(child_db, filter_digest)` successors when this decision is a multi-child split;
    /// empty for a single-successor terminal seal.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub split_children: Vec<(Db, [u8; 32])>,
    /// Explicit split source when split children were forked from an ancestor rather than `database`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub split_source: Option<rtdb_log::terminal_register::TerminalSource>,
    /// Optional terminal retention hold duration in seconds.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub retain_for: u64,
    /// Optional terminal retention deadline in micros.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retain_until_micros: Option<i64>,
}

impl TerminalSealEvidenceRecord {
    /// True iff this terminal seal evidence describes a multi-child split.
    pub fn is_split(&self) -> bool { !self.split_children.is_empty() }

    /// Validates structural bounds of a split terminal seal (no-op for a single-successor seal).
    pub fn validate_split(&self) -> Result<()> {
        if !self.is_split() {
            return Ok(());
        }
        let mut ids = BTreeSet::new();
        let min_children = if self.split_source.is_some() { 1 } else { 2 };
        if self.cut_version == Version(0)
            || self.cut_time_micros.is_none()
            || !(min_children..=logkeeper_contract::MAX_SPLIT_SUCCESSORS).contains(&self.split_children.len())
            || self.split_children.iter().any(|(child, _)| *child == self.database || child.0.is_nil() || !ids.insert(*child))
        {
            return Err(Anomaly::from_code(crate::errors::SEAL_TERMINAL, "A split requires a positive timed cut and bounded distinct filtered children"));
        }
        if self.split_source.is_some_and(|source| {
            source.database.0.is_nil() || source.cut.position == 0 || source.cut.time_micros.is_none()
        }) {
            return Err(Anomaly::from_code(crate::errors::SEAL_TERMINAL, "A split source requires a database and a positive timed cut"));
        }
        Ok(())
    }

    /// Digest of the order that a committed terminal End selected. It leaves out what the ending node adds, the exact seal
    /// and the retention deadline: a request names neither, and the seal proves itself under the genesis that it inlines.
    pub fn digest(&self) -> [u8; 32] {
        let mut hasher = Sha256::new();
        hasher.update(b"rtdb/terminal-seal-evidence/v3\0");
        hasher.update(self.database.0.as_bytes());
        hasher.update(self.successor.as_bytes());
        hasher.update(self.cut_version.0.to_be_bytes());
        match self.cut_time_micros {
            Some(micros) => {
                hasher.update([1]);
                hasher.update(micros.to_be_bytes());
            }
            None => hasher.update([0]),
        }
        hasher.update(self.capture_digest);
        if !self.split_children.is_empty() || self.split_source.is_some() || self.retain_for != 0 {
            hasher.update(b"\0split\0");
            hasher.update((self.split_children.len() as u64).to_be_bytes());
            for (child, filter_digest) in &self.split_children {
                hasher.update(child.0.as_bytes());
                hasher.update(filter_digest);
            }
            match self.split_source {
                Some(source) => {
                    hasher.update([1]);
                    hasher.update(source.database.0.as_bytes());
                    hasher.update(source.cut.position.to_be_bytes());
                    match source.cut.time_micros {
                        Some(micros) => {
                            hasher.update([1]);
                            hasher.update(micros.to_be_bytes());
                        }
                        None => hasher.update([0]),
                    }
                }
                None => hasher.update([0]),
            }
            hasher.update(self.retain_for.to_be_bytes());
        }
        hasher.finalize().into()
    }
}

mod due_reports;
mod members;
pub struct MemberCensus {
    pub members: Vec<MemberRecord>,
    pub unresolved: BTreeSet<NodeId>,
    pub coverage: CensusCoverage,
}

#[derive(Default)]
struct MemberScanCoverage {
    unreadable_names: u64,
    missing_names: bool,
    unreadable_nodes: BTreeSet<NodeId>,
    first_failure: Option<Anomaly>,
    settled: bool,
    exhaustive: bool,
}

impl MemberScanCoverage {
    fn proves_absence(&self) -> bool {
        self.exhaustive && self.unreadable_names == 0 && self.unreadable_nodes.is_empty()
    }
}

/// One exact member-key read that settled.
#[derive(Clone, Debug, PartialEq)]
pub enum SettledMember {
    Advertised(MemberRecord),
    /// The provider certified that no advertisement is stored at the key.
    CertifiedMiss,
}

pub enum MemberCensusRequest {
    Enumerate(Vec<NodeId>),
    Recover { owner: NodeId, prior: Vec<NodeId> },
}

enum MemberScan {
    Probe,
    FindWriter,
    Census(MemberCensusRequest),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ProbeCoverage {
    Complete,
    Incomplete,
}

struct MemberPage {
    keys: Vec<RegisterKey>,
    child_prefixes: Vec<String>,
    unreadable: u64,
    missing_names: bool,
    end: Result<bool>,
}

pub use due_reports::{ApplyReportOutcome, DueItemState, DueReportRecord};
pub use members::{
    CensusCoverage, DatabaseLoadCounts, EndEvidence, MemberAdvert, MemberChange, MemberLease, MemberPlacementLoad, MemberRecord, MemberRole,
    MembershipDelta, MembershipSummaryRecord, MembershipViewBucket, ReadPlacementLoad, WriterAppendCapacity,
    WriterSubmitGrouping, MEMBERSHIP_VIEW_BUCKETS, membership_view_bucket,
};

/// Admission skew check (T37): rejects keys too far in the future or already below the watermark.
pub fn check_receipt_admission(key: &ReceiptKey, now_millis: i64, max_future_skew_millis: i64, expired_through: i64) -> Result<()> {
    if key.issued_at_millis <= expired_through {
        return Err(crate::errors::receipt_expired());
    }
    if key.issued_at_millis > now_millis.saturating_add(max_future_skew_millis) {
        return Err(crate::errors::receipt_skew());
    }
    Ok(())
}

mod receipts;
pub use receipts::{RetryId, DropPlan, LifecycleOutcome, LossHolds, LossPlan, LossStated, ResumeEvidence, ForkRetryKey, ReceiptRecord};

/// Passive typed facade over all `rtdb-cell` control-plane families.
#[derive(Clone)]
pub struct ControlRecords {
    store: RegisterStore,
    revocation_observations: Arc<AcceptedRevocations>,
    route_control: Option<Arc<dyn RoutePublication>>,
    route_appender: Option<Arc<RouteAppends>>,
}

fn unrecorded_statement(db: Db) -> Anomaly {
    Anomaly::from_code(crate::errors::STATEMENT_UNRECORDED, format!("{db} has no recorded birth statement"))
}

fn unrecorded_class(db: Db) -> Anomaly {
    Anomaly::from_code(crate::errors::CLASS_UNRECORDED, format!("{db} has no birth record, so its class is unknown"))
}

/// Creates a record that is never replaced, or confirms that the one in its place is `value`. `other` refuses any other.
async fn bind_once<T: Serialize + serde::de::DeserializeOwned + PartialEq>(
    register: &Register<T>, key: &RegisterKey, value: &T, other: impl Fn(&T) -> Anomaly,
) -> Result<()> {
    let confirm = |bound: T| if bound == *value { Ok(()) } else { Err(other(&bound)) };
    if let Some(Tagged { value: bound, .. }) = register.read(key).await? { return confirm(bound); }
    let mut prepared = register.prepare_create(key, value)?;
    let unknown = |detail: &str| Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, format!("{key} {detail}"));
    match register.send(&mut prepared).await? {
        SendOutcome::Applied(_) => Ok(()),
        SendOutcome::NotApplied => match register.read(key).await? {
            Some(Tagged { value: bound, .. }) => confirm(bound),
            None => Err(unknown("conflicted and then read as absent")),
        },
        SendOutcome::Unknown => match register.settle(&prepared).await {
            Ok(WriteSettlement::Applied(_)) => Ok(()),
            Ok(WriteSettlement::NotApplied(Some(existing))) => confirm(existing.value),
            Ok(WriteSettlement::NotApplied(None) | WriteSettlement::Pending(_) | WriteSettlement::Unknown(_)) | Err(_) =>
                Err(unknown("create outcome is unsettled")),
        },
    }
}

impl ControlRecords {
    pub fn new(space: RegisterSpace) -> Self {
        Self::on(RegisterStore::new(space))
    }

    pub fn on(store: RegisterStore) -> Self {
        Self { store, revocation_observations: Arc::default(), route_control: None, route_appender: None }
    }

    pub(crate) fn with_revocation_observations(mut self, observations: Arc<AcceptedRevocations>) -> Self {
        self.revocation_observations = observations;
        self
    }

    pub(crate) fn with_route_appender(mut self, route_appender: Arc<RouteAppends>) -> Self {
        self.route_appender = Some(route_appender);
        self
    }

    /// Pool lifecycle writes protected routes through control, while its ordinary register writes stay local.
    pub fn with_route_control(mut self, route_control: Arc<dyn RoutePublication>) -> Self {
        self.route_control = Some(route_control);
        self
    }

    pub fn store(&self) -> &RegisterStore { &self.store }

    pub fn routes(&self) -> Register<RouteSlot> { self.store.family(ControlFamily::Route.declaration()) }
    fn route_journal(&self) -> Register<RouteJournalPage> { self.store.family(ControlFamily::RouteJournal.declaration()) }
    pub fn route_pool_closures(&self) -> Register<ClosedRoutePool> {
        self.store.family(ControlFamily::RoutePoolClosure.declaration())
    }
    pub fn route_journal_bounds(&self) -> Register<RouteJournalBounds> {
        self.store.family(ControlFamily::RouteJournalBounds.declaration())
    }
    pub fn names(&self) -> Register<NameRecord> { self.store.family(ControlFamily::Name.declaration()) }
    pub fn name_bindings(&self) -> Register<NamedRecord> { self.store.family(ControlFamily::NameBinding.declaration()) }
    pub fn terminal_evidence(&self) -> Register<TerminalSealEvidenceRecord> { self.store.family(ControlFamily::TerminalSealEvidence.declaration()) }
    pub fn terminal_evidence_key(&self, cell: &Cell, db: Db, predecessor: u64) -> Result<RegisterKey> {
        ControlFamily::TerminalSealEvidence.key(cell.as_str(), &[&db.to_string(), &predecessor.to_string()])
    }

    /// Reads the evidence staged at the exact predecessor of a committed terminal End.
    pub async fn read_terminal_evidence(&self, cell: &Cell, db: Db, end_version: u64) -> Result<TerminalSealEvidenceRecord> {
        let predecessor = terminal_predecessor(end_version)?;
        let key = self.terminal_evidence_key(cell, db, predecessor)?;
        self.terminal_evidence().read(&key).await?.map(|tagged| tagged.value).ok_or_else(|| {
            Anomaly::from_code(crate::errors::TERMINAL_EVIDENCE_UNSETTLED, "The terminal decision's evidence is not readable yet; retry")
        })
    }
    pub fn members(&self) -> Register<MemberRecord> { self.store.family(ControlFamily::Member.declaration()) }
    pub fn membership_log(&self) -> Register<MembershipDelta> { self.store.family(ControlFamily::MembershipHistory(MembershipHistory::Delta).declaration()) }
    pub fn membership_views(&self) -> Register<MembershipViewBucket> { self.store.family(ControlFamily::MembershipHistory(MembershipHistory::Checkpoint).declaration()) }
    pub fn membership_summaries(&self) -> Register<MembershipSummaryRecord> { self.store.family(ControlFamily::MembershipSummary.declaration()) }
    pub fn receipts(&self) -> Register<ReceiptRecord> { self.store.family(ControlFamily::Receipt.declaration()) }
    pub fn receipt_watermarks(&self) -> Register<i64> { self.store.family(ControlFamily::ReceiptWatermark.declaration()) }
    fn pool_domains(&self) -> Register<PoolDomainRecord> { self.store.family(PoolDomainRecord::FAMILY) }
    pub fn census_fences(&self) -> Register<CensusFenceRecord> { self.store.family(ControlFamily::CensusFence.declaration()) }
    pub fn parked_seals(&self) -> Register<ParkedSeal> { self.store.family(ControlFamily::ParkedSeal.declaration()) }
    pub fn name_indexes(&self) -> Register<()> { self.store.family(ControlFamily::NameIndex.declaration()) }
    pub fn parked_seal_key(&self, cell: &Cell, db: Db) -> Result<RegisterKey> {
        ControlFamily::ParkedSeal.key(cell.as_str(), &[&db.to_string()])
    }

    /// The seal kept at `db`'s newest park, if any.
    pub async fn parked_seal(&self, cell: &Cell, db: Db) -> Result<Option<ParkedSeal>> {
        Ok(self.parked_seals().read(&self.parked_seal_key(cell, db)?).await?.map(|kept| kept.value))
    }

    /// Keeps `seal` for `db`, replacing an earlier epoch's park seal; a racing/newer write conflicts.
    pub async fn keep_parked_seal(&self, cell: &Cell, db: Db, seal: &ParkedSeal) -> Result<CasOutcome> {
        let key = self.parked_seal_key(cell, db)?;
        let reg = self.parked_seals();
        let observed = reg.read(&key).await?;
        if let Some(kept) = &observed {
            if kept.value == *seal {
                return Ok(CasOutcome::Applied(kept.tag.clone()));
            }
            if kept.value.writer_epoch() >= seal.writer_epoch() {
                return Ok(CasOutcome::Conflict);
            }
        }
        reg.cas(&key, observed.as_ref().map(|kept| &kept.tag), seal).await
    }

    pub async fn forget_parked_seal(&self, cell: &Cell, db: Db) -> Result<()> {
        self.parked_seals().delete(&self.parked_seal_key(cell, db)?).await
    }

    pub fn named_key(&self, cell: &Cell, db: Db) -> Result<RegisterKey> {
        ControlFamily::NameBinding.key(cell.as_str(), &[&db.to_string()])
    }

    /// The birth record before applying any fork attachment.
    pub async fn named(&self, cell: &Cell, db: Db) -> Result<Option<Tagged<NamedRecord>>> {
        self.name_bindings().read(&self.named_key(cell, db)?).await
    }

    /// Every database with a birth record in `cell`, in database order, whatever pool serves it: a Cell-pool database
    /// (such as the Cell catalog's root database) and an installation database alike.
    pub async fn named_databases(&self, cell: &Cell) -> Result<Vec<Db>> {
        let prefix = ControlFamily::NameBinding.prefix(cell.as_str(), &[])?;
        let mut databases = self.name_bindings().list_all(&prefix).await?.into_iter().map(|key| {
            key.strip_prefix(prefix.as_str()).and_then(rtdb_value::ordered_hex::parse_simple_uuid).map(Db)
                .ok_or_else(|| Anomaly::from_code(rtdb_head_look::errors::DATABASE_ID, "A birth record key names no database"))
        }).collect::<Result<Vec<_>>>()?;
        databases.sort_unstable_by_key(|db| db.0);
        databases.dedup();
        Ok(databases)
    }

    /// The class `db` was created with. A database without a birth record has no known class, never the Data class.
    pub async fn class(&self, cell: &Cell, db: Db) -> Result<DatabaseClass> {
        self.named(cell, db).await?.map(|named| named.value.class)
            .ok_or_else(|| unrecorded_class(db))
    }

    /// What `db`'s signed birth binds ([`DatabaseBinding::terms`]). A birth derived from `db` may repeat it.
    pub async fn birth_terms(&self, cell: &Cell, db: Db) -> Result<BirthTerms> {
        self.binding(cell, db).await?.ok_or_else(|| unrecorded_class(db))?.terms(db)
    }

    /// Refuses [`crate::errors::LEDGER_CLASS`] an act that would re-create `db`'s state from an earlier cut when `db` is a ledger.
    /// A database without a birth record refuses [`crate::errors::CLASS_UNRECORDED`]: it may be a ledger.
    pub async fn require_rebuildable(&self, cell: &Cell, db: Db) -> Result<Rebuildable> {
        let class = self.named(cell, db).await?.map(|named| named.value.class);
        rebuildable::rebuildable(db, class).map_err(|refused| match refused {
            rebuildable::Refusal::Ledger => Anomaly::from_code(crate::errors::LEDGER_CLASS,
                format!("{db} is a ledger database: it is never forked, restored, rewound or succeeded")),
            rebuildable::Refusal::Unrecorded => unrecorded_class(db),
        })
    }

    /// The part of [`Self::require_rebuildable`] a request answers before its receipt is read. Disposal deletes a birth record,
    /// so an absent one leaves the request to its receipt, which may hold a settled answer, and then to the act.
    pub async fn refuse_ledger_rebuild(&self, cell: &Cell, db: Db) -> Result<()> {
        match self.require_rebuildable(cell, db).await {
            Err(error) if error.code != crate::errors::CLASS_UNRECORDED => Err(error),
            _ => Ok(()),
        }
    }

    pub async fn binding(&self, cell: &Cell, db: Db) -> Result<Option<DatabaseBinding>> {
        let Some(mut named) = self.named(cell, db).await?.map(|named| named.value) else {
            return Ok(None);
        };
        let mut access = named.birth_access.clone();
        if let Some(pool) = named.fork_reservation_pool.as_ref() {
            match self.fork_disposition(pool, db).await?.map(|disposition| disposition.value) {
                Some(ForkDisposition::Attached { binding, .. }) => {
                    named.name = binding.name;
                    access = Some(TenantAccess::restricted(binding.audience, binding.ceilings));
                }
                _ => access = Some(TenantAccess::Hidden),
            }
        }
        let realm = rtdb_domain::names::CellName::try_from(cell.to_string())?;
        let access = match access {
            Some(tenant) => rtdb_database::serving::AttachmentAccess::from_birth(realm, tenant),
            None => rtdb_database::serving::AttachmentAccess::Closed,
        };
        Ok(Some(DatabaseBinding { birth: named, access }))
    }

    /// Whom `db` admitted by the time it ended. A disposal that ran before ended the attach of a fork, and the record of that
    /// attach still names the audience. `None` where no birth record stands.
    pub async fn ended_audience(&self, cell: &Cell, db: Db) -> Result<Option<rtdb_database::serving::AttachmentAccess>> {
        let Some(DatabaseBinding { birth, access }) = self.binding(cell, db).await? else { return Ok(None) };
        if let Some(pool) = birth.fork_reservation_pool.as_ref()
            && let Some(ForkDisposition::Ended { binding, .. }) = self.fork_disposition(pool, db).await?.map(|disposition| disposition.value)
        {
            let realm = rtdb_domain::names::CellName::try_from(cell.to_string())?;
            return Ok(Some(rtdb_database::serving::AttachmentAccess::from_birth(
                realm, TenantAccess::restricted(binding.audience, binding.ceilings))));
        }
        Ok(Some(access))
    }

    /// Records the birth of `db`, create-only. An id with a recorded end takes no second record: its birth would be refused, and until
    /// then the record would give the old database another audience and hide its recorded end.
    pub async fn create_named(&self, cell: &Cell, db: Db, record: &NamedRecord) -> Result<CasOutcome> {
        if let Some(name) = &record.name {
            rtdb_store::register::check_component(name)?;
        }
        let key = self.named_key(cell, db)?;
        let mut record = record.clone();
        if record.feed_key.is_empty() {
            record.feed_key = db.0.as_bytes().to_vec();
        }
        if record.feed_key.len() > rtdb_log::feed_key::MAX_FEED_KEY {
            return Err(Anomaly::from_code(crate::errors::FEED_KEY, "The feed key is too long"));
        }
        // Disposal records the end before it deletes the birth record, so reading them in this order misses neither.
        if self.name_bindings().read(&key).await?.is_none()
            && (self.ended(cell, db).await?.is_some() || self.unborn_birth(cell, db).await?.is_some())
        {
            return Err(Anomaly::from_code(crate::errors::PLANNED_ENDED, format!("{db} ended; no database is born under it again")));
        }
        self.name_bindings().create(&key, &record).await
    }

    pub async fn forget_named(&self, cell: &Cell, db: Db) -> Result<()> {
        self.name_bindings().delete(&self.named_key(cell, db)?).await?;
        self.declared_losses().delete(&self.declared_loss_key(cell, db)?).await
    }

    pub fn route_key(&self, cell: &Cell, database: Db) -> Result<RegisterKey> {
        ControlFamily::Route.key(cell.as_str(), &[&database.to_string()])
    }

    pub async fn read_route(&self, cell: &Cell, database: Db) -> Result<Option<Tagged<RouteRecord>>> {
        let key = self.route_key(cell, database)?;
        Ok(self.routes().read(&key).await?.and_then(|slot| {
            slot.value.routed().cloned().map(|value| Tagged { value, tag: slot.tag })
        }))
    }

    pub fn name_key(&self, pool: &Pool, name: &str) -> Result<RegisterKey> {
        let [first, ..]: [u8; 32] = Sha256::digest(name.as_bytes()).into();
        let hash = format!("{first:02x}");
        ControlFamily::Name.key(pool.as_str(), &[&hash, name])
    }

    pub async fn name(&self, pool: &Pool, name: &str) -> Result<Option<Tagged<NameRecord>>> {
        let key = self.name_key(pool, name)?;
        self.names().read(&key).await
    }

    /// A CAS on a name by a node of `pool`, from `observed` (absent: create-only).
    pub async fn put_name(
        &self,
        pool: &Pool,
        name: &str,
        observed: Option<&Tagged<NameRecord>>,
        record: &NameRecord,
    ) -> Result<CasOutcome> {
        use NameRecord::*;
        let legal = match (observed.map(|observed| &observed.value), record) {
            (None, Bound { .. }) => true,
            (Some(Dropped { db: was }), Bound { db, .. }) => was != db,
            (Some(Moved { .. }), Bound { .. }) => true,
            (Some(Bound { db: was, .. }), Dropped { db }) => was == db,
            (Some(Bound { db: was, .. }), Moved { db, pool: to }) => was == db && to != pool,
            (Some(Bound { db: was, .. }), Bound { db, .. }) => was != db,
            (Some(prior), Retiring { db, .. }) => !matches!(prior, Retiring { .. }) && prior.database() == *db,
            _ => false,
        };
        if !legal {
            return Err(Anomaly::from_code(crate::errors::NAME_TRANSITION, format!("A name cannot go from {:?} to {record:?}", observed.map(|observed| &observed.value))));
        }
        let key = self.name_key(pool, name)?;
        self.names().cas(&key, observed.map(|observed| &observed.tag), record).await
    }

    pub async fn forget_name(&self, pool: &Pool, name: &str, observed: &Tagged<NameRecord>) -> Result<bool> {
        let key = self.name_key(pool, name)?;
        Ok(self.names().delete_tagged(&key, &observed.tag).await?.is_absent())
    }

    pub fn census_fence_key(&self, cell: &Cell, db: Db) -> Result<RegisterKey> {
        let id = db.to_string();
        ControlFamily::CensusFence.key(cell.as_str(), &[&id])
    }

    pub async fn read_census_fence(&self, cell: &Cell, db: Db) -> Result<Option<i64>> {
        let key = self.census_fence_key(cell, db)?;
        Ok(self.census_fences().read(&key).await?.map(|tagged| tagged.value.as_of_micros))
    }

    pub async fn forget_census_fence(&self, cell: &Cell, db: Db) -> Result<()> {
        let key = self.census_fence_key(cell, db)?;
        self.census_fences().delete(&key).await
    }

    /// Advances `db`'s census read fence to at least `at` by bounded monotone CAS and returns the resulting fence.
    ///
    /// Only a parked head needs it: nothing in its log carries the keeper time that its census promised, and keepers that lost
    /// their media can witness an earlier one to the next writer, which reads the fence once, after the head names it.
    pub async fn advance_census_fence(&self, cell: &Cell, db: Db, at: i64) -> Result<i64> {
        let key = self.census_fence_key(cell, db)?;
        match self
            .census_fences()
            .cas_update(&key, DEFAULT_CAS_BUDGET, |current| {
                let next = current.map_or(at, |observed| observed.as_of_micros.max(at));
                if current.is_some_and(|observed| observed.as_of_micros >= next) {
                    Ok(None)
                } else {
                    Ok(Some(CensusFenceRecord { as_of_micros: next }))
                }
            })
            .await?
        {
            UpdateOutcome::Applied(tagged) => Ok(tagged.value.as_of_micros),
            UpdateOutcome::Unchanged(Some(tagged)) => Ok(tagged.value.as_of_micros),
            UpdateOutcome::Unchanged(None) => Ok(at),
            UpdateOutcome::Contended => Err(Anomaly::from_code(crate::errors::CENSUS_FENCE_CONTENDED, format!("{key} kept changing under its advance"))),
        }
    }

    pub fn member_key(&self, pool: &Pool, node: &NodeId) -> Result<RegisterKey> {
        if pool.as_str() == rtdb_identity::CONTROL_POOL {
            return Err(Anomaly::from_code(crate::errors::CONTROL_POOL, "Control members use the control roster"));
        }
        ControlFamily::Member.key(pool.as_str(), &[node.as_str()])
    }

    pub fn membership_log_key(&self, pool: &Pool, version: u64) -> Result<RegisterKey> {
        ControlFamily::MembershipHistory(MembershipHistory::Delta).key(pool.as_str(), &[&format!("{version:020}")])
    }

    pub fn membership_view_key(&self, pool: &Pool, checkpoint: u64, shard: u16) -> Result<RegisterKey> {
        ControlFamily::MembershipHistory(MembershipHistory::Checkpoint).key(pool.as_str(), &[&format!("{checkpoint:020}"), &format!("{shard:02}")])
    }

    pub fn membership_summary_key(&self, pool: &Pool) -> Result<RegisterKey> {
        ControlFamily::MembershipSummary.key(pool.as_str(), &["summary"])
    }

    pub fn encode_summary(summary: &MembershipSummaryRecord) -> Result<bytes::Bytes> {
        rtdb_store::register::encode_envelope(ControlFamily::MembershipSummary.declaration().format(), summary)
            .map(bytes::Bytes::from)
    }

    pub fn decode_summary(bytes: &[u8]) -> Result<MembershipSummaryRecord> {
        rtdb_store::register::decode_envelope(ControlFamily::MembershipSummary.declaration().format(), bytes)
    }

    pub fn encode_deltas(deltas: &[MembershipDelta]) -> Result<bytes::Bytes> {
        rtdb_store::register::encode_envelope(ControlFamily::MembershipHistory(MembershipHistory::Delta).declaration().format(), &deltas)
            .map(bytes::Bytes::from)
    }

    pub fn decode_deltas(bytes: &[u8]) -> Result<Vec<MembershipDelta>> {
        rtdb_store::register::decode_envelope(ControlFamily::MembershipHistory(MembershipHistory::Delta).declaration().format(), bytes)
    }

    /// Reads the pool's membership summary, or reports it unchanged under `known`.
    pub async fn read_membership_summary(&self, pool: &Pool, known: Option<&Tag>) -> Result<RegisterRead<MembershipSummaryRecord>> {
        let key = self.membership_summary_key(pool)?;
        match known {
            Some(tag) => self.membership_summaries().read_if_changed(&key, tag).await,
            None => Ok(self.membership_summaries().read(&key).await?.map_or(RegisterRead::Missing, RegisterRead::Changed)),
        }
    }

    /// Replaces the pool's membership summary conditionally on the tag its writer observed.
    pub async fn put_membership_summary(
        &self,
        pool: &Pool,
        observed: Option<&Tag>,
        summary: &MembershipSummaryRecord,
    ) -> Result<CasOutcome> {
        let key = self.membership_summary_key(pool)?;
        self.membership_summaries().cas(&key, observed, summary).await
    }

    /// Creates log entry `delta.version`; `Conflict` means another refresher already wrote that version.
    pub async fn append_membership_delta(&self, pool: &Pool, delta: &MembershipDelta) -> Result<CasOutcome> {
        let key = self.membership_log_key(pool, delta.version)?;
        self.membership_log().create(&key, delta).await
    }

    pub async fn read_membership_delta(&self, pool: &Pool, version: u64) -> Result<Option<MembershipDelta>> {
        let key = self.membership_log_key(pool, version)?;
        Ok(self.membership_log().read(&key).await?.map(|tagged| tagged.value))
    }

    /// Reads log entries `after + 1 ..= through` in log order, fetching them concurrently.
    /// `None` when any entry is gone: a compaction retired it, and the reader must start from a checkpoint.
    pub async fn read_membership_deltas(&self, pool: &Pool, after: u64, through: u64) -> Result<Option<Vec<MembershipDelta>>> {
        let reads: Vec<Option<MembershipDelta>> = stream::iter(after.saturating_add(1)..=through)
            .map(|version| self.read_membership_delta(pool, version))
            .buffered(MEMBER_READS)
            .try_collect()
            .await?;
        Ok(reads.into_iter().collect())
    }

    /// Writes checkpoint `version` as its shards, concurrently. A shard already present was written by another
    /// refresher from the same log, so it holds the same members.
    #[allow(clippy::indexing_slicing, reason = "A bucket is a remainder of `MEMBERSHIP_VIEW_BUCKETS`, the number of shards made here.")]
    pub async fn write_membership_view(&self, pool: &Pool, version: u64, members: impl IntoIterator<Item = MemberAdvert>) -> Result<()> {
        let mut shards: Vec<MembershipViewBucket> = (0..MEMBERSHIP_VIEW_BUCKETS)
            .map(|shard| MembershipViewBucket { version, shard, members: Vec::new() })
            .collect();
        for advert in members {
            shards[usize::from(membership_view_bucket(&advert.node))].members.push(advert);
        }
        let views = self.membership_views();
        stream::iter(shards)
            .map(|shard| {
                let views = &views;
                async move {
                    let key = self.membership_view_key(pool, version, shard.shard)?;
                    views.create(&key, &shard).await.map(drop)
                }
            })
            .buffer_unordered(MEMBER_READS)
            .try_collect::<Vec<()>>()
            .await
            .map(drop)
    }

    /// Reads checkpoint `version`'s shards concurrently; their order does not matter.
    /// Checkpoint 0 is the empty membership. `None` when a shard is gone: a later compaction retired the checkpoint.
    pub async fn read_membership_view(&self, pool: &Pool, version: u64) -> Result<Option<Vec<MemberAdvert>>> {
        if version == 0 {
            return Ok(Some(Vec::new()));
        }
        let views = self.membership_views();
        let shards: Vec<Option<Tagged<MembershipViewBucket>>> = stream::iter(0..MEMBERSHIP_VIEW_BUCKETS)
            .map(|shard| {
                let views = &views;
                async move { views.read(&self.membership_view_key(pool, version, shard)?).await }
            })
            .buffer_unordered(MEMBER_READS)
            .try_collect()
            .await?;
        let Some(shards) = shards.into_iter().collect::<Option<Vec<_>>>() else { return Ok(None) };
        if shards.iter().any(|shard| shard.value.version != version) {
            return Err(Anomaly::from_code(crate::errors::MEMBERSHIP_LOG, format!("Membership checkpoint {version} of {pool} holds another version")));
        }
        Ok(Some(shards.into_iter().flat_map(|shard| shard.value.members).collect()))
    }

    /// Deletes log entries at or below `log_floor` and checkpoints below `checkpoint_floor`.
    /// Run after a summary naming both floors is published, so no reader of that summary needs what goes.
    pub async fn retire_membership(&self, pool: &Pool, log_floor: u64, checkpoint_floor: u64) -> Result<()> {
        let log = ControlFamily::MembershipHistory(MembershipHistory::Delta).prefix(pool.as_str(), &[])?;
        let views = ControlFamily::MembershipHistory(MembershipHistory::Checkpoint).prefix(pool.as_str(), &[])?;
        let version_of = |key: &str, from_end: usize| -> Option<u64> { key.rsplit('/').nth(from_end)?.parse().ok() };
        let mut retired: Vec<String> = self.store.list_all(log.as_str()).await?
            .into_iter()
            .filter(|key| version_of(key, 0).is_some_and(|version| version <= log_floor))
            .collect();
        retired.extend(
            self.store.list_all(views.as_str()).await?
                .into_iter()
                .filter(|key| version_of(key, 1).is_some_and(|version| version < checkpoint_floor)),
        );
        stream::iter(retired)
            .map(|key| async move { self.store.delete(&key).await })
            .buffer_unordered(MEMBER_READS)
            .try_collect::<Vec<()>>()
            .await
            .map(drop)
    }

    /// Reads the data member's authoritative advertisement and its conditional tag.
    pub async fn read_member(&self, pool: &Pool, node: &NodeId) -> Result<Option<Tagged<MemberRecord>>> {
        let key = self.member_key(pool, node)?;
        let member = self.members().read(&key).await?;
        if let Some(tagged) = &member {
            let record = &tagged.value;
            record.role.require_data_advertisement()?;
            if record.node != *node {
                return Err(Anomaly::from_code(crate::errors::MEMBERSHIP_LOG, "The member advertisement does not match its node key"));
            }
        }
        Ok(member)
    }

    /// Reads the data member's advertisement at its exact key. A miss counts only under the provider's
    /// tagged-absence guarantee; an uncertified miss is an error, never an absence.
    pub async fn read_member_settled(&self, pool: &Pool, node: &NodeId) -> Result<SettledMember> {
        match self.read_member(pool, node).await? {
            Some(tagged) => Ok(SettledMember::Advertised(tagged.value)),
            None if self.store.space().certifies_tagged_absence() => Ok(SettledMember::CertifiedMiss),
            None => Err(Anomaly::from_code(
                crate::errors::MEMBERSHIP_LOG, "The register provider cannot establish the member's absence",
            )),
        }
    }

    async fn read_scanned_member(&self, pool: &Pool, node: NodeId, clock: &dyn Monotonic) -> (NodeId, Result<Option<MemberRecord>>) {
        let until = ReadBefore::within(clock, MEMBER_READ_WITHIN);
        let expired = || Anomaly::from_code(crate::errors::MEMBERSHIP_LOG, "The member advertisement read exceeded its deadline");
        let read = tokio::select! {
            biased;
            () = until.elapsed() => Err(expired()),
            value = self.read_member(pool, &node) => value,
        };
        let result = match read {
            Ok(None) if !self.store.space().certifies_tagged_absence() => Err(Anomaly::from_code(
                crate::errors::MEMBERSHIP_LOG, "The register provider cannot establish the member's absence",
            )),
            Ok(member) if !until.is_over() => Ok(member.map(|tagged| tagged.value)),
            read => Err(read.err().unwrap_or_else(expired)),
        };
        (node, result)
    }

    /// Listing progresses independently of point reads. The census drains each
    /// admitted page and the exact-key remainder with a deadline per key; only
    /// a lookup abandons pending reads at the caller's deadline.
    async fn scan_member_advertisements<T>(
        &self, pool: &Pool, scope: MemberScan, until: ReadBefore<'_>,
        coverage: &mut MemberScanCoverage, mut visit: impl FnMut(MemberRecord) -> ControlFlow<T>,
    ) -> Result<Option<T>> {
        if pool.as_str() == rtdb_identity::CONTROL_POOL {
            return Err(Anomaly::from_code(crate::errors::CONTROL_POOL, "Control members use the control roster"));
        }
        let register = self.members();
        let prefix = register.prefix(pool.as_str(), &[])?;
        let probe = matches!(scope, MemberScan::Probe);
        let lookup = !matches!(scope, MemberScan::Census(_));
        let (enumerate, known, recovery) = match scope {
            MemberScan::Probe | MemberScan::FindWriter => (true, Vec::new(), None),
            MemberScan::Census(MemberCensusRequest::Enumerate(known)) => (true, known, None),
            MemberScan::Census(MemberCensusRequest::Recover { owner, prior }) => (false, prior, Some(owner)),
        };
        let first = enumerate.then_some(ChildRequest { limit: MEMBER_PAGE_LIMIT, cursor: None });
        let mut listing_finished = !enumerate;
        let pages = stream::unfold((first, BTreeSet::new()), |(request, mut seen_tokens)| {
            let register = &register;
            let prefix = &prefix;
            async move {
                let request = request?;
                tokio::task::consume_budget().await;
                let expired = || Anomaly::from_code(crate::errors::MEMBERSHIP_LOG, "Listing member names exceeded its deadline");
                let listed = if until.is_over() {
                    Err(expired())
                } else {
                    tokio::select! {
                        biased;
                        () = until.elapsed() => Err(expired()),
                        page = register.list_children(prefix, request) => page,
                    }
                };
                let mut page = match listed {
                    Ok(page) if !until.is_over() => page,
                    result => {
                        let error = result.err().unwrap_or_else(expired);
                        let page = MemberPage { keys: Vec::new(), child_prefixes: Vec::new(), unreadable: 0, missing_names: true, end: Err(error) };
                        return Some((page, (None, seen_tokens)));
                    }
                };
                if probe && page.keys.len() > MEMBER_PAGE_LIMIT.get() {
                    page.keys.truncate(MEMBER_PAGE_LIMIT.get());
                    page.missing_names = true;
                }
                let (next, end) = match page.tail {
                    ChildTail::End => (None, Ok(true)),
                    _ if probe => (None, Ok(false)),
                    ChildTail::More(ChildCursor::Provider(token)) if seen_tokens.insert(token.as_str().to_owned()) => {
                        (Some(ChildRequest { limit: MEMBER_PAGE_LIMIT, cursor: Some(ChildCursor::Provider(token)) }), Ok(false))
                    }
                    ChildTail::More(cursor @ ChildCursor::Local(_)) => {
                        (Some(ChildRequest { limit: MEMBER_PAGE_LIMIT, cursor: Some(cursor) }), Ok(false))
                    }
                    ChildTail::More(_) | ChildTail::Unknown => (None, Err(Anomaly::from_code(
                        crate::errors::MEMBERSHIP_LOG, "The membership census has no advancing continuation",
                    ))),
                };
                let page = MemberPage { keys: page.keys, child_prefixes: page.child_prefixes,
                    unreadable: page.unreadable, missing_names: page.missing_names, end };
                Some((page, (next, seen_tokens)))
            }
        });
        futures::pin_mut!(pages);
        let mut known = Some(known);
        let mut claimed = BTreeSet::new();
        let mut observed_prefixes = BTreeSet::new();
        let mut outstanding = BTreeSet::new();
        let mut waiting = VecDeque::<std::vec::IntoIter<NodeId>>::new();
        let mut known_keys = Vec::new().into_iter();
        let mut reads = FuturesUnordered::new();
        let mut known_reads = FuturesUnordered::new();
        let read_member = |node| self.read_scanned_member(pool, node, until.clock());
        if let Some(owner) = recovery {
            outstanding.extend(known.take().into_iter().flatten());
            outstanding.insert(owner.clone());
            known_reads.push(read_member(owner));
        }
        let mut listing_error = None;
        let limit = until.elapsed();
        let expired = || Anomaly::from_code(crate::errors::MEMBERSHIP_LOG, "The member lookup exceeded its deadline");
        tokio::pin!(limit);
        loop {
            if lookup && until.is_over() {
                return Err(expired());
            }
            if listing_finished && let Some(known) = known.take() {
                let remaining: Vec<_> = known.into_iter().filter(|node| claimed.insert(node.clone())).collect();
                outstanding.extend(remaining.iter().cloned());
                known_keys = remaining.into_iter();
            }
            while reads.len() + known_reads.len() < MEMBER_READS {
                if known_reads.len() < MEMBER_READS / 2 && let Some(node) = known_keys.next() {
                    known_reads.push(read_member(node));
                } else if let Some(mut page) = waiting.pop_front() {
                    if let Some(node) = page.next() {
                        reads.push(read_member(node));
                    }
                    if page.len() != 0 {
                        waiting.push_back(page);
                    }
                } else if let Some(node) = known_keys.next() {
                    known_reads.push(read_member(node));
                } else {
                    break;
                }
            }
            if listing_finished && reads.is_empty() && known_reads.is_empty() {
                coverage.unreadable_nodes = outstanding;
                return listing_error.map_or(Ok(None), Err);
            }
            let (node, read) = tokio::select! {
                biased;
                () = &mut limit, if lookup => return Err(expired()),
                Some(read) = known_reads.next(), if !known_reads.is_empty() => read,
                Some(read) = reads.next(), if !reads.is_empty() => read,
                page = pages.next(), if !listing_finished => {
                    match page {
                        None => listing_finished = true,
                        Some(page) => {
                            coverage.unreadable_names += page.unreadable;
                            for prefix in page.child_prefixes {
                                coverage.missing_names |= !observed_prefixes.insert(prefix);
                            }
                            coverage.missing_names |= page.missing_names;
                            match page.end {
                                Ok(exhaustive) => coverage.exhaustive |= exhaustive && !coverage.missing_names,
                                Err(error) => { listing_error = Some(error); }
                            }
                            let nodes: Vec<_> = page.keys.into_iter().filter_map(|key| {
                                let Some(tail) = key.as_str().strip_prefix(prefix.as_str()) else {
                                    coverage.missing_names = true;
                                    coverage.exhaustive = false;
                                    return None;
                                };
                                let node = NodeId::new(tail);
                                if self.member_key(pool, &node).is_ok_and(|canonical| canonical == key)
                                    && claimed.insert(node.clone())
                                {
                                    Some(node)
                                } else {
                                    coverage.missing_names = true;
                                    coverage.exhaustive = false;
                                    None
                                }
                            }).collect();
                            outstanding.extend(nodes.iter().cloned());
                            if !nodes.is_empty() {
                                waiting.push_back(nodes.into_iter());
                            }
                        }
                    }
                    continue;
                }
            };
            if lookup && until.is_over() {
                return Err(expired());
            }
            match read {
                Ok(member) => {
                    coverage.settled = true;
                    outstanding.remove(&node);
                    if let Some(member) = member && let ControlFlow::Break(value) = visit(member) {
                        return Ok(Some(value));
                    }
                }
                Err(error) => {
                    tracing::warn!(%pool, %node, code = %error.code, "Could not read the member advertisement");
                    coverage.first_failure.get_or_insert(error);
                }
            }
        }
    }

    /// Releases each validated advertisement as it settles within one bounded name page.
    pub async fn observe_member_page(
        &self, pool: &Pool, until: ReadBefore<'_>, mut observe: impl FnMut(MemberRecord),
    ) -> Result<ProbeCoverage> {
        let mut coverage = MemberScanCoverage::default();
        self.scan_member_advertisements(pool, MemberScan::Probe, until, &mut coverage, |member| {
            observe(member);
            ControlFlow::<std::convert::Infallible>::Continue(())
        }).await?;
        Ok(if coverage.proves_absence() {
            ProbeCoverage::Complete
        } else {
            ProbeCoverage::Incomplete
        })
    }

    /// Reads the pool's independent advertisements and settles unlisted known keys
    /// under the same deadline. A partial census keeps verified members and no inferred withdrawals.
    pub async fn list_members(&self, pool: &Pool, request: MemberCensusRequest, clock: &dyn Monotonic) -> Result<MemberCensus> {
        let until = ReadBefore::within(clock, crate::timing::ACT_TIMEOUT);
        let mut members = Vec::new();
        let mut coverage = MemberScanCoverage::default();
        let scanned = self.scan_member_advertisements(pool, MemberScan::Census(request), until, &mut coverage, |member| {
            members.push(member);
            ControlFlow::<std::convert::Infallible>::Continue(())
        }).await;
        let listing_error = scanned.err();
        let unresolved = coverage.unreadable_nodes;
        let unreadable_names = (listing_error.is_none() && coverage.exhaustive).then_some(coverage.unreadable_names);
        if let Some(error) = listing_error {
            if !coverage.settled {
                return Err(error);
            }
            tracing::warn!(%pool, code = %error.code, "The membership census has partial coverage");
        }
        let coverage = match unreadable_names {
            Some(count) => CensusCoverage::Enumerated(count + unresolved.len() as u64),
            None => CensusCoverage::Incomplete,
        };
        Ok(MemberCensus { members, unresolved, coverage })
    }

    /// Resolves a live pool node by writer key digest from the pool's `member/<node>` records, for a caller whose
    /// membership view does not hold it yet.
    pub async fn member_by_writer(
        &self,
        pool: &Pool,
        writer_key: [u8; 32],
        now_millis: impl Fn() -> Millis,
        until: ReadBefore<'_>,
    ) -> Result<Option<MemberRecord>> {
        let mut coverage = MemberScanCoverage::default();
        let found = self.scan_member_advertisements(pool, MemberScan::FindWriter, until, &mut coverage, |member| {
            if member.writer_key() == Some(writer_key) && member.expires_at_millis > now_millis() {
                ControlFlow::Break(member)
            } else {
                ControlFlow::Continue(())
            }
        }).await?;
        if found.is_some() {
            return Ok(found);
        }
        if coverage.proves_absence() {
            return Ok(None);
        }
        Err(coverage.first_failure.unwrap_or_else(|| Anomaly::from_code(
            crate::errors::MEMBERSHIP_LOG, "The membership census cannot establish that the writer is absent",
        )))
    }

    /// Discovers every pool that has published a membership summary.
    pub async fn membership_pools(&self) -> Result<Vec<Pool>> {
        let decl = ControlFamily::MembershipSummary.declaration();
        let suffix = format!(
            "/{}/{}/{}/summary",
            decl.grant_class().as_str(),
            decl.owner().as_str(),
            decl.family()
        );
        let keys = self.store.list_all("rtdb/pool/").await?;
        Ok(keys
            .into_iter()
            .filter_map(|key| {
                let rest = key.strip_prefix("rtdb/pool/")?;
                let pool = rest.strip_suffix(&suffix)?;
                (!pool.contains('/')).then(|| Pool::new(pool))
            })
            .collect())
    }

    /// Every data pool that holds a member advertisement or has published a membership summary, so a pool whose first
    /// member has joined is listed before any refresher has published it.
    pub async fn member_pools(&self) -> Result<BTreeSet<Pool>> {
        let directory = |family: ControlFamily| {
            let decl = family.declaration();
            format!("{}/{}/{}/", decl.grant_class().as_str(), decl.owner().as_str(), decl.family())
        };
        let families = [directory(ControlFamily::Member), directory(ControlFamily::MembershipSummary)];
        let keys = self.store.list_all("rtdb/pool/").await?;
        Ok(keys
            .iter()
            .filter_map(|key| {
                let (pool, rest) = key.strip_prefix("rtdb/pool/")?.split_once('/')?;
                (pool != rtdb_identity::CONTROL_POOL && families.iter().any(|family| rest.starts_with(family.as_str())))
                    .then(|| Pool::new(pool))
            })
            .collect())
    }

    pub fn receipt_key(&self, pool: &Pool, key: &ReceiptKey) -> Result<RegisterKey> {
        let [issued, principal, retry] = key.suffix();
        ControlFamily::Receipt.key(pool.as_str(), &[&issued, &principal, &retry])
    }

    pub fn receipt_watermark_key(&self, pool: &Pool) -> Result<RegisterKey> {
        ControlFamily::ReceiptWatermark.key(pool.as_str(), &["through"])
    }

    /// Monotone bounded CAS advance of the single per-pool receipt `expired_through` watermark (T37).
    pub(crate) async fn advance_receipt_watermark(&self, pool: &Pool, through_millis: i64) -> Result<UpdateOutcome<i64>> {
        let key = self.receipt_watermark_key(pool)?;
        self.receipt_watermarks()
            .cas_update(&key, DEFAULT_CAS_BUDGET, |current| {
                if current.is_some_and(|&v| v >= through_millis) {
                    Ok(None)
                } else {
                    Ok(Some(through_millis))
                }
            })
            .await
    }

    /// Reads the storage domain bound to `pool`, if any.
    pub async fn log_pool(&self, pool: &Pool) -> Result<logkeeper_contract::PoolId> {
        crate::pool_name::data_pool(pool.as_str())?;
        let name = logkeeper_contract::PoolName::new(pool.as_str())
            .ok_or_else(|| Anomaly::from_code(crate::errors::POOL, format!("{pool} is not a pool name")))?;
        let domain = self.pool_domain(pool).await?
            .and_then(|binding| logkeeper_contract::DomainId::new(binding.domain.as_str()))
            .ok_or_else(|| Anomaly::from_code(crate::errors::POOL_DOMAIN, format!("{pool} has no valid storage domain binding")))?;
        Ok(logkeeper_contract::PoolId::new(domain, name))
    }

    /// The storage domain of `pool`.
    pub async fn pool_domain(&self, pool: &Pool) -> Result<Option<PoolDomainRecord>> {
        let key = PoolDomainRecord::key(pool.as_str())?;
        Ok(self.pool_domains().read(&key).await?.map(|tagged| tagged.value))
    }

    pub async fn pool_class(&self, pool: &Pool) -> Result<Option<PoolClass>> {
        let key = ControlFamily::PoolClass.key(pool.as_str(), &["class"])?;
        let family = self.store.family::<PoolClass>(ControlFamily::PoolClass.declaration());
        Ok(family.read(&key).await?.map(|record| record.value))
    }

    /// The class and storage-domain bindings which allow a shard peer to cross pools.
    pub async fn same_shard_scope(&self, source: &Pool, target: &Pool) -> Result<bool> {
        if source == target { return Ok(true); }
        let domain = self.pool_domain(source).await?;
        let class = self.pool_class(source).await?;
        Ok(domain.is_some() && class.is_some() && self.pool_domain(target).await? == domain
            && self.pool_class(target).await? == class)
    }

    pub async fn bind_pool_class(&self, pool: &Pool, class: &PoolClass) -> Result<()> {
        let key = ControlFamily::PoolClass.key(pool.as_str(), &["class"])?;
        let family = self.store.family::<PoolClass>(ControlFamily::PoolClass.declaration());
        bind_once(&family, &key, class, |_| {
            Anomaly::from_code(crate::errors::CONFIGURATION, format!("Pool {pool} has another placement class"))
        }).await
    }

    /// Begins a lifecycle receipt with bounded CAS (`Absent` claim); returns existing record on conflict.
    pub async fn begin_receipt(
        &self,
        pool: &Pool,
        key: &ReceiptKey,
        record: &ReceiptRecord,
    ) -> Result<std::result::Result<Tag, Tagged<ReceiptRecord>>> {
        let reg_key = self.receipt_key(pool, key)?;
        let reg = self.receipts();
        let mut prepared = reg.prepare_create(&reg_key, record)?;
        match reg.send(&mut prepared).await? {
            SendOutcome::Applied(tag) => Ok(Ok(tag)),
            SendOutcome::NotApplied => {
                let existing = reg.read(&reg_key).await?.ok_or_else(|| {
                    Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "Receipt conflicted and then read as absent")
                })?;
                Ok(Err(existing))
            }
            SendOutcome::Unknown => match reg.settle(&prepared).await {
                Ok(WriteSettlement::Applied(current)) => Ok(Ok(current.tag)),
                Ok(
                    WriteSettlement::NotApplied(_)
                    | WriteSettlement::Pending(_)
                    | WriteSettlement::Unknown(_),
                )
                | Err(_) => Err(Anomaly::from_code(
                    rtdb_store::errors::OUTCOME_UNKNOWN,
                    "Receipt create outcome is unsettled",
                )),
            },
        }
    }

    /// Records the typed [`LifecycleOutcome`] on an existing receipt via bounded CAS.
    pub async fn finish_receipt(
        &self,
        pool: &Pool,
        key: &ReceiptKey,
        fingerprint: [u8; 32],
        outcome: LifecycleOutcome,
    ) -> Result<UpdateOutcome<ReceiptRecord>> {
        let reg_key = self.receipt_key(pool, key)?;
        self.receipts()
            .cas_update(&reg_key, DEFAULT_CAS_BUDGET, |current| {
                let Some(existing) = current else { return Ok(None) };
                if existing.request_fingerprint != fingerprint || existing.outcome.is_some() {
                    return Ok(None);
                }
                let mut next = existing.clone();
                next.outcome = Some(outcome.clone());
                Ok(Some(next))
            })
            .await
    }

    /// Removes an unfinished receipt created during a race where the watermark moved past `key`,
    /// deleting conditionally on the observed `(tag, write)` identity so a concurrent finish or
    /// delete-and-recreate between read and delete is never removed.
    pub async fn delete_unfinished_receipt(
        &self,
        pool: &Pool,
        key: &ReceiptKey,
        fingerprint: [u8; 32],
    ) -> Result<()> {
        let reg_key = self.receipt_key(pool, key)?;
        let reg = self.receipts();
        if let Some(existing) = reg.read_identified(&reg_key).await?
            && existing.value.request_fingerprint == fingerprint
            && existing.value.outcome.is_none()
        {
            let mut delete = reg.prepare_delete(&reg_key, &existing)?;
            match reg.send_delete(&mut delete).await? {
                DeleteSendOutcome::Deleted | DeleteSendOutcome::Absent | DeleteSendOutcome::Conflict => {}
                DeleteSendOutcome::Unknown => match reg.settle_delete(&delete).await {
                    Ok(DeleteSettlement::Absent | DeleteSettlement::Superseded(_)) => {}
                    Ok(DeleteSettlement::Pending(_)) | Err(_) => {
                        return Err(Anomaly::from_code(
                            rtdb_store::errors::OUTCOME_UNKNOWN,
                            "Unfinished receipt delete outcome is unsettled",
                        ));
                    }
                },
            }
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl rtdb_writer::CensusFenceReader for ControlRecords {
    async fn read(&self, cell: &Cell, db: Db) -> Result<Option<i64>> {
        self.read_census_fence(cell, db).await
    }
}

#[cfg(test)]
mod tests;
