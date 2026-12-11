//! Control-plane register families declared as values over [`rtdb_store::register`]
//! (Pass C §1.1, §1.9, §3.1, §3.5, §3.6, T2, T6, T24, T34, T37, T45–T47, Amendment 7).
//!
//! Every control-plane family is one variant of [`ControlFamily`] with one exhaustive
//! [`ControlFamily::declaration`] match and one macro-built [`Owner`]. Its constructors are the
//! sole key builders, emitting `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/...` with no
//! format-version segment (each record's format lives only in its register envelope).

use rtdb_database::attached::TenantAccess;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use futures::{StreamExt, TryStreamExt, stream};
pub use rtdb_store::register::{Cell, Db, Pool};
use rtdb_store::register::{Domain, Millis, NodeId};
use rtdb_store::register::{
    DEFAULT_CAS_BUDGET, GrantClass, Owner, Register, RegisterFamily, RegisterKey, RegisterPrefix,
    RegisterStore, ScopeKind, Tagged, UpdateAction, UpdateOutcome, WriteDiscipline,
};
use rtdb_blob::{RegisterSpace, Tag};
use rtdb_store::register::{CasOutcome, RegisterRead};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::due::{DueKey, DueSet, ReportApplied, ReportPosition};
use crate::standing::{SuspensionCut, SuspensionId};
use crate::pool_envelope::PoolClass;

mod names;
mod reservation_limits;
mod routes;
pub mod suspension;
pub use names::{Departure, RouteClaim};
pub use reservation_limits::{ReservationLimitEdit, ReservationLimitRecord};
pub use routes::{
    ClosedRoutePool, ROUTE_JOURNAL_RETAINED, RouteChange, RouteChanges, RouteEntry, RouteEvent, RouteJournalBounds, RouteJournalPage, RoutePosition,
    RouteSlot, RouteSnapshot,
};
pub use routes::seats::{Routes, SeatHint};
pub use routes::appender::{JournalReply, JournalRequest, RouteAppender};
pub(crate) use routes::appender::RouteAppends;
pub(crate) use routes::Relocation;
pub use suspension::{
    HeldSuspension, Resume, ResumeStep, ScopeRef, SuspendStep, Suspension, SuspensionRecord,
    WriterAdmission,
};

const OWNER: Owner = rtdb_store::register_owner!();

/// Most member-record reads in flight at once while listing a pool's members.
pub const MEMBER_READS: usize = 32;

/// Scope for control-plane register families whose grant class is structurally create-only for
/// pool nodes (`cell-create` or `pool-create`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CreateOnlyScope {
    Cell,
    Pool,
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
    /// Internal seat-intent journal records in one pool's route partition.
    RouteSeatHint,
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
    /// Pool-scoped create-only drop evidence (its existence replaces `Sealed -> Dropped`).
    DropEvidence,
    /// Cell-scoped create-only terminal-seal evidence written before the `End` seal.
    TerminalSealEvidence,
    /// Cell-scoped create-only quarantine evidence referenced by `Standing`.
    QuarantineEvidence,
    /// Pool-scoped self-owned member record (`member/<node>`, no `alias/`).
    Member,
    /// Pool-scoped create-only membership log entry: the advertisement changes of one log version.
    MembershipLog,
    /// Pool-scoped create-only checkpoint shard of the advertised membership at one log version.
    MembershipView,
    /// Pool-scoped membership summary: the log head, the newest checkpoint, and every member's lease and load.
    MembershipSummary,
    /// Pool-scoped per-database due report record (`{position, set}` authority, T11a-I).
    DueReport,
    /// Pool-scoped due time index projection stamped with `ReportPosition`.
    DueTimeIndex,
    /// Pool-scoped due shard topology.
    DueShards,
    /// Pool-scoped due item execution / `Escalated` state (T34).
    DueItemState,
    /// Pool-scoped immutable row-deadline index pages (kept per binding Amendment 7).
    RowDeadlinePages,
    /// Pool-scoped index of fired, unclaimed row deadlines, by (table, purpose, row key) and by database (wave 46 R7).
    FiredRowDues,
    /// Pool-scoped unified lifecycle receipt ordered by `issued_at` (T37).
    Receipt,
    /// Pool-scoped single `expired_through` receipt watermark (T37).
    ReceiptWatermark,
    /// Pool-scoped fork attachment / discard disposition (T9).
    ForkDisposition,
    /// Pool-scoped create-only pool -> storage domain binding.
    PoolDomain,
    /// Cell-scoped monotone keeper-witnessed census read fence.
    CensusFence,
    /// Control's absolute R40 charging policy for one database, read by its writer.
    ReservationLimits,
    /// Cell-scoped evidence of a database's newest parked end.
    ParkedSeal,
    /// Physical pools of owner databases left behind by a move, keyed by home database and owner database.
    OwnerPool,
    /// Cell-scoped create-only reverse index `(db -> pool/name)` used by register disposal.
    NameIndex,
    /// Cell-scoped mutable writer equivocation quarantine record (`Pending | Verified | Accepted`).
    Quarantine,
    /// Cell-scoped mutable suspension state (`Suspending | Suspended | Resuming | Resumed`).
    Suspension,
    /// The cell's grant root set: one register every pool admits chains under, written only by the control process.
    GrantRoots,
    /// A pool's activated signer slot, which only that pool trusts.
    PoolSigner,
    /// Pool-scoped lifecycle request retry receipt.
    LifecycleRetry,
}

impl ControlFamily {
    pub const ALL: [Self; 40] = [
        Self::Route,
        Self::RouteName,
        Self::PoolClass,
        Self::PoolClassBalance,
        Self::RouteJournal,
        Self::RouteJournalBounds,
        Self::RouteSeatHint,
        Self::RoutePoolClosure,
        Self::RoutePoolDrain,
        Self::RoutePoolReference,
        Self::GenesisDatabase,
        Self::Name,
        Self::NameBinding,
        Self::DropEvidence,
        Self::TerminalSealEvidence,
        Self::QuarantineEvidence,
        Self::Member,
        Self::MembershipLog,
        Self::MembershipView,
        Self::MembershipSummary,
        Self::DueReport,
        Self::DueTimeIndex,
        Self::DueShards,
        Self::DueItemState,
        Self::RowDeadlinePages,
        Self::FiredRowDues,
        Self::Receipt,
        Self::ReceiptWatermark,
        Self::ForkDisposition,
        Self::PoolDomain,
        Self::CensusFence,
        Self::ReservationLimits,
        Self::ParkedSeal,
        Self::OwnerPool,
        Self::NameIndex,
        Self::Quarantine,
        Self::Suspension,
        Self::GrantRoots,
        Self::PoolSigner,
        Self::LifecycleRetry,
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
        let (scope_kind, grant_class) = match scope {
            CreateOnlyScope::Cell => (ScopeKind::Cell, GrantClass::CellCreateOnly),
            CreateOnlyScope::Pool => (ScopeKind::Pool, GrantClass::PoolCreateOnly),
        };
        RegisterFamily::new(scope_kind, grant_class, write_discipline, OWNER, family, format)
    }

    /// Exhaustive declaration mapping every control family to its [`RegisterFamily`].
    pub const fn declaration(self) -> RegisterFamily {
        match self {
            Self::Route => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellAdmin, WriteDiscipline::CasThenDelete, OWNER, "route", 5),
            Self::RouteName => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "route-name", 1),
            Self::RouteJournal => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellAdmin, WriteDiscipline::CreateThenDelete, OWNER, "route-journal", 4),
            Self::PoolClass => Self::create_only(CreateOnlyScope::Pool, WriteDiscipline::CreateOnly, "pool-class", 1),
            Self::PoolClassBalance => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "pool-class-balance", 1),
            Self::RoutePoolReference => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellAdmin, WriteDiscipline::CreateThenDelete, OWNER, "route-pool-reference", 2),
            Self::RoutePoolClosure => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellAdmin, WriteDiscipline::CreateOnly, OWNER, "route-pool-closure", 2),
            Self::RoutePoolDrain => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellAdmin, WriteDiscipline::CreateOnly, OWNER, "route-pool-drain", 1),
            Self::GenesisDatabase => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "genesis-database", 1),
            Self::RouteJournalBounds => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "route-journal-bounds", 6),
            Self::RouteSeatHint => RegisterFamily::new(ScopeKind::Pool, GrantClass::PoolSeatHints, WriteDiscipline::CreateThenDelete, OWNER, "route-seat-hint", 1),
            Self::Name => RegisterFamily::new(ScopeKind::Pool, GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, OWNER, "name", 2),
            Self::NameBinding => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateThenDelete, "name-binding", 8),
            Self::DropEvidence => RegisterFamily::new(ScopeKind::Pool, GrantClass::PoolMutable, WriteDiscipline::CreateThenDelete, OWNER, "dropped", 1),
            Self::TerminalSealEvidence => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateThenDelete, "terminal-seal", 1),
            Self::QuarantineEvidence => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateThenDelete, "quarantine-evidence", 1),
            Self::Member => RegisterFamily::new(ScopeKind::Pool, GrantClass::SelfOwned, WriteDiscipline::CasThenDelete, OWNER, "member", 3),
            Self::MembershipLog => RegisterFamily::new(ScopeKind::Pool, GrantClass::PoolMutable, WriteDiscipline::CreateThenDelete, OWNER, "membership-log", 1),
            Self::MembershipView => RegisterFamily::new(ScopeKind::Pool, GrantClass::PoolMutable, WriteDiscipline::CreateThenDelete, OWNER, "membership-view", 1),
            Self::MembershipSummary => RegisterFamily::new(ScopeKind::Pool, GrantClass::PoolMutable, WriteDiscipline::Cas, OWNER, "membership-summary", 1),
            Self::DueReport => RegisterFamily::new(ScopeKind::Pool, GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, OWNER, "due-report", 1),
            Self::DueTimeIndex => RegisterFamily::new(ScopeKind::Pool, GrantClass::PoolMutable, WriteDiscipline::CreateThenDelete, OWNER, "due-time", 1),
            Self::DueShards => RegisterFamily::new(ScopeKind::Pool, GrantClass::PoolMutable, WriteDiscipline::Cas, OWNER, "due-shards", 1),
            Self::DueItemState => RegisterFamily::new(ScopeKind::Pool, GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, OWNER, "due-item", 1),
            Self::RowDeadlinePages => Self::create_only(CreateOnlyScope::Pool, WriteDiscipline::CreateThenDelete, "row-deadlines", 1),
            Self::FiredRowDues => RegisterFamily::new(ScopeKind::Pool, GrantClass::PoolMutable, WriteDiscipline::CreateThenDelete, OWNER, "row-due-fired", 1),
            Self::Receipt => RegisterFamily::new(ScopeKind::Pool, GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, OWNER, "receipt", 2),
            Self::ReceiptWatermark => RegisterFamily::new(ScopeKind::Pool, GrantClass::PoolMutable, WriteDiscipline::Cas, OWNER, "receipt-watermark", 1),
            Self::ForkDisposition => RegisterFamily::new(ScopeKind::Pool, GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, OWNER, "fork-disposition", 2),
            Self::PoolDomain => Self::create_only(CreateOnlyScope::Pool, WriteDiscipline::CreateOnly, "pool-domain", 1),
            Self::CensusFence => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellMutable, WriteDiscipline::CasThenDelete, OWNER, "census-fence", 1),
            Self::ReservationLimits => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "reservation-limits", 1),
            Self::ParkedSeal => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellMutable, WriteDiscipline::CasThenDelete, OWNER, "parked-seal", 2),
            Self::OwnerPool => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellMutable, WriteDiscipline::CreateThenDelete, OWNER, "owner-pool", 1),
            Self::NameIndex => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateThenDelete, "name-index", 1),
            Self::Quarantine => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellMutable, WriteDiscipline::CasThenDelete, OWNER, "quarantine", 1),
            Self::Suspension => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellMutable, WriteDiscipline::CasThenDelete, OWNER, "suspension", 2),
            Self::GrantRoots => RegisterFamily::new(ScopeKind::Cell, GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "grant-roots", 5),
            Self::PoolSigner => RegisterFamily::new(ScopeKind::Pool, GrantClass::PoolMutable, WriteDiscipline::Cas, OWNER, "pool-signer", 1),
            Self::LifecycleRetry => RegisterFamily::new(ScopeKind::Pool, GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, OWNER, "lifecycle-retry", 5),
        }
    }

    pub fn key(self, scope: &str, suffix: &[&str]) -> Result<RegisterKey> {
        self.declaration().key(scope, suffix)
    }

    pub fn prefix(self, scope: &str, suffix: &[&str]) -> Result<RegisterPrefix> {
        self.declaration().prefix(scope, suffix)
    }
}

/// Per-pool cap and default on database history windows, replacing `Tier` (Pass C §3.1, T6).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryPolicy {
    pub default_window: Duration,
    pub max_window: Duration,
}

impl Default for HistoryPolicy {
    fn default() -> Self {
        Self {
            default_window: Duration::from_secs(7 * 86_400),
            max_window: rtdb_history::history_pin::MAX_HISTORY_WINDOW,
        }
    }
}

impl HistoryPolicy {
    pub fn new(default_window: Duration, max_window: Duration) -> Result<Self> {
        if default_window.is_zero() || max_window.is_zero() || default_window > max_window
            || max_window > rtdb_history::history_pin::MAX_HISTORY_WINDOW
        {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::HISTORY_WINDOW, "Invalid pool HistoryPolicy bounds"));
        }
        Ok(Self { default_window, max_window })
    }

    /// Validates an explicitly requested history window against this pool's policy.
    pub fn check(&self, window: Duration) -> Result<()> {
        if window.is_zero() || window > self.max_window {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::HISTORY_WINDOW, format!(
                    "History window {} s is outside pool policy (1..={} s)",
                    window.as_secs(),
                    self.max_window.as_secs()
                )));
        }
        Ok(())
    }

    /// Resolves a creation/fork history window: validates `asked`, else returns `default_window`.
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
/// advances by one at every change of the route's pool, so a client's pool hint stamped with it is replaced only by a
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

/// The identity of one lifecycle retry record: the hex SHA-256 of the authenticated principal,
/// and the request's retry key in hex. Retry keys are scoped per principal.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryId {
    pub principal: String,
    pub key: String,
}

fn hex_lower(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

impl RetryId {
    pub fn new(principal: &str, key: &[u8]) -> Self {
        Self { principal: hex_lower(&Sha256::digest(principal.as_bytes())), key: hex_lower(key) }
    }

    fn id(&self) -> String { format!("{}.{}", self.principal, self.key) }

    /// The hashed prefix the record and its timer share.
    pub fn prefix(&self) -> u8 { Sha256::digest(self.id().as_bytes())[0] }

    pub fn record_key(&self, pool: &Pool) -> Result<String> {
        Ok(self.register_key(pool)?.into_string())
    }

    pub fn register_key(&self, pool: &Pool) -> Result<RegisterKey> {
        ControlFamily::LifecycleRetry.key(pool.as_str(), &[&self.principal, &self.key])
    }
}

/// Birth name, reservation, and declared-loss lineage (`ControlFamily::NameBinding`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedRecord {
    pub name: Option<String>,
    pub feed_key: Vec<u8>,
    /// The class the database was created with, fixed at birth.
    #[serde(default, skip_serializing_if = "DatabaseClass::is_data")]
    pub class: DatabaseClass,
    /// The declared loss of this database, recorded before the seal that decides it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub loss: Option<LossRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provisioned: Option<Provisioned>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_source: Option<ForkSource>,
    /// The pool that owns the two-phase fork's publication and discard decision.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_reservation_pool: Option<Pool>,
    /// For a loss successor, the lost database whose `loss` names it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub succeeds: Option<Db>,
}

impl NamedRecord {
    pub fn new(name: impl Into<String>) -> Self {
        Self::at_birth(Some(name.into()))
    }

    pub fn at_birth(name: Option<String>) -> Self {
        Self {
            name,
            feed_key: Vec::new(),
            class: DatabaseClass::Data,
            loss: None,
            provisioned: None,
            fork_source: None,
            fork_reservation_pool: None,
            succeeds: None,
        }
    }
}

/// Birth metadata together with its effective publication state and principal grants.
pub struct DatabaseBinding {
    pub birth: NamedRecord,
    pub access: Option<TenantAccess>,
}

/// The class a database is created with, recorded immutably in its [`NamedRecord`].
///
/// A ledger database is never forked, restored, rewound or succeeded from
/// surviving history: every lifecycle act that would re-create its state from an earlier cut refuses it
/// [`crate::errors::LEDGER_CLASS`]. Erasure, reads, writes and capability admission treat it as any other database.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DatabaseClass {
    #[default]
    Data,
    Ledger,
}

impl DatabaseClass {
    pub fn is_data(&self) -> bool { matches!(self, Self::Data) }

    /// Refuses [`crate::errors::LEDGER_CLASS`] an act that would re-create a ledger database's state from an earlier cut.
    pub fn require_rebuildable(self, db: Db) -> Result<()> {
        match self {
            Self::Data => Ok(()),
            Self::Ledger => Err(Anomaly::from_code(crate::errors::LEDGER_CLASS, format!("{db} is a ledger database: it is never forked, restored, rewound or succeeded"))),
        }
    }
}

/// A caller-reserved database and the decision that owns its birth.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Provisioned {
    pub owner: RetryId,
    pub request: String,
    pub pool: Pool,
    pub access: TenantAccess,
}

/// A reserved fork's first attachment, owned by its preparation receipt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForkPublication {
    pub name: Option<String>,
    pub principals: BTreeSet<String>,
    pub owner: ReceiptKey,
    pub birth_bytes: Vec<u8>,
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

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreReceipt {
    pub predecessor: ServingScope,
    pub successor: ServingScope,
    pub restored: Option<RestoredCut>,
    /// The cut `C` of a restore in place of a database of more than one shard, and its time (SHARD-v2 R60 S7). Absent for a
    /// database of one shard, whose receipt keeps its bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cut: Option<LossCut>,
    /// The interval of the version line the restore undid, and the owners with a write in it (R60 S7). Absent at one shard.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub undone: Option<UndoneInterval>,
    /// Every cause of the one procedure that fixed the cut (R60 L7, S7): a restore to a time, or a named lost owner with its
    /// durable frontier and successor. Empty, and absent, at one shard.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cause: Vec<rtdb_history::lineage::Cause>,
    /// Physical LSN of the committed home marker of a restore of shards.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub marker_home_lsn: Option<rtdb_value::coord::Lsn>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoredCut {
    pub mark: crate::lifecycle::restore_points::RestoreMark,
    pub source_through: u64,
    pub source_root: [u8; 32],
    pub proof: rtdb_history::lineage::restore::RestoreCutProof,
    pub marker: rtdb_history::lineage::restore::RestoredCutSeal,
}

/// The reserved fork's parent, cut, optional filter and birth feed key checked by `DiscardFork`
/// against the reservation before retiring or dropping the child.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkDiscardTarget {
    pub parent: Db,
    pub cut: rtdb_value::coord::TerminalCut,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<rtdb_history::fork_filter::ForkFilter>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub feed_key: Vec<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkDiscard {
    pub reservation: [u8; 32],
    pub decision: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DiscardedBirth {
    Sealed(Vec<u8>),
    EndedBeforeSeal,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ForkDiscardFence {
    Unborn(Vec<u8>),
    Born { head_version: u64, position: u64, unreadable_by_micros: i64, birth: DiscardedBirth },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum ForkDisposition {
    Attaching { binding: ForkPublication },
    Attached { binding: ForkPublication, pool: Pool, writer_epoch: u64 },
    Discarding { order: ForkDiscard, fence: Option<ForkDiscardFence> },
    Discarded { order: ForkDiscard, fence: ForkDiscardFence },
}

/// A declared loss: the successor that continues the history, and the prefix shared with it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LossRecord {
    pub successor: Db,
    pub surviving: SurvivingCut,
    pub stage: LossStage,
}

/// Whether the `End{successor, lost}` that decides a [`LossRecord`] is known to be sealed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LossStage {
    Pending,
    Decided,
}

/// The highest commit position a lost database and its successor share, and the system time of its last batch at or below it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SurvivingCut {
    pub position: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_micros: Option<i64>,
}

/// Maximum byte length of the opaque caller label on a database drop.
pub const MAX_DROP_CALLER_LABEL_BYTES: usize = 256;

/// Create-only drop record (`ControlFamily::DropEvidence`): written before a drop seal; its
/// existence replaces `Sealed -> Dropped` and holds the first drop's deadline and caller origin.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DropRecord {
    /// By when the dropped database's data is unreadable, in microseconds: the lower bound of the
    /// keepers' witnessed time when the drop was admitted, plus the legal erasure bound.
    pub unreadable_by_micros: i64,
    pub origin: DropOrigin,
}

impl DropRecord {
    /// The record of a drop admitted when the keepers' witnessed time was at least `fork_time_lo_micros`, promising
    /// unreadability within `legal_erasure_bound` of it. The bound is the one configured where the drop is admitted
    /// (`domainStorage.legalErasureBound`); it is stamped here, once, and the record is create-only, so a later change
    /// of the setting never moves this drop's deadline (K11).
    pub fn stamp(fork_time_lo_micros: i64, legal_erasure_bound: Duration, origin: DropOrigin) -> Self {
        let bound = i64::try_from(legal_erasure_bound.as_micros()).unwrap_or(i64::MAX);
        Self { unreadable_by_micros: fork_time_lo_micros.saturating_add(bound), origin }
    }
}

/// The admitted caller metadata of a drop, empty for an operator or timer drop.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DropOrigin {
    #[serde(deserialize_with = "drop_caller_label")]
    pub caller_label: Vec<u8>,
    pub retry: Option<RetryId>,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub scope_epoch: Option<u64>,
}

fn drop_caller_label<'de, D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Vec<u8>, D::Error> {
    let label = Vec::<u8>::deserialize(deserializer)?;
    if label.len() > MAX_DROP_CALLER_LABEL_BYTES {
        return Err(serde::de::Error::custom("A drop caller label may contain at most 256 bytes"));
    }
    Ok(label)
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

/// Create-only terminal-seal evidence written before the `End{Terminal}` or `End{Split}` seal
/// (`ControlFamily::TerminalSealEvidence`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TerminalSealEvidenceRecord {
    pub database: Db,
    pub successor: Uuid,
    pub cut_position: u64,
    pub cut_time_micros: Option<i64>,
    pub capture_digest: [u8; 32],
    pub sealed_batch: Option<Vec<u8>>,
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
        if self.cut_position == 0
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

    /// Content digest the `End{Terminal}` or `End{Split}` seal's `evidence_digest` references.
    pub fn digest(&self) -> [u8; 32] {
        let mut hasher = Sha256::new();
        hasher.update(b"rtdb/terminal-seal-evidence/v1\0");
        hasher.update(self.database.0.as_bytes());
        hasher.update(self.successor.as_bytes());
        hasher.update(self.cut_position.to_be_bytes());
        match self.cut_time_micros {
            Some(micros) => {
                hasher.update([1]);
                hasher.update(micros.to_be_bytes());
            }
            None => hasher.update([0]),
        }
        hasher.update(self.capture_digest);
        match &self.sealed_batch {
            Some(batch) => {
                hasher.update([1]);
                hasher.update((batch.len() as u64).to_be_bytes());
                hasher.update(batch);
            }
            None => hasher.update([0]),
        }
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

/// Create-only quarantine evidence referenced by `Standing::Live { quarantine }` (`ControlFamily::QuarantineEvidence`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuarantineEvidenceRecord {
    pub database: Db,
    pub genesis: Vec<u8>,
    pub held: Option<Vec<u8>>,
    pub sent: Vec<u8>,
}

impl QuarantineEvidenceRecord {
    /// Content digest linking `Standing`'s compact `Quarantine` mark to this evidence record.
    pub fn digest(&self) -> [u8; 32] {
        let mut hasher = Sha256::new();
        hasher.update(b"rtdb/quarantine-evidence/v1\0");
        hasher.update(self.database.0.as_bytes());
        hasher.update((self.genesis.len() as u32).to_be_bytes());
        hasher.update(&self.genesis);
        if let Some(held) = &self.held {
            hasher.update([1]);
            hasher.update((held.len() as u32).to_be_bytes());
            hasher.update(held);
        } else {
            hasher.update([0]);
        }
        hasher.update((self.sent.len() as u32).to_be_bytes());
        hasher.update(&self.sent);
        hasher.finalize().into()
    }
}

/// Evidence for the first reported equivocation of a database (`ControlFamily::Quarantine`).
/// The byte strings use Logkeeper's canonical codecs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuarantineRecord {
    pub genesis: Vec<u8>,
    pub held: Option<Vec<u8>>,
    pub sent: Vec<u8>,
    pub status: QuarantineStatus,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum QuarantineStatus {
    Pending,
    Verified(QuarantineBound),
    Accepted { bound: QuarantineBound, successor: [u8; 16] },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuarantineBound {
    pub through: u64,
    pub seal: Vec<u8>,
}

impl QuarantineRecord {
    pub fn active(&self) -> bool {
        !matches!(self.status, QuarantineStatus::Accepted { .. })
    }
}

pub fn quarantined(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::WRITER_QUARANTINED, format!("Database {db} is quarantined after a writer equivocation"))
}

/// Sealed member role derived from the process's certificate (Pass C §2, §3.3, T24a, I13-02).
/// Writer keys exist ONLY on `Node` — workers carry no empty `key_digest` string.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum MemberRole {
    Node {
        writer_key: [u8; 32],
        addr: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        peer_cache: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cache: Option<String>,
        #[serde(default)]
        schemas: rtdb_history::admission::AdvertisedSchemas,
        draining: bool,
    },
    Worker {
        addr: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        peer_cache: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cache: Option<String>,
        #[serde(default)]
        schemas: rtdb_history::admission::AdvertisedSchemas,
        draining: bool,
    },
    Control {
        addr: String,
    },
    /// A read follower: it writes no database and holds no writer key. The pool's nodes relay the reads of a database
    /// to its followers by rendezvous over them (`PoolView::followers`), and it answers at an admitted cut at or above
    /// the read's min cut. Change feeds and writes stay on the database's writer.
    Follower {
        addr: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cache: Option<String>,
        #[serde(default)]
        schemas: rtdb_history::admission::AdvertisedSchemas,
        draining: bool,
    },
}

/// Self-owned member record keyed at `member/<node>` (`ControlFamily::Member`, no `alias/`).
///
/// `node`, `instance`, `zone` and `role` are what the member advertises, and change rarely; `expires_at_millis` and
/// `utilization` and `writer_append_capacity` are its lease and load, and can change with every renewal.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberRecord {
    pub node: NodeId,
    pub instance: Uuid,
    pub zone: String,
    pub role: MemberRole,
    pub expires_at_millis: i64,
    /// The member's admission load in `[0, 1]`; placement weighs a node by its headroom `1 - utilization`.
    pub utilization: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer_append_capacity: Option<WriterAppendCapacity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement_load: Option<MemberPlacementLoad>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseLoadCounts {
    pub total: u64,
    pub heaviest: Vec<(Db, u64)>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadPlacementLoad {
    pub reads: DatabaseLoadCounts,
    pub follower_target_per_minute: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberPlacementLoad {
    pub sampled_at_millis: i64,
    pub appends: Option<DatabaseLoadCounts>,
    pub reads: Option<ReadPlacementLoad>,
}

/// A writer node's observation, valid while both the sample and its member lease are current.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WriterAppendCapacity {
    pub appends_per_second: u64,
    pub valid_until_millis: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grouping: Option<WriterSubmitGrouping>,
}

/// A writer node's grouping observation expires independently of batches that carry no submits.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WriterSubmitGrouping {
    pub submits_per_batch_milli: u64,
    pub valid_until_millis: i64,
}

impl MemberRecord {
    pub fn rank_id(&self) -> &str {
        match &self.role {
            MemberRole::Node { cache, .. } | MemberRole::Worker { cache, .. } | MemberRole::Follower { cache, .. } => {
                cache.as_deref().unwrap_or(self.node.as_str())
            }
            MemberRole::Control { .. } => self.node.as_str(),
        }
    }

    pub fn schemas(&self) -> Option<&rtdb_history::admission::AdvertisedSchemas> {
        match &self.role {
            MemberRole::Node { schemas, .. } | MemberRole::Worker { schemas, .. } | MemberRole::Follower { schemas, .. } => {
                Some(schemas)
            }
            MemberRole::Control { .. } => None,
        }
    }

    pub fn is_candidate(
        &self,
        now_millis: i64,
        required_schemas: Option<&rtdb_history::admission::AdmittedSchemas>,
    ) -> bool {
        matches!(
            &self.role,
            MemberRole::Node { schemas, draining: false, .. }
                if self.expires_at_millis > now_millis
                    && required_schemas.is_none_or(|admitted| schemas.reads_admitted(admitted))
        )
    }

    pub fn is_worker(&self, now_millis: i64) -> bool {
        matches!(&self.role, MemberRole::Worker { draining: false, .. } if self.expires_at_millis > now_millis)
    }

    /// Whether this member is a live, undrained follower that reads `required_schemas`: a read may be relayed to it.
    pub fn is_follower(
        &self,
        now_millis: i64,
        required_schemas: Option<&rtdb_history::admission::AdmittedSchemas>,
    ) -> bool {
        matches!(
            &self.role,
            MemberRole::Follower { schemas, draining: false, .. }
                if self.expires_at_millis > now_millis
                    && required_schemas.is_none_or(|admitted| schemas.reads_admitted(admitted))
        )
    }

    pub fn writer_key(&self) -> Option<[u8; 32]> {
        match &self.role {
            MemberRole::Node { writer_key, .. } => Some(*writer_key),
            _ => None,
        }
    }

    pub fn addr(&self) -> &str {
        match &self.role {
            MemberRole::Node { addr, .. }
            | MemberRole::Worker { addr, .. }
            | MemberRole::Follower { addr, .. }
            | MemberRole::Control { addr } => addr,
        }
    }

    pub fn draining(&self) -> bool {
        match &self.role {
            MemberRole::Node { draining, .. } | MemberRole::Worker { draining, .. } | MemberRole::Follower { draining, .. } => {
                *draining
            }
            MemberRole::Control { .. } => false,
        }
    }

    /// The load placement weighs: a node's or a follower's advertised utilization; a worker or control member takes no
    /// placement.
    pub fn utilization(&self) -> f64 {
        match &self.role {
            MemberRole::Node { .. } | MemberRole::Follower { .. } => self.utilization,
            MemberRole::Worker { .. } | MemberRole::Control { .. } => 0.0,
        }
    }

    pub fn peer_cache(&self) -> Option<&str> {
        match &self.role {
            MemberRole::Node { peer_cache, .. } | MemberRole::Worker { peer_cache, .. } => peer_cache.as_deref(),
            MemberRole::Control { .. } | MemberRole::Follower { .. } => None,
        }
    }

    pub fn is_node(&self) -> bool {
        matches!(self.role, MemberRole::Node { .. })
    }

    pub fn is_control(&self) -> bool {
        matches!(self.role, MemberRole::Control { .. })
    }
}

impl MemberRecord {
    /// What this member advertises, as the membership log carries it.
    pub fn advert(&self) -> MemberAdvert {
        MemberAdvert { node: self.node.clone(), instance: self.instance, zone: self.zone.clone(), role: self.role.clone() }
    }

    /// This member's lease and load, as the membership summary carries it.
    pub fn lease(&self) -> MemberLease {
        MemberLease {
            node: self.node.clone(),
            expires_at_millis: self.expires_at_millis,
            utilization: self.utilization,
            writer_append_capacity: self.writer_append_capacity,
            placement_load: self.placement_load.clone(),
        }
    }

    /// The record an advertisement and its lease describe together.
    pub fn joined(advert: &MemberAdvert, lease: &MemberLease) -> Self {
        Self {
            node: advert.node.clone(),
            instance: advert.instance,
            zone: advert.zone.clone(),
            role: advert.role.clone(),
            expires_at_millis: lease.expires_at_millis,
            utilization: lease.utilization,
            writer_append_capacity: lease.writer_append_capacity,
            placement_load: lease.placement_load.clone(),
        }
    }
}

/// What a member advertises: its identity, zone and role. Changes rarely; the membership log carries it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberAdvert {
    pub node: NodeId,
    pub instance: Uuid,
    pub zone: String,
    pub role: MemberRole,
}

/// A member's lease and load. Changes with every renewal; the membership summary carries it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemberLease {
    pub node: NodeId,
    pub expires_at_millis: i64,
    pub utilization: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer_append_capacity: Option<WriterAppendCapacity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement_load: Option<MemberPlacementLoad>,
}

/// One change to a pool's advertised membership.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum MemberChange {
    /// The member joined, or its advertisement changed.
    Advertised(MemberAdvert),
    /// The member left: its record expired or was withdrawn.
    Withdrawn(NodeId),
}

impl MemberChange {
    pub fn node(&self) -> &NodeId {
        match self {
            Self::Advertised(advert) => &advert.node,
            Self::Withdrawn(node) => node,
        }
    }
}

/// Entry `version` of a pool's membership log (`ControlFamily::MembershipLog`): the changes that take the advertised
/// membership from log version `version - 1` to `version`. Created once, by the refresher that wins its key.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MembershipDelta {
    pub version: u64,
    pub changes: Vec<MemberChange>,
}

/// Number of shards a membership checkpoint is split into; a member's shard is fixed by its node id.
pub const MEMBERSHIP_VIEW_SHARDS: u16 = 16;

/// The checkpoint shard a member's advertisement belongs to.
pub fn membership_view_shard(node: &NodeId) -> u16 {
    let digest = Sha256::digest(node.as_str().as_bytes());
    u16::from(digest[0]) % MEMBERSHIP_VIEW_SHARDS
}

/// One shard of a pool's advertised membership at log version `version` (`ControlFamily::MembershipView`).
/// A checkpoint is every shard `0..MEMBERSHIP_VIEW_SHARDS` at one version; each is created once and never changes.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MembershipViewShard {
    pub version: u64,
    pub shard: u16,
    pub members: Vec<MemberAdvert>,
}

/// A pool's membership summary (`ControlFamily::MembershipSummary`), rewritten by CAS at every refresher publish.
///
/// `version` counts publishes. The advertised membership is checkpoint `checkpoint` (no shards when it is 0, the
/// empty membership) followed by log entries `checkpoint + 1 ..= through`; log entries above `log_floor` are retained,
/// so a reader at a log version in `log_floor ..= through` catches up from the log alone.
/// `leases` holds every live member's lease and load, the pool's headroom, sorted by node.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MembershipSummaryRecord {
    pub version: u64,
    pub through: u64,
    pub checkpoint: u64,
    pub log_floor: u64,
    pub updated_at_millis: i64,
    pub refresh_by_millis: i64,
    pub leases: Vec<MemberLease>,
}

/// Authoritative per-database due report record (`ControlFamily::DueReport`, T11a-I).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DueReportRecord {
    pub position: ReportPosition,
    pub set: DueSet,
}

/// Per-item execution state owned by the node's `DueRunner` (T34).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DueItemState {
    Pending {
        due_at_micros: i64,
    },
    Backing {
        attempts: u32,
        next_at_micros: i64,
        last_error: String,
    },
    Escalated {
        since_micros: i64,
        last_error: String,
        attempts: u32,
    },
    Done,
    Superseded,
}

/// The cut `C` a home-loss successor continues (SHARD-v2 R60 §1, S7): a version of the lost database's one version line, and its time
/// where a surviving root records one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LossCut {
    pub version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_micros: Option<i64>,
}

/// The interval `(after, through]` of the version line a home loss undid (SHARD-v2 R60 H2, S7), with the owners, by shard number,
/// that had a write in it: a survivor's acknowledgement in it made before its transient seat fenced it is undone.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UndoneInterval {
    pub after: u64,
    pub through: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub owners: Vec<u32>,
}

/// The cause a home-loss receipt names (SHARD-v2 R60 S7): the lost home, the successor `D′` born at N = 1, and `D′`'s first version
/// `F′` (RV2), above every version the lost database ever issued.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LostHome {
    pub lost: Db,
    pub successor: Db,
    pub first_version: u64,
}

/// Cell-owned sealed lifecycle outcome persisted directly in receipts (Pass C §3.5, I09-48).
/// Replaces hex-encoded protobuf bytes, `ReceiptFormat`, `WireReplies::encode` and `admits_fork`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum LifecycleOutcome {
    PoolRetired { pool: Pool, position: RoutePosition },
    PoolDraining { pool: Pool, position: RoutePosition },
    Created {
        database: Db,
        writer_epoch: u64,
        pool: Pool,
        birth_bytes: Vec<u8>,
    },
    Forked {
        child: Db,
        parent: Db,
        writer_epoch: u64,
        pool: Pool,
        birth_bytes: Vec<u8>,
    },
    ForkDiscarded {
        child: Db,
        pool: Pool,
        fence_bytes: Vec<u8>,
    },
    Dropped {
        database: Db,
        end_position: u64,
    },
    Restored {
        database: Db,
        writer_epoch: u64,
        kept: Option<Db>,
        marker_position: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        receipt: Option<Box<RestoreReceipt>>,
    },
    Suspended {
        identity: SuspensionId,
        cut: SuspensionCut,
    },
    Resumed {
        identity: SuspensionId,
        successor_epoch: u64,
        resumed_position: u64,
    },
    /// The writer's own `BindSource`, recorded at `bound_at`.
    SourceBound {
        database: Db,
        bound_at: u64,
    },
    SourceUnbound {
        database: Db,
    },
    TerminalSealed {
        database: Db,
        successor: Uuid,
        end_position: u64,
    },
    TerminalSplit {
        database: Db,
        children: Vec<(Db, [u8; 32])>,
        end_position: u64,
    },
    /// A pool move's act on one pool: the source's `End{Moved}` at `end_position`, adopted by `to_pool`.
    Moved {
        database: Db,
        to_pool: Pool,
        end_position: u64,
    },
    /// A pool move's receipt, once the route names `to_pool`: RTDB's route generation for that placement, which a
    /// client's pool hint takes (round 28 G3).
    PoolMoved {
        database: Db,
        to_pool: Pool,
        end_position: u64,
        route_generation: RouteGeneration,
    },
    /// A declared loss: `End{Lost}` at `end_position`, continued by the born `successor`.
    ///
    /// The loss of home of a database of shards (SHARD-v2 R60 S7, H1–H5) also states the cut `C` its successor `D′` continues, the
    /// interval of the version line it undid and its cause. A loss at N = 1 states none of them, and its receipt's bytes are today's.
    Lost {
        database: Db,
        successor: Db,
        end_position: u64,
        birth_bytes: Vec<u8>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cut: Option<LossCut>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        undone: Option<UndoneInterval>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cause: Option<LostHome>,
    },
    HistoryWindowEdited {
        database: Db,
        window_secs: u64,
    },
    QuarantineCleared {
        database: Db,
    },
    CensusRegisterEdited {
        database: Db,
    },
    Refused {
        code: String,
        message: String,
    },
    /// An operator's split: the `Place` at `place` gave the new shard `receiver` its ranges under `epoch`, and seated its
    /// writer in the same record.
    ShardSplit {
        database: Db,
        receiver: u32,
        place: u64,
        epoch: u64,
    },
    /// An operator's merge: the `Place` at `place` gave `shard`'s places back to home.
    ShardMerged {
        database: Db,
        shard: u32,
        place: u64,
    },
}

impl LifecycleOutcome {
    /// True iff this receipt admits attaching `child` (replaces wire-byte `ReceiptFormat::admits_fork`).
    pub fn admits_fork(&self, child: Db) -> bool {
        matches!(self, Self::Forked { child: recorded, .. } if *recorded == child)
    }
}

/// The one wire identity shared by fork preparation, attach, and discard.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForkRetryKey {
    issued_at_millis: rtdb_store::register::Millis,
    nonce: [u8; 24],
}

impl ForkRetryKey {
    pub fn from_wire(bytes: &[u8]) -> Result<Self> {
        let wire: &[u8; 32] = bytes.try_into().map_err(|_| {
            Anomaly::from_code(crate::errors::FORK_RETRY_TIME, "A fork retry key is 32 bytes")
        })?;
        let (issued, nonce) = wire.split_first_chunk::<8>().expect("a 32-byte key has an 8-byte prefix");
        let issued_at_millis = i64::from_be_bytes(*issued);
        if issued_at_millis < 0 {
            return Err(Anomaly::from_code(crate::errors::FORK_RETRY_TIME, "A fork retry key uses a nonnegative Unix millisecond timestamp"));
        }
        Ok(Self { issued_at_millis, nonce: nonce.try_into().expect("a 24-byte fork nonce") })
    }

    pub fn wire_bytes(self) -> [u8; 32] {
        let mut bytes = [0; 32];
        bytes[..8].copy_from_slice(&self.issued_at_millis.to_be_bytes());
        bytes[8..].copy_from_slice(&self.nonce);
        bytes
    }

    pub fn receipt_key(self, principal: &str) -> ReceiptKey {
        ReceiptKey {
            issued_at_millis: self.issued_at_millis,
            principal: principal.to_owned(),
            key: hex_lower(&self.wire_bytes()),
        }
    }
}

/// Unified retry key carrying `issued_at_millis` so receipts expire under one per-pool
/// `expired_through` watermark (Pass C §3.2, T37).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptKey {
    pub issued_at_millis: i64,
    pub principal: String,
    pub key: String,
}

impl ReceiptKey {
    pub fn suffix(&self) -> [String; 3] {
        [
            format!("{:020}", self.issued_at_millis.max(0)),
            self.principal.clone(),
            self.key.clone(),
        ]
    }

    /// Admission skew check (T37): rejects keys too far in the future or already below the watermark.
    pub fn check_admission(&self, now_millis: i64, max_future_skew_millis: i64, expired_through: i64) -> Result<()> {
        if self.issued_at_millis <= expired_through {
            return Err(Anomaly::from_code(crate::errors::RECEIPT_EXPIRED, "Retry key issued_at is at or below the pool's expired_through watermark"));
        }
        if self.issued_at_millis > now_millis.saturating_add(max_future_skew_millis) {
            return Err(Anomaly::from_code(crate::errors::RECEIPT_SKEW, "Retry key issued_at exceeds allowed clock skew"));
        }
        Ok(())
    }
}

/// One persisted idempotent lifecycle receipt (`ControlFamily::Receipt`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptRecord {
    pub request_fingerprint: [u8; 32],
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub planned: Option<Db>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<LifecycleOutcome>,
    pub issued_at_millis: i64,
}

/// Pool -> storage domain binding (`ControlFamily::PoolDomain`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PoolDomainRecord {
    pub domain: Domain,
}

/// Passive typed facade over all `rtdb-cell` control-plane families.
#[derive(Clone)]
pub struct ControlRecords {
    store: RegisterStore,
    route_control: Option<Arc<crate::control::ControlLifecycleClient>>,
    route_appender: Option<Arc<RouteAppends>>,
}

impl ControlRecords {
    pub fn new(space: RegisterSpace) -> Self {
        Self::on(RegisterStore::new(space))
    }

    pub fn on(store: RegisterStore) -> Self { Self { store, route_control: None, route_appender: None } }

    pub(crate) fn with_route_appender(mut self, route_appender: Arc<RouteAppends>) -> Self {
        self.route_appender = Some(route_appender);
        self
    }

    /// Pool lifecycle writes protected routes through control, while its ordinary register writes stay local.
    pub(crate) fn with_route_control(mut self, route_control: Arc<crate::control::ControlLifecycleClient>) -> Self {
        self.route_control = Some(route_control);
        self
    }

    pub fn store(&self) -> &RegisterStore { &self.store }

    pub fn routes(&self) -> Register<RouteSlot> { self.store.family(ControlFamily::Route.declaration()) }
    pub fn seat_routes(&self) -> Routes { Routes::new(self.store.family(ControlFamily::RouteSeatHint.declaration())) }
    fn route_journal(&self) -> Register<RouteJournalPage> { self.store.family(ControlFamily::RouteJournal.declaration()) }
    pub fn route_pool_closures(&self) -> Register<ClosedRoutePool> {
        self.store.family(ControlFamily::RoutePoolClosure.declaration())
    }
    pub fn route_journal_bounds(&self) -> Register<RouteJournalBounds> {
        self.store.family(ControlFamily::RouteJournalBounds.declaration())
    }
    pub fn names(&self) -> Register<NameRecord> { self.store.family(ControlFamily::Name.declaration()) }
    pub fn name_bindings(&self) -> Register<NamedRecord> { self.store.family(ControlFamily::NameBinding.declaration()) }
    pub fn fork_dispositions(&self) -> Register<ForkDisposition> { self.store.family(ControlFamily::ForkDisposition.declaration()) }
    pub fn drops(&self) -> Register<DropRecord> { self.store.family(ControlFamily::DropEvidence.declaration()) }
    pub fn terminal_evidence(&self) -> Register<TerminalSealEvidenceRecord> { self.store.family(ControlFamily::TerminalSealEvidence.declaration()) }
    pub fn quarantine_evidence(&self) -> Register<QuarantineEvidenceRecord> { self.store.family(ControlFamily::QuarantineEvidence.declaration()) }
    pub fn members(&self) -> Register<MemberRecord> { self.store.family(ControlFamily::Member.declaration()) }
    pub fn membership_log(&self) -> Register<MembershipDelta> { self.store.family(ControlFamily::MembershipLog.declaration()) }
    pub fn membership_views(&self) -> Register<MembershipViewShard> { self.store.family(ControlFamily::MembershipView.declaration()) }
    pub fn membership_summaries(&self) -> Register<MembershipSummaryRecord> { self.store.family(ControlFamily::MembershipSummary.declaration()) }
    pub fn due_reports(&self) -> Register<DueReportRecord> { self.store.family(ControlFamily::DueReport.declaration()) }
    pub fn due_items(&self) -> Register<DueItemState> { self.store.family(ControlFamily::DueItemState.declaration()) }
    pub fn receipts(&self) -> Register<ReceiptRecord> { self.store.family(ControlFamily::Receipt.declaration()) }
    pub fn receipt_watermarks(&self) -> Register<i64> { self.store.family(ControlFamily::ReceiptWatermark.declaration()) }
    pub fn pool_domains(&self) -> Register<PoolDomainRecord> { self.store.family(ControlFamily::PoolDomain.declaration()) }
    pub fn census_fences(&self) -> Register<CensusFenceRecord> { self.store.family(ControlFamily::CensusFence.declaration()) }
    pub fn parked_seals(&self) -> Register<ParkedSeal> { self.store.family(ControlFamily::ParkedSeal.declaration()) }
    pub fn name_indexes(&self) -> Register<()> { self.store.family(ControlFamily::NameIndex.declaration()) }
    pub fn quarantines(&self) -> Register<QuarantineRecord> { self.store.family(ControlFamily::Quarantine.declaration()) }

    pub fn quarantine_key(&self, cell: &Cell, db: Db) -> Result<RegisterKey> {
        ControlFamily::Quarantine.key(cell.as_str(), &[&db.to_string()])
    }

    pub async fn quarantine(&self, cell: &Cell, db: Db) -> Result<Option<QuarantineRecord>> {
        Ok(self.observe_quarantine(cell, db).await?.map(|record| record.value))
    }

    pub async fn observe_quarantine(&self, cell: &Cell, db: Db) -> Result<Option<Tagged<QuarantineRecord>>> {
        self.quarantines().read(&self.quarantine_key(cell, db)?).await
    }

    pub async fn require_clear_quarantine(&self, cell: &Cell, db: Db) -> Result<()> {
        if self.quarantine(cell, db).await?.is_some_and(|record| record.active()) {
            return Err(quarantined(db));
        }
        Ok(())
    }

    pub async fn record_quarantine(&self, cell: &Cell, db: Db, incident: &QuarantineRecord) -> Result<()> {
        let key = self.quarantine_key(cell, db)?;
        let reg = self.quarantines();
        for _ in 0..DEFAULT_CAS_BUDGET {
            let current = reg.read(&key).await?;
            if current.as_ref().is_some_and(|current| current.value.active() || current.value.genesis == incident.genesis) {
                return Ok(());
            }
            let outcome = match current.as_ref() {
                None => reg.create(&key, incident).await?,
                Some(current) => reg.cas(&key, Some(&current.tag), incident).await?,
            };
            if let CasOutcome::Applied(_) = outcome {
                return Ok(());
            }
        }
        Err(quarantined(db))
    }

    pub async fn advance_quarantine(
        &self,
        cell: &Cell,
        db: Db,
        current: &Tagged<QuarantineRecord>,
        status: QuarantineStatus,
    ) -> Result<CasOutcome> {
        self.quarantines()
            .cas(
                &self.quarantine_key(cell, db)?,
                Some(&current.tag),
                &QuarantineRecord { status, ..current.value.clone() },
            )
            .await
    }

    pub async fn forget_quarantine(&self, cell: &Cell, db: Db) -> Result<()> {
        self.store.delete(self.quarantine_key(cell, db)?.as_str()).await
    }

    pub fn drop_key(&self, pool: &Pool, db: Db) -> Result<RegisterKey> {
        ControlFamily::DropEvidence.key(pool.as_str(), &[&db.to_string()])
    }

    /// `db`'s recorded drop in `pool`, read now.
    pub async fn dropped(&self, pool: &Pool, db: Db) -> Result<Option<DropRecord>> {
        Ok(self.drops().read(&self.drop_key(pool, db)?).await?.map(|record| record.value))
    }

    /// Records `record` create-only and answers the drop that stands: `record`, or an earlier drop's.
    pub async fn record_drop(&self, pool: &Pool, db: Db, record: &DropRecord) -> Result<DropRecord> {
        let key = self.drop_key(pool, db)?;
        match self.drops().create(&key, record).await? {
            CasOutcome::Applied(_) => Ok(record.clone()),
            CasOutcome::Conflict => self
                .drops()
                .read(&key)
                .await?
                .map(|recorded| recorded.value)
                .ok_or_else(|| Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "A recorded drop vanished; retry")),
        }
    }

    /// Forgets `db`'s drop record once disposal and the retention window are complete.
    pub async fn forget_drop(&self, pool: &Pool, db: Db) -> Result<()> {
        self.store.delete(self.drop_key(pool, db)?.as_str()).await
    }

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
        self.store.delete(self.parked_seal_key(cell, db)?.as_str()).await
    }

    pub fn named_key(&self, cell: &Cell, db: Db) -> Result<RegisterKey> {
        ControlFamily::NameBinding.key(cell.as_str(), &[&db.to_string()])
    }

    /// The birth record before applying any fork attachment.
    pub async fn named(&self, cell: &Cell, db: Db) -> Result<Option<Tagged<NamedRecord>>> {
        self.name_bindings().read(&self.named_key(cell, db)?).await
    }

    /// The class `db` was created with; a database with no birth record yet is a data database.
    pub async fn class(&self, cell: &Cell, db: Db) -> Result<DatabaseClass> {
        Ok(self.named(cell, db).await?.map_or(DatabaseClass::Data, |named| named.value.class))
    }

    /// Refuses [`crate::errors::LEDGER_CLASS`] an act that would re-create `db`'s state from an earlier cut when `db` is a ledger.
    pub async fn require_rebuildable(&self, cell: &Cell, db: Db) -> Result<()> {
        self.class(cell, db).await?.require_rebuildable(db)
    }

    pub async fn binding(&self, cell: &Cell, db: Db) -> Result<Option<DatabaseBinding>> {
        let Some(mut named) = self.named(cell, db).await?.map(|named| named.value) else {
            return Ok(None);
        };
        let mut access = named.provisioned.as_ref().map(|reservation| reservation.access.clone());
        if let Some(pool) = named.fork_reservation_pool.as_ref() {
            match self.fork_disposition(pool, db).await?.map(|disposition| disposition.value) {
                Some(ForkDisposition::Attached { binding, .. }) => {
                    named.name = binding.name;
                    access = Some(TenantAccess::Granted { principals: binding.principals });
                }
                _ => access = Some(TenantAccess::Hidden),
            }
        }
        Ok(Some(DatabaseBinding { birth: named, access }))
    }

    pub fn fork_disposition_key(&self, pool: &Pool, db: Db) -> Result<RegisterKey> {
        ControlFamily::ForkDisposition.key(pool.as_str(), &[&db.to_string()])
    }

    pub async fn fork_disposition(&self, pool: &Pool, db: Db) -> Result<Option<Tagged<ForkDisposition>>> {
        self.fork_dispositions().read(&self.fork_disposition_key(pool, db)?).await
    }

    pub async fn put_fork_disposition(
        &self,
        pool: &Pool,
        db: Db,
        prior: Option<&Tag>,
        disposition: &ForkDisposition,
    ) -> Result<CasOutcome> {
        self.fork_dispositions().cas(&self.fork_disposition_key(pool, db)?, prior, disposition).await
    }

    pub async fn admits(&self, cell: &Cell, db: Db, principal: Option<&str>) -> Result<bool> {
        Ok(self
            .binding(cell, db)
            .await?
            .and_then(|binding| binding.access)
            .is_none_or(|access| access.admits(principal)))
    }

    pub async fn create_named(&self, cell: &Cell, db: Db, record: &NamedRecord) -> Result<CasOutcome> {
        self.put_named(cell, db, None, record).await
    }

    /// Replaces a birth record to record or resolve a declared loss.
    pub async fn replace_named(&self, cell: &Cell, db: Db, observed: &Tag, record: &NamedRecord) -> Result<CasOutcome> {
        self.put_named(cell, db, Some(observed), record).await
    }

    async fn put_named(&self, cell: &Cell, db: Db, observed: Option<&Tag>, record: &NamedRecord) -> Result<CasOutcome> {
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
        if let Some(expected) = observed {
            let Some(current) = self.named(cell, db).await? else { return Ok(CasOutcome::Conflict) };
            if &current.tag != expected {
                return Ok(CasOutcome::Conflict);
            }
            if current.value.feed_key != record.feed_key {
                return Err(Anomaly::from_code(crate::errors::FEED_KEY, "The birth feed key is immutable"));
            }
        }
        self.name_bindings().cas(&key, observed, &record).await
    }

    pub async fn forget_attached_fork(&self, pool: &Pool, db: Db) -> Result<()> {
        if let Some(record) = self.fork_disposition(pool, db).await?
            && matches!(record.value, ForkDisposition::Attaching { .. } | ForkDisposition::Attached { .. })
        {
            self.fork_dispositions()
                .delete_tagged(&self.fork_disposition_key(pool, db)?, &record.tag)
                .await?;
        }
        Ok(())
    }

    /// Deletes the birth record once the database has been disposed of.
    pub async fn forget_named(&self, cell: &Cell, db: Db) -> Result<()> {
        self.store.delete(self.named_key(cell, db)?.as_str()).await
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
        let hash = format!("{:02x}", Sha256::digest(name.as_bytes())[0]);
        ControlFamily::Name.key(pool.as_str(), &[&hash, name])
    }

    pub async fn name(&self, pool: &Pool, name: &str) -> Result<Option<Tagged<NameRecord>>> {
        let key = self.name_key(pool, name)?;
        self.names().read(&key).await
    }

    /// Names in hashed-key order, including dropped names and names that moved.
    pub async fn name_page(&self, pool: &Pool, after: Option<&str>, limit: usize) -> Result<Vec<String>> {
        let prefix = ControlFamily::Name.prefix(pool.as_str(), &[])?;
        let after = after.map(|name| self.name_key(pool, name)).transpose()?;
        let keys = self.store.list(prefix.as_str(), after.as_ref().map(RegisterKey::as_str), limit).await?;
        Ok(keys
            .into_iter()
            .filter_map(|key| {
                key.strip_prefix(prefix.as_str())
                    .and_then(|suffix| suffix.split_once('/'))
                    .map(|(_, name)| name.to_owned())
            })
            .collect())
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
        self.names().delete_tagged(&key, &observed.tag).await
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
        ControlFamily::Member.key(pool.as_str(), &[node.as_str()])
    }

    pub fn membership_log_key(&self, pool: &Pool, version: u64) -> Result<RegisterKey> {
        ControlFamily::MembershipLog.key(pool.as_str(), &[&format!("{version:020}")])
    }

    pub fn membership_view_key(&self, pool: &Pool, checkpoint: u64, shard: u16) -> Result<RegisterKey> {
        ControlFamily::MembershipView.key(pool.as_str(), &[&format!("{checkpoint:020}"), &format!("{shard:02}")])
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
        rtdb_store::register::encode_envelope(ControlFamily::MembershipLog.declaration().format(), &deltas)
            .map(bytes::Bytes::from)
    }

    pub fn decode_deltas(bytes: &[u8]) -> Result<Vec<MembershipDelta>> {
        rtdb_store::register::decode_envelope(ControlFamily::MembershipLog.declaration().format(), bytes)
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
    pub async fn write_membership_view(&self, pool: &Pool, version: u64, members: impl IntoIterator<Item = MemberAdvert>) -> Result<()> {
        let mut shards: Vec<MembershipViewShard> = (0..MEMBERSHIP_VIEW_SHARDS)
            .map(|shard| MembershipViewShard { version, shard, members: Vec::new() })
            .collect();
        for advert in members {
            shards[usize::from(membership_view_shard(&advert.node))].members.push(advert);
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
        let shards: Vec<Option<Tagged<MembershipViewShard>>> = stream::iter(0..MEMBERSHIP_VIEW_SHARDS)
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
        let log = ControlFamily::MembershipLog.prefix(pool.as_str(), &[])?;
        let views = ControlFamily::MembershipView.prefix(pool.as_str(), &[])?;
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

    /// Direct single-key read of a member record at `member/<node>` (no `alias/` indirection).
    pub async fn read_member(&self, pool: &Pool, node: &NodeId) -> Result<Option<MemberRecord>> {
        let key = self.member_key(pool, node)?;
        Ok(self.members().read(&key).await?.map(|tagged| tagged.value))
    }

    /// Whether `peer` is a current node of `pool`: its certificate names `pool`, and an unexpired
    /// member record advertises its writer key.
    pub async fn admits_pool_node(&self, pool: &Pool, now_millis: Millis, peer: &rtdb_identity::Certified) -> bool {
        if peer.scope.pool() != pool.as_str() {
            return false;
        }
        let node = NodeId::new(peer.node.to_string());
        self.read_member(pool, &node).await.is_ok_and(|member| {
            member.is_some_and(|record| record.writer_key() == Some(peer.key) && record.expires_at_millis > now_millis)
        })
    }

    /// Lists and reads all member records advertised in `pool`, in no particular order.
    ///
    /// Member records are independent, so their reads run concurrently, at most [`MEMBER_READS`] at once.
    pub async fn list_members(&self, pool: &Pool) -> Result<Vec<MemberRecord>> {
        let prefix = ControlFamily::Member.prefix(pool.as_str(), &[])?;
        let keys = self.store.list_all(prefix.as_str()).await?
            .into_iter()
            .filter_map(|raw| raw.rsplit('/').next().map(|node| self.member_key(pool, &NodeId::new(node))))
            .collect::<Result<Vec<_>>>()?;
        let reg = self.members();
        let reads: Vec<Option<Tagged<MemberRecord>>> = stream::iter(keys)
            .map(|key| {
                let reg = &reg;
                async move { reg.read(&key).await }
            })
            .buffer_unordered(MEMBER_READS)
            .try_collect()
            .await?;
        Ok(reads.into_iter().flatten().map(|tagged| tagged.value).collect())
    }

    /// Resolves a live pool node by writer key digest from the pool's `member/<node>` records, for a caller whose
    /// membership view does not hold it yet.
    pub async fn member_by_writer(
        &self,
        pool: &Pool,
        writer_key: [u8; 32],
        now_millis: i64,
    ) -> Result<Option<MemberRecord>> {
        Ok(self
            .list_members(pool)
            .await?
            .into_iter()
            .find(|m| m.writer_key() == Some(writer_key) && m.expires_at_millis > now_millis))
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

    pub fn due_report_key(&self, pool: &Pool, db: Db) -> Result<RegisterKey> {
        let id = db.to_string();
        ControlFamily::DueReport.key(pool.as_str(), &[&id])
    }

    pub fn receipt_key(&self, pool: &Pool, key: &ReceiptKey) -> Result<RegisterKey> {
        let parts = key.suffix();
        ControlFamily::Receipt.key(pool.as_str(), &[&parts[0], &parts[1], &parts[2]])
    }

    pub fn receipt_watermark_key(&self, pool: &Pool) -> Result<RegisterKey> {
        ControlFamily::ReceiptWatermark.key(pool.as_str(), &["through"])
    }

    /// Bounded CAS application of a per-database due report record (T11a-P, T11a-I).
    /// Returns the winning applied transition (or `Ignored`), or `Contended` if the CAS budget
    /// exhausted.
    pub async fn apply_due_report(
        &self,
        pool: &Pool,
        db: Db,
        position: ReportPosition,
        set: DueSet,
    ) -> Result<ApplyReportOutcome> {
        let key = self.due_report_key(pool, db)?;
        let reg = self.due_reports();
        let mut last_superseded = Vec::new();
        let outcome = reg
            .update(&key, DEFAULT_CAS_BUDGET, |current| {
                let stored = current.map(|rec| (rec.position, &rec.set));
                match DueSet::apply_report(stored, position, set.clone()) {
                    ReportApplied::Ignored => Ok(UpdateAction::Noop),
                    ReportApplied::Updated { position, set, superseded } => {
                        last_superseded = superseded;
                        Ok(UpdateAction::Write(DueReportRecord { position, set }))
                    }
                }
            })
            .await?;
        match outcome {
            UpdateOutcome::Applied(tagged) => Ok(ApplyReportOutcome::Applied {
                record: tagged.value,
                superseded: last_superseded,
            }),
            UpdateOutcome::Unchanged(_) => Ok(ApplyReportOutcome::Ignored),
            UpdateOutcome::Contended => Ok(ApplyReportOutcome::Contended),
        }
    }

    /// Monotone bounded CAS advance of the single per-pool receipt `expired_through` watermark (T37).
    pub async fn advance_receipt_watermark(&self, pool: &Pool, through_millis: i64) -> Result<UpdateOutcome<i64>> {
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
    pub async fn pool_domain(&self, pool: &Pool) -> Result<Option<Domain>> {
        let key = ControlFamily::PoolDomain.key(pool.as_str(), &["domain"])?;
        Ok(self.pool_domains().read(&key).await?.map(|tagged| tagged.value.domain))
    }

    pub async fn pool_class(&self, pool: &Pool) -> Result<Option<PoolClass>> {
        let key = ControlFamily::PoolClass.key(pool.as_str(), &["class"])?;
        let family = self.store.family::<PoolClass>(ControlFamily::PoolClass.declaration());
        Ok(family.read(&key).await?.map(|record| record.value))
    }

    pub async fn bind_pool_class(&self, pool: &Pool, class: &PoolClass) -> Result<()> {
        let key = ControlFamily::PoolClass.key(pool.as_str(), &["class"])?;
        let family = self.store.family::<PoolClass>(ControlFamily::PoolClass.declaration());
        match family.create(&key, class).await? {
            CasOutcome::Applied(_) => Ok(()),
            CasOutcome::Conflict if family.read(&key).await?.is_some_and(|record| record.value == *class) => Ok(()),
            CasOutcome::Conflict => Err(Anomaly::from_code(crate::errors::CONFIGURATION, format!("Pool {pool} has another placement class"))),
        }
    }

    /// Create-only pool -> storage domain binding.
    pub async fn bind_pool_domain(&self, pool: &Pool, domain: &Domain) -> Result<()> {
        let key = ControlFamily::PoolDomain.key(pool.as_str(), &["domain"])?;
        let reg = self.pool_domains();
        match reg.create(&key, &PoolDomainRecord { domain: domain.clone() }).await? {
            CasOutcome::Applied(_) => Ok(()),
            CasOutcome::Conflict => match reg.read(&key).await? {
                Some(Tagged { value, .. }) if value.domain == *domain => Ok(()),
                Some(Tagged { value, .. }) => Err(Anomaly::from_code(crate::errors::POOL_DOMAIN, format!("Pool {pool} serves storage domain {}, not {domain}", value.domain))),
                None => Err(Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, format!("{key} conflicted and then read as absent"))),
            },
        }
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
        match reg.create(&reg_key, record).await? {
            CasOutcome::Applied(tag) => Ok(Ok(tag)),
            CasOutcome::Conflict => {
                let existing = reg.read(&reg_key).await?.ok_or_else(|| {
                    Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "Receipt conflicted and then read as absent")
                })?;
                Ok(Err(existing))
            }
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
    /// deleting conditionally on the observed tag so a concurrent finish between read and delete
    /// is never removed.
    pub async fn delete_unfinished_receipt(
        &self,
        pool: &Pool,
        key: &ReceiptKey,
        fingerprint: [u8; 32],
    ) -> Result<()> {
        let reg_key = self.receipt_key(pool, key)?;
        let reg = self.receipts();
        if let Some(existing) = reg.read(&reg_key).await?
            && existing.value.request_fingerprint == fingerprint
            && existing.value.outcome.is_none()
        {
            let _ = reg.delete_tagged(&reg_key, &existing.tag).await?;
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

/// Outcome of [`ControlRecords::apply_due_report`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ApplyReportOutcome {
    Applied {
        record: DueReportRecord,
        superseded: Vec<DueKey>,
    },
    Ignored,
    Contended,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    /// SHARD-v2 R60 §8: a declared loss at N = 1 states no cut, interval or cause, and its receipt encodes exactly the bytes it
    /// encoded before S7, and decodes from them.
    #[test]
    fn an_n1_loss_receipt_is_byte_identical_and_decodes_its_old_bytes() {
        #[derive(Serialize)]
        enum Before {
            Lost { database: Db, successor: Db, end_position: u64, birth_bytes: Vec<u8> },
        }
        let (database, successor) = (Db(Uuid::from_u128(7)), Db(Uuid::from_u128(8)));
        let today = LifecycleOutcome::Lost { database, successor, end_position: 41, birth_bytes: vec![1, 2], cut: None, undone: None, cause: None };
        let before = serde_json::to_vec(&Before::Lost { database, successor, end_position: 41, birth_bytes: vec![1, 2] }).unwrap();
        assert_eq!(serde_json::to_vec(&today).unwrap(), before);
        assert_eq!(serde_json::from_slice::<LifecycleOutcome>(&before).unwrap(), today);
    }

    /// SHARD-v2 R60 S7: a home-loss receipt carries its cut, its undone interval and its cause, and round-trips them.
    #[test]
    fn a_home_loss_receipt_states_its_cut_interval_and_cause() {
        let (database, successor) = (Db(Uuid::from_u128(7)), Db(Uuid::from_u128(8)));
        let lost = LifecycleOutcome::Lost {
            database, successor, end_position: 41, birth_bytes: vec![1],
            cut: Some(LossCut { version: 30, time_micros: Some(5) }),
            undone: Some(UndoneInterval { after: 30, through: 44, owners: vec![0, 2] }),
            cause: Some(LostHome { lost: database, successor, first_version: (1 << 32) + 1 }),
        };
        let bytes = serde_json::to_vec(&lost).unwrap();
        for field in ["\"cut\"", "\"undone\"", "\"cause\"", "\"first_version\""] {
            assert!(String::from_utf8_lossy(&bytes).contains(field), "{field}");
        }
        assert_eq!(serde_json::from_slice::<LifecycleOutcome>(&bytes).unwrap(), lost);
    }

    fn one_log_receipt() -> RestoreReceipt {
        let scope = ServingScope {
            r#ref: ScopeRef { database_id: Db(Uuid::from_u128(1)), writer_epoch: 3 },
            pool: Pool::new("p1"),
            cell: Cell::new("c1"),
        };
        RestoreReceipt { predecessor: scope.clone(), successor: scope, restored: None, cut: None, undone: None, cause: Vec::new(), marker_home_lsn: None }
    }

    #[test]
    fn a_receipt_of_one_log_keeps_its_bytes_without_the_fields_of_a_restore_of_shards() {
        let receipt = one_log_receipt();
        let bytes = serde_json::to_value(&receipt).unwrap();
        let keys: BTreeSet<&str> = bytes.as_object().unwrap().keys().map(String::as_str).collect();
        assert_eq!(keys, BTreeSet::from(["predecessor", "successor", "restored"]), "SHARD-v2 R60 S7: N = 1 writes no new field");
        let mut earlier = bytes.clone();
        earlier.as_object_mut().unwrap().retain(|key, _| key != "cut" && key != "undone" && key != "cause");
        assert_eq!(serde_json::from_value::<RestoreReceipt>(earlier).unwrap(), receipt, "a receipt written before S7 reads as one log's");
    }

    #[test]
    fn a_receipt_of_a_restore_of_shards_names_its_cut_its_undone_interval_and_every_cause() {
        let receipt = RestoreReceipt {
            cut: Some(LossCut { version: 40, time_micros: Some(7) }),
            marker_home_lsn: Some(rtdb_value::coord::Lsn(15)),
            undone: Some(UndoneInterval { after: 40, through: 52, owners: vec![0, 2] }),
            cause: vec![rtdb_history::lineage::Cause::OwnerLost {
                shard: 2, lost: Uuid::from_u128(5), successor: Uuid::from_u128(6), frontier: 40,
            }],
            ..one_log_receipt()
        };
        let read: RestoreReceipt = serde_json::from_slice(&serde_json::to_vec(&receipt).unwrap()).unwrap();
        assert_eq!(read, receipt);
    }

    #[test]
    fn every_control_family_has_unique_name_and_rtdb_cell_owner() {
        let mut names = BTreeSet::new();
        for family in ControlFamily::ALL {
            let decl = family.declaration();
            assert_eq!(decl.owner().as_str(), "rtdb-cell");
            assert!(names.insert(decl.family()), "duplicate family name {}", decl.family());
            let key = family.key("scope-1", &["item"]).unwrap();
            assert!(key.as_str().starts_with("rtdb/"));
        }
    }

    #[test]
    fn routes_are_control_owned_and_name_binding_is_cell_create_only() {
        let binding = ControlFamily::NameBinding.declaration();
        assert_eq!((binding.scope_kind(), binding.grant_class()), (ScopeKind::Cell, GrantClass::CellCreateOnly));
        assert!(ControlFamily::NameBinding.key("c1", &["item"]).unwrap().as_str().starts_with("rtdb/cell/c1/cell-create/rtdb-cell/"));

        for family in [ControlFamily::Route, ControlFamily::RouteName, ControlFamily::RouteJournal, ControlFamily::RouteJournalBounds,
            ControlFamily::RoutePoolClosure, ControlFamily::RoutePoolReference]
        {
            let decl = family.declaration();
            assert_eq!((decl.scope_kind(), decl.grant_class()), (ScopeKind::Cell, GrantClass::CellAdmin));
            assert!(family.key("c1", &["item"]).unwrap().as_str().starts_with("rtdb/cell/c1/cell-admin/rtdb-cell/"));
        }

        let cell_only = ControlFamily::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateOnly, "probe", 1);
        assert_eq!(cell_only.scope_kind(), ScopeKind::Cell);
        assert_eq!(cell_only.grant_class(), GrantClass::CellCreateOnly);

        let pool_only = ControlFamily::create_only(CreateOnlyScope::Pool, WriteDiscipline::CreateOnly, "probe", 1);
        assert_eq!(pool_only.scope_kind(), ScopeKind::Pool);
        assert_eq!(pool_only.grant_class(), GrantClass::PoolCreateOnly);
    }

    #[test]
    fn history_policy_enforces_pool_cap_and_default() {
        let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
        assert_eq!(policy.resolve(None).unwrap(), Duration::from_secs(3600));
        assert_eq!(policy.resolve(Some(Duration::from_secs(7200))).unwrap(), Duration::from_secs(7200));
        assert!(policy.resolve(Some(Duration::from_secs(0))).is_err());
        assert!(policy.resolve(Some(Duration::from_secs(86_401))).is_err());
    }

    #[test]
    fn fork_retry_key_has_a_single_timestamp_and_nonce_encoding() {
        let mut bytes = [3; 32];
        bytes[..8].copy_from_slice(&123_i64.to_be_bytes());
        let key = ForkRetryKey::from_wire(&bytes).unwrap();
        assert_eq!(key.wire_bytes(), bytes);
        assert_eq!(key.receipt_key("caller").issued_at_millis, 123);
        assert!(ForkRetryKey::from_wire(&bytes[..24]).is_err());
        bytes[0] = 0xff;
        assert!(ForkRetryKey::from_wire(&bytes).is_err());
    }

    #[test]
    fn receipt_key_enforces_watermark_and_skew() {
        let key = ReceiptKey { issued_at_millis: 1_000, principal: "alice".into(), key: "k1".into() };
        assert!(key.check_admission(1_000, 30_000, 999).is_ok());
        assert_eq!(key.check_admission(1_000, 30_000, 1_000).unwrap_err().code.name, "rtdb.multi/receipt-expired");
        assert_eq!(key.check_admission(0, 500, 0).unwrap_err().code.name, "rtdb.multi/receipt-skew");
    }

    #[test]
    fn member_role_carries_writer_key_only_on_node_and_checks_schema_eligibility() {
        let inventory = rtdb_fold_persisted::catalog::roots::host_inventory();
        let advertised = inventory.advertised();
        let current = rtdb_history::admission::AdmittedSchemas::default()
            .apply(rtdb_history::admission::AdmittedSchemas::default().admissions(&inventory).unwrap().unwrap(), &inventory)
            .unwrap();
        let unknown = rtdb_history::admission::AdmittedSchemas::default()
            .apply(
                rtdb_history::admission::SchemaAdmitted::from_single("rtdb.test.Unknown", rtdb_value::schema::SchemaId([9; 32])),
                &{
                    struct Unknown;
                    impl rtdb_value::schema::Schema for Unknown {
                        const NAME: &'static str = "rtdb.test.Unknown";
                        const ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId([9; 32]);
                        fn encode(&self) -> Result<Vec<u8>> { Ok(Vec::new()) }
                        fn try_decode(_: &[u8]) -> Result<Self> { Ok(Self) }
                    }
                    let mut inv = rtdb_history::admission::SchemaInventory::default();
                    inv.add::<Unknown>().unwrap();
                    inv
                },
            )
            .unwrap();
        let node = MemberRecord {
            node: NodeId::new("n1"),
            instance: Uuid::from_u128(1),
            zone: "z1".into(),
            role: MemberRole::Node {
                writer_key: [1; 32],
                addr: "10.0.0.1:1".into(),
                peer_cache: None,
                cache: Some("cache-1".into()),
                schemas: advertised.clone(),
                draining: false,
            },
            expires_at_millis: 100,
            utilization: 0.2,
            writer_append_capacity: Some(WriterAppendCapacity {
                appends_per_second: 500,
                valid_until_millis: 80,
                grouping: Some(WriterSubmitGrouping { submits_per_batch_milli: 2_500, valid_until_millis: 70 }),
            }),
            placement_load: Some(MemberPlacementLoad {
                sampled_at_millis: 60,
                appends: Some(DatabaseLoadCounts { total: 14, heaviest: vec![(Db(Uuid::from_u128(50)), 12)] }),
                reads: None,
            }),
        };
        let worker = MemberRecord {
            node: NodeId::new("w1"),
            instance: Uuid::from_u128(2),
            zone: "z1".into(),
            role: MemberRole::Worker {
                addr: "10.0.0.2:1".into(),
                peer_cache: None,
                cache: None,
                schemas: advertised,
                draining: false,
            },
            expires_at_millis: 100,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
        };
        let control = MemberRecord {
            node: NodeId::new("c1"),
            instance: Uuid::from_u128(3),
            zone: "z1".into(),
            role: MemberRole::Control { addr: "10.0.0.3:1".into() },
            expires_at_millis: 100,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
        };
        assert_eq!(node.writer_key(), Some([1; 32]));
        assert_eq!(worker.writer_key(), None);
        assert_eq!(control.writer_key(), None);
        assert_eq!(node.rank_id(), "cache-1");
        assert!(node.is_candidate(50, Some(&current)));
        assert!(!node.is_candidate(50, Some(&unknown)));
        assert!(worker.is_worker(50));
        assert!(!worker.is_candidate(50, None));

        let advert = node.advert();
        let lease = node.lease();
        assert_eq!(MemberRecord::joined(&advert, &lease), node);
        assert_eq!((lease.expires_at_millis, lease.utilization), (100, 0.2));
        assert_eq!(MemberRecord::joined(&worker.advert(), &worker.lease()), worker);
        assert_eq!(MemberRecord::joined(&control.advert(), &control.lease()), control);
    }

    #[test]
    fn a_membership_summary_without_writer_capacity_decodes_the_lease_without_an_estimate() {
        let encoded = br#"{"format":1,"value":{"version":1,"through":0,"checkpoint":0,"log_floor":0,
            "updated_at_millis":100,"refresh_by_millis":150,
            "leases":[{"node":"n1","expires_at_millis":200,"utilization":0.2}]}}"#;
        let summary = ControlRecords::decode_summary(encoded).unwrap();
        assert_eq!(summary.leases[0].writer_append_capacity, None);
        assert_eq!(summary.leases[0].placement_load, None);
    }

    #[test]
    fn a_membership_summary_with_only_append_capacity_decodes_without_grouping() {
        let encoded = br#"{"format":1,"value":{"version":1,"through":0,"checkpoint":0,"log_floor":0,
            "updated_at_millis":100,"refresh_by_millis":150,
            "leases":[{"node":"n1","expires_at_millis":200,"utilization":0.2,
                "writer_append_capacity":{"appends_per_second":500,"valid_until_millis":135}}]}}"#;
        let summary = ControlRecords::decode_summary(encoded).unwrap();
        assert_eq!(summary.leases[0].writer_append_capacity, Some(WriterAppendCapacity {
            appends_per_second: 500,
            valid_until_millis: 135,
            grouping: None,
        }));
    }

    #[tokio::test]
    async fn member_lookup_and_summary_discovery_use_control_families_without_aliases() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let pool = Pool::new("p1");
        let node = NodeId::new("n1");
        let record = MemberRecord {
            node: node.clone(),
            instance: Uuid::from_u128(9),
            zone: "z1".into(),
            role: MemberRole::Node {
                writer_key: [9; 32],
                addr: "10.0.0.1:7000".into(),
                peer_cache: None,
                cache: Some("cache-1".into()),
                schemas: Default::default(),
                draining: false,
            },
            expires_at_millis: 1_000,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
        };
        let key = records.member_key(&pool, &node).unwrap();
        records.members().create(&key, &record).await.unwrap();
        assert_eq!(records.read_member(&pool, &node).await.unwrap(), Some(record.clone()));
        assert_eq!(records.member_by_writer(&pool, [9; 32], 500).await.unwrap(), Some(record.clone()));
        assert_eq!(records.member_by_writer(&pool, [9; 32], 1_000).await.unwrap(), None);

        let summary = MembershipSummaryRecord {
            version: 1, through: 0, checkpoint: 0, log_floor: 0, updated_at_millis: 500, refresh_by_millis: 900,
            leases: vec![record.lease()],
        };
        records.put_membership_summary(&pool, None, &summary).await.unwrap().applied().unwrap();
        assert_eq!(records.membership_pools().await.unwrap(), vec![pool]);
        let other_format = rtdb_store::register::encode_envelope(2, &summary).unwrap();
        assert!(ControlRecords::decode_summary(&other_format).is_err());
    }

    #[tokio::test]
    async fn a_membership_checkpoint_reads_back_from_its_shards_and_retires_below_its_floors() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let pool = Pool::new("p1");
        let adverts: Vec<MemberAdvert> = (0..40)
            .map(|index| MemberAdvert {
                node: NodeId::new(format!("n{index}")),
                instance: Uuid::from_u128(index),
                zone: "z1".into(),
                role: MemberRole::Control { addr: format!("10.0.0.1:{index}") },
            })
            .collect();
        assert_eq!(records.read_membership_view(&pool, 0).await.unwrap(), Some(Vec::new()));
        assert_eq!(records.read_membership_view(&pool, 3).await.unwrap(), None);
        records.write_membership_view(&pool, 3, adverts.clone()).await.unwrap();
        records.write_membership_view(&pool, 3, adverts.clone()).await.unwrap();
        records.write_membership_view(&pool, 7, adverts[..10].to_vec()).await.unwrap();
        let mut read = records.read_membership_view(&pool, 3).await.unwrap().unwrap();
        read.sort_by(|a, b| a.instance.cmp(&b.instance));
        assert_eq!(read, adverts);

        for version in 1..=7 {
            let delta = MembershipDelta { version, changes: vec![MemberChange::Withdrawn(NodeId::new(format!("n{version}")))] };
            records.append_membership_delta(&pool, &delta).await.unwrap().applied().unwrap();
            assert_eq!(records.append_membership_delta(&pool, &delta).await.unwrap(), CasOutcome::Conflict);
        }
        let deltas = records.read_membership_deltas(&pool, 2, 7).await.unwrap().unwrap();
        assert_eq!(deltas.iter().map(|delta| delta.version).collect::<Vec<_>>(), vec![3, 4, 5, 6, 7]);

        records.retire_membership(&pool, 3, 7).await.unwrap();
        assert_eq!(records.read_membership_deltas(&pool, 2, 7).await.unwrap(), None);
        assert_eq!(records.read_membership_deltas(&pool, 3, 7).await.unwrap().unwrap().len(), 4);
        assert_eq!(records.read_membership_view(&pool, 3).await.unwrap(), None);
        assert_eq!(records.read_membership_view(&pool, 7).await.unwrap().unwrap().len(), 10);
    }

    #[tokio::test]
    async fn listing_members_reads_every_record_beyond_one_batch_of_concurrent_reads() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let pool = Pool::new("p1");
        let count = 3 * MEMBER_READS + 1;
        for index in 0..count {
            let node = NodeId::new(format!("n{index}"));
            let record = MemberRecord {
                node: node.clone(),
                instance: Uuid::from_u128(index as u128),
                zone: "z1".into(),
                role: MemberRole::Control { addr: format!("10.0.0.1:{index}") },
                expires_at_millis: 1_000,
                utilization: 0.0,
                writer_append_capacity: None,
                placement_load: None,
            };
            records.members().create(&records.member_key(&pool, &node).unwrap(), &record).await.unwrap();
        }
        let listed: BTreeSet<_> = records.list_members(&pool).await.unwrap().into_iter().map(|record| record.node).collect();
        assert_eq!(listed, (0..count).map(|index| NodeId::new(format!("n{index}"))).collect());
    }

    #[test]
    fn a_member_record_with_its_load_inside_the_role_is_refused() {
        let old = br#"{"format":2,"value":{}}"#;
        let error = rtdb_store::register::decode_envelope::<MemberRecord>(ControlFamily::Member.declaration().format(), old)
            .unwrap_err();
        assert_eq!(error.code.name, "rtdb.directory/format-unsupported");
    }

    #[test]
    fn a_receipt_from_before_history_label_removal_is_refused() {
        let old = br#"{"format":1,"value":{}}"#;
        let error = rtdb_store::register::decode_envelope::<ReceiptRecord>(ControlFamily::Receipt.declaration().format(), old)
            .unwrap_err();
        assert_eq!(error.code.name, "rtdb.directory/format-unsupported");
    }

    #[tokio::test]
    async fn due_report_record_and_typed_receipt_round_trip() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let pool = Pool::new("p1");
        let db = Db(Uuid::from_u128(42));

        let source = crate::due::DuePurpose::Source(crate::due::source_test_demand(db));
        let source_key = source.key();
        let cover = DueSet::from_iter([source]);
        let applied = records.apply_due_report(&pool, db, ReportPosition::cover(2), cover).await.unwrap();
        let ApplyReportOutcome::Applied { record, .. } = applied else { panic!("cover must apply") };
        assert_eq!(record.position, ReportPosition::cover(2));

        let exact = DueSet::empty();
        let applied = records.apply_due_report(&pool, db, ReportPosition::sealed(2, 5), exact).await.unwrap();
        let ApplyReportOutcome::Applied { superseded, .. } = applied else { panic!("exact must apply") };
        assert_eq!(superseded, vec![source_key]);

        let rkey = ReceiptKey { issued_at_millis: 500, principal: "p".into(), key: "k".into() };
        let initial = ReceiptRecord { request_fingerprint: [3; 32], planned: Some(db), outcome: None, issued_at_millis: 500 };
        assert!(records.begin_receipt(&pool, &rkey, &initial).await.unwrap().is_ok());
        let outcome = LifecycleOutcome::Forked { child: db, parent: Db(Uuid::from_u128(1)), writer_epoch: 1, pool: pool.clone(), birth_bytes: vec![1] };
        assert!(outcome.admits_fork(db));
        let finished = records.finish_receipt(&pool, &rkey, [3; 32], outcome.clone()).await.unwrap();
        assert!(matches!(finished, UpdateOutcome::Applied(Tagged { value, .. }) if value.outcome == Some(outcome)));
        assert!(matches!(records.advance_receipt_watermark(&pool, 500).await.unwrap(), UpdateOutcome::Applied(_)));
    }

    #[tokio::test]
    async fn control_names_enforce_transitions_paging_and_envelope_format() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let pool = Pool::new("p");
        let db1 = Db(Uuid::from_u128(1));
        let db2 = Db(Uuid::from_u128(2));
        let db3 = Db(Uuid::from_u128(3));

        for name in ["alpha", "beta", "gamma"] {
            records.put_name(&pool, name, None, &NameRecord::bound(db1)).await.unwrap().applied().unwrap();
        }
        let mut expected = ["alpha", "beta", "gamma"];
        expected.sort_by_key(|name| records.name_key(&pool, name).unwrap());
        let first = records.name_page(&pool, None, 1).await.unwrap();
        assert_eq!(first, vec![expected[0]]);
        assert_eq!(records.name_page(&pool, first.first().map(String::as_str), 2).await.unwrap(), expected[1..]);

        let old_key = records.name_key(&pool, "old").unwrap();
        let bad_bytes = rtdb_store::register::encode_envelope(99, &NameRecord::bound(db2)).unwrap();
        records.store().create(old_key.as_str(), bad_bytes).await.unwrap();
        assert_eq!(records.name(&pool, "old").await.unwrap_err().code.name, "rtdb.directory/format-unsupported");

        assert!(records.put_name(&pool, "orders", None, &NameRecord::bound(db1)).await.unwrap().applied().is_some());
        assert_eq!(records.put_name(&pool, "orders", None, &NameRecord::bound(db1)).await.unwrap(), CasOutcome::Conflict);
        let bound = records.name(&pool, "orders").await.unwrap().unwrap();
        assert!(records.put_name(&pool, "orders", Some(&bound), &NameRecord::Dropped { db: db2 }).await.is_err());
        records.put_name(&pool, "orders", Some(&bound), &NameRecord::Dropped { db: db1 }).await.unwrap().applied().unwrap();
        let dropped = records.name(&pool, "orders").await.unwrap().unwrap();
        assert!(records.put_name(&pool, "orders", Some(&dropped), &NameRecord::bound(db1)).await.is_err());
        records.put_name(&pool, "orders", Some(&dropped), &NameRecord::bound(db2)).await.unwrap().applied().unwrap();
        assert_eq!(records.put_name(&pool, "orders", Some(&dropped), &NameRecord::bound(db3)).await.unwrap(), CasOutcome::Conflict);
    }

    #[tokio::test]
    async fn control_census_fence_only_moves_forward_and_forgets() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("cell");
        let db = Db(Uuid::from_u128(1));
        assert_eq!(records.read_census_fence(&cell, db).await.unwrap(), None);
        assert_eq!(records.advance_census_fence(&cell, db, 500).await.unwrap(), 500);
        assert_eq!(records.advance_census_fence(&cell, db, 300).await.unwrap(), 500);
        assert_eq!(records.advance_census_fence(&cell, db, 900).await.unwrap(), 900);
        assert_eq!(rtdb_writer::CensusFenceReader::read(&records, &cell, db).await.unwrap(), Some(900));
        records.forget_census_fence(&cell, db).await.unwrap();
        assert_eq!(records.read_census_fence(&cell, db).await.unwrap(), None);
    }

    #[tokio::test]
    async fn control_routes_claim_move_forget_and_refuse_wrong_format() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c");
        let pool_a = Pool::new("a");
        let pool_b = Pool::new("b");
        let db1 = Db(Uuid::from_u128(1));

        records.claim_route(&cell, "orders", &pool_a, db1, true).await.unwrap();
        assert_eq!(records.claim_route(&cell, "orders", &pool_b, db1, false).await.unwrap_err().code.name, "rtdb/name-taken");
        let route = records.read_named_route(&cell, "orders").await.unwrap().unwrap();
        assert_eq!((route.value.pool.clone(), route.value.database), (pool_a.clone(), db1));
        assert_eq!(route.value.generation, RouteGeneration::FIRST);

        records.put_name(&pool_b, "orders", None, &NameRecord::bound(db1)).await.unwrap();
        let moved = records.route_name_to(&cell, "orders", &pool_b, db1).await.unwrap();
        assert_eq!(records.read_named_route(&cell, "orders").await.unwrap().unwrap().value, moved);
        assert_eq!(moved.pool, pool_b);
        assert_eq!(moved.generation, RouteGeneration(2), "a change of pool advances the route generation");
        assert_eq!(moved.incarnation, route.value.incarnation, "a move keeps the route's claim");

        records.forget_route(&cell, &pool_a, db1, route.value.stamp()).await.unwrap();
        assert!(records.read_named_route(&cell, "orders").await.unwrap().is_some(), "a stale stamp forgets nothing");
        records.forget_route(&cell, &pool_b, db1, moved.stamp()).await.unwrap();
        assert!(records.read_named_route(&cell, "orders").await.unwrap().is_none());

        let legacy = Db(Uuid::from_u128(2));
        let old_key = records.route_key(&cell, legacy).unwrap();
        let old_bytes = br#"{"format":99,"value":{"pool":"a","tier":"standard"}}"#;
        records.store().create(old_key.as_str(), old_bytes.as_slice()).await.unwrap();
        assert_eq!(records.read_route(&cell, legacy).await.unwrap_err().code.name, "rtdb.directory/format-unsupported");
    }

    #[test]
    fn a_deadline_only_drop_record_from_the_previous_format_is_refused() {
        assert!(serde_json::from_str::<DropRecord>(r#"{"unreadable_by_micros":10}"#).is_err());
    }

    #[test]
    fn a_drop_record_without_its_scope_field_is_refused() {
        assert!(serde_json::from_str::<DropRecord>(
            r#"{"unreadable_by_micros":10,"origin":{"caller_label":[],"retry":null}}"#,
        ).is_err());
    }

    #[tokio::test]
    async fn the_first_recorded_drop_stands() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let pool = Pool::new("p");
        let db1 = Db(Uuid::from_u128(1));
        let db2 = Db(Uuid::from_u128(2));
        let first = DropRecord {
            unreadable_by_micros: 10,
            origin: DropOrigin { caller_label: vec![0, 255], ..DropOrigin::default() },
        };
        assert_eq!(records.record_drop(&pool, db1, &first).await.unwrap(), first);
        assert_eq!(
            records
                .record_drop(&pool, db1, &DropRecord { unreadable_by_micros: 20, origin: DropOrigin::default() })
                .await
                .unwrap(),
            first
        );
        assert_eq!(records.dropped(&pool, db1).await.unwrap(), Some(first));
        assert_eq!(records.dropped(&pool, db2).await.unwrap(), None);
        records.forget_drop(&pool, db1).await.unwrap();
        assert_eq!(records.dropped(&pool, db1).await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_later_park_replaces_the_kept_seal_and_old_format_is_refused() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("cell");
        let db1 = Db(Uuid::from_u128(1));
        assert_eq!(records.parked_seal(&cell, db1).await.unwrap(), None);
        let older = ParkedSeal::Exact { writer_epoch: 1, sealed: vec![1] };
        let newer = ParkedSeal::FenceBacked(rtdb_log::fence_backed::FenceBacked {
            writer_epoch: 2,
            checkpoint: vec![2],
        });
        for seal in [&older, &newer] {
            let put = records.keep_parked_seal(&cell, db1, seal).await.unwrap();
            assert!(matches!(put, CasOutcome::Applied(_)));
            assert_eq!(records.parked_seal(&cell, db1).await.unwrap().as_ref(), Some(seal));
        }
        assert_eq!(records.keep_parked_seal(&cell, db1, &older).await.unwrap(), CasOutcome::Conflict);
        assert_eq!(records.parked_seal(&cell, db1).await.unwrap(), Some(newer));
        records.forget_parked_seal(&cell, db1).await.unwrap();
        assert_eq!(records.parked_seal(&cell, db1).await.unwrap(), None);

        let key = records.parked_seal_key(&cell, db1).unwrap();
        records
            .store()
            .create(key.as_str(), br#"{"format":1,"value":{"sealed":[1]}}"#.as_slice())
            .await
            .unwrap();
        assert_eq!(records.parked_seal(&cell, db1).await.unwrap_err().code.name, "rtdb.directory/format-unsupported");
    }

    #[tokio::test]
    async fn named_records_enforce_immutable_feed_key_formats_and_loss() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("c");
        let pool = Pool::new("p");
        let db1 = Db(Uuid::from_u128(1));
        let db2 = Db(Uuid::from_u128(2));

        records.create_named(&cell, db1, &NamedRecord::new("orders")).await.unwrap().applied().unwrap();
        assert_eq!(records.create_named(&cell, db1, &NamedRecord::new("other")).await.unwrap(), CasOutcome::Conflict);
        let mut observed = records.named(&cell, db1).await.unwrap().unwrap();
        assert_eq!(observed.value.feed_key, db1.0.as_bytes());
        let mut bad_fk = observed.value.clone();
        bad_fk.feed_key = vec![3];
        assert_eq!(records.replace_named(&cell, db1, &observed.tag, &bad_fk).await.unwrap_err().code.name, "rtdb.multi/feed-key");

        let loss = LossRecord {
            successor: db2,
            surviving: SurvivingCut { position: 7, time_micros: Some(70) },
            stage: LossStage::Decided,
        };
        observed.value.loss = Some(loss);
        records.replace_named(&cell, db1, &observed.tag, &observed.value).await.unwrap().applied().unwrap();
        assert_eq!(records.named(&cell, db1).await.unwrap().unwrap().value, observed.value);

        // Old NamedRecord envelope formats (3, 5, 6) and unknown ForkDisposition format (2) are refused.
        for (ver, id) in [(3, 10u128), (5, 11), (6, 12)] {
            let key = records.named_key(&cell, Db(Uuid::from_u128(id))).unwrap();
            let raw = format!(r#"{{"format":{ver},"value":{{"name":"orders","feed_key":[1]}}}}"#);
            records.store().create(key.as_str(), raw.into_bytes()).await.unwrap();
            assert_eq!(records.named(&cell, Db(Uuid::from_u128(id))).await.unwrap_err().code.name, "rtdb.directory/format-unsupported");
        }
        let disp_key = records.fork_disposition_key(&pool, db2).unwrap();
        records.store().create(disp_key.as_str(), br#"{"format":2,"value":{"name":"orders","principals":["ada"]}}"#.as_slice()).await.unwrap();
        assert_eq!(records.fork_disposition(&pool, db2).await.unwrap_err().code.name, "rtdb.directory/format-unsupported");

        // TenantAccess representation round-trip.
        let wire = r#"{"state":"granted","principals":["ada"]}"#;
        let access = serde_json::from_str::<TenantAccess>(wire).unwrap();
        assert!(access.admits(Some("ada")));
        assert!(!access.admits(Some("bea")));
        assert!(!access.admits(None));
        assert_eq!(serde_json::to_string(&access).unwrap(), wire);
        assert_eq!(serde_json::to_string(&TenantAccess::Hidden).unwrap(), r#"{"state":"hidden"}"#);
    }

    #[tokio::test]
    async fn quarantine_keeps_first_incident_and_rejects_same_segment_reopen_or_old_format() {
        let records = ControlRecords::on(RegisterStore::in_memory());
        let cell = Cell::new("cell");
        let db1 = Db(Uuid::from_u128(1));
        let db2 = Db(Uuid::from_u128(2));
        let incident = QuarantineRecord {
            genesis: vec![1],
            held: Some(vec![2]),
            sent: vec![3],
            status: QuarantineStatus::Pending,
        };
        records.require_clear_quarantine(&cell, db1).await.unwrap();
        records.record_quarantine(&cell, db1, &incident).await.unwrap();
        records
            .record_quarantine(&cell, db1, &QuarantineRecord { held: None, ..incident.clone() })
            .await
            .unwrap();
        assert_eq!(records.quarantine(&cell, db1).await.unwrap(), Some(incident.clone()));
        assert_eq!(
            records.require_clear_quarantine(&cell, db1).await.unwrap_err().code.name,
            rtdb_value::error::WRITER_QUARANTINED
        );
        records.require_clear_quarantine(&cell, db2).await.unwrap();

        // Accepting prevents re-opening the same segment genesis, while a new segment re-quarantines.
        let current = records.observe_quarantine(&cell, db1).await.unwrap().unwrap();
        let bound = QuarantineBound { through: 3, seal: vec![2] };
        let status = QuarantineStatus::Accepted { bound, successor: [4; 16] };
        records.advance_quarantine(&cell, db1, &current, status.clone()).await.unwrap().applied().unwrap();
        records.record_quarantine(&cell, db1, &incident).await.unwrap();
        assert_eq!(records.quarantine(&cell, db1).await.unwrap().unwrap().status, status);
        records.require_clear_quarantine(&cell, db1).await.unwrap();
        records
            .record_quarantine(&cell, db1, &QuarantineRecord { genesis: vec![4], ..incident })
            .await
            .unwrap();
        assert_eq!(
            records.require_clear_quarantine(&cell, db1).await.unwrap_err().code.name,
            rtdb_value::error::WRITER_QUARANTINED
        );

        // Unknown format or missing status field fails closed.
        let bad_fmt = records.quarantine_key(&cell, Db(Uuid::from_u128(9))).unwrap();
        records.store().create(bad_fmt.as_str(), br#"{"format":0,"value":{"genesis":[1],"held":null,"sent":[2]}}"#.as_slice()).await.unwrap();
        assert_eq!(records.quarantine(&cell, Db(Uuid::from_u128(9))).await.unwrap_err().code.name, "rtdb.directory/format-unsupported");
        let missing_status = records.quarantine_key(&cell, Db(Uuid::from_u128(10))).unwrap();
        records.store().create(missing_status.as_str(), br#"{"format":1,"value":{"genesis":[1],"held":null,"sent":[2]}}"#.as_slice()).await.unwrap();
        assert_eq!(records.quarantine(&cell, Db(Uuid::from_u128(10))).await.unwrap_err().code.name, "rtdb.directory/codec");
    }

    #[tokio::test]
    async fn delete_unfinished_receipt_keeps_receipt_finished_between_read_and_delete() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use bytes::Bytes;
        use rtdb_blob::{
            BlobMeta, BlobStore, CreateOutcome, ListContinuation, ListPage, NamespaceId, ReadContext, ReplaceOutcome,
            StagePayload, StorageRoot, Tag, UploadToken, error::Result as BlobResult, key::ObjectKey, memory::MemoryBlobStore,
        };

        /// A provider leaf that, once armed, finishes the receipt right after the first read of it observes it.
        struct FinishBetweenReadAndDeleteStore {
            inner: Arc<dyn BlobStore>,
            receipt_key: ObjectKey,
            finished_bytes: Bytes,
            armed: AtomicBool,
        }

        #[async_trait::async_trait]
        impl BlobStore for FinishBetweenReadAndDeleteStore {
            fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
            async fn create(&self, key: &ObjectKey, bytes: Bytes) -> BlobResult<CreateOutcome> { self.inner.create(key, bytes).await }
            async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> BlobResult<ReplaceOutcome> { self.inner.replace(key, tag, bytes).await }
            async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> BlobResult<bool> { self.inner.delete_tagged(key, tag).await }
            async fn read(&self, key: &ObjectKey, range: Option<std::ops::Range<u64>>, ctx: &ReadContext) -> BlobResult<Bytes> { self.inner.read(key, range, ctx).await }
            async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<BlobMeta> { self.inner.head(key, ctx).await }
            async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<Option<(Bytes, Tag)>> {
                let observed = self.inner.get_tagged(key, ctx).await?;
                if key == &self.receipt_key
                    && let Some((_, ref tag)) = observed
                    && self.armed.swap(false, Ordering::SeqCst)
                {
                    let outcome = self.inner.replace(key, tag, self.finished_bytes.clone()).await?;
                    assert!(matches!(outcome, ReplaceOutcome::Replaced(_)));
                }
                Ok(observed)
            }
            async fn list_page(&self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext) -> BlobResult<ListPage> {
                self.inner.list_page(prefix, continuation, limit, ctx).await
            }
            async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> BlobResult<UploadToken> { self.inner.stage(key, payload).await }
            async fn complete(&self, token: &UploadToken) -> BlobResult<CreateOutcome> { self.inner.complete(token).await }
            async fn abort(&self, token: &UploadToken) -> BlobResult<()> { self.inner.abort(token).await }
            async fn completed(&self, token: &UploadToken) -> BlobResult<Option<BlobMeta>> { self.inner.completed(token).await }
        }

        let blob = MemoryBlobStore::new("ns-receipts");
        let (plain, _) = blob.open_with_retirement(&StorageRoot::root()).unwrap();
        let seed = ControlRecords::new(plain.registers.clone());
        let pool = Pool::new("p1");
        let receipt_key = ReceiptKey { issued_at_millis: 1_000, principal: "alice".into(), key: "k1".into() };
        let fingerprint = [0x42; 32];
        let initial = ReceiptRecord {
            request_fingerprint: fingerprint,
            planned: Some(Db(Uuid::from_u128(1))),
            outcome: None,
            issued_at_millis: 1_000,
        };
        let winner = LifecycleOutcome::Dropped { database: Db(Uuid::from_u128(1)), end_position: 5 };
        let finished = ReceiptRecord { outcome: Some(winner.clone()), ..initial.clone() };
        let reg_key = seed.receipt_key(&pool, &receipt_key).unwrap();
        let finished_bytes = Bytes::from(
            rtdb_store::register::encode_envelope(ControlFamily::Receipt.declaration().format(), &finished).unwrap(),
        );
        assert!(seed.begin_receipt(&pool, &receipt_key, &initial).await.unwrap().is_ok());

        let receipt_at = plain.registers.qualify(&ObjectKey::new(reg_key.as_str()).unwrap()).unwrap();
        let (racing, _) = blob.open_decorated(&StorageRoot::root(), |inner| Arc::new(FinishBetweenReadAndDeleteStore {
            inner,
            receipt_key: receipt_at,
            finished_bytes,
            armed: AtomicBool::new(true),
        })).unwrap();
        let racing_records = ControlRecords::new(racing.registers);
        racing_records.delete_unfinished_receipt(&pool, &receipt_key, fingerprint).await.unwrap();

        let kept = seed.receipts().read(&reg_key).await.unwrap().expect("finished receipt must survive conditional delete");
        assert_eq!(kept.value.outcome, Some(winner));

        // When no concurrent finish raced, an unfinished receipt of the same fingerprint is removed.
        let clean_key = ReceiptKey { issued_at_millis: 1_001, principal: "alice".into(), key: "k2".into() };
        assert!(seed.begin_receipt(&pool, &clean_key, &initial).await.unwrap().is_ok());
        seed.delete_unfinished_receipt(&pool, &clean_key, fingerprint).await.unwrap();
        assert!(seed.receipts().read(&seed.receipt_key(&pool, &clean_key).unwrap()).await.unwrap().is_none());
    }
}
