//! Control-plane register families declared as values over [`rtdb_store::register`]
//! (Pass C §1.1, §1.9, §3.1, §3.5, §3.6, T2, T6, T24, T34, T37, T45–T47, Amendment 7).
//!
//! Every control-plane family is one variant of [`ControlFamily`] with one exhaustive
//! [`ControlFamily::declaration`] match and one macro-built [`Owner`]. Its constructors are the
//! sole key builders, emitting `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/...` with no
//! format-version segment (each record's format lives only in its register envelope).

use crate::standing::ReceiptKey;
use bijection_effects::Monotonic;
use rtdb_database::attached::TenantAccess;
use rtdb_history::lineage::{AdmittedDigest, AdmittedTerms, AudienceSeed, BirthStatement, BirthTerms, LineagePolicy, UNBORN_HOLD_MICROS};
use rtdb_identity::issuer_records::PoolDomainRecord;
use rtdb_tx::ledger::DEFAULT_MAX_RETRY_WINDOW;
use std::collections::{BTreeSet, VecDeque};
use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::Duration;

use futures::{StreamExt, TryStreamExt, stream::{self, FuturesUnordered}};
pub use rtdb_store::register::{Cell, Db, NodeId, Pool};
use rtdb_store::removable_family;
use rtdb_store::register::Millis;
use rtdb_store::register::{
    Attempts, DEFAULT_CAS_BUDGET, DeleteSendOutcome, DeleteSettlement, Identified, Owner, PreparedDelete, PreparedWrite,
    Register, RegisterKey, RegisterPrefix, RegisterStore, RemovableRegister, Ruling, SendOutcome, Tagged, UpdateOutcome,
    WriteSettlement,
};
use rtdb_blob::{ChildCursor, ChildRequest, ChildTail, RegisterSpace};
use rtdb_store::register::{CasOutcome, Expected, RegisterRead, Tag};
use rtdb_value::coord::Version;
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::standing::{KeptSeal, SuspensionCut, SuspensionId};
use crate::pool_class::PoolClass;
use crate::timing::ReadBefore;

mod control_family;
pub use control_family::{ControlFamily, CreateOnlyScope, MembershipHistory};
mod control_members;
pub use control_members::{ControlRoster, MemberStanding, MemberTag, SeatRegistration};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_floor_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod bounds_step;
mod authority_cut;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut_step;
mod damaged;
pub use damaged::{Undecoded, undecoded};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod founder_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod kek_order_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod life_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod member_end_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod receipt_write_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod records_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replace_step;
use replace_step::{KeyTime, NameState, NewerPark, before_end, key_time, may_follow, parking};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod roster_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sweep_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod witness_step;
use receipt_write_step::{HeldReceipt, finishing, repeating, reserving};
pub use authority_cut::AuthorityEpoch;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod claim_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod create_row_run;
use create_row_run::Created;
mod drop;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod drop_row_run;
use drop_row_run::Dropped;
mod ended;
mod fork;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod fork_step;
mod founder_authority;
pub use founder_authority::{ControlStatementCheck, FounderRaise, OpenedFounder};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod history_window;
mod domain_media;
mod keeper_release;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_page;
use key_page::{Disorder, KeyPage};
pub use keeper_release::{HeldPoolSegments, PoolSegmentHold};
use rtdb_log::database_scope::keeper_destruction_family;
pub use rtdb_log::database_scope::{DestroyedKeeperStore, MAX_DESTROYED_STORE_STATEMENT};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod exit_limit;
mod loss;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod move_claim;
mod served_logs;
pub use served_logs::{ServedExit, ServedLogGivenUp, ServedLogRow};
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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rebuildable;
mod reads;
pub use reads::RecordReads;
pub use rebuildable::Rebuildable;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod raise_step;
mod restore;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod restore_step;
pub use restore_step::{AdmittedRestore, RestoreRefusal, SuspensionOrder};
mod reservation_limits;
pub use reservation_limits::{ReservationLimitEdit, ReservationLimitRecord};
mod pool_kek;
pub use pool_kek::{OperatorRequest, PoolKekOrder};
mod store_admission;
pub use store_admission::{STORE_ADMISSION_TERM_MICROS, StoreAdmissionEdit, StoreAdmissionRecord};
pub use drop::{DropCounters, DropBasis, DropOrigin, DropRecord, FenceTold, DropCoverage, DropStatement, MAX_DROP_CALLER_LABEL_BYTES};
pub use ended::{DatabaseEnd, EndedAccess, EndedAt, EndedDatabase, UnbornBirth};
pub use fork::{AttachName, DiscardedBirth, ENDED_ATTACH_KEPT_MILLIS, ForkDiscard, ForkDiscardFence, ForkDiscardTarget, ForkDisposition, attach_start};
pub use loss::{LostHome, LossCut, LossRecord, LossStage, SurvivingCut, UndoneInterval};
pub use quarantine::{QuarantineBound, QuarantineEvidenceRecord, QuarantineRecord, QuarantineStatus};
pub use restore::{RestoreBasis, RestoreReceipt, RestoreStatement, RestoredCut, later_commit};
mod routes;
mod terminal_principal_revocations;
pub(crate) use terminal_principal_revocations::AcceptedRevocations;
mod terminal_evidence_cutover;
pub use terminal_evidence_cutover::DamagedReceipt;
pub use names::{Departure, NamePlace, RouteClaim, under_way};
pub use routes::{
    ClosedRoutePool, MoveAuthority, MoveGuard, ROUTE_JOURNAL_RETAINED, RouteChange, RouteChanges, RouteEntry, RouteEvent, RouteJournalBounds, RouteJournalPage, RouteMoveAdmission, RoutePosition,
    PoolReference, RouteSlot, RouteSnapshot, UnreadRoute,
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

impl ControlFamily {
    pub const ALL: [Self; 59] = [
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
        Self::ServedLog,
        Self::ServedExit,
        Self::ServedLogGivenUp,
    ];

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
    pub fn next(self) -> Self { Self(records_step::next_route_generation(self.0)) }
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

    /// What the record says as a name of `pool`.
    fn state_in(&self, pool: &Pool) -> NameState {
        let db = self.database().0.as_u128();
        match self {
            Self::Bound { .. } => NameState::Bound(db),
            Self::Dropped { .. } => NameState::Dropped(db),
            Self::Moved { pool: to, .. } => NameState::Moved { db, here: to == pool },
            Self::Retiring { .. } => NameState::Retiring(db),
        }
    }
}

/// Monotone keeper-witnessed census read fence per database (`ControlFamily::CensusFence`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CensusFenceRecord {
    pub as_of_micros: i64,
}

/// The immutable order and audience of a two-phase fork. The digest binds the issuing principal, retry key and
/// original request without retaining the request or the principal after the receipt is collected.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForkPreparation {
    pub retry_digest: [u8; 32],
    /// What an authorized discard must name even if another principal orders it.
    pub reservation: [u8; 32],
    pub filtered: bool,
    pub audience: AdmittedDigest,
}

/// Birth name and reservation (`ControlFamily::NameBinding`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedRecord {
    /// Fixed by Control at creation. Missing custody is never treated as standalone.
    pub custody: rtdb_history::disposal::Custody,
    pub ordering: rtdb_typed::reservation::DatabaseOrdering,
    pub name: Option<String>,
    pub feed_key: Vec<u8>,
    /// The lineage policy the database was created with, fixed at birth. A record without one does not decode.
    pub lineage_policy: LineagePolicy,
    /// What the database's signed birth states, fixed at birth. `None` only for an id discarded before any birth.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub statement: Option<BirthStatement>,
    /// The seed of the salt under which the birth signs its audience ([`AudienceSeed::salt`]), fixed with the statement. A fork has one that is derived from its
    /// parent's. A successor of a loss and a regional replacement keep the one of their source. A create takes the one of its
    /// founder entry, or of this record where it reserved the id before that entry stood.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audience_seed: Option<AudienceSeed>,
    /// The reservation that owns this birth. Attach binds only its admitted audience.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preparation: Option<ForkPreparation>,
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
    pub fn new(name: impl rtdb_value::error::Wording, statement: BirthStatement) -> Self {
        Self::at_birth(Some(name.worded()), Some(statement))
    }

    /// The record with which a fence takes an id that no birth recorded. It names no birth.
    pub fn of_fence() -> Self { Self::at_birth(None, None) }

    /// Whether the record only holds an id that is fenced, and so says nothing of an origin.
    pub fn is_of_fence(&self) -> bool { *self == Self::of_fence() }

    pub fn at_birth(name: Option<String>, statement: Option<BirthStatement>) -> Self {
        Self {
            custody: rtdb_history::disposal::Custody::Standalone,
            ordering: rtdb_typed::reservation::DatabaseOrdering::Shared,
            name,
            feed_key: Vec::new(),
            lineage_policy: LineagePolicy::Mutable,
            statement,
            audience_seed: None,
            preparation: None,
            provisioned: None,
            birth_access: None,
            fork_source: None,
            fork_reservation_pool: None,
            succeeds: None,
            succeeds_at: None,
        }
    }

    /// What the birth of `db` signs: the statement of this record, and the digest of the access it stores under the salt of its seed.
    /// A prepared fork stores no access yet, and signs the digest its caller sent.
    pub fn terms(&self, db: Db) -> Result<BirthTerms> {
        let statement = self.statement.ok_or_else(|| unrecorded_statement(db))?;
        let admitted = match self.preparation {
            Some(ForkPreparation { audience, .. }) => AdmittedTerms { statement, audience },
            None => statement.admitting(TenantAccess::stored(self.birth_access.as_ref())),
        };
        Ok(admitted.signed(self.seed(db)?.salt()))
    }

    pub fn seed(&self, db: Db) -> Result<AudienceSeed> {
        self.audience_seed.ok_or_else(|| unrecorded_statement(db))
    }

    pub fn inherits_founder(&self) -> bool {
        records_step::inherits_founder_lineage(
            self.fork_source.is_some(), self.fork_reservation_pool.is_some(), self.succeeds.is_some(),
        )
    }
}

/// Birth metadata together with its effective publication state and principal grants.
pub struct DatabaseBinding {
    pub birth: NamedRecord,
    pub access: rtdb_database::serving::AttachmentAccess,
}

impl DatabaseBinding {
    /// What the database's signed birth binds: its statement and the digest of the audience it is served to, which the birth
    /// signs under the salt of [`NamedRecord::seed`].
    /// A reserved fork is served to no one until Attach, so before then this is not what its birth signed.
    pub fn terms(&self, db: Db) -> Result<AdmittedTerms> {
        Ok(self.birth.statement.ok_or_else(|| unrecorded_statement(db))?.admitting(self.access.audience()))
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

impl Provisioned {
    /// Whether an order of `owner` goes on with this birth. A retry key lives for a day and a birth may take longer, so the
    /// caller that reserved the birth continues it under every later key. The caller of this compares the request.
    pub fn owned_by(&self, owner: &RetryId) -> bool {
        witness_step::owns_birth(self.owner == *owner, self.held_until_micros.is_some(), self.owner.principal == owner.principal)
    }

    /// Until when an id that its caller chose is kept, where the first request came at `now_millis`.
    pub fn held_from(now_millis: i64) -> i64 {
        witness_step::held_until(now_millis, UNBORN_HOLD_MICROS)
    }

    /// When the first request for an id that its caller chose came, in microseconds.
    pub fn asked_at_micros(&self) -> Option<i64> {
        self.held_until_micros.map(|until| witness_step::asked_at(until, UNBORN_HOLD_MICROS))
    }

    /// Whether `self` reserves the same birth as `asked`, whoever of the same caller's keys came first.
    pub fn same_birth(&self, asked: &Self) -> bool {
        records_step::same_provisioned_birth(
            self.owned_by(&asked.owner),
            self.request == asked.request,
            self.pool == asked.pool,
            self.stale_work_bound_micros == asked.stale_work_bound_micros,
            self.held_until_micros.is_some() == asked.held_until_micros.is_some(),
        )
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
#[serde(deny_unknown_fields)]
pub struct ForkSource {
    pub parent: Db,
    pub cut: rtdb_value::coord::TerminalCut,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServingScope {
    pub r#ref: ScopeRef,
    pub pool: Pool,
    pub cell: Cell,
}

/// Evidence retained at a database's newest parked head epoch (`ControlFamily::ParkedSeal`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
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
    before_end(end_version).ok_or_else(|| {
        Anomaly::from_code(crate::errors::TERMINAL_SEAL, "The terminal End has no predecessor version")
    })
}

/// The structured reason a split child was refused. Desk
/// dispatch carries the anomaly kind and context across the pool boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum SplitChildRefusal {
    NotReserved(Db),
    WrongCut(Db),
    WrongFilter(Db),
}

impl SplitChildRefusal {
    const KEY: &'static str = "split-child";

    pub fn refusal(self) -> Anomaly {
        let code = match self {
            Self::NotReserved(_) => crate::errors::SPLIT_CHILD_NOT_RESERVED,
            Self::WrongCut(_) => crate::errors::SPLIT_CHILD_WRONG_CUT,
            Self::WrongFilter(_) => crate::errors::SPLIT_CHILD_WRONG_FILTER,
        };
        let error = Anomaly::from_code(code, format!("Split child refused: {self:?}"));
        match serde_json::to_value(self) {
            Ok(reason) => error.with_context(Self::KEY, reason),
            Err(_) => error,
        }
    }

    pub fn from_anomaly(error: &Anomaly) -> Option<Self> {
        use rtdb_value::error::{ConflictKind, Kind};
        if !error.is(&Kind::Conflict(ConflictKind::Conflict)) { return None; }
        serde_json::from_value(error.context.get(Self::KEY)?.clone()).ok()
    }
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
        let distinct = split_children_distinct(self.database, &self.split_children);
        if !bounds_step::is_a_split(
            self.cut_version.0, self.cut_time_micros.is_some(), distinct, self.split_source.is_some(),
            self.split_children.len(), rtdb_log::succession::MAX_SPLIT_SUCCESSORS,
        ) {
            return Err(Anomaly::from_code(crate::errors::SEAL_TERMINAL, "A split requires a positive timed cut and bounded distinct filtered children"));
        }
        check_split_source(self.split_source)
    }

    /// Digest of the order that a committed terminal End selected. It leaves out what the ending node adds, the exact seal
    /// and the retention deadline: a request names neither, and the seal proves itself under the genesis that it inlines.
    pub fn digest(&self) -> [u8; 32] {
        let mut hasher = Sha256::new();
        hasher.update(b"rtdb/terminal-seal-evidence/v3\0");
        hasher.update(self.database.0.as_bytes());
        hasher.update(self.successor.as_bytes());
        hasher.update(self.cut_version.0.to_be_bytes());
        hash_opt_i64(&mut hasher, self.cut_time_micros);
        hasher.update(self.capture_digest);
        if records_step::has_split_digest_extension(self.split_children.len(), self.split_source.is_some(), self.retain_for) {
            hash_split_extension(&mut hasher, &self.split_children, self.split_source, self.retain_for);
        }
        hasher.finalize().into()
    }
}

fn split_children_distinct(database: Db, children: &[(Db, [u8; 32])]) -> bool {
    let mut ids = BTreeSet::new();
    children.iter().all(|(child, _)| *child != database && !child.0.is_nil() && ids.insert(*child))
}

fn check_split_source(source: Option<rtdb_log::terminal_register::TerminalSource>) -> Result<()> {
    if let Some(source) = source
        && !records_step::split_source_valid(source.database.0.is_nil(), source.cut.position, source.cut.time_micros.is_some())
    {
        return Err(Anomaly::from_code(crate::errors::SEAL_TERMINAL, "A split source requires a database and a positive timed cut"));
    }
    Ok(())
}

fn hash_opt_i64(hasher: &mut Sha256, value: Option<i64>) {
    match value {
        Some(micros) => {
            hasher.update([1]);
            hasher.update(micros.to_be_bytes());
        }
        None => hasher.update([0]),
    }
}

fn hash_split_extension(
    hasher: &mut Sha256,
    children: &[(Db, [u8; 32])],
    source: Option<rtdb_log::terminal_register::TerminalSource>,
    retain_for: u64,
) {
    hasher.update(b"\0split\0");
    hasher.update((children.len() as u64).to_be_bytes());
    for (child, filter_digest) in children {
        hasher.update(child.0.as_bytes());
        hasher.update(filter_digest);
    }
    match source {
        Some(source) => {
            hasher.update([1]);
            hasher.update(source.database.0.as_bytes());
            hasher.update(source.cut.position.to_be_bytes());
            hash_opt_i64(hasher, source.cut.time_micros);
        }
        None => hasher.update([0]),
    }
    hasher.update(retain_for.to_be_bytes());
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
        witness_step::proves_absence(self.exhaustive, self.unreadable_names, self.unreadable_nodes.len())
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
    match key_time(key.issued_at_millis, now_millis, max_future_skew_millis, expired_through) {
        KeyTime::Admitted => Ok(()),
        KeyTime::Expired => Err(crate::errors::receipt_expired()),
        KeyTime::Ahead => Err(crate::errors::receipt_skew()),
    }
}

mod receipts;
pub use receipts::{RetryId, DropPlan, LifecycleOutcome, LossPlan, LossStated, ResumeEvidence, ForkRetryKey, ReceiptRecord};

/// Passive typed facade over all `rtdb-cell` control-plane families.
#[derive(Clone)]
pub struct ControlRecords {
    store: RegisterStore,
    revocation_observations: Arc<AcceptedRevocations>,
    route_control: Option<Arc<dyn RoutePublication>>,
    route_appender: Option<Arc<RouteAppends>>,
}

fn held_by_import(db: Db) -> Anomaly {
    Anomaly::from_code(crate::errors::CLAIMED_ID_TAKEN, format!("{db} is held for an import from a lost region; create under another id"))
}

fn drawn_seed() -> AudienceSeed {
    let mut seed = [0; 32];
    rtdb_effects::entropy::fill_random_bytes(&mut seed);
    AudienceSeed::new(seed)
}

fn unrecorded_statement(db: Db) -> Anomaly {
    Anomaly::from_code(crate::errors::STATEMENT_UNRECORDED, format!("{db} has no recorded birth statement"))
}

fn unrecorded_lineage_policy(db: Db) -> Anomaly {
    Anomaly::from_code(crate::errors::LINEAGE_POLICY_UNRECORDED, format!("{db} has no birth record, so its lineage policy is unknown"))
}

/// Creates a record that is never replaced, or confirms that the one in its place is `value`. `other` refuses any other.
async fn bind_once<T: Serialize + serde::de::DeserializeOwned + PartialEq>(
    register: &Register<T>, key: &RegisterKey, value: &T, other: impl Fn(&T) -> Anomaly,
) -> Result<()> {
    let confirm = |bound: T| if bound == *value { Ok(()) } else { Err(other(&bound)) };
    if let Some(Tagged { value: bound, .. }) = register.read(key).await? { return confirm(bound); }
    let unknown = |detail: &str| Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, format!("{key} {detail}"));
    match create_row(register, key, value).await {
        Ok(Created::Mine(_)) => Ok(()),
        Ok(Created::Theirs(Tagged { value: bound, .. })) => confirm(bound),
        Err(create_row_run::Unfinished::Vanished) => Err(unknown("conflicted and then read as absent")),
        Err(create_row_run::Unfinished::Unsettled) => Err(unknown("create outcome is unsettled")),
        Err(create_row_run::Unfinished::Mismatch) => Err(mismatched_row()),
        Err(create_row_run::Unfinished::Failed(error)) => Err(error),
    }
}

/// Creates `value` where `key` is absent, once. [`create_row_run`] decides what the caller hears.
async fn create_row<T: Serialize + serde::de::DeserializeOwned>(
    register: &Register<T>, key: &RegisterKey, value: &T,
) -> create_row_run::End<Tag, Tagged<T>, Anomaly> {
    let port = |act| async move {
        Ok::<_, std::convert::Infallible>(
            create_row_act(register, key, value, act).await.unwrap_or_else(create_row_run::Told::Failed),
        )
    };
    let Ok(end) = rtdb_effects::plan::drive(create_row_run::begin(), port).await;
    end
}

/// Carries out one act of [`create_row_run`]. An error says nothing of whether the create landed.
async fn create_row_act<T: Serialize + serde::de::DeserializeOwned>(
    register: &Register<T>, key: &RegisterKey, value: &T, act: create_row_run::Act<PreparedWrite<T>>,
) -> Result<create_row_run::Told<PreparedWrite<T>, Tag, Tagged<T>, Anomaly>> {
    use create_row_run::{Act, Told};
    Ok(match act {
        Act::Create => {
            let mut prepared = register.prepare_create(key, value)?;
            match register.send(&mut prepared).await? {
                SendOutcome::Applied(tag) => Told::Created(tag),
                SendOutcome::NotApplied => Told::Occupied,
                SendOutcome::Unknown => Told::Unknown(prepared),
            }
        }
        Act::Read => read_created_row(register, key).await?,
        Act::Settle(prepared) => settle_created_row(register, &prepared).await,
    })
}

async fn read_created_row<T: Serialize + serde::de::DeserializeOwned>(
    register: &Register<T>, key: &RegisterKey,
) -> Result<create_row_run::Told<PreparedWrite<T>, Tag, Tagged<T>, Anomaly>> {
    match register.read(key).await? {
        Some(row) => Ok(create_row_run::Told::Found(row)),
        None => Ok(create_row_run::Told::Missing),
    }
}

async fn settle_created_row<T: Serialize + serde::de::DeserializeOwned>(
    register: &Register<T>, prepared: &PreparedWrite<T>,
) -> create_row_run::Told<PreparedWrite<T>, Tag, Tagged<T>, Anomaly> {
    use create_row_run::Told;
    match register.settle(prepared).await {
        Ok(WriteSettlement::Applied(current)) => Told::Created(current.tag),
        Ok(WriteSettlement::NotApplied(Some(Identified { value, tag, .. }))) => Told::Found(Tagged { value, tag }),
        Ok(WriteSettlement::NotApplied(None) | WriteSettlement::Pending(_) | WriteSettlement::Unknown(_))
        | Err(_) => Told::Unsettled,
    }
}

fn mismatched_row() -> Anomaly {
    Anomaly::from_code(rtdb_store::errors::STORE, "A row was answered for another act than the one asked")
}

/// Carries out one act of [`drop_row_run`] on the receipt that an order of `fingerprint` left unfinished.
async fn unfinished_receipt_act(
    receipts: &RemovableRegister<ReceiptRecord>, key: &RegisterKey, fingerprint: [u8; 32],
    act: drop_row_run::Act<Identified<ReceiptRecord>, PreparedDelete>,
) -> Result<drop_row_run::Told<Identified<ReceiptRecord>, PreparedDelete, Anomaly>> {
    use drop_row_run::{Act, Told};
    Ok(match act {
        Act::Read => match receipts.read_identified(key).await? {
            None => Told::Missing,
            Some(row) => Told::Row {
                over: receipt_write_step::unfinished_of(row.value.request_fingerprint == fingerprint, row.value.outcome.is_some()),
                row,
            },
        },
        // The order itself gives its receipt back, before anything refers to it.
        Act::Refers(row) => Told::Unreferred(row),
        Act::Stands(row) => Told::Stands(row),
        Act::Delete(row) => delete_row(receipts, &row).await?,
        // A delete that nobody can ask about can still land.
        Act::Settle(delete) => settle_unfinished_delete(receipts, &delete).await,
    })
}

async fn settle_unfinished_delete(
    receipts: &RemovableRegister<ReceiptRecord>, delete: &PreparedDelete,
) -> drop_row_run::Told<Identified<ReceiptRecord>, PreparedDelete, Anomaly> {
    match settle_row(receipts, delete).await {
        Ok(told) => told,
        Err(_error) => drop_row_run::Told::Pending,
    }
}

/// Deletes exactly the write that was read as `row`.
async fn delete_row<T: Serialize + serde::de::DeserializeOwned>(
    register: &RemovableRegister<T>, row: &Identified<T>,
) -> Result<drop_row_run::Told<Identified<T>, PreparedDelete, Anomaly>> {
    use drop_row_run::Told;
    let mut delete = register.prepare_delete(row)?;
    Ok(match register.send_delete(&mut delete).await? {
        DeleteSendOutcome::Deleted => Told::Deleted,
        DeleteSendOutcome::Absent => Told::Absent,
        DeleteSendOutcome::Conflict => Told::Replaced,
        DeleteSendOutcome::Unknown => Told::Unknown(delete),
    })
}

/// Reads what became of a delete without an answer.
async fn settle_row<T: Serialize + serde::de::DeserializeOwned>(
    register: &RemovableRegister<T>, delete: &PreparedDelete,
) -> Result<drop_row_run::Told<Identified<T>, PreparedDelete, Anomaly>> {
    use drop_row_run::Told;
    Ok(match register.settle_delete(delete).await? {
        DeleteSettlement::Absent => Told::Absent,
        DeleteSettlement::Superseded(_) => Told::Replaced,
        DeleteSettlement::Pending(_) => Told::Pending,
    })
}

fn dropped(end: drop_row_run::End<Anomaly>) -> Result<Dropped> {
    end.map_err(|unfinished| match unfinished {
        drop_row_run::Unfinished::Failed(error) => error,
        drop_row_run::Unfinished::Mismatch => mismatched_row(),
    })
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

    pub fn routes(&self) -> RemovableRegister<RouteSlot> { self.store.removable(removable_family!(ControlFamily::Route.declaration())) }
    fn route_journal(&self) -> Register<RouteJournalPage> { self.store.family(ControlFamily::RouteJournal.declaration()) }
    pub fn route_pool_closures(&self) -> Register<ClosedRoutePool> {
        self.store.family(ControlFamily::RoutePoolClosure.declaration())
    }
    pub fn route_journal_bounds(&self) -> Register<RouteJournalBounds> {
        self.store.family(ControlFamily::RouteJournalBounds.declaration())
    }
    pub fn names(&self) -> RemovableRegister<NameRecord> { self.store.removable(removable_family!(ControlFamily::Name.declaration())) }
    pub fn name_bindings(&self) -> RemovableRegister<NamedRecord> { self.store.removable(removable_family!(ControlFamily::NameBinding.declaration())) }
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
    pub fn members(&self) -> RemovableRegister<MemberRecord> { self.store.removable(removable_family!(ControlFamily::Member.declaration())) }
    pub fn membership_log(&self) -> Register<MembershipDelta> { self.store.family(ControlFamily::MembershipHistory(MembershipHistory::Delta).declaration()) }
    pub fn membership_views(&self) -> Register<MembershipViewBucket> { self.store.family(ControlFamily::MembershipHistory(MembershipHistory::Checkpoint).declaration()) }
    pub fn membership_summaries(&self) -> Register<MembershipSummaryRecord> { self.store.family(ControlFamily::MembershipSummary.declaration()) }
    pub fn receipts(&self) -> RemovableRegister<ReceiptRecord> { self.store.removable(removable_family!(ControlFamily::Receipt.declaration())) }
    pub fn receipt_watermarks(&self) -> Register<i64> { self.store.family(ControlFamily::ReceiptWatermark.declaration()) }
    fn pool_domains(&self) -> Register<PoolDomainRecord> { self.store.family(PoolDomainRecord::FAMILY) }
    pub fn census_fences(&self) -> RemovableRegister<CensusFenceRecord> { self.store.removable(removable_family!(ControlFamily::CensusFence.declaration())) }
    pub fn parked_seals(&self) -> RemovableRegister<ParkedSeal> { self.store.removable(removable_family!(ControlFamily::ParkedSeal.declaration())) }
    pub fn name_indexes(&self) -> RemovableRegister<()> { self.store.removable(removable_family!(ControlFamily::NameIndex.declaration())) }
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
        let observed = reg.observe(&key).await?;
        let held = observed.value().map(ParkedSeal::writer_epoch);
        let same = observed.value().is_some_and(|kept| kept == seal);
        match parking(held, same, seal.writer_epoch()) {
            Ruling::Keep => Ok(observed.into_held().map_or(CasOutcome::Conflict, |kept| CasOutcome::Applied(kept.tag))),
            Ruling::Refuse(NewerPark) => Ok(CasOutcome::Conflict),
            Ruling::Write(_) => reg.replace_observed(&observed, seal).await,
        }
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

    /// The lineage policy `db` was created with. A database without a birth record has no known lineage policy, never the mutable one.
    pub async fn lineage_policy(&self, cell: &Cell, db: Db) -> Result<LineagePolicy> {
        self.named(cell, db).await?.map(|named| named.value.lineage_policy)
            .ok_or_else(|| unrecorded_lineage_policy(db))
    }

    /// A pre-birth fence or an absent record supplies no exemption.
    pub async fn custody(&self, cell: &Cell, db: Db) -> Result<rtdb_history::disposal::Custody> {
        self.named(cell, db).await?.filter(|named| named.value.statement.is_some())
            .map(|named| named.value.custody).ok_or_else(|| unrecorded_lineage_policy(db))
    }

    /// What `db`'s signed birth binds ([`DatabaseBinding::terms`]) and its seed. A birth derived from `db` may repeat the terms.
    pub async fn birth_terms(&self, cell: &Cell, db: Db) -> Result<(AdmittedTerms, AudienceSeed)> {
        let binding = self.binding(cell, db).await?.ok_or_else(|| unrecorded_lineage_policy(db))?;
        Ok((binding.terms(db)?, binding.birth.seed(db)?))
    }

    /// Refuses [`crate::errors::IMMUTABLE_LINEAGE`] an act that would re-create `db`'s state from an earlier cut when its lineage is immutable.
    /// A database without a birth record refuses [`crate::errors::LINEAGE_POLICY_UNRECORDED`]: it may be immutable.
    pub async fn require_rebuildable(&self, cell: &Cell, db: Db) -> Result<Rebuildable> {
        let lineage_policy = self.named(cell, db).await?.map(|named| named.value.lineage_policy);
        rebuildable::rebuildable(db, lineage_policy).map_err(|refused| match refused {
            rebuildable::Refusal::Immutable => Anomaly::from_code(crate::errors::IMMUTABLE_LINEAGE,
                format!("{db} has an immutable lineage: it is never forked, restored, rewound or succeeded")),
            rebuildable::Refusal::Unrecorded => unrecorded_lineage_policy(db),
        })
    }

    /// The part of [`Self::require_rebuildable`] a request answers before its receipt is read. Disposal deletes a birth record,
    /// so an absent one leaves the request to its receipt, which may hold a settled answer, and then to the act.
    pub async fn refuse_immutable_rebuild(&self, cell: &Cell, db: Db) -> Result<()> {
        match self.require_rebuildable(cell, db).await {
            Err(error) if records_step::refuse_immutable_keeps_error(true, error.code == crate::errors::LINEAGE_POLICY_UNRECORDED) => Err(error),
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

    /// Records the birth of `db`, create-only, before anything of it is in storage. An id that an import from a lost region holds
    /// takes no other birth ([`claim_run`]). On [`CasOutcome::Conflict`] the caller reads whose record stands.
    pub async fn create_named(&self, cell: &Cell, db: Db, record: &NamedRecord) -> Result<CasOutcome> {
        use claim_run::{End, Unfinished};
        let port = |act| async move {
            Ok::<_, std::convert::Infallible>(self.claim_act(cell, db, record, act).await.unwrap_or_else(claim_run::Told::Failed))
        };
        let Ok(end) = rtdb_effects::plan::drive(claim_run::begin(), port).await;
        match end {
            Ok(End::Recorded(tag)) => Ok(CasOutcome::Applied(tag)),
            Ok(End::Stands) => Ok(CasOutcome::Conflict),
            Err(Unfinished::Held) => Err(held_by_import(db)),
            Err(Unfinished::Moved) => Err(Anomaly::from_code(crate::errors::CLAIMED_ID_TAKEN, format!(
                "The birth record of {db} was replaced or removed while the birth began; create under another id"
            ))),
            Err(Unfinished::Unsettled) => Err(Anomaly::from_code(
                crate::errors::LIFECYCLE_CONFLICT, format!("The claim of {db} did not settle"),
            )),
            Err(Unfinished::Failed(error)) => Err(error),
        }
    }

    async fn claim_act(
        &self, cell: &Cell, db: Db, record: &NamedRecord, act: claim_run::Act<Tag>,
    ) -> Result<claim_run::Told<Tag, Anomaly>> {
        use claim_run::{Act, Told};
        Ok(match act {
            Act::Look | Act::Route => Told::Held(self.import_holds(cell, db, record).await?),
            Act::Write => match self.write_named(cell, db, record).await? {
                CasOutcome::Applied(tag) => Told::Wrote(tag),
                CasOutcome::Conflict => Told::Stood,
            },
            Act::Record(tag) => {
                let stands = self.named(cell, db).await?.is_some_and(|stands| stands.tag == tag);
                Told::Kept { tag, stands }
            }
        })
    }

    /// Whether the route of `db` is reserved for an import and not for the birth of `record`.
    async fn import_holds(&self, cell: &Cell, db: Db, record: &NamedRecord) -> Result<bool> {
        let reserved = self.birth_reserved(cell, db).await?;
        let attaches = if reserved { self.attaches(db, record).await? } else { false };
        Ok(records_step::import_holds_birth(reserved, attaches))
    }

    /// Whether `record` is of a prepared fork that an attach claimed. The attach reserves the route as an import does, and it
    /// claims the fork first. It may do so while a preparation that wrote `record` still looks.
    pub(super) async fn attaches(&self, db: Db, record: &NamedRecord) -> Result<bool> {
        let Some(pool) = &record.fork_reservation_pool else { return Ok(false) };
        Ok(matches!(
            self.fork_disposition(pool, db).await?.map(|disposition| disposition.value),
            Some(ForkDisposition::Claimed { .. } | ForkDisposition::Attaching { .. } | ForkDisposition::Attached { .. } | ForkDisposition::Ended { .. })
        ))
    }

    /// Records the birth of an import, whose route is still reserved as `enrolled` or already published from it. The import has
    /// the id for good by now ([`claim_run`]), so the record of a birth that lost it goes.
    pub async fn create_imported(&self, cell: &Cell, db: Db, record: &NamedRecord, enrolled: &PoolReference) -> Result<CasOutcome> {
        const LOSERS: usize = 4;

        for _ in 0..LOSERS {
            if !self.import_enrolled(cell, db, enrolled).await? {
                return Err(Anomaly::from_code(crate::errors::LIFECYCLE_CONFLICT, format!("{db}'s import holds no reservation")));
            }
            if let CasOutcome::Applied(tag) = self.write_named(cell, db, record).await? { return Ok(CasOutcome::Applied(tag)); }
            let Some(stands) = self.named(cell, db).await? else { continue };
            let same = stands.value == *record;
            let birth_reserved = same || self.birth_reserved(cell, db).await?;
            if records_step::import_conflict_stops(same, birth_reserved) { return Ok(CasOutcome::Conflict); }
            let _deleted = self.name_bindings().delete_tagged(&stands.tag).await?;
        }
        Err(Anomaly::from_code(crate::errors::LIFECYCLE_CONFLICT, format!("Births keep taking the record of {db}'s import; retry")))
    }

    /// An id with a recorded end takes no second record: its birth would be refused, and until then the record would give the old
    /// database another audience and hide its recorded end.
    async fn write_named(&self, cell: &Cell, db: Db, record: &NamedRecord) -> Result<CasOutcome> {
        let key = self.named_key(cell, db)?;
        let record = prepare_named_record(db, record)?;
        // Disposal records the end before it deletes the birth record, so reading them in this order misses neither.
        let binding_absent = self.name_bindings().read(&key).await?.is_none();
        let has_ended = binding_absent && self.ended(cell, db).await?.is_some();
        let has_unborn = binding_absent && !has_ended && self.unborn_birth(cell, db).await?.is_some();
        if records_step::birth_blocked_by_recorded_end(binding_absent, has_ended, has_unborn) {
            return Err(Anomaly::from_code(crate::errors::PLANNED_ENDED, format!("{db} ended; no database is born under it again")));
        }
        self.name_bindings().create(&key, &record).await
    }

    /// Forgets the birth record of `db` that was read at `read`, and then its declared loss. `false`: another record stands
    /// there by now, and nothing was forgotten. Without a `read` no record is touched, also not one that was written since.
    pub async fn forget_named_at(&self, cell: &Cell, db: Db, read: Option<&Tag>) -> Result<bool> {
        if let Some(read) = read {
            let read = read.at(&self.named_key(cell, db)?)?;
            // The seed goes before the record that a repeat finds it by. A birth that reserved the id since has its own.
            self.forget_birth_seed(cell, db).await?;
            if self.name_bindings().delete_tagged(read).await? == rtdb_blob::DeleteOutcome::Conflict {
                return Ok(false);
            }
        }
        self.declared_losses().delete(&self.declared_loss_key(cell, db)?).await?;
        Ok(true)
    }

    /// Forgets whatever birth record `db` has.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub async fn forget_named(&self, cell: &Cell, db: Db) -> Result<()> {
        let read = self.named(cell, db).await?.map(|record| record.tag);
        self.forget_named_at(cell, db, read.as_ref()).await.map(drop)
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
        if !may_follow(observed.map(|observed| observed.value.state_in(pool)), record.state_in(pool)) {
            return Err(Anomaly::from_code(crate::errors::NAME_TRANSITION, format!("A name cannot go from {:?} to {record:?}", observed.map(|observed| &observed.value))));
        }
        let key = self.name_key(pool, name)?;
        self.names().cas(Expected::at(&key, observed.map(|observed| &observed.tag))?, record).await
    }

    pub async fn forget_name(&self, pool: &Pool, name: &str, observed: &Tagged<NameRecord>) -> Result<bool> {
        let key = self.name_key(pool, name)?;
        Ok(self.names().delete_tagged(observed.tag.at(&key)?).await?.is_absent())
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
    /// their media can witness an earlier one to the next writer, which reads the fence once, after the head names it. A restore
    /// time that is read from a parked head raises it as well.
    pub async fn advance_census_fence(&self, cell: &Cell, db: Db, at: i64) -> Result<i64> {
        let key = self.census_fence_key(cell, db)?;
        let raised = self.census_fences().exchange(&key, Attempts::UpTo(DEFAULT_CAS_BUDGET), |held| {
            raise_step::raising(held.map(|held| &held.as_of_micros), at).map(|as_of_micros| CensusFenceRecord { as_of_micros })
        }).await?;
        match raised.into_update(&key)? {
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

    pub fn membership_summary_key(pool: &Pool) -> Result<RegisterKey> {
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
        let key = Self::membership_summary_key(pool)?;
        match known {
            Some(tag) => self.membership_summaries().read_if_changed(tag.at(&key)?).await,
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
        let key = Self::membership_summary_key(pool)?;
        self.membership_summaries().cas(Expected::at(&key, observed)?, summary).await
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
        if records_step::membership_view_is_empty_checkpoint(version) {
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
        let delta = removable_family!(ControlFamily::MembershipHistory(MembershipHistory::Delta).declaration());
        let checkpoint = removable_family!(ControlFamily::MembershipHistory(MembershipHistory::Checkpoint).declaration());
        let mut retired: Vec<_> = self.store.list_all(log.as_str()).await?
            .into_iter()
            .filter(|key| version_of(key, 0).is_some_and(|version| version <= log_floor))
            .map(|key| delta.removable_key(&key))
            .collect();
        retired.extend(
            self.store.list_all(views.as_str()).await?
                .into_iter()
                .filter(|key| version_of(key, 1).is_some_and(|version| version < checkpoint_floor))
                .map(|key| checkpoint.removable_key(&key)),
        );
        stream::iter(retired)
            .map(|key| async move { self.store.delete(&key?).await })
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
        let pages = stream::unfold((first, rtdb_blob::ListingWalk::begin()), |(request, mut walk)| {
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
                        return Some((page, (None, walk)));
                    }
                };
                if probe && page.keys.len() > MEMBER_PAGE_LIMIT.get() {
                    page.keys.truncate(MEMBER_PAGE_LIMIT.get());
                    page.missing_names = true;
                }
                let (next, end) = match page.tail {
                    ChildTail::End => (None, Ok(true)),
                    _ if probe => (None, Ok(false)),
                    ChildTail::More(ChildCursor::Provider(token)) if walk.advance(Some(token.clone()), None).is_ok() => {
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
                Some((page, (next, walk)))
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
        Ok(if records_step::probe_coverage_is_complete(coverage.proves_absence()) {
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
            if records_step::writer_member_matches(member.writer_key() == Some(writer_key), member.expires_at_millis, now_millis()) {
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
                records_step::pool_key_is_data_member(
                    pool == rtdb_identity::CONTROL_POOL,
                    families.iter().any(|family| rest.starts_with(family.as_str())),
                ).then(|| Pool::new(pool))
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
            .exchange(&key, Attempts::UpTo(DEFAULT_CAS_BUDGET), |held| raise_step::raising(held, through_millis))
            .await?.into_update(&key)
    }

    /// Reads the storage domain bound to `pool`, if any.
    pub async fn log_pool(&self, pool: &Pool) -> Result<rtdb_domain::placement::PoolId> {
        crate::pool_name::data_pool(pool.as_str())?;
        let name = rtdb_domain::names::PoolName::try_from(pool.as_str().to_owned())?;
        let domain = self.pool_domain(pool).await?
            .and_then(|binding| rtdb_domain::names::DomainName::try_from(binding.domain.as_str().to_owned()).ok())
            .ok_or_else(|| Anomaly::from_code(crate::errors::POOL_DOMAIN, format!("{pool} has no valid storage domain binding")))?;
        Ok(rtdb_domain::placement::PoolId::new(domain, name))
    }

    /// Where `db` lies in `cell` while `pool` holds it.
    pub async fn placed(&self, cell: &Cell, pool: &Pool, db: Db) -> Result<rtdb_domain::placement::DbRef> {
        let cell = rtdb_domain::names::CellName::try_from(cell.as_str().to_owned())?;
        Ok(rtdb_domain::placement::Scope { cell, pool: self.log_pool(pool).await? }.db(db.0))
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
        let domain_eq = domain.is_some() && self.pool_domain(target).await? == domain;
        let class_eq = class.is_some() && self.pool_class(target).await? == class;
        Ok(records_step::same_shard_scope_matches(false, domain.is_some(), class.is_some(), domain_eq, class_eq))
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
        let unknown = |detail| Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, detail);
        match create_row(&self.receipts(), &reg_key, record).await {
            Ok(Created::Mine(tag)) => Ok(Ok(tag)),
            Ok(Created::Theirs(existing)) => Ok(Err(existing)),
            Err(create_row_run::Unfinished::Vanished) => Err(unknown("Receipt conflicted and then read as absent")),
            Err(create_row_run::Unfinished::Unsettled) => Err(unknown("Receipt create outcome is unsettled")),
            Err(create_row_run::Unfinished::Mismatch) => Err(mismatched_row()),
            Err(create_row_run::Unfinished::Failed(error)) => Err(error),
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
        self.write_receipt(pool, key, fingerprint, finishing, |receipt| receipt.outcome = Some(outcome.clone())).await
    }

    /// Records when the reservation of a fork ends, on its unfinished receipt. The first deadline stays.
    pub async fn reserve_fork_until(
        &self, pool: &Pool, key: &ReceiptKey, fingerprint: [u8; 32], expires_at: Millis,
    ) -> Result<UpdateOutcome<ReceiptRecord>> {
        self.write_receipt(pool, key, fingerprint, reserving, |receipt| receipt.fork_expires_at = Some(expires_at)).await
    }

    /// Marks that another attempt under `key` begins. The attempt that created the receipt reads the mark before it says that
    /// nothing was recorded. A receipt that is gone takes no mark, and its creator then finds it gone.
    pub async fn order_again(&self, pool: &Pool, key: &ReceiptKey, fingerprint: [u8; 32]) -> Result<UpdateOutcome<ReceiptRecord>> {
        self.write_receipt(pool, key, fingerprint, repeating, |receipt| receipt.ordered_again = true).await
    }

    /// Changes the receipt that stands under `key` where `step` lets the order of `fingerprint` write it. It creates none.
    async fn write_receipt(
        &self, pool: &Pool, key: &ReceiptKey, fingerprint: [u8; 32], step: impl Fn(Option<HeldReceipt>) -> Ruling<(), Anomaly>,
        change: impl Fn(&mut ReceiptRecord),
    ) -> Result<UpdateOutcome<ReceiptRecord>> {
        let reg_key = self.receipt_key(pool, key)?;
        self.receipts().exchange(&reg_key, Attempts::UpTo(DEFAULT_CAS_BUDGET), |held| {
            let ruling = step(held.map(|receipt| HeldReceipt {
                same_request: receipt.request_fingerprint == fingerprint, finished: receipt.outcome.is_some(),
                reserved: receipt.fork_expires_at.is_some(), ordered_again: receipt.ordered_again,
            }));
            match (ruling, held) {
                (Ruling::Write(()), Some(receipt)) => {
                    let mut next = receipt.clone();
                    change(&mut next);
                    Ruling::Write(next)
                }
                (Ruling::Write(()) | Ruling::Keep, _) => Ruling::Keep,
                (Ruling::Refuse(refusal), _) => Ruling::Refuse(refusal),
            }
        }).await?.into_update(&reg_key)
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
        let receipt_key = &self.receipt_key(pool, key)?;
        let receipts = &self.receipts();
        let port = |act| async move {
            Ok::<_, std::convert::Infallible>(
                unfinished_receipt_act(receipts, receipt_key, fingerprint, act).await.unwrap_or_else(drop_row_run::Told::Failed),
            )
        };
        let Ok(end) = rtdb_effects::plan::drive(drop_row_run::begin(), port).await;
        match dropped(end)? {
            Dropped::Unsettled => Err(Anomaly::from_code(
                rtdb_store::errors::OUTCOME_UNKNOWN, "Unfinished receipt delete outcome is unsettled",
            )),
            Dropped::Deleted | Dropped::Gone | Dropped::Kept | Dropped::Fenced | Dropped::Replaced | Dropped::Unreadable => Ok(()),
        }
    }
}

fn prepare_named_record(db: Db, record: &NamedRecord) -> Result<NamedRecord> {
    if let Some(name) = &record.name {
        rtdb_store::register::check_component(name)?;
    }
    let mut record = record.clone();
    if records_step::needs_default_feed_key(record.feed_key.len()) {
        record.feed_key = db.0.as_bytes().to_vec();
    }
    // A record that reserves an id comes before every other thing of the birth, and draws the seed.
    if records_step::needs_drawn_seed(record.statement.is_some(), record.audience_seed.is_some()) {
        record.audience_seed = Some(drawn_seed());
    }
    if !records_step::feed_key_within_limit(record.feed_key.len(), rtdb_log::feed_key::MAX_FEED_KEY) {
        return Err(Anomaly::from_code(crate::errors::FEED_KEY, "The feed key is too long"));
    }
    Ok(record)
}

#[async_trait::async_trait]
impl rtdb_writer::CensusFenceReader for ControlRecords {
    async fn read(&self, cell: &Cell, db: Db) -> Result<Option<i64>> {
        self.read_census_fence(cell, db).await
    }
}

#[cfg(test)]
mod tests;
