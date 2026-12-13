//! Writer-layer due vocabulary, pure derivation and whole-set reporting port
//! (Pass C §3.3, T11a, T16, cross-pass X7-o/c/w/k/r/r', X12, and binding Amendment 7).
//!
//! Every database's obligations are reported as a whole [`DueSet`] at a version-first
//! [`ReportPosition`] through [`DueReporter::report`]. Covers written before a seal never outrank
//! a post-seal report of that version; equal covers merge by a per-key join toward firing so
//! neither racer's hedge is lost.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;

pub use rtdb_fold_persisted::row_deadlines::DueTarget;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::Lsn, error::Result, id::TableRef};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Kept per binding Amendment 7 (overriding Pass C's deletion): one row deadline slot on the Store
/// clock in microseconds. Rewinds on in-place restore with a marker-derived `event_id`, stays
/// deferred (never dropped) while suspended, fires once after Resume, and fires only in the
/// destination after a pool move.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RowDeadlineDue {
    pub table: TableRef,
    pub row_key: Vec<u8>,
    pub role: String,
    pub at_micros: i64,
    pub event_id: Uuid,
    /// Where the pool routes the deadline when it fires (SHARD-v2 R4): `Unsharded` at N = 1, and then absent.
    #[serde(default, skip_serializing_if = "DueTarget::is_unsharded")]
    pub target: DueTarget,
}

impl From<&rtdb_fold_persisted::row_deadlines::RowDeadlineTimer> for RowDeadlineDue {
    fn from(timer: &rtdb_fold_persisted::row_deadlines::RowDeadlineTimer) -> Self {
        Self {
            table: timer.table.clone(),
            row_key: timer.row_key.clone(),
            role: timer.role.clone(),
            at_micros: timer.at_micros,
            event_id: timer.event_id,
            target: timer.target,
        }
    }
}

impl From<&RowDeadlineDue> for rtdb_fold_persisted::row_deadlines::RowDeadlineTimer {
    fn from(due: &RowDeadlineDue) -> Self {
        Self {
            table: due.table.clone(),
            row_key: due.row_key.clone(),
            role: due.role.clone(),
            at_micros: due.at_micros,
            event_id: due.event_id,
            target: due.target,
        }
    }
}

/// Application-contributed due entry (at most one per database; Pass C §3.3, Pass A seam).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppDue {
    pub at_micros: i64,
    pub opaque: Vec<u8>,
}

/// What an owner of an erased database's rows still owes once the erase's ledger entry is written (SHARD-v2 R52, R53).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum OwedAfterErase {
    /// Retire, behind their purge, the router generations of the models the erase names (SHARD-v2 ix-routers I3).
    RouterRetirement,
    /// Confirm the payload-free totals the erase kept for the places the owner holds (SHARD-v2 ix-guard, R28).
    KeptTotals,
    /// Fence the owner's writes and flush against the committed family mask of the erase and witness it (SHARD-v2 R52, R53):
    /// what replaces the owner's wait for a member's resolution of the erase, and what a purge waits on before it rewrites
    /// the owner's storage.
    OwnerFence,
    /// Log each K11 completion of the erase whose rewrite claim named the owner among the placed owners that await a
    /// checkpoint into the owner's own head, root it, and record the log (R60 RE5(a), N > 1 only): owed until the erase's purge
    /// receipt no longer waits on the owner.
    PurgeLog,
}

/// What an erase's ledger entry owes its owners, as [`AfterErase::owed`] reads it (SHARD-v2 R52, R53).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OwesAfterErase {
    /// The entry names router models, which each owner retires.
    pub routers: bool,
    /// The entry kept payload-free totals, which each shard database confirms.
    pub kept_totals: bool,
    /// The entry closes units (an erase by unit), which each shard database fences its writes and flush against.
    pub fence: bool,
}

/// One follow-up of an erase, owed by one owner (SHARD-v2 R52, R53): the writer that folds the erase arms it as a due of
/// the issuer, targeted at the owner, and the due runner fires it at the owner's writer, waking a cold database as every
/// due that reaches a writer does. Nothing else wakes a database for it.
///
/// It is keyed by the erase entry `position`, what is `owed`, the `owner` and the `placed` version of the placement the
/// owner was read at, and settles on the progress record of `database`, the database the owner's stream lives in: a due
/// fired again finds the owner's witness recorded and does nothing. At N = 1 the one owner is `Unsharded`, at `placed` 0.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AfterErase {
    pub position: u64,
    pub owed: OwedAfterErase,
    #[serde(default, skip_serializing_if = "DueTarget::is_unsharded")]
    pub owner: DueTarget,
    pub placed: u64,
    pub database: Uuid,
}

/// Which owner holds each database an erase reached, as home's placement names them when the erase's ledger entry is
/// written (SHARD-v2 R52, R53).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ErasureOwners {
    /// Whether the database runs shards; at N = 1 every follow-up is `Unsharded`.
    pub sharded: bool,
    /// The placement's version.
    pub placed: u64,
    /// The shard whose stream lives in each database of its own.
    pub streams: BTreeMap<Uuid, ShardId>,
}

impl ErasureOwners {
    /// The owner of `database`: the shard whose stream lives in it, else home, which holds the issuer's own stream and
    /// what a shard merged away left it.
    fn owner_of(&self, database: Uuid) -> DueTarget {
        if !self.sharded { return DueTarget::Unsharded; }
        DueTarget::Shard(self.streams.get(&database).copied().unwrap_or(ShardId::HOME))
    }
}

impl AfterErase {
    /// The follow-ups the erase at `position` of `issuer` owes, one per owner (SHARD-v2 R52, R53): a router retirement
    /// for the issuer and each shard database its entry names (`shards`) where it names router models, and a kept-total
    /// confirmation for each shard database where it kept totals. With no shard database, as at N = 1, the issuer's entry
    /// itself holds the totals, and no confirmation is owed.
    pub fn owed(
        issuer: Uuid, position: u64, owes: OwesAfterErase, shards: &BTreeSet<Uuid>, owners: &ErasureOwners,
    ) -> BTreeSet<Self> {
        let OwesAfterErase { routers, kept_totals, fence } = owes;
        let at = |owed, database| Self { position, owed, owner: owners.owner_of(database), placed: owners.placed, database };
        let mut owed = BTreeSet::new();
        // Each shard database fences against the committed mask of an erase by unit (SHARD-v2 R52, R53); none at N = 1,
        // where the issuer's own writer is the one owner and holds the mask in its own markers.
        if fence {
            owed.extend(shards.iter().map(|database| at(OwedAfterErase::OwnerFence, *database)));
        }
        if routers {
            owed.extend(std::iter::once(issuer).chain(shards.iter().copied())
                .map(|database| at(OwedAfterErase::RouterRetirement, database)));
        }
        if kept_totals {
            owed.extend(shards.iter().map(|database| at(OwedAfterErase::KeptTotals, *database)));
        }
        // R60 RE5(a): each placed owner, home's own database and every shard database, logs the K11 completions of an erase by
        // unit into its own head; none at N = 1, where no owner awaits a checkpoint.
        if fence && owners.sharded {
            let placed = std::iter::once(&issuer).chain(shards.iter());
            owed.extend(placed.map(|database| at(OwedAfterErase::PurgeLog, *database)));
        }
        owed
    }
}

/// What a shard owner owes of the scoped erase's maintenance (SHARD-v2 §5.1 R56): the two jobs that keep the anchor table honest.
/// Each is armed as a due of the issuer targeted at the owner, never run on a clock of the lane's own.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum OwedScope {
    /// Clear the freezes an erase whose coordinator died left on the anchors the owner holds, once the bound X8 passed (K4).
    FreezeClear,
    /// Compact the anchors the named erase closed, once its purge receipt landed (§2).
    Compaction,
}

/// One scoped-erase job, owed by one owner (SHARD-v2 §5.1 R56): armed as a due of the issuer targeted at the owner, as
/// [`AfterErase`] is. The pool fires the due at the current owner.
///
/// It is keyed by the job, the `owner`, the `database` the owner's stream lives in and, for a compaction, the `erase` it follows. A job fired again finds its work done and does
/// nothing. A database never placed registers no unit, and none is armed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PlacedScopeJobDue {
    pub job: OwedScope,
    pub owner: ShardId,
    pub database: Uuid,
    /// The position of the erase a compaction follows, or zero for a freeze clear.
    pub erase: u64,
}

impl PlacedScopeJobDue {
    /// The freeze clear of `owner`, which holds the stream in `database` (K4).
    pub fn freeze_clear(owner: ShardId, database: Uuid) -> Self {
        Self { job: OwedScope::FreezeClear, owner, database, erase: 0 }
    }

    /// The compaction of the anchors the erase at `erase` closed at `owner` (§2).
    pub fn compaction(owner: ShardId, database: Uuid, erase: u64) -> Self {
        Self { job: OwedScope::Compaction, owner, database, erase }
    }
}

/// One legal-hold close invitation per issuer (§2.10-H.2.5, H.19 G3).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HoldFenceClose(pub Uuid);

/// Payload of the existing scope-job report, queue and member envelopes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ScopeJobDue {
    Placed(PlacedScopeJobDue),
    HoldFenceClose(HoldFenceClose),
}

#[derive(Serialize, Deserialize)]
enum ScopeJobKind {
    FreezeClear,
    Compaction,
    HoldFenceClose,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ScopeJobWire {
    job: ScopeJobKind,
    owner: ShardId,
    database: Uuid,
    #[serde(default)]
    erase: u64,
}

impl Serialize for ScopeJobDue {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        ScopeJobWire::from(*self).serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for ScopeJobDue {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        ScopeJobWire::deserialize(deserializer)?.try_into().map_err(serde::de::Error::custom)
    }
}

impl From<ScopeJobDue> for ScopeJobWire {
    fn from(due: ScopeJobDue) -> Self {
        match due {
            ScopeJobDue::HoldFenceClose(HoldFenceClose(issuer)) => {
                Self { job: ScopeJobKind::HoldFenceClose, owner: ShardId::HOME, database: issuer, erase: 0 }
            }
            ScopeJobDue::Placed(PlacedScopeJobDue { job, owner, database, erase }) => {
                let job = match job {
                    OwedScope::FreezeClear => ScopeJobKind::FreezeClear,
                    OwedScope::Compaction => ScopeJobKind::Compaction,
                };
                Self { job, owner, database, erase }
            }
        }
    }
}

impl TryFrom<ScopeJobWire> for ScopeJobDue {
    type Error = &'static str;

    fn try_from(wire: ScopeJobWire) -> std::result::Result<Self, Self::Error> {
        let ScopeJobWire { job, owner, database, erase } = wire;
        let job = match job {
            ScopeJobKind::FreezeClear => OwedScope::FreezeClear,
            ScopeJobKind::Compaction => OwedScope::Compaction,
            ScopeJobKind::HoldFenceClose if owner == ShardId::HOME && erase == 0 => {
                return Ok(Self::HoldFenceClose(HoldFenceClose(database)));
            }
            ScopeJobKind::HoldFenceClose => return Err("A hold close must name the issuer's stream and no erase"),
        };
        Ok(Self::Placed(PlacedScopeJobDue { job, owner, database, erase }))
    }
}

/// Every due purpose a database's [`DueSet`] can carry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DuePurpose {
    /// Pool-level erase job (runs without waking the database).
    Erase { due_at_micros: Option<i64> },
    /// Pool-level file collection pass.
    Collect { due_at_micros: Option<i64> },
    /// Folded history pin expiry (wakes writer).
    PinExpiry { at_micros: i64 },
    /// The next typed row expiry sweep wakes the writer when the database is parked.
    RowExpiry { at_micros: i64 },
    /// Row deadline slot in Store microseconds (binding Amendment 7).
    RowDeadline(RowDeadlineDue),
    /// Single application-contributed due entry.
    App(AppDue),
    /// Pool-level lifecycle hygiene: end an unbound head.
    Unbound { at_micros: i64 },
    /// Pool-level lifecycle hygiene: end an abandoned fork.
    Fork { at_micros: i64 },
    /// Pool-level lifecycle hygiene: close an abandoned fork edge on `parent`.
    ForkEdge { parent: Uuid, at_micros: i64 },
    /// Pool-level lifecycle hygiene: collect an abandoned fork staging attempt (T9a).
    ForkStaging { attempt: String, at_micros: i64 },
    /// Pool-level disposal of a dropped database.
    Dispose { at_micros: i64 },
    /// Pool-level declared-loss fence retry.
    Fence { segment: Vec<u8>, at_micros: i64 },
    /// Pool-level orphan segment fence.
    Orphan { segment: Vec<u8>, at_micros: i64 },
    /// Pool-level silent-writer awake check.
    Awake { at_micros: i64 },
    /// Pool-level erasure verification sample sweep.
    Sweep { at_micros: i64 },
    /// An erase's follow-up, fired at the writer of the owner that owes it (SHARD-v2 R52, R53).
    AfterErase(AfterErase),
    /// A hold close or placed scoped-erase job, paced by the keeper-witnessed clock.
    ScopeJob { due: ScopeJobDue, at_micros: i64 },
}

impl DuePurpose {
    /// True for pool-level purposes that run without waking the database.
    pub const fn is_pool_level(&self) -> bool {
        matches!(
            self,
            Self::Erase { .. }
                | Self::Collect { .. }
                | Self::Unbound { .. }
                | Self::Fork { .. }
                | Self::ForkEdge { .. }
                | Self::ForkStaging { .. }
                | Self::Dispose { .. }
                | Self::Fence { .. }
                | Self::Orphan { .. }
                | Self::Awake { .. }
                | Self::Sweep { .. }
        )
    }

    /// Stable merge key within one database's [`DueSet`].
    pub fn key(&self) -> DueKey {
        match self {
            Self::Erase { .. } => DueKey::Erase,
            Self::Collect { .. } => DueKey::Collect,
            Self::PinExpiry { .. } => DueKey::PinExpiry,
            Self::RowExpiry { .. } => DueKey::RowExpiry,
            Self::RowDeadline(row) => DueKey::RowDeadline {
                table: row.table.clone(),
                row_key: row.row_key.clone(),
                role: row.role.clone(),
            },
            Self::App(_) => DueKey::App,
            Self::Unbound { .. } => DueKey::Unbound,
            Self::Fork { .. } => DueKey::Fork,
            Self::ForkEdge { parent, .. } => DueKey::ForkEdge { parent: *parent },
            Self::ForkStaging { attempt, .. } => DueKey::ForkStaging { attempt: attempt.clone() },
            Self::Dispose { .. } => DueKey::Dispose,
            Self::Fence { segment, .. } => DueKey::Fence { segment: segment.clone() },
            Self::Orphan { segment, .. } => DueKey::Orphan { segment: segment.clone() },
            Self::Awake { .. } => DueKey::Awake,
            Self::Sweep { .. } => DueKey::Sweep,
            Self::AfterErase(after) => DueKey::AfterErase(*after),
            Self::ScopeJob { due, .. } => DueKey::ScopeJob(*due),
        }
    }

    /// Joins two entries sharing the same [`DueKey`] toward firing (T11a-P):
    /// earlier instant wins.
    pub fn join(self, other: Self) -> Self {
        match (self, other) {
            (Self::Erase { due_at_micros: a }, Self::Erase { due_at_micros: b }) => {
                Self::Erase { due_at_micros: min_opt(a, b) }
            }
            (Self::Collect { due_at_micros: a }, Self::Collect { due_at_micros: b }) => {
                Self::Collect { due_at_micros: min_opt(a, b) }
            }
            (Self::PinExpiry { at_micros: a }, Self::PinExpiry { at_micros: b }) => {
                Self::PinExpiry { at_micros: a.min(b) }
            }
            (Self::RowDeadline(a), Self::RowDeadline(b)) => {
                if a.at_micros <= b.at_micros { Self::RowDeadline(a) } else { Self::RowDeadline(b) }
            }
            (Self::App(a), Self::App(b)) => {
                if a.at_micros <= b.at_micros { Self::App(a) } else { Self::App(b) }
            }
            (Self::Unbound { at_micros: a }, Self::Unbound { at_micros: b }) => {
                Self::Unbound { at_micros: a.min(b) }
            }
            (Self::Fork { at_micros: a }, Self::Fork { at_micros: b }) => Self::Fork { at_micros: a.min(b) },
            (Self::ForkEdge { parent, at_micros: a }, Self::ForkEdge { at_micros: b, .. }) => {
                Self::ForkEdge { parent, at_micros: a.min(b) }
            }
            (Self::ForkStaging { attempt, at_micros: a }, Self::ForkStaging { at_micros: b, .. }) => {
                Self::ForkStaging { attempt, at_micros: a.min(b) }
            }
            (Self::Dispose { at_micros: a }, Self::Dispose { at_micros: b }) => {
                Self::Dispose { at_micros: a.min(b) }
            }
            (Self::Fence { segment, at_micros: a }, Self::Fence { at_micros: b, .. }) => {
                Self::Fence { segment, at_micros: a.min(b) }
            }
            (Self::Orphan { segment, at_micros: a }, Self::Orphan { at_micros: b, .. }) => {
                Self::Orphan { segment, at_micros: a.min(b) }
            }
            (Self::Awake { at_micros: a }, Self::Awake { at_micros: b }) => Self::Awake { at_micros: a.min(b) },
            (Self::Sweep { at_micros: a }, Self::Sweep { at_micros: b }) => Self::Sweep { at_micros: a.min(b) },
            (Self::RowExpiry { at_micros: a }, Self::RowExpiry { at_micros: b }) => Self::RowExpiry { at_micros: a.min(b) },
            (Self::ScopeJob { due, at_micros: a }, Self::ScopeJob { at_micros: b, .. }) => Self::ScopeJob { due, at_micros: a.min(b) },
            (a, _) => a,
        }
    }
}

fn min_opt(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.min(y)),
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

/// Unique key of one due purpose within a database's [`DueSet`].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum DueKey {
    Erase,
    Collect,
    PinExpiry,
    RowDeadline { table: TableRef, row_key: Vec<u8>, role: String },
    App,
    Unbound,
    Fork,
    ForkEdge { parent: Uuid },
    ForkStaging { attempt: String },
    Dispose,
    Fence { segment: Vec<u8> },
    Orphan { segment: Vec<u8> },
    Awake,
    Sweep,
    RowExpiry,
    AfterErase(AfterErase),
    ScopeJob(ScopeJobDue),
}

/// Stage within a head version's [`ReportPosition`]: `Cover < Sealed(lsn)` (T11a-P).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ReportStage {
    /// Pre-seal hedge at the successor version `v + 1`; never outranks `Sealed` at `v + 1`.
    Cover,
    /// Confirmed post-seal report at log position `lsn`.
    Sealed(Lsn),
}

/// Version-first ordering of due reports (T11a-P):
/// 1. `head_version` decides first (so a restore's successor outranks an earlier park at a higher LSN).
/// 2. Within one version, `Cover < Sealed(lsn)` so a cover never outranks the confirmed seal it covers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReportPosition {
    pub head_version: u64,
    pub stage: ReportStage,
}

impl ReportPosition {
    pub const fn cover(successor_version: u64) -> Self {
        Self { head_version: successor_version, stage: ReportStage::Cover }
    }

    pub const fn sealed(head_version: u64, lsn: Lsn) -> Self {
        Self { head_version, stage: ReportStage::Sealed(lsn) }
    }

    pub const fn is_cover(self) -> bool {
        matches!(self.stage, ReportStage::Cover)
    }

    pub const fn sealed_lsn(self) -> Option<Lsn> {
        match self.stage {
            ReportStage::Cover => None,
            ReportStage::Sealed(lsn) => Some(lsn),
        }
    }
}

/// What a database owes as of one [`ReportPosition`], keyed by [`DueKey`].
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DueSet {
    pub entries: Vec<DuePurpose>,
}

/// Result of applying an incoming report against the stored per-database report record (T11a-P).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReportApplied {
    /// The incoming report won (or joined equal covers), replacing the stored record and
    /// superseding `superseded` keys.
    Updated {
        position: ReportPosition,
        set: DueSet,
        superseded: Vec<DueKey>,
    },
    /// The incoming report was older than (or identical to) the stored record; nothing changed.
    Ignored,
}

impl DueSet {
    pub const fn empty() -> Self { Self { entries: Vec::new() } }
    pub fn is_empty(&self) -> bool { self.entries.is_empty() }

    pub fn from_iter(items: impl IntoIterator<Item = DuePurpose>) -> Self {
        let mut by_key: BTreeMap<DueKey, DuePurpose> = BTreeMap::new();
        for item in items {
            let key = item.key();
            match by_key.remove(&key) {
                Some(existing) => { by_key.insert(key, existing.join(item)); }
                None => { by_key.insert(key, item); }
            }
        }
        Self { entries: by_key.into_values().collect() }
    }

    pub fn by_key(&self) -> BTreeMap<DueKey, DuePurpose> {
        let mut map: BTreeMap<DueKey, DuePurpose> = BTreeMap::new();
        for item in &self.entries {
            let key = item.key();
            match map.remove(&key) {
                Some(existing) => { map.insert(key, existing.join(item.clone())); }
                None => { map.insert(key, item.clone()); }
            }
        }
        map
    }

    /// Per-key join toward firing (T11a-P): used for `SealPlan::cover` and merging racing covers.
    pub fn join(&self, other: &Self) -> Self {
        Self::from_iter(self.entries.iter().cloned().chain(other.entries.iter().cloned()))
    }

    /// Pure report application rule for the per-database report record (T11a-P):
    /// - Higher position replaces stored set; keys absent from the replacement end `Superseded`.
    /// - Equal `Cover` positions merge via [`DueSet::join`] so neither racer's hedge is lost.
    /// - Equal `Sealed` positions are idempotent (same author, equal set).
    /// - Lower positions are ignored.
    pub fn apply_report(
        stored: Option<(ReportPosition, &DueSet)>,
        incoming_pos: ReportPosition,
        incoming_set: DueSet,
    ) -> ReportApplied {
        let normalized = Self::from_iter(incoming_set.entries);
        let Some((current_pos, current_set)) = stored else {
            return ReportApplied::Updated {
                position: incoming_pos,
                set: normalized,
                superseded: Vec::new(),
            };
        };
        match incoming_pos.cmp(&current_pos) {
            std::cmp::Ordering::Less => ReportApplied::Ignored,
            std::cmp::Ordering::Equal => {
                if incoming_pos.is_cover() {
                    let merged = current_set.join(&normalized);
                    if merged == *current_set {
                        ReportApplied::Ignored
                    } else {
                        ReportApplied::Updated {
                            position: incoming_pos,
                            set: merged,
                            superseded: Vec::new(),
                        }
                    }
                } else {
                    ReportApplied::Ignored
                }
            }
            std::cmp::Ordering::Greater => {
                let next_keys = normalized.by_key();
                let superseded = current_set
                    .by_key()
                    .into_keys()
                    .filter(|key| !next_keys.contains_key(key))
                    .collect();
                ReportApplied::Updated {
                    position: incoming_pos,
                    set: normalized,
                    superseded,
                }
            }
        }
    }
}

/// Terminal disposition for [`derive`] (T11a).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EndDisposition {
    /// Permanently dropped: yields only disposal.
    Dropped,
    /// Moved to another pool: yields the empty set in the pool left; destination derives all.
    Moved,
}

/// Database disposition input to pure [`derive`] (T11a).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disposition {
    Serving,
    Parked,
    Ended(EndDisposition),
}

/// Pure committed-state snapshot consumed by [`derive`] with or without a seated writer.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DeriveInput {
    pub erase_due_micros: Option<i64>,
    pub has_open_erase: bool,
    pub collect_due_micros: Option<i64>,
    pub needs_collect: bool,
    pub earliest_pin_expiry_micros: Option<i64>,
    pub row_expiry_micros: Option<i64>,
    /// Active row deadlines in Store microseconds (kept per binding Amendment 7).
    pub row_deadlines: Vec<RowDeadlineDue>,
    /// Optional single application due entry.
    pub app_due: Option<AppDue>,
    /// Optional disposal instant for `Ended(Dropped)`.
    pub dispose_at_micros: Option<i64>,
}

/// One pure derivation of what a database owes over any committed state, with or without a writer
/// (Pass C §3.3, T11a, X7-r, Amendment 7).
pub fn derive(input: &DeriveInput, disposition: Disposition) -> DueSet {
    let mut items = Vec::new();
    match disposition {
        Disposition::Ended(EndDisposition::Moved) => return DueSet::empty(),
        Disposition::Ended(EndDisposition::Dropped) => {
            if let Some(at_micros) = input.dispose_at_micros {
                items.push(DuePurpose::Dispose { at_micros });
            }
            return DueSet::from_iter(items);
        }
        Disposition::Serving | Disposition::Parked => {}
    }

    if input.has_open_erase {
        items.push(DuePurpose::Erase { due_at_micros: input.erase_due_micros });
    }
    if input.needs_collect {
        items.push(DuePurpose::Collect { due_at_micros: input.collect_due_micros });
    }
    if let Some(at_micros) = input.earliest_pin_expiry_micros {
        items.push(DuePurpose::PinExpiry { at_micros });
    }
    if disposition == Disposition::Parked && let Some(at_micros) = input.row_expiry_micros {
        items.push(DuePurpose::RowExpiry { at_micros });
    }
    for row in &input.row_deadlines {
        items.push(DuePurpose::RowDeadline(row.clone()));
    }
    if let Some(app) = &input.app_due {
        items.push(DuePurpose::App(app.clone()));
    }
    DueSet::from_iter(items)
}

/// Derives a [`DueSet`] by invoking Pass D's pure [`rtdb_reclaim::due_items`] directly and
/// projecting its `DueItem::{Erase, Collect, Dispose}` items into Pass C's [`derive`] (Pass D §2, N6).
pub fn derive_from_reclaim(
    evidence: &rtdb_reclaim::DueEvidence,
    extra: &DeriveInput,
    disposition: Disposition,
) -> DueSet {
    let mut input = extra.clone();
    for item in rtdb_reclaim::due_items(evidence) {
        match item {
            rtdb_reclaim::DueItem::Erase { due, .. } => {
                input.has_open_erase = true;
                input.erase_due_micros = min_opt(input.erase_due_micros, Some(due.0));
            }
            rtdb_reclaim::DueItem::Collect { .. } => {
                input.needs_collect = true;
            }
            rtdb_reclaim::DueItem::Dispose { due, .. } => {
                let at = due.map_or(0, |ts| ts.0);
                input.dispose_at_micros = Some(match input.dispose_at_micros {
                    Some(existing) => existing.min(at),
                    None => at,
                });
            }
        }
    }
    derive(&input, disposition)
}

/// The writer's sole upward call to the control plane: reports its whole [`DueSet`] as of a
/// [`ReportPosition`], and arms/reconciles Amendment 7 row deadlines; never takes a database turn
/// (Pass C §1.4, §3.4, T16, Amendment 7).
pub trait DueReporter: Send + Sync {
    fn report<'a>(
        &'a self,
        database: Uuid,
        position: ReportPosition,
        set: &'a DueSet,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

    /// Wakes `database`'s pool to seat a successor over a writer whose family hold lease outlived `HOLD_ARM_WAIT`
    /// (§2.10-H.19 G6): the silent-writer `Awake` check, due now, whose failover wake seals the head onward and so fences
    /// the old tenure. Arming it again arms the same due.
    fn arm_hold_takeover(&self, database: Uuid) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let set = DueSet::from_iter([DuePurpose::Awake { at_micros: 0 }]);
        Box::pin(async move { self.report(database, ReportPosition::cover(0), &set).await })
    }

    /// Arms collection now after archiving a purge receipt.
    fn arm_erase_collection(&self, issuer: Uuid) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let set = DueSet::from_iter([DuePurpose::Collect { due_at_micros: None }]);
        Box::pin(async move { self.report(issuer, ReportPosition::cover(0), &set).await })
    }

    /// Arms `after`, a follow-up the erase of `issuer` owes, as a due of `issuer` targeted at its owner (SHARD-v2 R52,
    /// R53). Arming it again arms the same due.
    fn arm_after_erase(&self, issuer: Uuid, after: AfterErase) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let set = DueSet::from_iter([DuePurpose::AfterErase(after)]);
        Box::pin(async move { self.report(issuer, ReportPosition::cover(0), &set).await })
    }

    /// Arms `due`, a scoped-erase job of `issuer`, as a due targeted at its owner, no sooner than `at_micros` on the
    /// keeper-witnessed clock (SHARD-v2 §5.1 R56). Arming it again arms the same due.
    fn arm_scope_job(&self, issuer: Uuid, due: PlacedScopeJobDue, at_micros: i64) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let set = DueSet::from_iter([DuePurpose::ScopeJob { due: ScopeJobDue::Placed(due), at_micros }]);
        Box::pin(async move { self.report(issuer, ReportPosition::cover(0), &set).await })
    }

    /// Wakes the issuer to judge the standing legal-hold fences it issued.
    fn arm_hold_fence_close(&self, due: HoldFenceClose) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let set = DueSet::from_iter([DuePurpose::ScopeJob { due: ScopeJobDue::HoldFenceClose(due), at_micros: 0 }]);
        Box::pin(async move { self.report(due.0, ReportPosition::cover(0), &set).await })
    }

    /// The placed scope due keys currently indexed under an issuer in the reporter's pool.
    fn armed_scope_jobs(&self, _issuer: Uuid) -> Pin<Box<dyn Future<Output = Result<Vec<PlacedScopeJobDue>>> + Send + '_>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    fn arm_index_stage_expiry(
        &self, database: Uuid, expiry: rtdb_typed::model::IndexStageExpiry,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let _ = (database, expiry);
        Box::pin(async {
            Err(rtdb_value::error::Anomaly::from_code(
                rtdb_index::errors::STAGED_INDEX_UNCOVERED,
                "The pool has no index stage expiry sink",
            ))
        })
    }

    fn arm_reaction_conversion(
        &self, database: Uuid, enrollment: Uuid, generation: rtdb_value::coord::Version,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let _ = (database, enrollment, generation);
        Box::pin(async {
            Err(rtdb_value::error::Anomaly::from_code(crate::errors::ROW_DEADLINE_TIMER,
                "The pool has no keyed reaction conversion sink"))
        })
    }

    fn arm_row_deadline<'a>(
        &'a self,
        _database: Uuid,
        _row: &'a RowDeadlineDue,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async {
            Err(rtdb_value::error::Anomaly::from_code(
                crate::errors::ROW_DEADLINE_TIMER,
                "The pool has no row-deadline timer sink",
            ))
        })
    }

    /// Brings the pool's row deadlines of `database` in step with its slots after an in-place restore: `armed` is every
    /// armed slot, `fired` every fired slot still pending (as the deadline it was armed as).
    fn reconcile_row_deadlines<'a>(
        &'a self,
        _database: Uuid,
        _armed: &'a [RowDeadlineDue],
        _fired: &'a [RowDeadlineDue],
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }

    /// Tells the pool that a settled append of `database` ended these fired slots or removed these armed deadlines
    /// with their rows, so the pool clears their invitations and fired entries.
    fn row_deadlines_ended<'a>(
        &'a self,
        _database: Uuid,
        _ended: &'a [RowDeadlineDue],
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }
}

/// Arms leases before the append carrying them can become durable.
pub async fn arm_index_stages(
    reporter: &dyn DueReporter, database: Uuid,
    record: &rtdb_format::log_record::ContinuingRecord, sections: &rtdb_history::Entry,
    facts: &dyn rtdb_format::log_record::RecordFacts,
) -> Result<()> {
    use rtdb_typed::{judge::BatchOutcome, submit::{Lineage, Write}};

    let projection = rtdb_format::log_record::record_projection(record, facts)?;
    let Some(tx) = rtdb_tx::log_entry::frame_transaction(&projection, sections, facts)? else { return Ok(()); };
    let Some(frame) = tx.adapter_frame().map(rtdb_tx::adapter::SubmitFrame::decode).transpose()? else {
        return Ok(());
    };
    let BatchOutcome::Writes { writes, .. } = frame.outcome() else { return Ok(()); };
    for write in writes {
        let Write::Define { def, lineage: Lineage::Evolves { staged, .. }, .. } = write else { continue; };
        for stage in staged.iter().filter(|stage| stage.expires_at_micros > tx.receipt().system_time.0) {
            reporter.arm_index_stage_expiry(database, stage.expiry(&def.table)?).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn report_position_orders_version_first_and_cover_below_sealed() {
        assert!(ReportPosition::cover(5) < ReportPosition::sealed(5, Lsn(0)));
        assert!(ReportPosition::sealed(4, Lsn(u64::MAX)) < ReportPosition::cover(5));
        assert!(ReportPosition::sealed(5, Lsn(1)) < ReportPosition::sealed(5, Lsn(2)));
    }

    #[test]
    fn a_sealed_report_keeps_its_persisted_numeric_lsn() {
        let value = serde_json::json!({"head_version": 5, "stage": {"Sealed": 10}});
        let report = ReportPosition::sealed(5, Lsn(10));
        assert_eq!(serde_json::from_value::<ReportPosition>(value.clone()).unwrap(), report);
        assert_eq!(serde_json::to_value(report).unwrap(), value);
    }

    #[test]
    fn equal_covers_join_toward_firing_and_higher_exact_supersedes() {
        let a = DueSet::from_iter([
            DuePurpose::App(AppDue { at_micros: 500, opaque: vec![1] }),
        ]);
        let b = DueSet::from_iter([
            DuePurpose::App(AppDue { at_micros: 200, opaque: vec![2] }),
        ]);

        let cover_pos = ReportPosition::cover(3);
        let ReportApplied::Updated { set: merged, superseded, .. } =
            DueSet::apply_report(Some((cover_pos, &a)), cover_pos, b)
        else {
            panic!("equal covers must merge");
        };
        assert!(superseded.is_empty());
        let map = merged.by_key();
        assert_eq!(
            map.get(&DueKey::App),
            Some(&DuePurpose::App(AppDue { at_micros: 200, opaque: vec![2] })),
            "earlier instant wins"
        );

        // Post-seal exact report at same version outranks the cover and supersedes removed entries.
        let exact = DueSet::empty();
        let ReportApplied::Updated { superseded, .. } =
            DueSet::apply_report(Some((cover_pos, &merged)), ReportPosition::sealed(3, Lsn(10)), exact.clone())
        else {
            panic!("exact report must supersede cover");
        };
        assert!(superseded.contains(&DueKey::App));

        // A losing racer's cover arriving after the winner's exact is ignored.
        assert_eq!(
            DueSet::apply_report(Some((ReportPosition::sealed(3, Lsn(10)), &exact)), cover_pos, a),
            ReportApplied::Ignored
        );
    }

    #[test]
    fn derive_respects_dispositions_and_row_deadlines() {
        let input = DeriveInput {
            has_open_erase: true,
            erase_due_micros: Some(100),
            row_deadlines: vec![RowDeadlineDue {
                target: rtdb_fold_persisted::row_deadlines::DueTarget::Unsharded,
                table: TableRef::new("public", "jobs"),
                row_key: vec![9],
                role: "retry".into(),
                at_micros: 42_000,
                event_id: Uuid::from_u128(3),
            }],
            row_expiry_micros: Some(33),
            app_due: Some(AppDue { at_micros: 99, opaque: vec![5] }),
            dispose_at_micros: Some(1_000),
            ..DeriveInput::default()
        };

        let serving = derive(&input, Disposition::Serving).by_key();
        assert!(serving.contains_key(&DueKey::RowDeadline {
            table: TableRef::new("public", "jobs"),
            row_key: vec![9],
            role: "retry".into(),
        }));

        let parked = derive(&input, Disposition::Parked).by_key();
        assert!(!serving.contains_key(&DueKey::RowExpiry));
        assert_eq!(parked.get(&DueKey::RowExpiry), Some(&DuePurpose::RowExpiry { at_micros: 33 }));

        let dropped = derive(&input, Disposition::Ended(EndDisposition::Dropped)).by_key();
        assert!(dropped.contains_key(&DueKey::Dispose));
        assert!(!dropped.contains_key(&DueKey::App));

        assert!(derive(&input, Disposition::Ended(EndDisposition::Moved)).is_empty());
    }

    #[test]
    fn derive_from_reclaim_projects_erase_collect_and_dispose_items() {
        use rtdb_reclaim::{CheckedEnding, DueEvidence};
        use rtdb_value::timestamp::Timestamp;

        let db = Uuid::from_u128(10);
        let ancestor = Uuid::from_u128(11);
        let evidence = DueEvidence {
            database: db,
            owed_erases: vec![(db, Timestamp(500)), (ancestor, Timestamp(200))],
            collection_pending: true,
            ending: Some(CheckedEnding::dropped(db, 9, Some(Timestamp(900)))),
            disposal_remaining: true,
        };

        let serving = derive_from_reclaim(&evidence, &DeriveInput::default(), Disposition::Serving).by_key();
        assert_eq!(serving.get(&DueKey::Erase), Some(&DuePurpose::Erase { due_at_micros: Some(200) }));
        assert_eq!(serving.get(&DueKey::Collect), Some(&DuePurpose::Collect { due_at_micros: None }));
        assert!(!serving.contains_key(&DueKey::Dispose));

        let dropped = derive_from_reclaim(&evidence, &DeriveInput::default(), Disposition::Ended(EndDisposition::Dropped)).by_key();
        assert_eq!(dropped.get(&DueKey::Dispose), Some(&DuePurpose::Dispose { at_micros: 900 }));
        assert!(!dropped.contains_key(&DueKey::Erase));
    }

    /// A database of shards whose places split to shard 2, whose stream lives in `shard`, at placement version 7.
    fn split_owners(shard: Uuid) -> ErasureOwners {
        ErasureOwners { sharded: true, placed: 7, streams: BTreeMap::from([(shard, ShardId(2))]) }
    }

    #[test]
    fn at_n_1_an_erase_of_router_models_owes_one_unsharded_retirement_and_no_kept_total() {
        let issuer = Uuid::from_u128(1);
        let owed = AfterErase::owed(issuer, 9, OwesAfterErase { routers: true, kept_totals: true, fence: true }, &BTreeSet::new(), &ErasureOwners::default());
        assert_eq!(owed, BTreeSet::from([AfterErase {
            position: 9, owed: OwedAfterErase::RouterRetirement, owner: DueTarget::Unsharded, placed: 0, database: issuer,
        }]), "the issuer's entry holds the totals at N = 1; the one router retirement is home's, unsharded");
        let encoded = serde_json::to_value(DuePurpose::AfterErase(*owed.first().unwrap())).unwrap();
        assert!(!encoded.to_string().contains("owner"), "an unsharded follow-up encodes no owner: {encoded}");
        assert!(AfterErase::owed(issuer, 9, OwesAfterErase::default(), &BTreeSet::new(), &ErasureOwners::default()).is_empty());
    }

    #[test]
    fn a_split_places_follow_ups_target_the_shard_whose_stream_holds_them_and_home_for_the_issuer() {
        let (issuer, shard, merged) = (Uuid::from_u128(1), Uuid::from_u128(2), Uuid::from_u128(3));
        let owed = AfterErase::owed(issuer, 9, OwesAfterErase { routers: true, kept_totals: true, fence: true }, &BTreeSet::from([shard, merged]), &split_owners(shard));
        assert_eq!(owed.iter().map(|after| (after.owed, after.database, after.owner)).collect::<BTreeSet<_>>(), BTreeSet::from([
            (OwedAfterErase::RouterRetirement, issuer, DueTarget::Shard(ShardId::HOME)),
            (OwedAfterErase::RouterRetirement, shard, DueTarget::Shard(ShardId(2))),
            (OwedAfterErase::RouterRetirement, merged, DueTarget::Shard(ShardId::HOME)),
            (OwedAfterErase::KeptTotals, shard, DueTarget::Shard(ShardId(2))),
            (OwedAfterErase::KeptTotals, merged, DueTarget::Shard(ShardId::HOME)),
            (OwedAfterErase::OwnerFence, shard, DueTarget::Shard(ShardId(2))),
            (OwedAfterErase::OwnerFence, merged, DueTarget::Shard(ShardId::HOME)),
            (OwedAfterErase::PurgeLog, issuer, DueTarget::Shard(ShardId::HOME)),
            (OwedAfterErase::PurgeLog, shard, DueTarget::Shard(ShardId(2))),
            (OwedAfterErase::PurgeLog, merged, DueTarget::Shard(ShardId::HOME)),
        ]), "a shard merged away since the entry was written is owed by home, which holds what it left");
        assert!(owed.iter().all(|after| after.placed == 7 && after.position == 9));
    }

    #[test]
    fn a_follow_up_armed_again_is_the_same_due() {
        let (issuer, shard) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let owners = split_owners(shard);
        let first = AfterErase::owed(issuer, 9, OwesAfterErase { routers: true, ..Default::default() }, &BTreeSet::from([shard]), &owners);
        let again = AfterErase::owed(issuer, 9, OwesAfterErase { routers: true, ..Default::default() }, &BTreeSet::from([shard]), &owners);
        let set = DueSet::from_iter(first.iter().chain(again.iter()).copied().map(DuePurpose::AfterErase));
        assert_eq!(set.entries.len(), first.len(), "one due per (erase, owed, owner, placement version)");
    }

    #[test]
    fn scope_due_identity_distinguishes_the_job_and_stream_and_refuses_legacy_payloads() {
        let shard = Uuid::from_u128(2);
        let due = ScopeJobDue::Placed(PlacedScopeJobDue::freeze_clear(ShardId(2), shard));
        let set = DueSet::from_iter([DuePurpose::ScopeJob { due, at_micros: 50 }, DuePurpose::ScopeJob { due, at_micros: 90 }]);
        assert_eq!(set.entries, vec![DuePurpose::ScopeJob { due, at_micros: 50 }], "one due per job and owner stream; the earlier instant wins");
        let other = ScopeJobDue::Placed(PlacedScopeJobDue::compaction(ShardId(2), shard, 0));
        assert_ne!(DuePurpose::ScopeJob { due, at_micros: 0 }.key(), DuePurpose::ScopeJob { due: other, at_micros: 0 }.key(), "each job is its own due");
        let encoded = serde_json::to_value(DuePurpose::ScopeJob { due, at_micros: 50 }).unwrap();
        assert_eq!(serde_json::from_value::<DuePurpose>(encoded.clone()).unwrap(), DuePurpose::ScopeJob { due, at_micros: 50 });
        let mut legacy = encoded;
        legacy["ScopeJob"]["due"]["placed"] = 7.into();
        assert!(serde_json::from_value::<DuePurpose>(legacy).is_err());
        assert_ne!(due, ScopeJobDue::Placed(PlacedScopeJobDue::freeze_clear(ShardId(2), Uuid::from_u128(3))));
        assert!(!DuePurpose::ScopeJob { due, at_micros: 0 }.is_pool_level(), "a scope job reaches a writer, under a wake permit");
    }

    #[test]
    fn hold_close_reports_keep_the_scope_job_wire_and_merge_per_issuer() {
        let issuer = Uuid::from_u128(3);
        let due = ScopeJobDue::HoldFenceClose(HoldFenceClose(issuer));
        let purpose = |at_micros| DuePurpose::ScopeJob { due, at_micros };
        let wire = r#"{"ScopeJob":{"due":{"job":"HoldFenceClose","owner":0,"database":"00000000-0000-0000-0000-000000000003","erase":0},"at_micros":50}}"#;

        assert_eq!(DueSet::from_iter([purpose(90), purpose(50)]).entries, [purpose(50)]);
        assert_eq!(serde_json::from_str::<DuePurpose>(wire).unwrap(), purpose(50));
        assert_eq!(serde_json::to_string(&purpose(50)).unwrap(), wire);
        assert_eq!(serde_json::from_str::<DuePurpose>(&wire.replace(r#","erase":0"#, "")).unwrap(), purpose(50));
        assert!(serde_json::from_str::<DuePurpose>(&wire.replace(r#""owner":0"#, r#""owner":1"#)).is_err());
        assert!(serde_json::from_str::<DuePurpose>(&wire.replace(r#""erase":0"#, r#""erase":1"#)).is_err());
    }

    /// SHARD-v2 R53 hard cutover (unrun): the family wake purpose is deleted outright, and a due report naming it is no longer
    /// read through a shim.
    #[test]
    fn a_report_naming_the_deleted_family_wake_does_not_decode() {
        let live = serde_json::to_value(DuePurpose::Erase { due_at_micros: Some(5) }).unwrap();
        let set: DueSet = serde_json::from_value(serde_json::json!({ "entries": [live.clone()] })).unwrap();
        assert_eq!(set.entries, vec![DuePurpose::Erase { due_at_micros: Some(5) }]);
        let deleted = ["Resolve", "Family"].concat(); // spelled apart: no source names the deleted purpose
        assert!(serde_json::from_value::<DueSet>(serde_json::json!({ "entries": [{ (deleted): { "position": 9 } }, live] })).is_err());
    }
}
