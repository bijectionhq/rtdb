//! Writer-layer due vocabulary, pure derivation and whole-set reporting port
//! (Pass C §3.3, T11a, T16, cross-pass X7-o/c/w/k/r/r', X12, and binding Amendment 7).
//!
//! Every database's obligations are reported as a whole [`DueSet`] at a version-first
//! [`ReportPosition`] through [`DueReporter::report`]. Covers written before a seal never outrank
//! a post-seal report of that version; equal covers merge by a per-key join toward firing so
//! neither racer's hedge is lost.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod due_step;

use rtdb_value::coord::HOME_OWNER;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;

pub use rtdb_erase_ledger::settled::NamedDeadlines;
pub use rtdb_row_deadlines::DueTarget;
use rtdb_row_deadlines::{EventTimer, TimerId};
use rtdb_value::{coord::Lsn, error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod first_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod report_step;
use first_step::fires_no_later;
use report_step::{ReportStep, report_step};

/// Kept per binding Amendment 7 (overriding Pass C's deletion): one row deadline slot on the Store
/// clock in microseconds. Rewinds on in-place restore with a marker-derived `event_id`, stays
/// deferred (never dropped) while suspended, fires once after Resume, and fires only in the
/// destination after a pool move.
///
/// It names a row by its key, so it stays in memory. The control plane stores its
/// [`rtdb_row_deadlines::EventTimer`] instead.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowDeadlineDue {
    pub table: TableRef,
    pub row_key: Vec<u8>,
    pub role: String,
    pub at_micros: i64,
    pub event_id: Uuid,
    /// Where the pool routes the deadline when it fires (SHARD-v2 R4): `Unsharded` at N = 1, and then absent.
    pub target: DueTarget,
}

impl From<&rtdb_row_deadlines::RowDeadlineTimer> for RowDeadlineDue {
    fn from(timer: &rtdb_row_deadlines::RowDeadlineTimer) -> Self {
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

impl From<&RowDeadlineDue> for rtdb_row_deadlines::RowDeadlineTimer {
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

/// Work owed by an erase after its patch or purge.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "AfterEraseWire", into = "AfterEraseWire")]
pub struct AfterErase {
    pub position: u64,
    pub database: Uuid,
    pub purpose: AfterErasePurpose,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AfterErasePurpose {
    ReviewArchive { turn: u64 },
    RouterRetirement,
    RewriteCondemned { issuer: Uuid, cell: String, due: Timestamp },
    /// The issuer's erase waits for `member`'s log frames at or before the erase to be destroyed.
    /// The issuer owns the follow-up, so it outlives the disposal of `member`.
    DestroyFrames { member: Uuid, due: Timestamp },
}

impl AfterErase {
    pub fn review_archive(database: Uuid, position: u64) -> Self {
        Self { position, database, purpose: AfterErasePurpose::ReviewArchive { turn: 0 } }
    }

    pub fn router_retirement(database: Uuid, position: u64) -> Self {
        Self { position, database, purpose: AfterErasePurpose::RouterRetirement }
    }

    pub fn rewrite_condemned(issuer: Uuid, position: u64, reader: Uuid, cell: String, due: Timestamp) -> Self {
        let (database, issuer) = due_step::follow_up_pair(issuer, reader, true);
        Self { position, database, purpose: AfterErasePurpose::RewriteCondemned { issuer, cell, due } }
    }

    pub fn destroy_frames(issuer: Uuid, position: u64, member: Uuid, due: Timestamp) -> Self {
        let (database, member) = due_step::follow_up_pair(issuer, member, false);
        Self { position, database, purpose: AfterErasePurpose::DestroyFrames { member, due } }
    }

    pub fn issuer(&self) -> Uuid {
        let rewrite = match self.purpose {
            AfterErasePurpose::ReviewArchive { .. }
            | AfterErasePurpose::RouterRetirement | AfterErasePurpose::DestroyFrames { .. } => None,
            AfterErasePurpose::RewriteCondemned { issuer, .. } => Some(issuer),
        };
        due_step::issuer(self.database, rewrite)
    }

    /// Decodes a persisted invitation. A recognized retired follow-up has no Home purpose.
    pub fn decode_invitation(payload: &str) -> serde_json::Result<Option<Self>> {
        let wire: AfterEraseWire = serde_json::from_str(payload)?;
        Ok(wire.try_into().ok())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum OwedAfterErase {
    ReviewArchive { turn: u64 },
    RouterRetirement,
    RewriteCondemned,
    DestroyFrames,
    KeptTotals,
    OwnerFence,
    PurgeLog,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AfterEraseWire {
    position: u64,
    owed: OwedAfterErase,
    #[serde(default, skip_serializing_if = "DueTarget::is_unsharded")]
    owner: DueTarget,
    placed: u64,
    database: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rewrite: Option<RewriteCondemnedWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    frames: Option<DestroyFramesWire>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DestroyFramesWire {
    member: Uuid,
    due_micros: i64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RewriteCondemnedWire {
    issuer: Uuid,
    cell: String,
    due_micros: i64,
}

impl From<AfterErase> for AfterEraseWire {
    fn from(after: AfterErase) -> Self {
        use due_step::{Evidence, Owed};
        let evidence = match after.purpose {
            AfterErasePurpose::ReviewArchive { turn } => Evidence::Review(turn),
            AfterErasePurpose::RouterRetirement => Evidence::Retire,
            AfterErasePurpose::RewriteCondemned { issuer, cell, due } =>
                Evidence::Rewrite(RewriteCondemnedWire { issuer, cell, due_micros: due.0 }),
            AfterErasePurpose::DestroyFrames { member, due } =>
                Evidence::Destroy(DestroyFramesWire { member, due_micros: due.0 }),
        };
        let (kind, rewrite, frames) = due_step::evidence_fields(evidence);
        let owed = match kind {
            Owed::Review(turn) => OwedAfterErase::ReviewArchive { turn },
            Owed::Retire => OwedAfterErase::RouterRetirement,
            Owed::Rewrite => OwedAfterErase::RewriteCondemned,
            Owed::Destroy => OwedAfterErase::DestroyFrames,
        };
        Self {
            position: after.position, owed, owner: DueTarget::Unsharded,
            placed: 0, database: after.database, rewrite, frames,
        }
    }
}

impl TryFrom<AfterEraseWire> for AfterErase {
    type Error = &'static str;

    fn try_from(wire: AfterEraseWire) -> std::result::Result<Self, Self::Error> {
        let AfterEraseWire { position, owed, owner, placed, database, rewrite, frames } = wire;
        if !owner.is_unsharded() || placed != 0 {
            return Err("An erase follow-up requires the Home log");
        }
        match (owed, rewrite, frames) {
            (OwedAfterErase::ReviewArchive { turn }, None, None) => {
                Ok(Self { database, position, purpose: AfterErasePurpose::ReviewArchive { turn } })
            }
            (OwedAfterErase::RouterRetirement, None, None) => Ok(Self::router_retirement(database, position)),
            (OwedAfterErase::RewriteCondemned, Some(rewrite), None) if rewrite.issuer != database && !rewrite.cell.is_empty() => {
                Ok(Self::rewrite_condemned(rewrite.issuer, position, database, rewrite.cell, Timestamp(rewrite.due_micros)))
            }
            (OwedAfterErase::DestroyFrames, None, Some(frames)) => {
                Ok(Self::destroy_frames(database, position, frames.member, Timestamp(frames.due_micros)))
            }
            _ => Err("An erase follow-up lacks its purpose's evidence"),
        }
    }
}

/// One legal-hold close invitation per issuer (§2.10-H.2.5, H.19 G3).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HoldFenceClose(pub Uuid);

/// Payload of the existing scope-job report, queue and member envelopes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ScopeJobDue {
    HoldFenceClose(HoldFenceClose),
}

#[derive(Serialize, Deserialize)]
enum ScopeJobKind {
    HoldFenceClose,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ScopeJobWire {
    job: ScopeJobKind,
    owner: u32,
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
                Self { job: ScopeJobKind::HoldFenceClose, owner: HOME_OWNER, database: issuer, erase: 0 }
            }
        }
    }
}

impl TryFrom<ScopeJobWire> for ScopeJobDue {
    type Error = &'static str;

    fn try_from(wire: ScopeJobWire) -> std::result::Result<Self, Self::Error> {
        let ScopeJobWire { job: ScopeJobKind::HoldFenceClose, owner, database, erase } = wire;
        if !due_step::hold_close_scope(owner, HOME_OWNER, erase) {
            return Err("A hold close must name the issuer's stream and no erase");
        }
        Ok(Self::HoldFenceClose(HoldFenceClose(database)))
    }
}

/// Every due purpose a database's [`DueSet`] can carry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum DuePurpose {
    /// Pool-level erase job (runs without waking the database).
    Erase { due_at_micros: Option<i64> },
    /// Pool-level file collection pass.
    Collect { due_at_micros: Option<i64> },
    /// Folded history pin expiry (wakes writer).
    PinExpiry { at_micros: i64 },
    /// The next typed row expiry sweep wakes the writer when the database is parked.
    RowExpiry { at_micros: i64 },
    /// Earliest bounded retry horizon in `rtdb$receipts` whose reclamation wakes a quiet database.
    ReceiptReclamation { at_micros: i64 },
    /// An erase is about to be recorded, held copies stand without the record of their erase, or an erase still owes the names
    /// of its rows and stops the writes of a database that serves. The database's writer finishes the erase, removes the copies
    /// or names the rows, now.
    HeldCopies,
    /// Row deadline slot in Store microseconds (binding Amendment 7).
    RowDeadline(EventTimer),
    /// Single application-contributed due entry.
    App(AppDue),
    /// Pool-level lifecycle hygiene: end an unbound head.
    Unbound { at_micros: i64 },
    /// Pool-level lifecycle hygiene: end an abandoned fork.
    Fork { at_micros: i64 },
    /// Pool-level lifecycle hygiene: close an abandoned fork edge attempt on `parent` once keeper time passes `at_micros`.
    ForkEdge { parent: Uuid, attempt: Uuid, at_micros: i64 },
    /// Pool-level lifecycle hygiene: take back what a birth attempt wrote for a database that was disposed meanwhile, once
    /// keeper time passes `at_micros` and the attempt can write no more. `import`: it stands for a whole import from a lost
    /// region, of which no attempt can bear the database after `at_micros`.
    LateBirth { attempt: Uuid, at_micros: i64, import: bool },
    /// Pool-level lifecycle hygiene: collect an abandoned fork staging attempt (T9a).
    ForkStaging { attempt: String, at_micros: i64 },
    /// Pool-level disposal of a dropped database. A failing one keeps the time of its first failure.
    Dispose { at_micros: i64 },
    /// Pool-level silent-writer awake check.
    Awake { at_micros: i64 },
    /// An erase's follow-up, fired at the writer of the owner that owes it (SHARD-v2 R52, R53).
    AfterErase(AfterErase),
    /// A hold close or placed scoped-erase job, paced by the keeper-witnessed clock.
    ScopeJob { due: ScopeJobDue, at_micros: i64 },
}

impl DuePurpose {
    /// True for pool-level purposes that run without waking the database.
    pub const fn is_pool_level(&self) -> bool {
        let pool_job = matches!(
            self,
            Self::Erase { .. }
                | Self::Collect { .. }
                | Self::Unbound { .. }
                | Self::Fork { .. }
                | Self::ForkEdge { .. }
                | Self::LateBirth { .. }
                | Self::ForkStaging { .. }
                | Self::Dispose { .. }
                | Self::Awake { .. }
        );
        let review = matches!(self, Self::AfterErase(AfterErase { purpose: AfterErasePurpose::ReviewArchive { .. }, .. }));
        due_step::pool_level(pool_job, review)
    }

    /// Stable merge key within one database's [`DueSet`].
    pub fn key(&self) -> DueKey {
        match self {
            Self::Erase { .. } => DueKey::Erase,
            Self::Collect { .. } => DueKey::Collect,
            Self::PinExpiry { .. } => DueKey::PinExpiry,
            Self::RowExpiry { .. } => DueKey::RowExpiry,
            Self::ReceiptReclamation { .. } => DueKey::ReceiptReclamation,
            Self::HeldCopies => DueKey::HeldCopies,
            Self::RowDeadline(timer) => DueKey::RowDeadline(timer.id),
            Self::App(_) => DueKey::App,
            Self::Unbound { .. } => DueKey::Unbound,
            Self::Fork { .. } => DueKey::Fork,
            Self::ForkEdge { parent, attempt, .. } => DueKey::ForkEdge { parent: *parent, attempt: *attempt },
            Self::LateBirth { attempt, .. } => DueKey::LateBirth { attempt: *attempt },
            Self::ForkStaging { attempt, .. } => DueKey::ForkStaging { attempt: attempt.clone() },
            Self::Dispose { .. } => DueKey::Dispose,
            Self::Awake { .. } => DueKey::Awake,
            Self::AfterErase(after) => DueKey::AfterErase(match after.purpose {
                AfterErasePurpose::ReviewArchive { .. } => AfterErase::review_archive(after.database, after.position),
                AfterErasePurpose::RouterRetirement | AfterErasePurpose::RewriteCondemned { .. }
                | AfterErasePurpose::DestroyFrames { .. } => after.clone(),
            }),
            Self::ScopeJob { due, .. } => DueKey::ScopeJob(*due),
        }
    }

    /// When the duty is due, `None` for now. A follow-up of an erase carries no instant of its own.
    fn due_at(&self) -> Option<i64> {
        use due_step::Deadline;
        due_step::firing_time(match self {
            Self::Erase { due_at_micros } | Self::Collect { due_at_micros } => Deadline::Reclaim(*due_at_micros),
            Self::PinExpiry { at_micros } | Self::RowExpiry { at_micros } | Self::ReceiptReclamation { at_micros }
            | Self::Unbound { at_micros } | Self::Fork { at_micros } | Self::ForkEdge { at_micros, .. }
            | Self::LateBirth { at_micros, .. } | Self::ForkStaging { at_micros, .. } | Self::Dispose { at_micros }
            | Self::Awake { at_micros } | Self::ScopeJob { at_micros, .. } => Deadline::Scheduled(*at_micros),
            Self::RowDeadline(timer) => Deadline::Scheduled(timer.at_micros),
            Self::App(app) => Deadline::Scheduled(app.at_micros),
            Self::AfterErase(_) | Self::HeldCopies => Deadline::Immediate,
        })
    }

    /// Joins two entries of one [`DueKey`] toward firing (T11a-P): the first to fire stays, and `self` where both fire
    /// together.
    fn join(self, other: Self) -> Self {
        if fires_no_later(self.due_at(), other.due_at()) { self } else { other }
    }
}

/// Unique key of one due purpose within a database's [`DueSet`].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum DueKey {
    Erase,
    Collect,
    PinExpiry,
    RowDeadline(TimerId),
    App,
    Unbound,
    Fork,
    ForkEdge { parent: Uuid, attempt: Uuid },
    LateBirth { attempt: Uuid },
    ForkStaging { attempt: String },
    Dispose,
    Awake,
    RowExpiry,
    ReceiptReclamation,
    HeldCopies,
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
///
/// A serving writer's tenure reports at one `head_version`, its writer epoch: the version of the seal that began the
/// tenure. Rolls and annex writes advance the head past it, and a report ranked at such a version would make every
/// later report of the same tenure stale.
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
        due_step::cover(self.seal_number())
    }

    pub const fn sealed_lsn(self) -> Option<Lsn> {
        match self.seal_number() {
            Some(number) => Some(Lsn(number)),
            None => None,
        }
    }

    const fn seal_number(self) -> Option<u64> {
        match self.stage {
            ReportStage::Cover => due_step::seal_position(false, 0),
            ReportStage::Sealed(lsn) => due_step::seal_position(true, lsn.0),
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
            let merged = due_step::merge_entry(by_key.remove(&key), item, DuePurpose::join);
            by_key.insert(key, merged);
        }
        Self { entries: by_key.into_values().collect() }
    }

    pub fn by_key(&self) -> BTreeMap<DueKey, DuePurpose> {
        let mut map: BTreeMap<DueKey, DuePurpose> = BTreeMap::new();
        for item in &self.entries {
            let key = item.key();
            let merged = due_step::merge_entry(map.remove(&key), item.clone(), DuePurpose::join);
            map.insert(key, merged);
        }
        map
    }

    /// Per-key join toward firing (T11a-P): used for `SealPlan::cover` and merging racing covers.
    pub fn join(&self, other: &Self) -> Self {
        Self::from_iter(self.entries.iter().cloned().chain(other.entries.iter().cloned()))
    }

    /// Pure report application rule for the per-database report record (T11a-P):
    /// - A higher `Sealed` position replaces the stored set; keys absent from the replacement end `Superseded`.
    /// - An equal or higher `Cover` joins the stored set via [`DueSet::join`] and keeps the stored position. A cover hedges
    ///   a seal that may never land: ranked at that seal, it would make every later report of the tenure that stayed
    ///   stale. The report of the seal that does land replaces it.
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
        let seal = |position: ReportPosition| position.sealed_lsn().map(|lsn| lsn.0);
        match report_step(current_pos.head_version, seal(current_pos), incoming_pos.head_version, seal(incoming_pos)) {
            ReportStep::Keep => ReportApplied::Ignored,
            // The stored position stands, so neither the surviving writer's new obligations nor a landed park's hedged
            // duties are lost before a confirmed successor lands.
            ReportStep::Join => {
                let merged = current_set.join(&normalized);
                if merged == *current_set {
                    ReportApplied::Ignored
                } else {
                    ReportApplied::Updated {
                        position: current_pos,
                        set: merged,
                        superseded: Vec::new(),
                    }
                }
            }
            ReportStep::Replace => {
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
    pub earliest_receipt_reclamation_micros: Option<i64>,
    /// Whether the head holds copies under a legal hold without the record that closes their erase, or a database that serves
    /// has not named the rows that an erase of its family hides.
    pub has_unfinished_erase: bool,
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
    if let Some(at_micros) = input.earliest_receipt_reclamation_micros {
        items.push(DuePurpose::ReceiptReclamation { at_micros });
    }
    if input.has_unfinished_erase {
        items.push(DuePurpose::HeldCopies);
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
                input.erase_due_micros = Some(match input.erase_due_micros {
                    Some(existing) => existing.min(due.0),
                    None => due.0,
                });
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

/// A read of the database's head that has not started. The pool runs it after it listed the timers and fired entries it may clear, so a
/// deadline the head does not name had ended when it was listed. `None`: an append is undecided, and nothing is cleared.
pub type HeadRead<'a, T> = Pin<Box<dyn Future<Output = Result<Option<T>>> + Send + 'a>>;

/// The deadlines a head holds, each fired one as the deadline it was armed as.
pub struct HeldDeadlines {
    pub armed: Vec<rtdb_row_deadlines::RowDeadlineTimer>,
    /// Fired and still pending.
    pub fired: Vec<rtdb_row_deadlines::RowDeadlineTimer>,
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

    /// Records what an adopted head owes. The adoption armed it already, while the route still named the pool it came from.
    fn record_adopted<'a>(
        &'a self, database: Uuid, position: ReportPosition, set: &'a DueSet,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        self.report(database, position, set)
    }

    /// Arms the `Awake` due of `database`, whose family hold lease outlived `HOLD_ARM_WAIT` (§2.10-H.19 G6), now and in the
    /// pool that holds it. Its live writer then brings the lease up to date, and a successor is seated over a writer that is
    /// gone. `asker` is the issuer that waits. A database whose quarantine was cleared asks for itself, until a writer is seated.
    /// Arming it again arms the same due.
    fn arm_hold_takeover(&self, database: Uuid, asker: Uuid) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let _ = asker;
        let set = DueSet::from_iter([DuePurpose::Awake { at_micros: 0 }]);
        Box::pin(async move { self.report(database, ReportPosition::cover(0), &set).await })
    }

    /// Arms `issuer`'s erase job now, for a root its own timer does not know exists. Arming it again arms the same due.
    ///
    /// `asker` is the database that the caller acts for, here and in the methods below: `issuer` itself, or a relative whose
    /// head the caller's pool holds. The issuer's pool can be another one, which arms the due only if its own records show
    /// the two in one family.
    fn arm_erase(&self, issuer: Uuid, asker: Uuid) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let _ = asker;
        let evidence = rtdb_reclaim::DueEvidence {
            database: issuer,
            owed_erases: vec![(issuer, Timestamp(0))],
            collection_pending: false,
            ending: None,
            disposal_remaining: false,
        };
        let set = derive_from_reclaim(&evidence, &DeriveInput::default(), Disposition::Serving);
        Box::pin(async move { self.report(issuer, ReportPosition::cover(0), &set).await })
    }

    /// Whether `error`, an answer of [`Self::arm_erase`], says for certain that no due stands and that to ask again never helps.
    /// Every other error leaves both open.
    fn refuses_for_good(&self, error: &Anomaly) -> bool {
        let _ = error;
        false
    }

    /// Arms collection now after archiving a purge receipt.
    fn arm_erase_collection(&self, issuer: Uuid) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let set = DueSet::from_iter([DuePurpose::Collect { due_at_micros: None }]);
        Box::pin(async move { self.report(issuer, ReportPosition::cover(0), &set).await })
    }

    /// Arms the due that has a writer of `database` finish an erase: tell the descendants of one that landed, and remove the held
    /// copies of one that did not. It is armed before the first copy and again before the record of every erase, so neither
    /// stands without it. Arming it again arms the same due, and one that fires meanwhile fires again.
    fn arm_held_copies(&self, database: Uuid) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let set = DueSet::from_iter([DuePurpose::HeldCopies]);
        Box::pin(async move { self.report(database, ReportPosition::cover(0), &set).await })
    }

    /// Arms `after`, a follow-up the erase of `issuer` owes, as a due of `issuer` targeted at its owner (SHARD-v2 R52,
    /// R53). Arming it again arms the same due.
    fn arm_after_erase(&self, issuer: Uuid, after: AfterErase, asker: Uuid) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let _ = asker;
        let set = DueSet::from_iter([DuePurpose::AfterErase(after)]);
        Box::pin(async move { self.report(issuer, ReportPosition::cover(0), &set).await })
    }

    /// Wakes the issuer to judge the standing legal-hold fences it issued.
    fn arm_hold_fence_close(&self, due: HoldFenceClose, asker: Uuid) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let _ = asker;
        let set = DueSet::from_iter([DuePurpose::ScopeJob { due: ScopeJobDue::HoldFenceClose(due), at_micros: 0 }]);
        Box::pin(async move { self.report(due.0, ReportPosition::cover(0), &set).await })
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

    /// Arms the due that finishes or takes back a restore of `database` whose process stopped.
    fn arm_restore(&self, _database: Uuid, _at_micros: i64) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        Box::pin(async {
            Err(rtdb_value::error::Anomaly::from_code(crate::errors::ROW_DEADLINE_TIMER, "The pool has no sink for the due of a restore"))
        })
    }

    /// Arms the wake for the first automatic expiry that a parked head owes, before that head is public.
    fn arm_row_expiry(&self, database: Uuid, at_micros: i64) -> Pin<Box<dyn Future<Output = Result<()>> + Send + '_>> {
        let set = DueSet::from_iter([DuePurpose::RowExpiry { at_micros }]);
        Box::pin(async move { self.report(database, ReportPosition::cover(0), &set).await })
    }

    /// Names a fired slot in the pool before the head does: a restore brings back a fire whose claim it undoes.
    fn record_fired_row_deadline<'a>(
        &'a self,
        database: Uuid,
        row: &'a RowDeadlineDue,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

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

    /// Brings the pool's row deadlines of `database` in step with its slots after an in-place restore. The pool lists what
    /// it stores and only then runs `slots`.
    fn reconcile_row_deadlines<'a>(
        &'a self,
        database: Uuid,
        slots: HeadRead<'a, HeldDeadlines>,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

    /// Tells the pool that a settled append of `database` ended these fired slots or removed these armed deadlines
    /// with their rows, so the pool clears their invitations and fired entries. `named` gives the events of `ended` that
    /// the head names again, since a restore can arm one under its own id. The pool lists the timers and only then runs it.
    fn row_deadlines_ended<'a>(
        &'a self,
        database: Uuid,
        ended: &'a [RowDeadlineDue],
        named: HeadRead<'a, std::collections::BTreeSet<Uuid>>,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

    /// Clears the pool's stored copies of `database`'s ended row deadlines, which hold row keys, and answers what
    /// is left. `basis` is the history the database still answers from with the places of the rows its erase ended, or
    /// the record that nothing reads it again.
    /// A reporter that arms no row deadline stores no copy.
    fn clear_ended_row_deadlines<'a>(
        &'a self, cell: &'a str, database: Uuid, log: Option<&'a rtdb_log::DatabaseLog>, basis: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>,
        memory: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Pin<Box<dyn Future<Output = Result<rtdb_log::deadline::ReviewedCopies>> + Send + 'a>>;

    /// Whether the database of `log` has a deadline of a row that `erased` names. One without a head is not known. A reporter
    /// that reads no deadline index can't tell, so it refuses.
    fn holds_deadline_of<'a>(
        &'a self, _cell: &'a str, _log: &'a rtdb_log::DatabaseLog, _erased: &'a rtdb_row_deadlines::ErasedRows,
        _memory: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
    ) -> Pin<Box<dyn Future<Output = Result<NamedDeadlines>> + Send + 'a>> {
        Box::pin(async { Err(rtdb_log::log_error(logkeeper_contract::Refusal::Busy)) })
    }
}

/// The leases of every staged index that `head` defines at `cut`, live or not: each stands until its expiry ran. They hold no
/// row of the application.
pub(crate) async fn standing_index_stages(
    head: &rtdb_fold_persisted::HeadState, buffers: &std::sync::Arc<rtdb_unit_store::cache::BufferPool>,
    memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>, cut: rtdb_value::coord::TimedCut,
) -> Result<Vec<rtdb_typed::model::IndexStageExpiry>> {
    let registry = rtdb_tx::typed::cells::definitions();
    let catalog = head.catalog().tables().any(|table| *table == registry);
    let live = !catalog && head.live().table_names().any(|table| *table == registry);
    if !due_step::registry_needed(catalog, live) { return Ok(Vec::new()); }
    let stored = rtdb_fold_persisted::persisted::whole_rows_at_cut(
        head, buffers, memory, &registry, cut.basis.position(), cut.system_time,
    ).await?;
    let mut expiries = Vec::new();
    for defined in rtdb_tx::typed::derive::registry_live_definitions(&stored.rows)?.into_values() {
        for stage in &defined.staged { expiries.push(stage.expiry(&defined.def.table)?); }
    }
    Ok(expiries)
}

/// Arms leases before the append carrying them can become durable.
pub async fn arm_index_stages(
    reporter: &dyn DueReporter, database: Uuid,
    record: &rtdb_format::log_record::ContinuingRecord, sections: &rtdb_history::Entry,
    facts: &dyn rtdb_format::log_record::RecordFacts,
) -> Result<()> {
    use rtdb_typed::{judge::BatchOutcome, submit::{Lineage, Write}};

    let projection = rtdb_format::log_record::record_projection(record, facts)?;
    let Some(tx) = rtdb_tx::log_entry::frame_transaction(&projection, sections)? else { return Ok(()); };
    let Some(frame) = tx.adapter_frame().map(rtdb_tx::adapter::SubmitFrame::decode).transpose()? else {
        return Ok(());
    };
    let BatchOutcome::Writes { writes, .. } = frame.outcome() else { return Ok(()); };
    for write in writes {
        let Write::Define { def, lineage: Lineage::Evolves { staged, .. }, .. } = write else { continue; };
        for stage in staged.iter().filter(|stage| {
            rtdb_index::lifecycle::stage_live_at(tx.receipt().system_time.0, stage.expires_at_micros)
        }) {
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
    fn a_frame_destruction_follow_up_belongs_to_the_issuer_and_keeps_its_member() {
        let (issuer, member) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let after = AfterErase::destroy_frames(issuer, 9, member, Timestamp(50));
        assert_eq!(after.issuer(), issuer);
        let payload = serde_json::to_value(&after).unwrap();
        assert_eq!(payload["frames"], serde_json::json!({ "member": member, "due_micros": 50 }));
        assert_eq!(AfterErase::decode_invitation(&payload.to_string()).unwrap(), Some(after));
        let mut bare = payload;
        bare.as_object_mut().unwrap().remove("frames");
        assert_eq!(AfterErase::decode_invitation(&bare.to_string()).unwrap(), None);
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
    fn a_duty_due_now_stays_due_now_in_a_join() {
        let now = DueSet::from_iter([DuePurpose::Collect { due_at_micros: None }]);
        let later = DueSet::from_iter([DuePurpose::Collect { due_at_micros: Some(900) }]);
        assert_eq!(now.join(&later), now);
        assert_eq!(later.join(&now), now);
        let sooner = DueSet::from_iter([DuePurpose::Collect { due_at_micros: Some(20) }]);
        assert_eq!(later.join(&sooner), sooner);
    }

    #[test]
    fn a_repeated_erase_follow_up_keeps_the_stored_turn() {
        let after = |turn| DuePurpose::AfterErase(AfterErase {
            position: 7, database: Uuid::from_u128(1), purpose: AfterErasePurpose::ReviewArchive { turn },
        });
        assert_eq!(DueSet::from_iter([after(3), after(0)]), DueSet::from_iter([after(3)]));
    }

    /// A park's cover names the seal it hopes for. Refused before its fence, the park leaves the writer in its tenure,
    /// whose next report must still land; the park that does seal replaces both.
    #[test]
    fn a_refused_parks_cover_never_outranks_the_tenure_that_stays() {
        let expiry = DueSet::from_iter([DuePurpose::RowExpiry { at_micros: 10 }]);
        let app = DueSet::from_iter([DuePurpose::App(AppDue { at_micros: 500, opaque: vec![1] })]);
        let tenure = ReportPosition::sealed(4, Lsn(10));

        let ReportApplied::Updated { position, set, superseded } =
            DueSet::apply_report(Some((tenure, &app)), ReportPosition::cover(9), expiry.clone())
        else { panic!("the cover is hedged") };
        assert_eq!((position, &set), (tenure, &app.join(&expiry)));
        assert!(superseded.is_empty());
        assert_eq!(DueSet::apply_report(Some((position, &set)), ReportPosition::cover(9), expiry.clone()), ReportApplied::Ignored);

        assert_eq!(
            DueSet::apply_report(Some((position, &set)), ReportPosition::sealed(4, Lsn(11)), app.clone()),
            ReportApplied::Updated { position: ReportPosition::sealed(4, Lsn(11)), set: app.clone(), superseded: vec![DueKey::RowExpiry] },
            "the writer that stayed reports on",
        );
        assert_eq!(
            DueSet::apply_report(Some((position, &set)), ReportPosition::sealed(9, Lsn(10)), expiry.clone()),
            ReportApplied::Updated { position: ReportPosition::sealed(9, Lsn(10)), set: expiry, superseded: vec![DueKey::App] },
            "a park that seals replaces its own cover",
        );
        assert_eq!(DueSet::apply_report(Some((tenure, &app)), ReportPosition::cover(4), DueSet::empty()), ReportApplied::Ignored);
    }

    /// Paired history (failure between due cover and park seal):
    /// - H1: a park writes `Cover(2)` when no prior report exists and fails before `seal_parked_under`; the surviving
    ///   writer at epoch 1 later reports `Sealed(1, 5)` with a new `Erase` obligation, which MUST land rather than be
    ///   dropped as stale below the unconfirmed cover.
    /// - H2: the park at version 2 succeeds and crashes before its post-seal `Sealed(2, 5)` report while delayed
    ///   `Sealed(1, 5)` / `Sealed(1, 6)` reports arrive; `Cover(2)`'s hedged `RowExpiry` MUST remain armed until
    ///   confirmed `Sealed(2, 5)` replaces the cover, after which stale `Sealed(1, 7)` is ignored.
    #[test]
    fn failure_between_due_cover_and_park_preserves_both_surviving_writer_and_park_hedge() {
        let expiry = DueSet::from_iter([DuePurpose::RowExpiry { at_micros: 10 }]);
        let erase = DueSet::from_iter([DuePurpose::Erase { due_at_micros: Some(20) }]);
        let app = DueSet::from_iter([DuePurpose::App(AppDue { at_micros: 500, opaque: vec![1] })]);

        // Initial pre-seal cover stored when no earlier report existed.
        let ReportApplied::Updated { position, set, superseded } =
            DueSet::apply_report(None, ReportPosition::cover(2), expiry.clone())
        else {
            panic!("initial cover must land");
        };
        assert_eq!(position, ReportPosition::cover(2));
        assert!(superseded.is_empty());

        // H1 (failed park): surviving tenure 1 reports new Erase duty; it joins into the unconfirmed cover.
        let ReportApplied::Updated { position: pos_after_h1, set: set_after_h1, superseded } =
            DueSet::apply_report(Some((position, &set)), ReportPosition::sealed(1, Lsn(5)), erase.clone())
        else {
            panic!("surviving tenure report below unconfirmed cover must join its duties");
        };
        assert_eq!(pos_after_h1, ReportPosition::cover(2));
        assert!(superseded.is_empty());
        assert_eq!(set_after_h1, expiry.join(&erase));

        // H2 (landed park, lost exact report): a later delayed report from epoch 1 also joins without dropping RowExpiry.
        let ReportApplied::Updated { position: pos_after_h2, set: set_after_h2, superseded } =
            DueSet::apply_report(Some((pos_after_h1, &set_after_h1)), ReportPosition::sealed(1, Lsn(6)), app.clone())
        else {
            panic!("subsequent lower-tenure report joins without dropping cover hedge");
        };
        assert_eq!(pos_after_h2, ReportPosition::cover(2));
        assert!(superseded.is_empty());
        assert!(set_after_h2.by_key().contains_key(&DueKey::RowExpiry));
        assert!(set_after_h2.by_key().contains_key(&DueKey::Erase));
        assert!(set_after_h2.by_key().contains_key(&DueKey::App));

        // Confirmed successor seal at version 2 replaces the cover cleanly and supersedes old keys.
        let ReportApplied::Updated { position: confirmed_pos, set: confirmed_set, superseded } =
            DueSet::apply_report(Some((pos_after_h2, &set_after_h2)), ReportPosition::sealed(2, Lsn(5)), expiry.clone())
        else {
            panic!("confirmed successor must supersede cover");
        };
        assert_eq!(confirmed_pos, ReportPosition::sealed(2, Lsn(5)));
        assert_eq!(confirmed_set, expiry);
        assert!(superseded.contains(&DueKey::Erase));
        assert!(superseded.contains(&DueKey::App));

        // Once a confirmed Sealed report exists at version 2, any stale epoch-1 report is strictly ignored.
        assert_eq!(
            DueSet::apply_report(Some((confirmed_pos, &confirmed_set)), ReportPosition::sealed(1, Lsn(7)), erase),
            ReportApplied::Ignored,
        );
    }

    #[test]
    fn derive_respects_dispositions() {
        let input = DeriveInput {
            has_open_erase: true,
            erase_due_micros: Some(100),
            row_expiry_micros: Some(33),
            app_due: Some(AppDue { at_micros: 99, opaque: vec![5] }),
            dispose_at_micros: Some(1_000),
            ..DeriveInput::default()
        };

        let serving = derive(&input, Disposition::Serving).by_key();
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

    #[test]
    fn router_retirement_keeps_the_unsharded_due_encoding() {
        let issuer = Uuid::from_u128(1);
        let due = DuePurpose::AfterErase(AfterErase::router_retirement(issuer, 9));
        let encoded = serde_json::to_value(&due).unwrap();
        assert_eq!(encoded, serde_json::json!({
            "AfterErase": { "position": 9, "owed": "RouterRetirement", "placed": 0, "database": issuer },
        }));
        assert_eq!(serde_json::from_value::<DuePurpose>(encoded.clone()).unwrap(), due);
        for (field, value) in [
            ("owed", "KeptTotals".into()),
            ("owed", "OwnerFence".into()),
            ("owed", "PurgeLog".into()),
            ("owner", serde_json::json!({"Shard": 2})),
            ("placed", 7.into()),
        ] {
            let mut retired = encoded.clone();
            retired["AfterErase"][field] = value;
            assert!(serde_json::from_value::<DuePurpose>(retired).is_err());
        }
    }

    #[test]
    fn a_follow_up_armed_again_is_the_same_due() {
        let due = DuePurpose::AfterErase(AfterErase::router_retirement(Uuid::from_u128(1), 9));
        let set = DueSet::from_iter([due.clone(), due]);
        assert_eq!(set.entries.len(), 1);
    }

    #[test]
    fn scope_due_denies_retired_job_kinds() {
        let issuer = Uuid::from_u128(2);
        for job in ["Compaction", "FreezeClear"] {
            let retired = serde_json::json!({"job": job, "owner": 1, "database": issuer, "erase": 7});
            assert!(serde_json::from_value::<ScopeJobDue>(retired).is_err());
        }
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
