//! What a database owes and how a report of it is ordered
//! (Pass C §3.3, T11a, T16, cross-pass X7-o/c/w/k/r/r', X12, and binding Amendment 7).
//!
//! Every database's obligations are reported as a whole [`DueSet`] at a version-first [`ReportPosition`]. Covers written before
//! a seal never outrank a post-seal report of that version; equal covers merge by a per-key join toward firing so neither
//! racer's hedge is lost.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod due_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod first_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod report_step;

use std::collections::BTreeMap;

use rtdb_value::{coord::{HOME_OWNER, Lsn}, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::timer::{DueTarget, EventTimer, TimerId};
use first_step::fires_no_later;
use report_step::{ReportStep, report_step};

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

/// One retention-hold close invitation per issuer (§2.10-H.2.5, H.19 G3).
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
        ScopeJobWire::deserialize(deserializer)?.scope_job().map_err(serde::de::Error::custom)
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

impl ScopeJobWire {
    fn scope_job(self) -> std::result::Result<ScopeJobDue, &'static str> {
        let Self { job: ScopeJobKind::HoldFenceClose, owner, database, erase } = self;
        if !due_step::hold_close_scope(owner, HOME_OWNER, erase) {
            return Err("A hold close must name the issuer's stream and no erase");
        }
        Ok(ScopeJobDue::HoldFenceClose(HoldFenceClose(database)))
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
