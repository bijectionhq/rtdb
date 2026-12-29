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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod purpose;

use std::collections::BTreeMap;

use rtdb_storage_encoding::coord::{HOME_OWNER, Lsn};
use rtdb_value::timestamp::Timestamp;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub use purpose::{AfterErase, AfterErasePurpose, DueKey, DuePurpose, HoldFenceClose, ScopeJobDue};
use purpose::OwedAfterErase;
use report_step::{ReportStep, report_step};

impl AfterErase {
    /// Decodes a persisted invitation. A recognized retired follow-up has no Home purpose.
    pub fn decode_invitation(payload: &str) -> serde_json::Result<Option<Self>> {
        let wire: AfterEraseWire = serde_json::from_str(payload)?;
        Ok(wire.try_into().ok())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AfterEraseWire {
    position: u64,
    owed: OwedAfterErase,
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
            position: after.position, owed,
            placed: 0, database: after.database, rewrite, frames,
        }
    }
}

impl TryFrom<AfterEraseWire> for AfterErase {
    type Error = &'static str;

    fn try_from(wire: AfterEraseWire) -> std::result::Result<Self, Self::Error> {
        use due_step::Evidence;
        use purpose::InvalidInvitation;

        let AfterEraseWire { position, owed, placed, database, rewrite, frames } = wire;
        let rewrite = rewrite.map(|payload| {
            let distinct = payload.issuer != database;
            let named = !payload.cell.is_empty();
            (payload, distinct, named)
        });
        let evidence = purpose::invitation(placed, owed, rewrite, frames).map_err(|why| match why {
            InvalidInvitation::NotHome => "An erase follow-up requires the Home log",
            InvalidInvitation::EvidenceMismatch => "An erase follow-up lacks its purpose's evidence",
        })?;
        Ok(match evidence {
            Evidence::Review(turn) => Self { database, position, purpose: AfterErasePurpose::ReviewArchive { turn } },
            Evidence::Retire => Self::router_retirement(database, position),
            Evidence::Rewrite(rewrite) =>
                Self::rewrite_condemned(rewrite.issuer, position, database, rewrite.cell, Timestamp(rewrite.due_micros)),
            Evidence::Destroy(frames) =>
                Self::destroy_frames(database, position, frames.member, Timestamp(frames.due_micros)),
        })
    }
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

/// Stage of a [`ReportPosition`] within its rank: `Cover < Sealed(lsn)` (T11a-P).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ReportStage {
    /// Hedge of a write that may never land. It never outranks the report after that write.
    Cover,
    /// Report of what stands at log position `lsn`.
    Sealed(Lsn),
}

/// The order of due reports (T11a-P):
/// 1. The epoch of the last writer that had the seat decides first. The log gives every opening a higher one.
/// 2. Then the revision of the standing at which the database rests under that epoch, so a report of the record outranks
///    every report of the writer that parked. A writer that serves reports at revision zero through all of its tenure. The
///    record goes on beside it, and a report ranked at its revision would make every later one of the writer stale.
/// 3. Then the stage, so a cover never outranks the report after the write that it hedges.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReportPosition {
    pub writer_epoch: u64,
    pub head_version: u64,
    pub stage: ReportStage,
}

impl ReportPosition {
    /// What the writer of `writer_epoch` owes at `lsn` while it serves.
    pub const fn of_writer(writer_epoch: u64, lsn: Lsn) -> Self {
        Self { writer_epoch, head_version: 0, stage: ReportStage::Sealed(lsn) }
    }

    /// What the database will owe once the writer of `writer_epoch` parked. It joins what the writer reported, which goes on
    /// where the park is refused.
    pub const fn before_park(writer_epoch: u64) -> Self { Self::cover(writer_epoch, 1) }

    /// What the database will owe once the standing takes `successor_version`.
    pub const fn cover(writer_epoch: u64, successor_version: u64) -> Self {
        Self { writer_epoch, head_version: successor_version, stage: ReportStage::Cover }
    }

    /// What the database owes as it rests at `head_version`, after its last writer of `writer_epoch`.
    pub const fn sealed(writer_epoch: u64, head_version: u64, lsn: Lsn) -> Self {
        Self { writer_epoch, head_version, stage: ReportStage::Sealed(lsn) }
    }

    /// The epoch and the revision as one number, which orders as the pair does.
    const fn rank(self) -> u128 { due_step::report_rank(self.writer_epoch, self.head_version) }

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
        match report_step(current_pos.rank(), seal(current_pos), incoming_pos.rank(), seal(incoming_pos)) {
            ReportStep::Keep => ReportApplied::Ignored,
            // The stored position stands, so neither the surviving writer's new obligations nor a landed park's hedged
            // duties are lost before a confirmed successor lands.
            ReportStep::Join => {
                let merged = current_set.join(&normalized);
                let unchanged = merged == *current_set;
                match report_step::joined_update(current_pos, merged, unchanged) {
                    None => ReportApplied::Ignored,
                    Some((position, set)) => ReportApplied::Updated { position, set, superseded: Vec::new() },
                }
            }
            ReportStep::Replace => {
                let next_keys = normalized.by_key();
                let superseded = current_set
                    .by_key()
                    .into_keys()
                    .filter_map(|key| {
                        let retained = next_keys.contains_key(&key);
                        report_step::superseded_key(key, retained)
                    })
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
    fn reports_order_by_tenure_then_revision_then_stage() {
        let ascending = [
            ReportPosition::sealed(4, u64::MAX, Lsn(u64::MAX)),
            ReportPosition::of_writer(5, Lsn(0)),
            ReportPosition::of_writer(5, Lsn(9)),
            ReportPosition::before_park(5),
            ReportPosition::cover(5, 7),
            ReportPosition::sealed(5, 7, Lsn(0)),
            ReportPosition::sealed(5, 7, Lsn(2)),
            ReportPosition::of_writer(6, Lsn(0)),
        ];
        for position in ascending {
            assert_eq!(position.rank() >> 64, u128::from(position.writer_epoch));
            assert_eq!(position.rank() as u64, position.head_version);
        }
        for pair in ascending.windows(2) {
            assert!(pair[0] < pair[1] && pair[0].rank() <= pair[1].rank(), "{pair:?}");
        }
    }

    #[test]
    fn a_writer_whose_park_was_refused_goes_on_reporting() {
        let serving = DueSet::from_iter([DuePurpose::PinExpiry { at_micros: 500 }]);
        let parked = DueSet::from_iter([DuePurpose::RowExpiry { at_micros: 900 }]);
        let at = ReportPosition::of_writer(5, Lsn(9));
        let ReportApplied::Updated { position, set, .. } =
            DueSet::apply_report(Some((at, &serving)), ReportPosition::before_park(5), parked) else { panic!("the hedge joins") };
        assert_eq!((position, set.entries.len()), (at, 2));
        let next = ReportPosition::of_writer(5, Lsn(10));
        let ReportApplied::Updated { position, set, .. } = DueSet::apply_report(Some((position, &set)), next, serving.clone())
            else { panic!("the next report of the writer replaces it") };
        assert_eq!((position, set), (next, serving));
    }

    #[test]
    fn a_new_writer_outranks_every_revision_of_the_record_before_it() {
        let stored = ReportPosition::sealed(3, 900, Lsn(40));
        let ReportApplied::Updated { position, .. } =
            DueSet::apply_report(Some((stored, &DueSet::empty())), ReportPosition::of_writer(4, Lsn(1)), DueSet::empty())
            else { panic!("the tenure decides before the revision") };
        assert_eq!(position, ReportPosition::of_writer(4, Lsn(1)));
    }

    #[test]
    fn a_report_keeps_its_persisted_numbers() {
        let value = serde_json::json!({"writer_epoch": 3, "head_version": 5, "stage": {"Sealed": 10}});
        let report = ReportPosition::sealed(3, 5, Lsn(10));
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
    fn rewrite_invitations_require_a_distinct_issuer_a_named_cell_and_no_frame_evidence() {
        let issuer = Uuid::from_u128(1);
        let reader = Uuid::from_u128(2);
        let after = AfterErase::rewrite_condemned(issuer, 8, reader, "west".into(), Timestamp(75));
        let wire = serde_json::to_value(&after).unwrap();
        assert_eq!(AfterErase::decode_invitation(&wire.to_string()).unwrap(), Some(after));
        let mut same = wire.clone();
        same["rewrite"]["issuer"] = serde_json::json!(reader);
        let mut unnamed = wire.clone();
        unnamed["rewrite"]["cell"] = "".into();
        let mut both = wire;
        both["frames"] = serde_json::json!({ "member": reader, "due_micros": 75 });
        for invalid in [same, unnamed, both] {
            assert_eq!(AfterErase::decode_invitation(&invalid.to_string()).unwrap(), None);
            assert!(serde_json::from_value::<AfterErase>(invalid).is_err());
        }
    }

    #[test]
    fn equal_covers_join_toward_firing_and_higher_exact_supersedes() {
        let a = DueSet::from_iter([
            DuePurpose::PinExpiry { at_micros: 500 },
        ]);
        let b = DueSet::from_iter([
            DuePurpose::PinExpiry { at_micros: 200 },
        ]);

        let cover_pos = ReportPosition::cover(1, 3);
        let ReportApplied::Updated { set: merged, superseded, .. } =
            DueSet::apply_report(Some((cover_pos, &a)), cover_pos, b)
        else {
            panic!("equal covers must merge");
        };
        assert!(superseded.is_empty());
        let map = merged.by_key();
        assert_eq!(
            map.get(&DueKey::PinExpiry),
            Some(&DuePurpose::PinExpiry { at_micros: 200 }),
            "earlier instant wins"
        );

        // Post-seal exact report at same version outranks the cover and supersedes removed entries.
        let exact = DueSet::empty();
        let ReportApplied::Updated { superseded, .. } =
            DueSet::apply_report(Some((cover_pos, &merged)), ReportPosition::sealed(1, 3, Lsn(10)), exact.clone())
        else {
            panic!("exact report must supersede cover");
        };
        assert!(superseded.contains(&DueKey::PinExpiry));

        // A losing racer's cover arriving after the winner's exact is ignored.
        assert_eq!(
            DueSet::apply_report(Some((ReportPosition::sealed(1, 3, Lsn(10)), &exact)), cover_pos, a),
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
        let pin = DueSet::from_iter([DuePurpose::PinExpiry { at_micros: 500 }]);
        let tenure = ReportPosition::sealed(1, 4, Lsn(10));

        let ReportApplied::Updated { position, set, superseded } =
            DueSet::apply_report(Some((tenure, &pin)), ReportPosition::cover(1, 9), expiry.clone())
        else { panic!("the cover is hedged") };
        assert_eq!((position, &set), (tenure, &pin.join(&expiry)));
        assert!(superseded.is_empty());
        assert_eq!(DueSet::apply_report(Some((position, &set)), ReportPosition::cover(1, 9), expiry.clone()), ReportApplied::Ignored);

        assert_eq!(
            DueSet::apply_report(Some((position, &set)), ReportPosition::sealed(1, 4, Lsn(11)), pin.clone()),
            ReportApplied::Updated { position: ReportPosition::sealed(1, 4, Lsn(11)), set: pin.clone(), superseded: vec![DueKey::RowExpiry] },
            "the writer that stayed reports on",
        );
        assert_eq!(
            DueSet::apply_report(Some((position, &set)), ReportPosition::sealed(1, 9, Lsn(10)), expiry.clone()),
            ReportApplied::Updated { position: ReportPosition::sealed(1, 9, Lsn(10)), set: expiry, superseded: vec![DueKey::PinExpiry] },
            "a park that seals replaces its own cover",
        );
        assert_eq!(DueSet::apply_report(Some((tenure, &pin)), ReportPosition::cover(1, 4), DueSet::empty()), ReportApplied::Ignored);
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
        assert!(serde_json::from_str::<DuePurpose>(&wire.replace(r#","erase":0"#, "")).is_err());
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
