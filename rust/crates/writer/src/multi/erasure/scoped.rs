//! Home's ordered publication of scoped erases (SHARD-v2 R56 K7–K8).

use rtdb_history::edep::EdepCoverStamp;

use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};

use rtdb_fold_core::erasure::{EraseInflight, EraseMark};
use rtdb_fold_persisted::{catalog::OwedNotice, errors::ERASE_LEDGER, history::ScopedGrantEntry, ledger::erase_ledger::OwedEntry};
use rtdb_format::log_record::shard::{ScopedErase, ShardId};
use rtdb_index::kept_total::KeptTotalIdentity;
use rtdb_value::{
    coord::Version, error::{Anomaly, Result}, id::{Iid, TableRef}, timestamp::Timestamp,
};
use uuid::Uuid;

use super::ErasureView;

/// Publication inputs from the durable grant and its placement.
/// `shards` names every separate shard database at the granted cut, including those outside the participant set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopedEraseGrant {
    pub version: Version,
    pub time: Timestamp,
    pub erase_by: Timestamp,
    pub inflight: EraseInflight,
    pub durable: ScopedGrantEntry,
    pub shards: BTreeMap<ShardId, Uuid>,
    pub publishers: BTreeSet<ShardId>,
}

/// A definite outcome from a durable participant report or the coordinator's installed end.
/// The committed outcome carries the scope the Xact actually closed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScopedEraseOutcome {
    Commit(ScopedErase),
    Refuse,
    Void,
}

/// Exact evidence from one durable participant copy, keyed externally by its grant version and participant.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScopedEraseEvidence {
    pub erased: BTreeSet<(TableRef, Iid, u64)>,
    pub versions: BTreeSet<(TableRef, Iid, EraseMark)>,
    pub kept_totals: BTreeSet<KeptTotalIdentity>,
    pub purged_generations: rtdb_value::unit_digest::PurgedGenerations,
    pub edep_stamp: Option<u64>,
    pub edep_cover: Option<EdepCoverStamp>,
}

impl From<&OwedNotice> for ScopedEraseEvidence {
    fn from(notice: &OwedNotice) -> Self {
        Self {
            erased: notice.erased().iter().cloned().collect(),
            versions: notice.versions().iter().cloned().collect(),
            kept_totals: notice.kept_totals().clone(),
            purged_generations: notice.purged_generations().clone(),
            edep_stamp: notice.edep_stamp(),
            edep_cover: notice.edep_cover().cloned(),
        }
    }
}

struct OwedErase {
    grant: ScopedEraseGrant,
    outcome: Option<ScopedEraseOutcome>,
    reports: BTreeMap<ShardId, ScopedEraseEvidence>,
}

impl OwedErase {
    fn decide(&mut self, outcome: ScopedEraseOutcome) -> Result<()> {
        if matches!(&outcome, ScopedEraseOutcome::Commit(scope) if *scope != self.grant.durable.scope()) {
            return Err(invalid(self.grant.version, "The committed scoped erase differs from its durable grant"));
        }
        if let Some(recorded) = &self.outcome {
            if recorded != &outcome {
                return Err(invalid(self.grant.version, "Durable scoped erase outcomes disagree"));
            }
        } else {
            self.outcome = Some(outcome);
        }
        Ok(())
    }
}

/// Passive home state, rebuilt from the installed grant prefix and durable outcomes and reports.
/// The home seat serializes registration and publication for this database.
pub struct ScopedEraseLedger {
    database: Uuid,
    marked: Option<Version>,
    // Refused or void grants can settle without raising the masking mark.
    settled: Option<Version>,
    owed: BTreeMap<Version, OwedErase>,
}

struct ReadyErase {
    grant: ScopedEraseGrant,
    scope: ScopedErase,
    erased: Vec<(TableRef, Iid, u64)>,
    versions: Vec<(TableRef, Iid, EraseMark)>,
    kept_totals: BTreeSet<KeptTotalIdentity>,
    purged_generations: rtdb_value::unit_digest::PurgedGenerations,
    edep_stamp: Option<u64>,
    edep_cover: Option<EdepCoverStamp>,
}

impl ScopedEraseLedger {
    fn recover(
        database: Uuid, marked: Option<Version>, grants: impl IntoIterator<Item = ScopedEraseGrant>,
    ) -> Result<Self> {
        let mut ledger = Self { database, marked, settled: marked, owed: BTreeMap::new() };
        for grant in grants {
            ledger.register(grant)?;
        }
        Ok(ledger)
    }

    /// Registers a newly durable grant before its holds take effect.
    pub fn register(&mut self, grant: ScopedEraseGrant) -> Result<()> {
        let version = grant.version;
        if self.settled >= Some(version) { return Ok(()) }
        if !grant.durable.participants.contains(&grant.durable.coordinator)
            || grant.durable.units.is_empty() || grant.erase_by <= grant.time || grant.publishers.is_empty()
            || grant.publishers.iter().any(|publisher| !grant.durable.participants.contains(&publisher.0))
        {
            return Err(invalid(version, "A scoped erase grant needs its coordinator, closed units and a legal deadline"));
        }
        match self.owed.entry(version) {
            Entry::Vacant(slot) => {
                slot.insert(OwedErase { grant, outcome: None, reports: BTreeMap::new() });
            }
            Entry::Occupied(slot) if slot.get().grant == grant => {}
            Entry::Occupied(_) => return Err(invalid(version, "Durable scoped erase grants disagree")),
        }
        Ok(())
    }

    /// Records a definite outcome recovered through the coordinator's installed end.
    /// A refusal or void authorizes passage through this version without a ledger entry.
    pub fn observe_outcome(&mut self, version: Version, outcome: ScopedEraseOutcome) -> Result<()> {
        if self.settled >= Some(version) { return Ok(()) }
        self.owed.get_mut(&version).ok_or_else(|| unknown(version))?.decide(outcome)
    }

    /// Records a participant's authenticated report of its committed copy.
    /// A participant that closed the unit and found zero versions still reports the commit with empty evidence.
    pub fn report_commit(
        &mut self, version: Version, participant: ShardId, scope: ScopedErase, evidence: ScopedEraseEvidence,
    ) -> Result<()> {
        if self.settled >= Some(version) { return Ok(()) }
        let erase = self.owed.get_mut(&version).ok_or_else(|| unknown(version))?;
        if !erase.grant.durable.participants.contains(&participant.0) {
            return Err(invalid(version, "A scoped erase report came from outside its durable grant"));
        }
        let owner = erase.grant.shards.get(&participant).copied().unwrap_or(self.database);
        if evidence.kept_totals.iter().any(|total| total.database != *owner.as_bytes()) {
            return Err(invalid(version, "A scoped erase report confirmed a carry under another owner's database"));
        }
        if erase.reports.get(&participant).is_some_and(|first| first != &evidence) {
            return Err(invalid(version, "Two reports of the same scoped erase copy disagree"));
        }
        if let Some(stamp) = evidence.edep_stamp
            && erase.reports.values().filter_map(|report| report.edep_stamp).any(|previous| previous != stamp)
        {
            return Err(invalid(version, "Durable scoped erase shares disagree on the erasure dependency stamp"));
        }
        erase.decide(ScopedEraseOutcome::Commit(scope))?;
        erase.reports.entry(participant).or_insert(evidence);
        Ok(())
    }

    /// A successful Xact's acknowledgement waits until this mark reaches its version.
    pub fn marked_through(&self) -> Option<Version> { self.marked }

    fn next_ready(&mut self) -> Result<Option<ReadyErase>> {
        loop {
            let Some((&version, erase)) = self.owed.first_key_value() else { return Ok(None) };
            let Some(outcome) = erase.outcome.as_ref() else { return Ok(None) };
            match outcome {
                ScopedEraseOutcome::Refuse | ScopedEraseOutcome::Void => {
                    self.owed.pop_first();
                    self.settled = Some(version);
                }
                ScopedEraseOutcome::Commit(scope) if erase.reports.len() == erase.grant.durable.participants.len() => {
                    let reports = || erase.reports.values();
                    let mut purged_generations = rtdb_value::unit_digest::PurgedGenerations::default();
                    for report in reports() { purged_generations.join(&report.purged_generations); }
                    return Ok(Some(ReadyErase {
                        grant: erase.grant.clone(),
                        scope: scope.clone(),
                        erased: reports().flat_map(|report| report.erased.iter().cloned()).collect(),
                        versions: reports().flat_map(|report| report.versions.iter().cloned()).collect(),
                        kept_totals: reports().flat_map(|report| report.kept_totals.iter().cloned()).collect(),
                        edep_stamp: reports().find_map(|report| report.edep_stamp),
                        edep_cover: EdepCoverStamp::join_all(reports().filter_map(|report| report.edep_cover.as_ref()))?,
                        purged_generations,
                    }));
                }
                ScopedEraseOutcome::Commit(_) => return Ok(None),
            }
        }
    }

    fn published(&mut self, version: Version) {
        self.owed.remove(&version);
        self.marked = Some(version);
        self.settled = Some(version);
    }
}

impl ErasureView<'_> {
    /// Opens the publication book after home has read its installed end and recovered every durable scoped grant.
    /// Replay definite outcomes from the installed coordinator streams and redeliver the participants' durable reports.
    pub async fn recover_scoped_erases(
        &self, installed: impl IntoIterator<Item = ScopedEraseGrant> + Send,
    ) -> Result<ScopedEraseLedger> {
        let database = self.database.options.database;
        let marks = self.database.options.masking_marks.as_ref().ok_or_else(|| {
            Anomaly::from_code(ERASE_LEDGER, "Scoped erasure requires a durable masking mark")
        })?;
        let marked = marks.read(database).await?.erase.map(Version);
        if let Some(through) = marked {
            self.finish_mark_publication(through.0).await?;
        }
        ScopedEraseLedger::recover(database, marked, installed)
    }

    /// Writes and marks the ready prefix, stopping at the first uncertain grant or incomplete commit.
    /// Home is the single publisher; the mutable book remains exclusively borrowed through each mark write.
    pub async fn publish_scoped_erases(&self, owed: &mut ScopedEraseLedger) -> Result<Option<Version>> {
        let database = self.database.options.database;
        if owed.database != database {
            return Err(Anomaly::from_code(ERASE_LEDGER, "The scoped erase ledger belongs to a different home"));
        }
        let ledger = self.database.erase_ledger();
        while let Some(ready) = owed.next_ready()? {
            let grant = ready.grant;
            let position = grant.version.0;
            let lineage = std::iter::once(database)
                .chain(rtdb_unit_store::crypt::lineage::descendants(self.database.store.as_ref(), database).await?)
                .collect();
            let publication = self.database.flush_read().publications()?.publication();
            ledger.write_with_confirmed_kept_totals(publication.store.as_ref(), OwedEntry {
                position, t_e: grant.time, erase_by: grant.erase_by,
                erased: &ready.erased, versions: &ready.versions, units: &ready.scope.digests().collect::<Vec<_>>(),
                anchors: ready.scope.units.iter().copied().collect(),
                resolves: ready.scope.resolves.as_slice(), scope: lineage, shards: grant.shards.into_values().collect(),
                inflight: grant.inflight,
            }, ready.kept_totals, ready.purged_generations, ready.edep_stamp, ready.edep_cover.as_ref(),
                grant.publishers.into_iter().map(|publisher| publisher.0).collect()).await?;
            self.arm_after_erase(position).await?;
            self.arm_scoped_purge().await?;
            if self.publish_mask(&ledger, position).await? != position {
                return Err(invalid(grant.version, "Another erase publisher passed the scoped erase"));
            }
            owed.published(grant.version);
        }
        Ok(owed.marked_through())
    }

    async fn arm_scoped_purge(&self) -> Result<()> {
        use crate::due::{DuePurpose, DueSet, ReportPosition};
        if let Some(reporter) = &self.database.options.due_reporter {
            let set = DueSet::from_iter([DuePurpose::Erase { due_at_micros: None }]);
            reporter.report(self.database.options.database, ReportPosition::cover(0), &set).await?;
        }
        Ok(())
    }
}

fn unknown(version: Version) -> Anomaly {
    invalid(version, "A scoped erase outcome has no installed grant")
}

fn invalid(version: Version, message: &str) -> Anomaly {
    Anomaly::from_code(ERASE_LEDGER, format!("{message} at version {}", version.0))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn grant(at: u64) -> ScopedEraseGrant {
        ScopedEraseGrant {
            version: Version(at), time: Timestamp(at as i64), erase_by: Timestamp(100),
            inflight: EraseInflight::DEFAULT,
            durable: ScopedGrantEntry {
                coordinator: 1, participants: BTreeSet::from([1, 2]),
                units: vec![rtdb_value::unit_digest::UnitAnchorKey::from_parts(0x8190, rtdb_value::unit_digest::UnitDigest([4; 32]))], plan: [5; 32], resolves: Some(([6; 16], 3)),
            },
            publishers: BTreeSet::from([ShardId(1)]),
            shards: BTreeMap::from([(ShardId(1), Uuid::from_u128(11)), (ShardId(2), Uuid::from_u128(12)), (ShardId(3), Uuid::from_u128(13))]),
        }
    }

    fn scope() -> ScopedErase { grant(5).durable.scope() }

    #[test]
    fn scoped_generation_reports_join_by_the_highest_purged_generation() {
        use rtdb_value::unit_digest::GenerationUnit;
        let mut book = ScopedEraseLedger::recover(Uuid::nil(), None, [grant(5)]).unwrap();
        let unit = |generation| GenerationUnit { protection: [8; 32], generation };
        for (shard, generation) in [(ShardId(1), 7), (ShardId(2), 5)] {
            let evidence = ScopedEraseEvidence {
                purged_generations: [unit(generation)].into_iter().collect(),
                ..Default::default()
            };
            book.report_commit(Version(5), shard, scope(), evidence).unwrap();
        }
        assert_eq!(book.next_ready().unwrap().unwrap().purged_generations.get(&[8; 32]), Some(7));
    }

    #[test]
    fn scoped_erase_preserves_the_stamp_even_when_some_shares_found_no_rows() {
        let open = || ScopedEraseLedger::recover(Uuid::nil(), None, [grant(5)]).unwrap();
        let stamped = |stamp| ScopedEraseEvidence { edep_stamp: Some(stamp), ..Default::default() };
        let mut book = open();
        book.report_commit(Version(5), ShardId(1), scope(), stamped(42)).unwrap();
        assert!(book.report_commit(Version(5), ShardId(2), scope(), stamped(43)).is_err());
        assert!(book.next_ready().unwrap().is_none());
        book.report_commit(Version(5), ShardId(2), scope(), ScopedEraseEvidence::default()).unwrap();
        assert_eq!(book.next_ready().unwrap().unwrap().edep_stamp, Some(42));
    }

    #[test]
    fn scoped_erase_joins_all_admitted_covers_even_for_an_empty_owner() {
        use rtdb_history::edep::{EdepEntry, SurvivorPrefix};

        let cover = |bits| EdepCoverStamp::from_client(
            0, &[EdepEntry { prefix: SurvivorPrefix::new(bits, 1).unwrap(), version: 42 }], None,
        ).unwrap();
        let first = cover(0);
        let empty = cover(0x8000_0000);
        let mut book = ScopedEraseLedger::recover(Uuid::nil(), None, [grant(5)]).unwrap();
        let row = (TableRef::new("public", "t"), Iid([6; 16]), 1);
        book.report_commit(Version(5), ShardId(1), scope(), ScopedEraseEvidence {
            erased: BTreeSet::from([row]), edep_cover: Some(first.clone()), ..Default::default()
        }).unwrap();
        assert!(book.next_ready().unwrap().is_none());
        book.report_commit(Version(5), ShardId(2), scope(), ScopedEraseEvidence {
            edep_cover: Some(empty.clone()), ..Default::default()
        }).unwrap();
        let ready = book.next_ready().unwrap().unwrap();
        assert_eq!(ready.erased.len(), 1);
        assert_eq!(ready.edep_cover, Some(first.join(&empty).unwrap()));
    }

    #[test]
    fn scoped_erase_waits_for_lower_outcomes_and_every_participant_report() {
        let mut book = ScopedEraseLedger::recover(Uuid::nil(), Some(Version(2)), [grant(9), grant(5)]).unwrap();
        for shard in [ShardId(1), ShardId(2)] {
            book.report_commit(Version(9), shard, scope(), ScopedEraseEvidence::default()).unwrap();
        }
        assert!(book.next_ready().unwrap().is_none());
        book.observe_outcome(Version(5), ScopedEraseOutcome::Commit(scope())).unwrap();
        let table = TableRef::new("public", "t");
        let version = (table, Iid([6; 16]), EraseMark { time: Timestamp(1), version: 0, ordinal: 2 });
        let evidence = ScopedEraseEvidence { versions: BTreeSet::from([version.clone()]), ..Default::default() };
        for _ in 0..2 {
            book.report_commit(Version(5), ShardId(1), scope(), evidence.clone()).unwrap();
        }
        assert!(book.next_ready().unwrap().is_none());
        book.report_commit(Version(5), ShardId(2), scope(), ScopedEraseEvidence::default()).unwrap();
        let entry = book.next_ready().unwrap().unwrap();
        assert_eq!((entry.grant.version, entry.grant.time, entry.versions), (Version(5), Timestamp(5), vec![version]));
        assert_eq!(entry.grant.shards, grant(5).shards);
        assert_eq!(entry.scope.digests().collect::<Vec<_>>(), vec![[4; 32]]);
        assert_eq!(entry.scope.resolves, Some(([6; 16], 3)));
        assert_eq!(book.marked_through(), Some(Version(2)));
        assert_eq!(book.next_ready().unwrap().unwrap().grant.version, Version(5));
        book.published(Version(5));
        assert_eq!(book.next_ready().unwrap().unwrap().grant.version, Version(9));
    }

    #[test]
    fn scoped_erase_recovery_skips_marked_and_definitely_aborted_grants() {
        let mut book = ScopedEraseLedger::recover(
            Uuid::nil(), Some(Version(3)), [grant(3), grant(5), grant(7), grant(9)],
        ).unwrap();
        book.observe_outcome(Version(5), ScopedEraseOutcome::Refuse).unwrap();
        book.observe_outcome(Version(7), ScopedEraseOutcome::Void).unwrap();
        assert!(book.next_ready().unwrap().is_none());
        assert_eq!(book.marked_through(), Some(Version(3)));
        for shard in [ShardId(1), ShardId(2)] {
            book.report_commit(Version(9), shard, scope(), ScopedEraseEvidence::default()).unwrap();
        }
        assert_eq!(book.next_ready().unwrap().unwrap().grant.version, Version(9));
        book.published(Version(9));
        book.report_commit(Version(9), ShardId(1), scope(), ScopedEraseEvidence::default()).unwrap();
        assert!(book.next_ready().unwrap().is_none());
        assert_eq!(book.marked_through(), Some(Version(9)));
    }

    #[test]
    fn scoped_erase_rejects_ungranted_and_inconsistent_reports() {
        let mut book = ScopedEraseLedger::recover(Uuid::nil(), None, [grant(5)]).unwrap();
        let empty = ScopedEraseEvidence::default();
        assert!(book.report_commit(Version(9), ShardId(1), scope(), empty.clone()).is_err());
        assert!(book.report_commit(Version(5), ShardId(3), scope(), empty.clone()).is_err());
        let other_origin = ScopedErase { resolves: None, ..scope() };
        assert!(book.report_commit(Version(5), ShardId(1), other_origin, empty.clone()).is_err());
        let other_plan = ScopedErase { plan: [7; 32], ..scope() };
        assert!(book.observe_outcome(Version(5), ScopedEraseOutcome::Commit(other_plan)).is_err());
        assert!(book.next_ready().unwrap().is_none());
        book.report_commit(Version(5), ShardId(1), scope(), empty.clone()).unwrap();
        assert!(book.observe_outcome(Version(5), ScopedEraseOutcome::Void).is_err());
        let changed = ScopedEraseEvidence { erased: BTreeSet::from([(TableRef::new("public", "t"), Iid([1; 16]), 1)]), ..Default::default() };
        assert!(book.report_commit(Version(5), ShardId(1), scope(), changed).is_err());
        book.report_commit(Version(5), ShardId(2), scope(), empty).unwrap();
        assert!(book.next_ready().unwrap().unwrap().erased.is_empty());
    }

    #[test]
    fn scoped_erase_validates_and_keeps_each_participants_owned_confirmations() {
        let mut book = ScopedEraseLedger::recover(Uuid::nil(), None, [grant(5)]).unwrap();
        let total = KeptTotalIdentity {
            database: *Uuid::from_u128(12).as_bytes(), table: TableRef::new("public", "t"),
            index: "total".into(), generation: 1, projection: [3; 32],
        };
        let evidence = ScopedEraseEvidence { kept_totals: BTreeSet::from([total.clone()]), ..Default::default() };
        assert!(book.report_commit(Version(5), ShardId(1), scope(), evidence.clone()).is_err());
        book.report_commit(Version(5), ShardId(1), scope(), ScopedEraseEvidence::default()).unwrap();
        book.report_commit(Version(5), ShardId(2), scope(), evidence).unwrap();
        assert_eq!(book.next_ready().unwrap().unwrap().kept_totals, BTreeSet::from([total]));
    }
}
