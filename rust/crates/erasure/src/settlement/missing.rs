//! Names the lines of an erase's receipt whose evidence is not there.
//!
//! [`ErasureRecords::settlement`] decides alone whether an erase settled, and it stops at the first line that is open. This only
//! names all of them for a person, so it reads on. An erase that it finds nothing open of is still not settled by it.

#[path = "missing_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod missing_step;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_erase_ledger::{erase_ledger, purge_archive::GaveUp};
use rtdb_reclaim_ledger::collection::CollectionRecords;
use rtdb_erase_ledger::purge::{DurableSettlement, MemberDischarge, MissingLine};
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::{error::Result, timestamp::Timestamp};

use super::{CommittedErase, ErasureRecords, MemberPurge, durable_settlement, lost_regions::LostRegions};
use crate::{progress::{EraseEvidence, EraseProgressRecords}, receipt::Owed};

fn line_of(owed: Owed) -> MissingLine {
    match owed {
        Owed::Unread => MissingLine::Undated,
        Owed::Rewrite { database } | Owed::StagingHeld { database } => MissingLine::Rewrite { database: DatabaseId(database) },
        Owed::Disposal { database } => MissingLine::Disposal { database: DatabaseId(database) },
        Owed::Shredding { .. } => MissingLine::Recovery,
    }
}

fn add_log_lines(purge: &MemberPurge, missing: &mut BTreeSet<MissingLine>) {
    for (&database, log) in &purge.logs {
        let database = DatabaseId::from_uuid(database);
        let (held, images) = missing_step::log_lines(log.hold(database).is_some(), log.facts.images_retired.is_some());
        if held { missing.insert(MissingLine::Log { database }); }
        if images { missing.insert(MissingLine::Images { database }); }
    }
}

impl ErasureRecords<'_> {
    fn issuer_lines(&self, committed: &CommittedErase, evidence: &EraseEvidence, missing: &mut BTreeSet<MissingLine>) {
        let issuer = DatabaseId::from_uuid(self.issuer);
        let entry = committed.entry();
        self.recovery_lines(committed, evidence, missing);
        Self::root_lines(evidence, missing);
        if evidence.owes_search(self.issuer, committed.position(), entry) {
            missing.insert(MissingLine::Search { database: issuer });
        }
    }

    fn recovery_lines(&self, committed: &CommittedErase, evidence: &EraseEvidence, missing: &mut BTreeSet<MissingLine>) {
        let issuer = DatabaseId::from_uuid(self.issuer);
        let entry = committed.entry();
        let same_bucket = entry.recovery_bucket.as_deref() == self.store.recovery_bucket();
        if missing_step::recovery(same_bucket, evidence.recovery_settled()) { missing.insert(MissingLine::Recovery); }
        if missing_step::files(evidence.covered.contains_key(&self.issuer)) {
            missing.insert(MissingLine::Files { database: issuer });
        }
    }

    fn root_lines(evidence: &EraseEvidence, missing: &mut BTreeSet<MissingLine>) {
        missing.extend(evidence.owed_roots.keys().filter(|database| evidence.database_owes_a_root(**database))
            .map(|database| MissingLine::Root { database: DatabaseId::from_uuid(*database) }));
    }

    async fn subject_lines(
        &self, committed: &CommittedErase, evidence: &EraseEvidence, missing: &mut BTreeSet<MissingLine>,
    ) -> Result<()> {
        let position = committed.position();
        let (_, subjects) = erase_ledger::subjects(self.store, self.domain, self.issuer, position).await?;
        let mask = erase_ledger::family_mask_digest(self.issuer, &committed.entry().units, &subjects);
        let retired = self.retired_models(position, evidence, &subjects);
        let (audit, routers) = missing_step::subject_lines(evidence.audited_under(&mask), retired.is_some());
        if audit { missing.insert(MissingLine::Audit); }
        if routers { missing.insert(MissingLine::Routers); }
        Ok(())
    }

    fn member_lines(
        &self, entry: &erase_ledger::Entry, by_unit: bool, evidence: &EraseEvidence,
        settlement: &DurableSettlement, missing: &mut BTreeSet<MissingLine>,
    ) {
        let issuer = DatabaseId::from_uuid(self.issuer);
        missing.extend(evidence.rewrite_retired.iter().map(|database| DatabaseId(*database))
            .filter(|database| missing_step::disposal(matches!(settlement.members.get(database), Some(MemberDischarge::Disposed { .. }))))
            .map(|database| MissingLine::Disposal { database }));
        let scope = entry.scope().into_iter().filter(|_| by_unit).map(DatabaseId::from_uuid);
        missing.extend(evidence.claimed_members().into_iter().map(DatabaseId).chain(scope)
            .filter(|database| missing_step::rewrite(*database == issuer, settlement.members.contains_key(database)))
            .map(|database| MissingLine::Rewrite { database }));
    }

    async fn log_lines(
        &self, position: u64, evidence: EraseEvidence, later: impl Iterator<Item = (u64, EraseEvidence)>,
        missing: &mut BTreeSet<MissingLine>,
    ) -> Result<()> {
        let mut purge = MemberPurge::read(self, position, evidence).await?;
        for (at, evidence) in later {
            purge.include(MemberPurge::read(self, at, evidence).await?)?;
        }
        add_log_lines(&purge, missing);
        Ok(())
    }

    /// Every line of the receipt of `committed` that is open. Never empty: the caller asks it of an erase that did not settle.
    pub(crate) async fn missing_lines(&self, committed: &CommittedErase) -> Result<BTreeSet<MissingLine>> {
        let (position, entry) = (committed.basis.position(), committed.entry());
        let evidence = EraseProgressRecords::new(self.store, self.domain).evidence(self.issuer, position).await?;
        let mut missing = BTreeSet::new();
        let by_unit = super::settlement_step::originates(entry.units.len(), entry.resolves.len());
        let family = self.family_lines(position, entry, &evidence, by_unit, &mut missing).await?;
        self.issuer_lines(committed, &evidence, &mut missing);
        self.subject_lines(committed, &evidence, &mut missing).await?;
        let settlement = durable_settlement(position, &evidence, family.as_ref().map(|(receipt, _)| receipt));
        self.member_lines(entry, by_unit, &evidence, &settlement, &mut missing);
        let later = family.into_iter().flat_map(|(_, later)| later);
        self.log_lines(position, evidence, later, &mut missing).await?;
        if self.resolutions_settled(position, entry, &settlement).await?.is_none() { missing.insert(MissingLine::Resolutions); }
        missing.extend(LostRegions::read(self.store, self.issuer).await?.outstanding.iter()
            .map(|lost| MissingLine::LostRegion { region: lost.region().to_owned() }));
        if missing_step::undated(missing.len()) { missing.insert(MissingLine::Undated); }
        Ok(missing)
    }

    async fn family_lines(
        &self, position: u64, entry: &erase_ledger::Entry, evidence: &EraseEvidence, by_unit: bool, missing: &mut BTreeSet<MissingLine>,
    ) -> Result<Option<super::PaidWindow>> {
        if !by_unit { return Ok(None); }
        match self.family_receipt(position, entry, evidence).await? {
            Ok(receipt) => Ok(Some(receipt)),
            Err(owed) => {
                missing.insert(line_of(owed));
                Ok(None)
            }
        }
    }

    /// Publishes the receipt of `committed` where the erase settled, and answers whether one stands. The disposal of the issuer
    /// asks, so no invitation is armed: a pass that stops in between is repeated.
    pub(crate) async fn publish_settled(&self, committed: &CommittedErase) -> Result<bool> {
        use crate::purge::ErasureState;
        if self.published(committed).await?.is_some() { return Ok(true); }
        let judged = self.debts(committed).await?;
        let Some(state) = self.purged_candidate(committed).await? else { return Ok(false) };
        let answered = self.archive_settled(committed.basis.position(), committed, judged, state, std::future::ready(Ok(()))).await?;
        Ok(matches!(answered, ErasureState::Purged { .. }))
    }

    pub(super) async fn purged_candidate(&self, committed: &CommittedErase) -> Result<Option<crate::purge::ErasureState>> {
        use crate::purge::ErasureState;
        let reading = match self.state(committed.basis, committed, |_| 0).await {
            Ok(state) => {
                let purged = matches!(state, ErasureState::Purged { .. });
                Ok((state, purged))
            }
            Err(error) => {
                let held = error.code == crate::errors::ERASE_STAGING_HELD;
                Err((error, held))
            }
        };
        missing_step::candidate(reading)
    }

    /// Stores that the receipt of `committed` can not be made, with the lines that are `missing`, where the receipt is given up.
    /// `judged` is the count of [`Self::debts`] that was read before the lines. A status on another node can have published the
    /// receipt since, and a relative can have owed a root. Then nothing is stored. A store without marks keeps no last word.
    pub(crate) async fn record_unproven(
        &self, committed: &CommittedErase, missing: BTreeSet<MissingLine>, judged: u64,
    ) -> Result<Option<GaveUp>> {
        let (Some(marks), Some(archive)) = (self.marks, self.purge_archive()) else { return Ok(None) };
        let basis = committed.basis;
        match archive.give_up(self.issuer, basis.position(), judged).await? {
            GaveUp::GivenUp => {}
            stays @ (GaveUp::Published | GaveUp::OwedSince) => return Ok(Some(stays)),
        }
        marks.unproven().record(self.issuer, basis.position(), &Self::unproven_record(committed, missing)).await?;
        Ok(Some(GaveUp::GivenUp))
    }

    fn unproven_record(committed: &CommittedErase, missing: BTreeSet<MissingLine>) -> rtdb_erase_ledger::unproven::UnprovenErase {
        let (basis, entry) = (committed.basis, committed.entry());
        rtdb_erase_ledger::unproven::UnprovenErase {
            erased: rtdb_storage_encoding::coord::TimedCut { basis, system_time: entry.t_e },
            target: super::settlement_step::target(rtdb_domain::erasure_time::purge_target(entry.t_e), entry.erase_by),
            erase_by: entry.erase_by,
            erase_ordinals: entry.erase_ordinals.clone(), missing,
        }
    }

    /// How many roots relatives owed to `committed`. Read it before [`Self::state`] and [`Self::missing_lines`].
    pub async fn debts(&self, committed: &CommittedErase) -> Result<u64> {
        match self.purge_archive() {
            Some(archive) => archive.debts(self.issuer, committed.basis.position()).await,
            None => Ok(0),
        }
    }

    /// Each relative that published a root after the last word on the erase at `position` and still can hold what the erase
    /// covers, with the time since when. It is settled once an audit judged the roots or the relative is gone. The progress goes
    /// only once no relative reads it.
    pub(super) async fn owed_since_the_last_word(&self, position: u64) -> Result<BTreeMap<DatabaseId, Timestamp>> {
        let Some(archive) = self.purge_archive() else { return Ok(BTreeMap::new()) };
        let late = archive.owed_late(self.issuer, position).await?;
        if !missing_step::read_late_roots(late.len()) { return Ok(late); }
        let evidence = EraseProgressRecords::new(self.store, self.domain).evidence(self.issuer, position).await?;
        self.open_late_roots(late, &evidence).await
    }

    async fn open_late_roots(
        &self, late: BTreeMap<DatabaseId, Timestamp>, evidence: &EraseEvidence,
    ) -> Result<BTreeMap<DatabaseId, Timestamp>> {
        let ledger = CollectionRecords::new(self.store);
        let mut open = BTreeMap::new();
        for (database, since) in late {
            if !evidence.database_owes_a_root(database.uuid()) { continue; }
            let disposal = ledger.disposal_settled(database.uuid()).await;
            if let Some(since) = missing_step::resolve_late(since, disposal)? {
                open.insert(database, since);
            }
        }
        Ok(open)
    }

    /// Whether an earlier pass gave up the receipt of `committed` for good.
    pub(crate) async fn receipt_given_up(&self, committed: &CommittedErase) -> Result<bool> {
        match self.purge_archive() {
            Some(archive) => archive.given_up(self.issuer, committed.basis.position()).await,
            None => Ok(false),
        }
    }

    /// Whether the last word on the erase at `position` is stored.
    pub(crate) async fn has_last_word(&self, position: u64) -> Result<bool> { Ok(self.last_word(position).await?.is_some()) }
}
