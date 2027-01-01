//! The state of an erase as its issuer reports it (SHARD-v2 R53, R5c), read from the erase ledger and the progress records
//! alone, so no member database is woken for it.
//!
//! An erase is pending until it is purged in every region and in every database it reached, and then purged with the
//! receipt's evidence: the router retirements and kept totals it lists and the evidence of every member's purge.
//! A durable staging hold has its own refusal; all other owed work leaves the erase pending.
//! A family imported from a lost region stays pending and names that region ([`source_region`]) until an operator's signed
//! statement that its storage is destroyed is on record.

mod carried;
pub(crate) mod lost_regions;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod member_log;
mod missing;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod source_region;
#[path = "settlement_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settlement_step;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_erase_ledger::{erase_ledger::{self, Entry, MaskingMarks, PunctureLeft}, purge_archive::{ArchivedPurge, PurgeArchive}, retirement, unproven::UnprovenErase};
use rtdb_index::{generation::RouterRetirement, kept_total::KeptTotalIdentity};
use rtdb_reclaim_ledger::collection::CollectionRecords;
use crate::purge::{DurablePurge, ErasureState, LogReview, PurgeFacts};
use rtdb_erase_ledger::purge::{DurableSettlement, FramesHeld, LogHold, MemberDischarge, PurgeEvidence, Retirement};
use rtdb_unit_store::unit_store::UnitStore;
use {rtdb_storage_encoding::coord::{Cut as Basis, DatabaseId, TimedCut, Version}, rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_history::settle::record_at};
use uuid::Uuid;

use self::{lost_regions::{LostRegions, outstanding_since}, source_region::{PurgeStanding, purge_standing}};
use crate::progress::{EraseEvidence, EraseProgressRecords, RewriteWork};
use crate::receipt::{Discharge, FamilyReceipt, Owed, Position, settle, standing::{Archived, Claim, Shown, still_stands}};

type PaidWindow = (FamilyReceipt, Vec<(u64, EraseEvidence)>);
type LaterJobs = BTreeMap<u64, (BTreeSet<[u8; 32]>, EraseEvidence, bool)>;

/// An erase whose ledger entry is covered by its issuer's publication boundary.
pub struct CommittedErase { basis: Basis, entry: Entry }

impl CommittedErase {
    pub fn entry(&self) -> &Entry { &self.entry }

    pub(crate) fn position(&self) -> u64 { self.basis.position() }
}

/// What a published receipt answers.
fn purged(receipt: ArchivedPurge) -> ErasureState {
    let ArchivedPurge { erased, observed, target, erase_by, evidence, .. } = receipt;
    ErasureState::Purged { erased, observed, target, erase_by, evidence }
}

/// What stays of an erase once retirement has collected its ledger entry.
pub struct RetiredErase {
    pub state: ErasureState,
    pub erase_ordinals: BTreeSet<u32>,
}

/// What still speaks for an erase whose issuer may have ended.
pub enum KeptErase {
    /// The published receipt. It outlives the issuer, with its ledger and its keys.
    Receipt(RetiredErase),
    /// The issuer ended without the evidence for a receipt, and the record names each line that is missing.
    Unproven(RetiredErase),
    /// The entry of its ledger, which stays while a relative reads it.
    Entry(Box<CommittedErase>),
}

/// The durable erase records of one issuing database: its ledger entries, masking marks, retirement records, purge
/// archive and erase progress records.
pub struct ErasureRecords<'a> {
    store: &'a UnitStore,
    domain: &'a str,
    issuer: Uuid,
    marks: Option<&'a MaskingMarks>,
}

impl<'a> ErasureRecords<'a> {
    /// `marks` are the issuer's masking marks where its writer publishes them; without them an erase is committed once its
    /// ledger entry is written.
    pub fn new(store: &'a UnitStore, domain: &'a str, issuer: Uuid, marks: Option<&'a MaskingMarks>) -> Self {
        Self { store, domain, issuer, marks }
    }

    /// The erase at `position`, once its ledger entry is committed.
    pub async fn committed(&self, position: u64) -> Result<Option<CommittedErase>> {
        let entry = match self.marks {
            Some(marks) => marks.committed_entry(self.store, self.issuer, position).await,
            None => erase_ledger::written_entry(self.store, self.domain, self.issuer, position).await,
        }?;
        Ok(entry.map(|entry| CommittedErase { basis: Basis::new(self.issuer.into_bytes(), position), entry }))
    }

    /// Whether the erase at `position` waits for an audit: the newest one failed, a pass wrote after it, or a relative owes a root.
    pub async fn audit_owed(&self, position: u64) -> Result<bool> {
        Ok(EraseProgressRecords::new(self.store, self.domain).evidence(self.issuer, position).await?.waits_for_audit())
    }

    fn purge_archive(&self) -> Option<PurgeArchive<'a>> {
        self.marks.map(|marks| marks.purge_archive(self.store))
    }

    /// The archived purged state of the erase at `position`, once retirement has collected its ledger entry.
    pub async fn retired(&self, position: u64) -> Result<Option<RetiredErase>> {
        let Some(retired) = retirement::at(self.store, self.domain, self.issuer, position).await? else {
            return Ok(None);
        };
        let archive = self.purge_archive().ok_or_else(retirement::erase_retired)?;
        let mut archived = archive.read(self.issuer, position).await?.ok_or_else(retirement::erase_retired)?;
        archived.evidence.retired = Some(Retirement { floor: retired.floor, digest: retired.digest });
        let erase_ordinals = std::mem::take(&mut archived.erase_ordinals);
        Ok(Some(RetiredErase { state: purged(archived), erase_ordinals }))
    }

    /// What a relative of the issuer can still say of the erase at `position`. `None` where no erase was committed there, and where
    /// the disposal of the issuer took the entry without a last word. The receipt is asked first, because the ledger
    /// ends with its issuer. It does not say whether the entry was retired.
    pub async fn kept(&self, position: u64) -> Result<Option<KeptErase>> {
        if let Some(last) = self.last_word(position).await? { return Ok(Some(last)); }
        match self.committed(position).await {
            Ok(entry) => Ok(entry.map(|entry| KeptErase::Entry(Box::new(entry)))),
            // An entry can go once the last word on its erase is stored, so that is asked again before anything is concluded.
            Err(error) => self.kept_after_refusal(position, error).await,
        }
    }

    async fn kept_after_refusal(&self, position: u64, error: Anomaly) -> Result<Option<KeptErase>> {
        if let Some(last) = self.last_word(position).await? { return Ok(Some(last)); }
        let swept = crate::storage::ledger_sweep_begun(self.store, self.issuer).await?;
        settlement_step::unread_after_sweep(swept, error)
    }

    /// The published receipt of the erase at `position`, or the record that it can not be proved. Both outlive the ledger.
    async fn last_word(&self, position: u64) -> Result<Option<KeptErase>> {
        if let Some(receipt) = self.receipt(position).await? { return Ok(Some(KeptErase::Receipt(receipt))); }
        let Some(marks) = self.marks else { return Ok(None) };
        let Some(record) = marks.unproven().read(self.issuer, position).await? else { return Ok(None) };
        let UnprovenErase { erased, target, erase_by, erase_ordinals, missing } = record;
        let may_remain = self.owed_since_the_last_word(position).await?;
        Ok(Some(KeptErase::Unproven(RetiredErase {
            state: ErasureState::Unproven { erased, target, erase_by, missing, may_remain }, erase_ordinals,
        })))
    }

    async fn receipt(&self, position: u64) -> Result<Option<RetiredErase>> {
        let Some(archive) = self.purge_archive() else { return Ok(None) };
        Ok(archive.read(self.issuer, position).await?.map(|mut archived| {
            let erase_ordinals = std::mem::take(&mut archived.erase_ordinals);
            RetiredErase { state: purged(archived), erase_ordinals }
        }))
    }

    /// The answer of the published receipt of `committed`, while its ledger entry stands. It is final: a person who was
    /// told that an erase is purged is never told later that it is pending. A swap that lands late, or a successor of a
    /// member that was lost later, still owes a review. That review holds the ledger entry back and changes no answer.
    ///
    /// No restore needs a condition here, in place, parked or into a kept fork. The erase ledger lies outside every
    /// restored head, so a read of the restored database admits the closure of the erase before it opens a row
    /// (`rtdb_adapter_feeds::read::ReadAdmission::mask`), and a restore (`rtdb_writer::Forks::restore_to`) puts a cap over the
    /// head and undoes no erase. The local cut of a seated writer (`local_committed_head`) reads no ledger itself. It has
    /// the masks that the writer read last (`rtdb_writer::exact_mirror::VerifiedExactState`), not those of the head:
    /// a writer that opens again reads its own ledger before `start_writer` seats it, `finish_owed_erasure` reads it again
    /// while the newest folded erase is ahead of that reading, and an erase of a running writer publishes the mirror again
    /// before it is acknowledged. A restore to or below an erase whose entry was already retired is refused
    /// ([`retirement::require_lineage_basis`]), and so is one of a fork to or below the version at which it took such an erase
    /// over from an ancestor.
    ///
    /// The receipt also waited for every root that the restore window or a fork keeps. Only a bucket that somebody sets
    /// back outside RTDB can bring content back, and that is an incident for an operator.
    pub async fn published(&self, committed: &CommittedErase) -> Result<Option<ErasureState>> {
        let Some(archive) = self.purge_archive() else { return Ok(None) };
        Ok(archive.published(self.issuer, committed.basis.position(), committed.entry()).await?.map(purged))
    }

    /// Whether the erase at `position` settled (SHARD-v2 §2, R1), by the settlement [`Self::state`] reports `Purged` by. Its
    /// issuer says so only from the published receipt ([`Self::archive_settled`]). An erase with no committed entry has none.
    pub async fn purge_landed(&self, position: u64) -> Result<bool> { Ok(self.settled_at(position).await?.is_some()) }

    /// When the erase at `position` settled ([`Self::purge_landed`]), `None` while it has not.
    async fn settled_at(&self, position: u64) -> Result<Option<Timestamp>> {
        if let Some(retired) = self.retired(position).await? { return Ok(Self::observed(retired.state)); }
        let Some(committed) = self.committed(position).await? else { return Ok(None) };
        Ok(self.purged_candidate(&committed).await?.and_then(Self::observed))
    }

    fn observed(state: ErasureState) -> Option<Timestamp> {
        match state {
            ErasureState::Purged { observed, .. } => Some(observed),
            ErasureState::Pending { .. } | ErasureState::Unproven { .. } => None,
        }
    }

    fn check_cut(&self, erased: Basis, committed: &CommittedErase) -> Result<()> {
        if settlement_step::foreign_cut(erased == committed.basis, erased.database_id() == self.issuer.into_bytes()) {
            return Err(Anomaly::from_code(crate::errors::ERASE_PROGRESS, "The committed erase belongs to a different cut"));
        }
        Ok(())
    }

    /// The state of the committed erase at `erased`. It is purged only once every line of its receipt settled, and dated
    /// by the latest of them ([`rtdb_history::settle::record_at`]); until then it is pending.
    /// The erase's admission time and legal deadline are those its ledger entry recorded before the erase was acknowledged.
    /// Of a family imported from lost regions it says pending and names each that is not stated destroyed, once everything
    /// here is destroyed.
    pub async fn state(
        &self, erased: Basis, committed: &CommittedErase, backups: impl FnOnce(Timestamp) -> u64,
    ) -> Result<ErasureState> {
        self.check_cut(erased, committed)?;
        let entry = committed.entry();
        let position = erased.position();
        let erased = TimedCut { basis: erased, system_time: entry.t_e };
        // A purge target the arming rule refuses is no earlier than the legal deadline: it reports that alone. The target
        // runs from the commit and the deadline from the request, so the deadline of an old request can come first.
        let erase_by = entry.erase_by;
        let target = settlement_step::target(rtdb_domain::erasure_time::purge_target(entry.t_e), erase_by);
        // The issuer's committed entry is the family mask: every member's reads admit it without resolving the erase.
        let family_masked = true;
        let settled = match self.settlement(position, entry).await? {
            Settlement::Purged(settled) => settled,
            Settlement::Pending => return Ok(ErasureState::Pending {
                erased, target, erase_by, family_masked, replica_unavailable_regions: Default::default(),
            }),
            Settlement::StagingHeld => return Err(Anomaly::from_code(crate::errors::ERASE_STAGING_HELD,
                "Staging or unretired payload keys still hold the erase's purge receipt")),
        };
        let parts = settled.parts;
        let evidence = self.purge_evidence(erased, backups(erased.system_time), settled);
        self.answered(erased, entry, target, evidence, parts).await
    }

    /// The evidence of what this store settled for the erase at `erased`.
    fn purge_evidence(&self, erased: TimedCut, backups: u64, settled: Settled) -> PurgeEvidence {
        let Settled { routers, kept_totals, purge, settlement, family_mask_digest, .. } = settled;
        let issuer = DatabaseId::from_uuid(self.issuer);
        let databases = std::iter::once(issuer).chain(purge.logs.keys().copied()
            .filter(|db| *db != self.issuer).map(DatabaseId::from_uuid)).collect();
        let log_holds = purge.logs.iter().filter_map(|(&database, log)| log.hold(DatabaseId::from_uuid(database))).collect();
        let logs = purge.logs.iter().map(|(&database, log)| (DatabaseId::from_uuid(database), LogReview {
            logged: log.facts.logged, frames_destroyed_at: log.facts.frames_destroyed.map(Timestamp),
            images_retired_at: log.facts.images_retired.map(Timestamp),
        })).collect();
        let mut evidence = purge.progress;
        evidence.audited.extend(evidence.physical_reviews.iter().map(|(at, digest)| {
            format!("review:{at:016x}:{}", rtdb_storage_encoding::ordered_hex::hex_bytes(digest))
        }));
        let routers_at = record_at(routers.iter().map(|retirement| evidence.router_retired_at.get(retirement).copied().map(Timestamp)));
        PurgeFacts {
            erased, databases,
            backups, pages: evidence.patched,
            derived: evidence.sketch_pages, sections: evidence.index_sections, settled: evidence.audits.passed_at().map(Timestamp),
            audited: &evidence.audited, routers: &routers, routers_at, kept_totals,
            family_mask_digest: Some(family_mask_digest),
            durable: Some(DurablePurge {
                logs, log_holds,
                punctured: evidence.punctured, landed: &evidence.landed, judged: &evidence.judged,
                keyrings: evidence.keyrings_digest(), landings_judged: purge.landings_judged,
                recovery_history: self.store.has_recovery_history(), settlement,
            }),
        }.evidence()
    }

    /// The answer for an erase whose own store settled with `evidence`, once the regions that were lost are asked too.
    async fn answered(
        &self, erased: TimedCut, entry: &Entry, target: Timestamp, mut evidence: PurgeEvidence, parts: Timestamp,
    ) -> Result<ErasureState> {
        let erase_by = entry.erase_by;
        // The record that waits for its evidence: a line that is pending, or settled without a recorded time, keeps the
        // erase pending, and the receipt is dated by its latest line, never before one.
        // A lost region stated destroyed is one more line of it, and every other one is outstanding.
        let lost = LostRegions::read(self.store, self.issuer).await?;
        evidence.erasure_assurance = self.store.keys().lineages()?.erasure_assurance().await?;
        evidence.lost_regions = lost.destroyed;
        let settled = evidence.record_at();
        match (purge_standing(settled.is_some(), !lost.outstanding.is_empty()), settled) {
            (PurgeStanding::Purged, Some(observed)) => Ok(ErasureState::Purged {
                erased, observed: Timestamp(settlement_step::later(observed.0, parts.0)), target, erase_by, evidence,
            }),
            (standing, _) => {
                let regions = if standing == PurgeStanding::SourceOutstanding { outstanding_since(lost.outstanding) } else { BTreeMap::new() };
                Ok(ErasureState::Pending { erased, target, erase_by, family_masked: true, replica_unavailable_regions: regions })
            }
        }
    }

    /// The answer for `committed`, whose live settlement is `state`, read after the count `judged` of [`Self::debts`]: purged only once its receipt is published, and then
    /// what that receipt says, which another caller may have published first. A store without masking marks keeps no
    /// archive, and its live settlement is the answer.
    /// Either the armed worker or this caller can complete publication of the exact proposal.
    pub async fn archive_settled(
        &self, position: u64, committed: &CommittedErase, judged: u64, state: ErasureState, arm: impl Future<Output = Result<()>>,
    ) -> Result<ErasureState> {
        let Some(archive) = self.purge_archive() else { return Ok(state) };
        let ErasureState::Purged { erased, observed, target, erase_by, evidence } = state else { return Ok(state) };
        Self::check_proposal(committed, erased, position)?;
        let receipt = ArchivedPurge {
            recovery_bucket: committed.entry().recovery_bucket.clone(), erase_ordinals: committed.entry().erase_ordinals.clone(),
            erased, observed, target, erase_by, evidence,
        };
        let pending = ErasureState::Pending {
            erased, target, erase_by, family_masked: true, replica_unavailable_regions: Default::default(),
        };
        if !receipt.is_settled() { return Ok(pending); }
        archive.prepare(self.issuer, position, committed.entry(), receipt, judged).await?;
        arm.await?;
        self.publish_prepared(&archive, position, committed, pending).await
    }

    /// Publishes the prepared proposal for `committed`, or withdraws it where the erase owes an audit again.
    async fn publish_prepared(
        &self, archive: &PurgeArchive<'_>, position: u64, committed: &CommittedErase, pending: ErasureState,
    ) -> Result<ErasureState> {
        // An audit that failed since `state` was read recorded that first and withdraws the proposal after it, and so does a
        // relative that owes a root. So either this read sees it, or the publication meets the withdrawal, or the other one
        // meets the published receipt.
        let published = match settlement_step::prepared_action(self.audit_owed(position).await)? {
            settlement_step::Prepared::Withdraw => archive.withdraw(self.issuer, position, committed.entry()).await?,
            settlement_step::Prepared::Publish => archive.publish(self.issuer, position, committed.entry()).await?,
        };
        Ok(published.map_or(pending, purged))
    }

    fn check_proposal(committed: &CommittedErase, erased: TimedCut, position: u64) -> Result<()> {
        if settlement_step::other_proposal(committed.basis == erased.basis, position, committed.basis.position()) {
            return Err(Anomaly::from_code(crate::errors::ERASE_PROGRESS, "The archive proposal names a different erase"));
        }
        Ok(())
    }

    /// Reopen every archived discharge at its source, including the issuer's own.
    /// Coverage in a sibling job cannot supply a missing claim or disposal end.
    /// Return every log whose historical image verdict needs a live review after fencing.
    /// A database that joined the family since is in no record here, and the caller judges it.
    pub(crate) async fn sources_current(
        &self, receipt: &ArchivedPurge, entry: &Entry, lower: i64,
    ) -> Result<Option<BTreeMap<u64, BTreeSet<Uuid>>>> {
        let Some(settlement) = &receipt.evidence.durable_settlement else { return Ok(None) };
        let own = receipt.erased.basis.position();
        let Some(sources) = self.discharge_sources(settlement, own).await? else { return Ok(None) };
        self.current_images(own, entry, lower, settlement, sources, &receipt.evidence.databases).await
    }

    async fn current_images(
        &self, own: u64, entry: &Entry, lower: i64, settlement: &DurableSettlement,
        sources: BTreeMap<u64, Vec<(Uuid, MemberDischarge)>>, listed: &[DatabaseId],
    ) -> Result<Option<BTreeMap<u64, BTreeSet<Uuid>>>> {
        let mut images = BTreeMap::new();
        for (at, members) in sources {
            let Some(logs) = self.current_member_logs(at, own, entry, lower, settlement, &members, listed).await? else {
                return Ok(None);
            };
            images.insert(at, logs);
        }
        Ok(Some(images))
    }

    async fn current_member_logs(
        &self, at: u64, own: u64, entry: &Entry, lower: i64, settlement: &DurableSettlement,
        members: &[(Uuid, MemberDischarge)], listed: &[DatabaseId],
    ) -> Result<Option<BTreeSet<Uuid>>> {
        if !self.closed_again(at, own, entry).await? { return Ok(None); }
        let Some(progress) = self.source_progress(at, own, lower, settlement, members).await? else { return Ok(None) };
        self.source_logs(at, own, progress, listed).await
    }

    /// The members of the archived settlement by the job that discharged each, the erase's own among them. `None` where it
    /// does not settle the erase, or names a disposal that is not on record with the same end.
    async fn discharge_sources(
        &self, settlement: &DurableSettlement, own: u64,
    ) -> Result<Option<BTreeMap<u64, Vec<(Uuid, MemberDischarge)>>>> {
        if !settlement.settles(DatabaseId::from_uuid(self.issuer), own) { return Ok(None); }
        let mut sources = BTreeMap::<u64, Vec<(Uuid, MemberDischarge)>>::new();
        sources.entry(own).or_default();
        let collection = CollectionRecords::new(self.store);
        for (database, discharge) in &settlement.members {
            if !Self::disposal_current(&collection, database.uuid(), *discharge).await? { return Ok(None); }
            sources.entry(discharge.source(own)).or_default().push((database.uuid(), *discharge));
        }
        Ok(Some(sources))
    }

    async fn disposal_current(collection: &CollectionRecords<'_>, database: Uuid, discharge: MemberDischarge) -> Result<bool> {
        let MemberDischarge::Disposed { end, .. } = discharge else { return Ok(true) };
        let recorded = collection.disposal_settled(database).await?.map(|record| record.end);
        Ok(!settlement_step::end_differs(recorded, end))
    }

    /// Whether the erase at `at` is the one of `entry` at `own`, or is committed and closes each unit that `entry` closes.
    async fn closed_again(&self, at: u64, own: u64, entry: &Entry) -> Result<bool> {
        if at == own { return Ok(true); }
        let Some(committed) = self.committed(at).await? else { return Ok(false) };
        let closes: BTreeSet<_> = committed.entry.units.iter().copied().collect();
        Ok(settlement_step::stands_in(
            committed.entry.recovery_bucket != entry.recovery_bucket,
            settlement_step::originates(entry.units.len(), entry.resolves.len()),
            entry.units.iter().all(|unit| closes.contains(unit)),
        ))
    }

    /// The progress of the job at `at`, while it still discharges `members`.
    async fn source_progress(
        &self, at: u64, own: u64, lower: i64, settlement: &DurableSettlement, members: &[(Uuid, MemberDischarge)],
    ) -> Result<Option<EraseEvidence>> {
        let progress = EraseProgressRecords::new(self.store, self.domain).evidence(self.issuer, at).await?;
        if !settlement_step::source_stands(
            progress.reader_leases_expired(lower), progress.audits.passed_at().is_some(),
            members.iter().all(|&(db, discharge)| discharge_current(&progress, db, at, discharge)),
        ) {
            return Ok(None);
        }
        let stands = if at == own { !leaves_a_member(&progress, settlement) } else { progress.settle_keyrings(self.store, 0).await? };
        Ok(stands.then_some(progress))
    }

    /// The databases whose logs the job at `at` settled, unless one is not settled or the job went on since `progress` was read.
    async fn source_logs(
        &self, at: u64, own: u64, progress: EraseEvidence, listed: &[DatabaseId],
    ) -> Result<Option<BTreeSet<Uuid>>> {
        let records = EraseProgressRecords::new(self.store, self.domain);
        let listed: BTreeSet<_> = listed.iter().copied().collect();
        let source = MemberPurge::read(self, at, progress).await?;
        let logs_stand = source.logs.iter().all(|(db, log)| settlement_step::log_stands(
            member_log::settled(log.facts), at == own, listed.contains(&DatabaseId::from_uuid(*db)),
        ));
        if !settlement_step::recheck_progress(source.landings_judged, logs_stand) || records.evidence(self.issuer, at).await? != source.progress {
            return Ok(None);
        }
        Ok(Some(source.logs.into_keys().collect()))
    }

    /// What the erase at `position` owes, or its settled receipt.
    async fn settlement(&self, position: u64, entry: &Entry) -> Result<Settlement> {
        let units = entry.units.as_slice();
        let evidence = EraseProgressRecords::new(self.store, self.domain).evidence(self.issuer, position).await?;
        let receipt = if settlement_step::originates(units.len(), entry.resolves.len()) {
            match self.family_receipt(position, entry, &evidence).await? {
                Ok(receipt) => Some(receipt),
                Err(Owed::StagingHeld { .. }) => return Ok(Settlement::StagingHeld),
                Err(Owed::Unread | Owed::Rewrite { .. } | Owed::Disposal { .. } | Owed::Shredding { .. }) => return Ok(Settlement::Pending),
            }
        } else {
            None
        };
        self.settle_receipt(position, entry, evidence, receipt).await
    }

    async fn settle_receipt(
        &self, position: u64, entry: &Entry, evidence: EraseEvidence, receipt: Option<PaidWindow>,
    ) -> Result<Settlement> {
        let Some((family_mask_digest, routers)) = self.audited_routers(position, entry, &evidence).await? else {
            return Ok(Settlement::Pending);
        };
        let kept_totals = entry.kept_totals.clone();
        let Some((settlement, purge)) = self.reviewed_purge(position, entry, evidence, receipt).await? else {
            return Ok(Settlement::Pending);
        };
        let Some(parts) = self.resolutions_settled(position, entry, &settlement).await? else { return Ok(Settlement::Pending) };
        Ok(Settlement::Purged(Settled { routers, kept_totals, purge, settlement, family_mask_digest, parts }))
    }

    async fn audited_routers(
        &self, position: u64, entry: &Entry, evidence: &EraseEvidence,
    ) -> Result<Option<([u8; 32], BTreeSet<RouterRetirement>)>> {
        let same_bucket = entry.recovery_bucket.as_deref() == self.store.recovery_bucket();
        if !settlement_step::router_review(
            same_bucket, evidence.covered.contains_key(&self.issuer), evidence.recovery_settled(),
            evidence.owes_a_root(), evidence.owes_search(self.issuer, position, entry),
        ) { return Ok(None); }
        let (_, subjects) = erase_ledger::subjects(self.store, self.domain, self.issuer, position).await?;
        let family_mask_digest = erase_ledger::family_mask_digest(self.issuer, entry.units.as_slice(), &subjects);
        if !evidence.audited_under(&family_mask_digest) {
            return Ok(None);
        }
        let routers = self.retired_models(position, evidence, &subjects);
        Ok(routers.map(|routers| (family_mask_digest, routers)))
    }

    fn retired_models(
        &self, position: u64, evidence: &EraseEvidence, subjects: &rtdb_fold_core::erasure::ErasedSubjects,
    ) -> Option<BTreeSet<RouterRetirement>> {
        let models = subjects.reach(&rtdb_index::generation::router_models_table()).unwrap_or_default();
        evidence.retired_routers(*self.issuer.as_bytes(), Version(position), models.into_keys())
    }

    async fn reviewed_purge(
        &self, position: u64, entry: &Entry, evidence: EraseEvidence, receipt: Option<PaidWindow>,
    ) -> Result<Option<(DurableSettlement, MemberPurge)>> {
        let settlement = durable_settlement(position, &evidence, receipt.as_ref().map(|(receipt, _)| receipt));
        if !settlement_step::read_logs(
            settlement.settles(DatabaseId::from_uuid(self.issuer), position),
            entry.discharged_by(self.issuer.into_bytes(), &settlement),
            leaves_a_member(&evidence, &settlement),
        ) {
            return Ok(None);
        }
        let purge = self.paid_purge(position, evidence, receipt).await?;
        if settlement.members.keys().any(|db| !purge.logs.contains_key(&db.uuid())) {
            return Ok(None);
        }
        Ok(Some((settlement, purge)))
    }

    async fn paid_purge(&self, position: u64, evidence: EraseEvidence, receipt: Option<PaidWindow>) -> Result<MemberPurge> {
        let mut purge = MemberPurge::read(self, position, evidence).await?;
        if let Some((receipt, later)) = receipt {
            for (at, evidence) in later {
                purge.include(MemberPurge::read(self, at, evidence).await?)?;
            }
            purge.attribute(receipt.work);
        }
        Ok(purge)
    }

    /// When the last entry settled that names rows of the erase by unit at `position` in place of its own: those of an issuer
    /// that left its rows to them, and those with which each other member resolved the erase. `Timestamp::MIN` where no
    /// database has any, and `None` while one is not settled. A database that is gone holds none of the rows.
    ///
    /// Only these entries name what a member wrote itself, so only their own passes rewrite the files that hold it. The
    /// evidence of this erase proves that each root of the member is past its resolution and says nothing of those files.
    /// A member without a resolution shares the erase with its issuer, or its images are not retired yet, and the state is
    /// pending for that. An entry is written after its record committed and goes only after the erase it resolves is retired,
    /// so each one that is found settles, and none is missed.
    async fn resolutions_settled(&self, position: u64, entry: &Entry, settlement: &DurableSettlement) -> Result<Option<Timestamp>> {
        let mut settled = Timestamp::MIN;
        if !settlement_step::originates(entry.units.len(), entry.resolves.len()) { return Ok(Some(settled)); }
        for member in standing_members(settlement) {
            let Some(observed) = self.member_resolution(position, member, entry).await? else { return Ok(None) };
            settled = Timestamp(settlement_step::later(settled.0, observed.0));
        }
        Ok(Some(settled))
    }

    async fn member_resolution(&self, position: u64, member: Uuid, entry: &Entry) -> Result<Option<Timestamp>> {
        let resolution = erase_ledger::resolution(self.store, self.domain, member, self.issuer, position).await?;
        let owes = settlement_step::owes_rows(member == self.issuer, entry.rows_owed);
        if settlement_step::skip_resolution(owes, resolution.parts.len(), resolution.last.is_some()) {
            return Ok(Some(Timestamp::MIN));
        }
        self.resolution_settled(member, &resolution).await
    }

    /// When the last entry of `resolution` in the ledger of `member` settled, `None` while one is not settled or not written.
    async fn resolution_settled(&self, member: Uuid, resolution: &erase_ledger::Resolution) -> Result<Option<Timestamp>> {
        let Some(entries) = resolution.entries() else { return Ok(None) };
        let records = ErasureRecords::new(self.store, self.domain, member, self.marks);
        let mut settled = Timestamp::MIN;
        for at in entries {
            let Some(observed) = Box::pin(records.settled_at(at)).await? else { return Ok(None) };
            settled = Timestamp(settlement_step::later(settled.0, observed.0));
        }
        Ok(Some(settled))
    }

    async fn later_jobs(&self, position: u64, units: &BTreeSet<[u8; 32]>) -> Result<LaterJobs> {
        let mut read = LaterJobs::new();
        let listed = erase_ledger::listed(self.store, self.domain, self.issuer).await?;
        for later in listed.into_iter().filter(|later| *later > position) {
            self.read_later_job(later, units, &mut read).await?;
        }
        Ok(read)
    }

    async fn read_later_job(&self, later: u64, units: &BTreeSet<[u8; 32]>, read: &mut LaterJobs) -> Result<()> {
        let Some(committed) = self.committed(later).await? else { return Ok(()) };
        let closes: BTreeSet<[u8; 32]> = committed.entry.units.iter().copied().collect();
        if !units.is_subset(&closes) { return Ok(()); }
        let progress = EraseProgressRecords::new(self.store, self.domain).evidence(self.issuer, later).await?;
        // What an audit still reaches after a later rewrite is not proved rewritten.
        if progress.audits.still_reached() { return Ok(()); }
        read.insert(later, (closes, progress, committed.entry.recovery_bucket.as_deref() == self.store.recovery_bucket()));
        Ok(())
    }

    /// The family purge receipt of the originating erase by unit at `position` ([`settle`]), with the progress records of
    /// each later position it settled from; `Owed` while it owes anything.
    /// Only a later erase that closes every unit this one closes is read, since only its rewrite can discharge this one.
    async fn family_receipt(
        &self, position: u64, entry: &Entry, evidence: &EraseEvidence,
    ) -> Result<std::result::Result<PaidWindow, Owed>> {
        let units: BTreeSet<[u8; 32]> = entry.units.iter().copied().collect();
        let mut read = self.later_jobs(position, &units).await?;
        let positions: BTreeMap<u64, Position<'_>> = std::iter::once((position, Position { units: &units, evidence }))
            .chain(read.iter().map(|(at, (closes, progress, _))| (*at, Position { units: closes, evidence: progress })))
            .collect();
        let receipt = match Self::covered_payments(position, &positions) {
            Ok(receipt) => receipt,
            Err(owed) => return Ok(Err(owed)),
        };
        Ok(Self::paid_jobs(position, receipt, &mut read))
    }

    fn covered_payments(position: u64, positions: &BTreeMap<u64, Position<'_>>) -> std::result::Result<FamilyReceipt, Owed> {
        let receipt = settle(position, positions)?;
        // A review in another job cannot replace the coverage of the pass that paid this member.
        for (database, discharge) in &receipt.discharged {
            let covered = positions.get(&discharge.at())
                .map(|position| position.evidence.covered.contains_key(&Uuid::from_bytes(*database)));
            if !settlement_step::payment_covers(covered) {
                return Err(Owed::Unread);
            }
        }
        Ok(receipt)
    }

    fn paid_jobs(position: u64, receipt: FamilyReceipt, read: &mut LaterJobs) -> std::result::Result<PaidWindow, Owed> {
        let mut later = Vec::new();
        for &at in receipt.positions.iter().filter(|&&at| at != position) {
            let source = read.remove(&at).map(|(_, progress, same_medium)| (progress, same_medium));
            let Some(job) = settlement_step::borrowed_job(position, at, source) else { return Err(Owed::Unread) };
            later.push(job);
        }
        Ok((receipt, later))
    }
}

/// Whether a pass claimed or retired a member that `settlement` does not discharge, or not by its disposal.
fn leaves_a_member(progress: &EraseEvidence, settlement: &DurableSettlement) -> bool {
    progress.claimed_members().iter().any(|db| !settlement.members.contains_key(&DatabaseId(*db)))
        || progress.rewrite_retired.iter().any(|db| !matches!(
            settlement.members.get(&DatabaseId(*db)), Some(MemberDischarge::Disposed { .. })
        ))
}

/// The members that still stand. A database that is gone holds none of the rows.
fn standing_members(settlement: &DurableSettlement) -> Vec<Uuid> {
    settlement.members.iter().filter(|(_, discharge)| !matches!(discharge, MemberDischarge::Disposed { .. }))
        .map(|(database, _)| database.uuid()).collect()
}

fn discharge_current(progress: &EraseEvidence, db: Uuid, at: u64, discharge: MemberDischarge) -> bool {
    let archived = archived_discharge(discharge);
    let claim = match crate::receipt::completed_claim(at, progress, db.as_bytes()) {
        Some(Discharge::Rewritten { .. }) => Some(Claim::Rewritten),
        Some(Discharge::Clear { .. }) => Some(Claim::Clear),
        Some(Discharge::Disposed { .. }) | None => None,
    };
    let (covered, disposed) = (progress.covered.get(&db).copied(), progress.disposed.get(db.as_bytes()).copied());
    still_stands(archived, Shown { at, covered, disposed, claim })
}

fn archived_discharge(discharge: MemberDischarge) -> Archived {
    match discharge {
        MemberDischarge::CoveredThrough(through) => Archived::Covered { through },
        MemberDischarge::Disposed { at, end } => Archived::Disposed { at, end },
        MemberDischarge::RewrittenAt(at) => Archived::Rewritten { at },
        MemberDischarge::ClearAt(at) => Archived::Clear { at },
    }
}

/// What a purged erase's receipt is made of.
struct Settled {
    routers: BTreeSet<RouterRetirement>,
    kept_totals: BTreeSet<KeptTotalIdentity>,
    purge: MemberPurge,
    settlement: DurableSettlement,
    family_mask_digest: [u8; 32],
    /// When the last of the other entries that name its rows settled ([`ErasureRecords::resolutions_settled`]).
    parts: Timestamp,
}

enum Settlement {
    Pending,
    StagingHeld,
    Purged(Settled),
}

fn durable_settlement(position: u64, evidence: &EraseEvidence, family: Option<&FamilyReceipt>) -> DurableSettlement {
    let mut members: BTreeMap<_, _> = evidence.covered.iter().map(|(&database, &through)| {
        let discharge = match evidence.disposed.get(database.as_bytes()) {
            Some(&end) => MemberDischarge::Disposed { at: position, end },
            None => MemberDischarge::CoveredThrough(through),
        };
        (DatabaseId::from_uuid(database), discharge)
    }).collect();
    let key_shredded_positions = match family {
        Some(receipt) => {
            members.extend(receipt.discharged.iter().map(|(&database, &discharge)| {
                let discharge = member_discharge(discharge);
                (DatabaseId(database), discharge)
            }));
            receipt.positions.clone()
        }
        None => BTreeSet::from([position]),
    };
    DurableSettlement { members, key_shredded_positions }
}

fn member_discharge(discharge: Discharge) -> MemberDischarge {
    match discharge {
        Discharge::Rewritten { at, .. } => MemberDischarge::RewrittenAt(at),
        Discharge::Clear { at, .. } => MemberDischarge::ClearAt(at),
        Discharge::Disposed { at, end } => MemberDischarge::Disposed { at, end },
    }
}

/// What is left to write before the log of `database` shows the punctures of `issuer`'s erase at `position`. Nothing is left
/// once its disposal settled: its log takes no further record, and nobody reads below one.
pub(crate) async fn puncture_left(
    store: &UnitStore, domain: &str, issuer: Uuid, position: u64, database: Uuid, progress: &EraseEvidence,
) -> Result<PunctureLeft> {
    let left = erase_ledger::puncture_left(
        store, domain, issuer, position, erase_ledger::LoggingDatabase(database), progress.punctured, progress.has_unfinished_pass(),
    ).await?;
    if left != PunctureLeft::Nothing && CollectionRecords::new(store).disposal_settled(database).await?.is_some() {
        return Ok(PunctureLeft::Nothing);
    }
    Ok(left)
}

/// Transient receipt facts from independently settled erase jobs.
/// A stream can owe log punctures for more than one job and settles only when all of them are accounted for.
struct MemberPurge {
    progress: EraseEvidence,
    logs: BTreeMap<Uuid, MemberLog>,
    landings_judged: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct MemberLog {
    facts: member_log::Facts,
    /// What the last review found holding the frames, while they are not destroyed.
    found: Option<(i64, FramesHeld)>,
}

impl MemberLog {
    fn read(progress: &EraseEvidence, database: Uuid, logged: bool) -> Self {
        Self {
            facts: member_log::Facts {
                logged, frames_destroyed: progress.frames_destroyed_at(database), images_retired: progress.images_retired_at(database),
            },
            found: progress.frames_held(database),
        }
    }

    /// Why the log still holds the receipt's Log line, or `None` once it does not.
    fn hold(&self, database: DatabaseId) -> Option<LogHold> {
        let (held, since) = match member_log::holds(self.facts, self.found)? {
            member_log::Open::Unlogged => (FramesHeld::Unlogged, None),
            member_log::Open::Found { since, held } => (held, Some(Timestamp(since))),
            member_log::Open::Unreviewed => (FramesHeld::Unreviewed, None),
        };
        Some(LogHold { database, held, since })
    }
}

/// The databases whose declared loss the history of `issuer` or of one of `members` continues. Their logs hold frames
/// the erase covers even once no root of theirs is left for a pass to reach.
pub(crate) async fn lost_databases(store: &UnitStore, issuer: Uuid, members: impl IntoIterator<Item = Uuid>) -> Result<BTreeSet<Uuid>> {
    let seeds = std::iter::once(issuer).chain(members);
    Ok(rtdb_unit_store::lineage::recorded_links(store, seeds).await?.into_iter().map(|(lost, _)| lost).collect())
}

impl MemberPurge {
    async fn read(records: &ErasureRecords<'_>, position: u64, progress: EraseEvidence) -> Result<Self> {
        let mut logs = BTreeMap::new();
        for &database in progress.covered.keys() {
            let left = puncture_left(records.store, records.domain, records.issuer, position, database, &progress).await?;
            logs.insert(database, MemberLog::read(&progress, database, left == PunctureLeft::Nothing));
        }
        let covered = progress.covered.keys().copied();
        for database in lost_databases(records.store, records.issuer, covered).await? {
            // A lost log takes no further record, so only the destruction of its frames and its stored state is owed.
            logs.entry(database).and_modify(|log: &mut MemberLog| log.facts.logged = true)
                .or_insert_with(|| MemberLog::read(&progress, database, true));
        }
        let landings_judged = progress.landings_judged();
        Ok(Self { progress, logs, landings_judged })
    }

    /// The receipt's surface counts are the work attributed to the erase, each pass counted once (SHARD-v2 R53): a rewrite at
    /// a later position that discharged it counts here once, however many erases it discharged.
    fn attribute(&mut self, work: RewriteWork) {
        self.progress.patched = work.patched;
        self.progress.punctured = work.punctured;
        self.progress.sketch_pages = work.sketch_pages;
        self.progress.index_sections = work.index_sections;
    }

    fn include(&mut self, member: Self) -> Result<()> {
        let add = |left: u64, right: u64| settlement_step::summed(left, right).ok_or_else(|| {
            Anomaly::from_code(crate::errors::ERASE_PROGRESS, "The family purge receipt exceeds its surface count")
        });
        self.progress.patched = add(self.progress.patched, member.progress.patched)?;
        self.progress.punctured = add(self.progress.punctured, member.progress.punctured)?;
        self.progress.sketch_pages = add(self.progress.sketch_pages, member.progress.sketch_pages)?;
        self.progress.index_sections = add(self.progress.index_sections, member.progress.index_sections)?;
        self.progress.audits.settle_with(&member.progress.audits);
        self.progress.audited.extend(member.progress.audited);
        self.progress.physical_reviews.extend(member.progress.physical_reviews);
        self.progress.keyrings.extend(member.progress.keyrings);
        self.progress.landed.extend(member.progress.landed);
        self.progress.judged.extend(member.progress.judged);
        self.landings_judged &= member.landings_judged;
        for (database, log) in member.logs {
            self.logs.entry(database).and_modify(|held| {
                held.facts = member_log::joined(held.facts, log.facts);
                held.found = held.found.max(log.found);
            }).or_insert(log);
        }
        Ok(())
    }
}

/// The erase job's coverage as cold erase settlement reads it (`rtdb_erase_ledger::coverage::ErasureCoverage`): each line is
/// the erase's `Settled` progress, the keeper-witnessed upper bound read after an audit that walked every retained root
/// of the subtree, cold archives included, through the issuer's successors, together with a `Covered` record for the
/// settling database. An audit that never covered the database, or one that a later audit
/// answered with a row still in reach leaves the line owed. So does a root of the database that owes the erase a job and that
/// no audit judged: it can name a file that was only in the log when the erase was asked.
/// A ledger that lost an entry is refused, because the line of the lost erase could not be named.
pub struct ProgressCoverage;

/// When the erase that `evidence` records was proved to cover `database`. A later audit that found a row takes the proof
/// back until another one answers it, and so does a root that owes the erase a job. The date is that of the last audit it rests on.
/// `evidence` was read after the root whose files are asked about was published.
fn coverage_proof(evidence: &EraseEvidence, database: Uuid) -> Option<Timestamp> {
    crate::asked_step::asked_at(
        evidence.audits.passed_at(), evidence.covered.contains_key(&database), evidence.audit_owed(),
        &evidence.judged_at(database, &evidence.owed_of(database)),
    ).map(Timestamp)
}

#[async_trait::async_trait]
impl rtdb_erase_ledger::coverage::ErasureCoverage for ProgressCoverage {
    async fn lines(
        &self, store: &UnitStore, domain: &str, database: Uuid, table: &rtdb_storage_encoding::id::TableRef, after: Version,
        through: Version,
    ) -> Result<Vec<(u64, Option<Timestamp>)>> {
        // An erase that its ledger does not name yet cannot be told settled.
        let Some(mut positions) = erase_ledger::naming_table(store, domain, database, table, after.0, through.0).await? else {
            return Ok(vec![(through.0, None)]);
        };
        positions.push(through.0);
        let records = EraseProgressRecords::new(store, domain);
        let mut lines = Vec::with_capacity(positions.len());
        for position in positions {
            let evidence = records.evidence(database, position).await?;
            lines.push((position, coverage_proof(&evidence, database)));
        }
        Ok(lines)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_keys::names::{KeyringId, LineageId};

    #[test]
    fn archived_discharge_requires_its_member_source_kind_and_completed_pass() {
        let db = Uuid::from_u128(7);
        let mut progress = EraseEvidence::default();
        progress.covered.insert(db, 9);
        let clear = MemberDischarge::ClearAt(12);
        progress.rewrite_clear.insert([1; 16], [db.into_bytes()].into());
        assert!(!discharge_current(&progress, db, 12, clear));
        progress.swept_by_pass.insert([1; 16], RewriteWork::default());
        assert!(discharge_current(&progress, db, 12, clear));
        assert!(!discharge_current(&progress, db, 13, clear));
        assert!(!discharge_current(&progress, Uuid::from_u128(8), 12, clear));
        assert!(!discharge_current(&progress, db, 12, MemberDischarge::RewrittenAt(12)));
        assert!(!discharge_current(&progress, db, 12, MemberDischarge::CoveredThrough(10)));
        progress.rewrite_staged.insert([1; 16], [db.into_bytes()].into());
        assert!(!discharge_current(&progress, db, 12, clear));
    }

    #[test]
    fn a_member_archived_as_clear_stands_after_a_later_pass_rewrote_it() {
        let db = Uuid::from_u128(7);
        let mut progress = EraseEvidence::default();
        progress.covered.insert(db, 9);
        progress.rewrite_clear.insert([1; 16], [db.into_bytes()].into());
        progress.swept_by_pass.insert([1; 16], RewriteWork::default());
        progress.rewrite_claims.insert([2; 16], [db.into_bytes()].into());
        for finished in [false, true] {
            if finished { progress.swept_by_pass.insert([2; 16], RewriteWork::default()); }
            assert!(discharge_current(&progress, db, 12, MemberDischarge::ClearAt(12)));
            assert_eq!(discharge_current(&progress, db, 12, MemberDischarge::RewrittenAt(12)), finished);
        }
    }

    fn settled_at(micros: i64) -> crate::audits::Audits {
        let mut audits = crate::audits::Audits::default();
        audits.record_passed(micros, None, &[]);
        audits
    }

    #[test]
    fn a_failed_audit_takes_the_coverage_proof_back_until_a_later_one_answers_it() {
        let db = Uuid::from_u128(1);
        let mut progress = EraseEvidence { audits: settled_at(25), ..EraseEvidence::default() };
        assert_eq!(coverage_proof(&progress, db), None);
        progress.covered.insert(db, 9);
        assert_eq!(coverage_proof(&progress, db), Some(Timestamp(25)));
        progress.audits.record_failed([2; 16]);
        assert_eq!(coverage_proof(&progress, db), None);
        progress.audits.record_passed(40, None, &[[2; 16]]);
        assert_eq!(coverage_proof(&progress, db), Some(Timestamp(40)), "a row was in reach after 25");
    }

    /// A merge logs a file, the erase commits, and its pass covers the root from before that file. The next root names the file
    /// and owes the erase a job, so nothing leaves for the archive or settles there until an audit judged that root.
    #[test]
    fn a_file_that_was_only_in_the_log_when_the_erase_was_asked_is_not_told_as_asked() {
        let (db, other) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let mut progress = EraseEvidence { audits: settled_at(25), ..EraseEvidence::default() };
        progress.covered.insert(db, 9);
        assert_eq!(coverage_proof(&progress, db), Some(Timestamp(25)), "every file is in the root that the pass covered");
        progress.owed_roots.insert(db, [(14, [14; 32])].into());
        assert_eq!(coverage_proof(&progress, db), None, "the root at 14 names a file that the pass never read");
        progress.judged_roots.insert(other, [((14, [14; 32]), 30)].into());
        assert_eq!(coverage_proof(&progress, db), None, "the audit of another database judged it");
        progress.judged_roots.insert(db, [((14, [14; 32]), 30)].into());
        assert_eq!(coverage_proof(&progress, db), Some(Timestamp(30)), "its pass stopped before it settled the erase");
        progress.audits.record_passed(40, None, &[]);
        assert_eq!(coverage_proof(&progress, db), Some(Timestamp(40)));
    }

    /// P6-10-log-hold-reason: a log gives a reason exactly while it holds the Log line open.
    #[test]
    fn a_log_names_why_it_is_pending_until_it_is_logged_and_destroyed() {
        let (db, id) = (Uuid::from_u128(1), DatabaseId([0; 16]));
        let mut progress = EraseEvidence::default();
        let hold = |progress: &EraseEvidence, logged| MemberLog::read(progress, db, logged).hold(id).map(|hold| (hold.held, hold.since));
        assert_eq!(hold(&progress, true), Some((FramesHeld::Unreviewed, None)), "no review is not destruction");
        progress.held_frames.insert(*db.as_bytes(), (5, FramesHeld::HistoryUnread));
        assert_eq!(hold(&progress, true), Some((FramesHeld::HistoryUnread, Some(Timestamp(5)))));
        progress.destroyed_frames.insert(*db.as_bytes(), 9);
        assert_eq!(hold(&progress, true), Some((FramesHeld::HistoryUnread, Some(Timestamp(5)))), "a destruction with no time is owed");
        progress.destroyed_frames_at.insert(*db.as_bytes(), 12);
        assert_eq!(hold(&progress, false), Some((FramesHeld::Unlogged, None)));
        assert_eq!(hold(&progress, true), None);
    }

    #[test]
    fn durable_settlement_reports_the_family_discharge_in_the_correct_log_coordinates() {
        let [issuer, child, retired, clear] = [1, 2, 3, 4].map(|id| DatabaseId([id; 16]));
        let evidence = EraseEvidence {
            covered: [(Uuid::from_bytes(issuer.0), 16), (Uuid::from_bytes(child.0), 7)].into(),
            ..EraseEvidence::default()
        };
        let family = FamilyReceipt {
            discharged: [
                (child.0, Discharge::Rewritten { at: 12, pass: [5; 16] }),
                (retired.0, Discharge::Disposed { at: 13, end: 4 }),
                (clear.0, Discharge::Clear { at: 11, pass: [6; 16] }),
            ].into(),
            positions: [10, 11, 12, 13].into(),
            ..FamilyReceipt::default()
        };
        assert_eq!(durable_settlement(10, &evidence, Some(&family)), DurableSettlement {
            members: [
                (issuer, MemberDischarge::CoveredThrough(16)),
                (child, MemberDischarge::RewrittenAt(12)),
                (retired, MemberDischarge::Disposed { at: 13, end: 4 }),
                (clear, MemberDischarge::ClearAt(11)),
            ].into(),
            key_shredded_positions: [10, 11, 12, 13].into(),
        });
    }

    #[test]
    fn a_family_purge_receipt_includes_each_jobs_surfaces_and_counts_a_shared_log_once() {
        let issuer = Uuid::from_u128(10);
        let shared = Uuid::from_u128(11);
        let child = Uuid::from_u128(12);
        let ring = |id| KeyringId { lineage: LineageId([id; 16]), keyring: [id; 16] };
        let log = |logged, gone: bool| {
            let at = gone.then_some(1);
            MemberLog { facts: member_log::Facts { logged, frames_destroyed: at, images_retired: at }, found: None }
        };
        let mut purge = MemberPurge {
            progress: EraseEvidence {
                patched: 1, punctured: 2, sketch_pages: 3, index_sections: 4, audits: settled_at(5),
                audited: ["issuer".to_owned()].into(), keyrings: [ring(1)].into(),
                landed: ["landing".to_owned()].into(), ..EraseEvidence::default()
            },
            logs: BTreeMap::from([(issuer, log(true, true)), (shared, log(false, true))]),
            landings_judged: false,
        };
        purge.include(MemberPurge {
            progress: EraseEvidence {
                patched: 10, punctured: 20, sketch_pages: 30, index_sections: 40, audits: settled_at(50),
                audited: ["child".to_owned()].into(), keyrings: [ring(1), ring(2)].into(),
                landed: ["landing".to_owned()].into(), judged: ["landing".to_owned()].into(),
                ..EraseEvidence::default()
            },
            logs: BTreeMap::from([(shared, log(true, false)), (child, log(true, true))]),
            landings_judged: true,
        }).unwrap();
        assert_eq!(purge.logs, BTreeMap::from([(issuer, log(true, true)), (shared, log(false, false)), (child, log(true, true))]));
        let progress = &purge.progress;
        assert_eq!((progress.patched, progress.punctured, progress.sketch_pages, progress.index_sections), (11, 22, 33, 44));
        assert_eq!(progress.keyrings, BTreeSet::from([ring(1), ring(2)]));
        assert_eq!(progress.audited, BTreeSet::from(["child".to_owned(), "issuer".to_owned()]));
        assert_eq!(progress.audits.passed_at(), Some(50));
        assert!(!purge.landings_judged);

        purge.include(MemberPurge { progress: EraseEvidence::default(), logs: BTreeMap::new(), landings_judged: true }).unwrap();
        assert_eq!(purge.progress.audits.passed_at(), None);
    }
}
