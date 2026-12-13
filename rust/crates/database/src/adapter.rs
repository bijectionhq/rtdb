use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rtdb_erasure::progress::EraseEvidence;
use rtdb_erasure::receipt::{Discharge, FamilyReceipt, Owed};
use rtdb_index::generation::RouterRetirement;
use rtdb_log::sealed_frame::SealedFrame;
use rtdb_tx::publication::{Part, PartKey, PublicationId};
use rtdb_typed::purge::{DurableSettlement, MemberDischarge};
use rtdb_typed::submit::{Decided, HistoryWindow};
use rtdb_value::{coord::{DatabaseId, SpeculativeGeneration}, hash::Digest, labels::DecisionVisibility};
use rtdb_writer::adapter_submit::SpeculativeSubmit;
use rtdb_writer::publication::{PublicationAdmission, StagedPart};
use tokio::sync::oneshot;
use uuid::Uuid;

use {
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp, coord::TimedCut as Cut},
    rtdb_typed::submit::{AdapterHandoff, AdapterReceipt, AdapterWriter, Submit, SubmitSeal},
    rtdb_log::writer_seal::WriterSeal,
};

use super::DatabaseHandle;

/// The optional delivery channel and speculative basis for an adapter submit.
pub struct SubmitProgress {
    pub span: bool,
    pub basis_generation: Option<SpeculativeGeneration>,
    pub decided: oneshot::Sender<Decided>,
}

/// What a purged erase's receipt is made of: the router retirements and kept totals it lists and the evidence of every member's
/// purge, once the erase is purged in every region and in every database it reached.
struct Settled {
    routers: std::collections::BTreeSet<RouterRetirement>,
    kept_totals: std::collections::BTreeSet<rtdb_index::kept_total::KeptTotalIdentity>,
    purge: MemberPurge,
    settlement: DurableSettlement,
    family_mask_digest: [u8; 32],
}

enum Settlement {
    Pending,
    StagingHeld,
    Purged(Settled),
}

/// Read what the erase at `position` of the site's database owes (SHARD-v2 R53, R5c).
/// A durable staging hold has its own outcome, and all other owed work leaves the receipt pending.
async fn settled(
    site: &rtdb_writer::EraseSite, position: u64, entry: &rtdb_fold_persisted::ledger::erase_ledger::Entry,
) -> Result<Settlement> {
    let Some(units) = entry.ordinary_purge_units() else { return Ok(Settlement::Pending) };
    let evidence = rtdb_erasure::progress::EraseProgressRecords::new(site.store.as_ref(), &site.domain)
        .evidence(site.database, position).await?;
    // The family window includes each member and owner database, current and retired.
    let receipt = if !units.is_empty() && entry.resolves.is_empty() {
        match family_receipt(site, position, entry, &evidence).await? {
            Ok(receipt) => Some(receipt),
            Err(Owed::StagingHeld { .. }) => return Ok(Settlement::StagingHeld),
            Err(Owed::Unread | Owed::Rewrite { .. } | Owed::Disposal { .. } | Owed::Shredding { .. } | Owed::Checkpoint { .. }) => return Ok(Settlement::Pending),
        }
    } else {
        None
    };
    let shards = entry.shards();
    if !evidence.covered.contains_key(&site.database) || !evidence.recovery_settled()
        || shards.iter().any(|shard| !evidence.covered.contains_key(shard))
    {
        return Ok(Settlement::Pending);
    }
    let (_, subjects) = rtdb_fold_persisted::ledger::erase_ledger::subjects(
        site.store.as_ref(), &site.domain, site.database, position,
    ).await?;
    let family_mask_digest = rtdb_fold_persisted::ledger::erase_ledger::family_mask_digest(site.database, units, &subjects);
    if !evidence.audited_masks.contains(&family_mask_digest) {
        return Ok(Settlement::Pending);
    }
    let Some(routers) = retired_routers(site, site.database, position, entry, &evidence).await? else { return Ok(Settlement::Pending) };
    if !carries_confirmed(entry, &evidence) {
        return Ok(Settlement::Pending);
    }
    let mut kept_totals = evidence.kept_totals.clone();
    kept_totals.extend(entry.receipt_kept_totals().cloned());
    let settlement = durable_settlement(position, &evidence, receipt.as_ref().map(|(receipt, _)| receipt));
    let mut purge = MemberPurge::read(site, site.database, position, evidence).await?;
    if let Some((receipt, later)) = receipt {
        for (at, evidence) in later {
            purge.include(MemberPurge::read(site, site.database, at, evidence).await?)?;
        }
        purge.attribute(receipt.work);
    }
    Ok(Settlement::Purged(Settled { routers, kept_totals, purge, settlement, family_mask_digest }))
}

fn durable_settlement(position: u64, evidence: &EraseEvidence, family: Option<&FamilyReceipt>) -> DurableSettlement {
    let mut members: BTreeMap<_, _> = evidence.covered.iter().map(|(&database, &through)| {
        let discharge = match evidence.disposed.get(database.as_bytes()) {
            Some(&end) => MemberDischarge::DisposedEnd(end),
            None => MemberDischarge::CoveredThrough(through),
        };
        (DatabaseId::from_uuid(database), discharge)
    }).collect();
    let key_shredded_positions = match family {
        Some(receipt) => {
            members.extend(receipt.discharged.iter().map(|(&database, &discharge)| {
                let discharge = match discharge {
                    Discharge::Rewritten { at, .. } => MemberDischarge::RewrittenAt(at),
                    Discharge::Clear { at, .. } => MemberDischarge::ClearAt(at),
                    Discharge::Disposed { end } => MemberDischarge::DisposedEnd(end),
                };
                (DatabaseId(database), discharge)
            }));
            receipt.positions.clone()
        }
        None => BTreeSet::from([position]),
    };
    DurableSettlement { members, key_shredded_positions }
}

/// Whether the purge receipt of the erase at `position` of the site's database landed (SHARD-v2 §2, R1): the same settlement
/// [`DatabaseHandle::erase_status`] answers `Purged` by, read from the ledger and the progress records alone, so no database is
/// woken for it. An erase with no committed entry has no receipt.
pub async fn purge_landed(site: &rtdb_writer::EraseSite, position: u64) -> Result<bool> {
    let issuer = site.database;
    if retired_erase(site, position).await?.is_some() {
        return Ok(true);
    }
    let Some(committed) = site.committed_entry(issuer, position).await? else { return Ok(false) };
    Ok(matches!(settled(site, position, &committed.into_entry()).await?, Settlement::Purged(_)))
}

async fn retired_erase(site: &rtdb_writer::EraseSite, position: u64) -> Result<Option<rtdb_typed::purge::ErasureState>> {
    use rtdb_fold_persisted::ledger::retirement;
    use rtdb_typed::purge::{ErasureState, Retirement};
    let Some(retired) = retirement::at(&site.store, &site.domain, site.database, position).await? else {
        return Ok(None);
    };
    let archive = site.purge_archive().ok_or_else(retirement::erase_retired)?;
    let archived = archive.read(site.database, position).await?.ok_or_else(retirement::erase_retired)?;
    let mut evidence = archived.evidence;
    evidence.retired = Some(Retirement { floor: retired.floor, digest: retired.digest });
    Ok(Some(ErasureState::Purged {
        erased: archived.erased, observed: archived.observed, target: archived.target, erase_by: archived.erase_by, evidence,
    }))
}

impl DatabaseHandle {
    pub(crate) async fn retired_erase_status(&self, position: u64) -> Result<Option<rtdb_typed::purge::ErasureState>> {
        retired_erase(&self.writes.erase_site().await?, position).await
    }

    pub async fn adapter_writer(&self) -> Result<AdapterWriter> {
        self.writes.adapter_writer().await
    }

    pub async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: Submit, seal: SubmitSeal,
        grant: Option<rtdb_typed::submit::SubmitGrant>, visibility: rtdb_value::labels::DecisionVisibility,
    ) -> Result<(AdapterReceipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        self.adapter_submit_ordered(epoch, principal, submit, seal, grant, visibility, Default::default(), None, None, Default::default(), None, None).await
    }

    pub async fn adapter_submit_ordered(
        &self, epoch: u64, principal: [u8; 32], submit: Submit, seal: SubmitSeal,
        grant: Option<rtdb_typed::submit::SubmitGrant>, visibility: rtdb_value::labels::DecisionVisibility,
        turn: rtdb_typed::reservation::Turn, work: Option<rtdb_typed::submit::SubmitWork>, progress: Option<crate::SubmitProgress>,
        fences: rtdb_tx::transact::FencePremises, custody_edep: Option<u64>,
        descendant_reader: Option<Arc<dyn rtdb_typed::erase::binding::DescendantBindingReader>>,
    ) -> Result<(AdapterReceipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        let speculation = progress.map_or_else(SpeculativeSubmit::default, |progress| SpeculativeSubmit {
            span: progress.span,
            basis_generation: progress.basis_generation,
            decided: Some(progress.decided),
        });
        let (receipt, seal) = self.writes.adapter_submit_with_fences(epoch, principal, submit, seal, grant, visibility, turn, work, speculation, fences, custody_edep, descendant_reader).await?;
        Ok((AdapterReceipt {
            basis: receipt.basis, system_time: receipt.system_time, adapter: receipt.adapter, reservation_guard: receipt.reservation_guard,
            extension: receipt.extension,
        }, seal))
    }

    pub async fn redeem_adapter_conflict(
        &self, epoch: u64, conflict: rtdb_typed::reservation::AfterConflict,
        deadline: Timestamp,
    ) -> Result<rtdb_typed::reservation::Grant> {
        self.writes.redeem_reservation_conflict(epoch, conflict, deadline).await
    }

    pub(crate) async fn require_dedicated_turn(&self, epoch: u64) -> Result<()> {
        self.writes.require_dedicated_turn(epoch).await
    }

    pub async fn adapter_handoff(&self, from_epoch: Option<u64>) -> Result<AdapterHandoff> {
        self.writes.adapter_handoff(from_epoch).await
    }

    pub(crate) async fn stage_publication(
        &self, admission: PublicationAdmission, id: PublicationId, key: PartKey, expected: Option<Digest>, part: Part,
    ) -> Result<StagedPart> {
        self.writes.stage_publication_part(admission, id, key, expected, part).await
    }

    pub(crate) async fn publish_publication(
        &self, admission: PublicationAdmission, id: PublicationId, manifest: Digest, terminal: Option<&Part>, within: Option<HistoryWindow>,
        visibility: DecisionVisibility, seal: SubmitSeal, turn: rtdb_typed::reservation::Turn, require_turn_support: bool, custody_edep: Option<u64>,
        descendant_reader: Option<Arc<dyn rtdb_typed::erase::binding::DescendantBindingReader>>,
    ) -> Result<(AdapterReceipt, Option<SealedFrame>)> {
        let (receipt, seal) = self.writes.publish_publication_with_edep(admission, id, manifest, terminal.cloned(), within, visibility, seal, turn, require_turn_support, custody_edep, descendant_reader).await?;
        Ok((AdapterReceipt {
            basis: receipt.basis, system_time: receipt.system_time, adapter: receipt.adapter, reservation_guard: receipt.reservation_guard,
            extension: receipt.extension,
        }, seal))
    }

    pub(crate) async fn abandon_publication(
        &self, admission: PublicationAdmission, id: PublicationId, manifest: Digest,
    ) -> Result<u64> {
        self.writes.abandon_publication(admission, id, manifest).await
    }

    /// Compares the canonical adapter body at the receipt's committed anchor.
    pub async fn recover_adapter_receipt_at(
        &self, key: &[u8], anchor: rtdb_value::id::Place, fingerprint: Digest,
    ) -> Result<super::transaction::OrderedReceipt> {
        self.writes.anchored_receipt(key, None, anchor, rtdb_tx::transact::ReceiptMatch::AdapterFingerprint(fingerprint))
            .await.map(Into::into)
    }

    /// Opens the committing frame for a receipt already read from its anchor.
    pub async fn reopen_adapter_frame(&self, receipt: super::transaction::OrderedReceipt) -> Result<Option<SealedFrame>> {
        self.writes.reopen_adapter_frame(receipt.into_kernel_receipt()).await
    }

    pub async fn adapter_tip_seal(&self) -> Result<Option<WriterSeal>> {
        self.writes.adapter_tip_seal().await
    }

    pub async fn adapter_exact_seal(&self, position: u64) -> Result<Option<WriterSeal>> {
        self.writes.adapter_exact_seal(position).await
    }

    pub async fn adapter_frame_digest(&self, position: u64) -> Result<[u8; 32]> {
        self.writes.adapter_frame_digest(position).await
    }

    pub async fn adapter_cut_evidence(&self, position: u64) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
        self.writes.adapter_cut_evidence(position).await
    }

    pub async fn adapter_scope(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        match &self.reader {
            Some(reader) => reader.check(writer_epoch, pool).await,
            None => self.writes.require_scope_in_pool(writer_epoch, pool).await,
        }
    }

    pub async fn pin_feed(&self, name: &str, after: u64, until: Timestamp) -> Result<Cut> {
        self.writes.pin_feed(name, after, until).await
    }

    pub async fn update_cursor_pin(
        &self, name: String, command: rtdb_history::history_pin::CursorPinCommand,
    ) -> Result<rtdb_history::history_pin::CursorPinGrant> {
        self.writes.update_cursor_pin(name, command).await
    }

    /// Raises the database's history floor to the batch at `requested`, clamped below what still reads it
    /// (spec/history.allium `RaiseFloor`).
    pub async fn raise_floor(&self, requested: u64) -> Result<rtdb_tx::floor::FloorRaise> {
        self.writes.raise_floor(requested).await
    }

    /// The state of the erase recorded at the batch `erased`, read at `head`: purged once this database's erase job
    /// covered its position and found the recovery region's copy of every keyring it punctured holding the punctures,
    /// with the evidence the job recorded, and otherwise owed by the purge target and the legal deadline. The serving
    /// region's punctures alone are not a purge: until every regional copy is gone the erase is pending, and overdue
    /// past its deadline (round 28 G4).
    /// The erase's admission time and legal deadline are those its ledger entry recorded before the erase was
    /// acknowledged, never recomputed here; a batch with no ledger entry recorded no erase, and is not found.
    /// `held` is the count of `sys.held` copies the erase's batch made, where that batch is still retained.
    pub async fn erase_status(
        &self, erased: rtdb_value::coord::Cut, head: &super::read_capture::CapturedHead, held: Option<u64>,
    ) -> Result<rtdb_typed::purge::ErasureState> {
        let site = self.writes.erase_site().await?;
        let position = erased.position();
        if let Some(retired) = retired_erase(&site, position).await? {
            return Ok(retired);
        }
        match Self::live_erase_status(site.clone(), erased, head, held).await {
            Err(error) if error.code == rtdb_fold_persisted::errors::ERASE_RETIRED => {
                retired_erase(&site, position).await?.ok_or(error)
            }
            outcome => outcome,
        }
    }

    async fn live_erase_status(
        site: rtdb_writer::EraseSite, erased: rtdb_value::coord::Cut, head: &super::read_capture::CapturedHead, held: Option<u64>,
    ) -> Result<rtdb_typed::purge::ErasureState> {
        use rtdb_typed::purge::ErasureState;
        let observed = head.cut().system_time;
        let position = erased.position();
        let Some(committed) = site.committed_entry(site.database, position).await? else {
            return Err(Anomaly::from_code(crate::errors::UNKNOWN_ERASURE, "No erase is published at this position"));
        };
        let entry = committed.into_entry();
        let erased = Cut { basis: erased, system_time: entry.t_e };
        let (target, erase_by) = (rtdb_history::erasure_time::purge_target(entry.t_e), entry.erase_by);
        // The issuer's committed entry is the family mask: every member's reads admit it without resolving the erase.
        let family_masked = true;
        let Settled { routers, kept_totals, purge, settlement, family_mask_digest } = match settled(&site, position, &entry).await? {
            Settlement::Purged(settled) => settled,
            Settlement::Pending => return Ok(ErasureState::Pending { erased, target, erase_by, family_masked }),
            Settlement::StagingHeld => return Err(Anomaly::from_code(rtdb_erasure::errors::ERASE_STAGING_HELD,
                "Staging or unretired payload keys still hold the erase's purge receipt")),
        };
        let issuer = DatabaseId::from_uuid(site.database);
        let databases: BTreeSet<_> = purge.logs.keys().copied().map(DatabaseId::from_uuid)
            .chain(settlement.members.keys().copied()).collect();
        let databases = std::iter::once(issuer).chain(databases.into_iter().filter(|&db| db != issuer)).collect();
        let logged = purge.logs.values().filter(|logged| **logged).count() as u64;
        let evidence = purge.progress;
        let evidence = rtdb_typed::purge::PurgeFacts {
            erased, observed, databases,
            held: held.unwrap_or(0), backups: head.pins_before(erased.system_time), pages: evidence.patched,
            derived: evidence.sketch_pages, sections: evidence.index_sections, settled: evidence.settled.map(Timestamp),
            audited: &evidence.audited, routers: &routers, kept_totals,
            family_mask_digest: Some(family_mask_digest),
            durable: Some(rtdb_typed::purge::DurablePurge {
                logged, log_databases: purge.logs.len() as u64,
                punctured: evidence.punctured, landed: &evidence.landed, judged: &evidence.judged,
                keyrings: evidence.keyrings_digest(), landings_judged: purge.landings_judged,
                recovery_history: site.store.has_recovery_history(), settlement,
            }),
        }.evidence();
        if let Some(archive) = site.purge_archive() {
            use rtdb_fold_persisted::ledger::purge_archive::ArchivedPurge;
            let receipt = ArchivedPurge { erased, observed, target, erase_by, evidence: evidence.clone() };
            if receipt.is_settled() {
                archive.archive(site.database, position, receipt).await?;
                site.arm_erase_collection().await?;
            }
        }
        Ok(ErasureState::Purged { erased, observed, target, erase_by, evidence })
    }
}

/// The family purge receipt of the originating erase by unit at `position` (SHARD-v2 R53,
/// [`rtdb_erasure::receipt::settle`]), with the progress records of each later position it settled from; `Owed` while it owes
/// anything. Read from durable records alone: the issuer's committed ledger entries at and after the erase, and their progress
/// records. Only a later erase that closes every unit this one closes is read, since only its rewrite can discharge this one.
async fn family_receipt(
    site: &rtdb_writer::EraseSite, position: u64, entry: &rtdb_fold_persisted::ledger::erase_ledger::Entry, evidence: &EraseEvidence,
) -> Result<std::result::Result<(FamilyReceipt, Vec<(u64, EraseEvidence)>), Owed>> {
    use rtdb_erasure::receipt::{Position, settle};
    let units: BTreeSet<[u8; 32]> = entry.units.iter().copied().collect();
    let mut read: BTreeMap<u64, (BTreeSet<[u8; 32]>, EraseEvidence)> = BTreeMap::new();
    let listed = rtdb_fold_persisted::ledger::erase_ledger::listed(site.store.as_ref(), &site.domain, site.database).await?;
    for later in listed.into_iter().filter(|later| *later > position) {
        let Some(committed) = site.committed_entry(site.database, later).await? else { continue };
        let closes: BTreeSet<[u8; 32]> = committed.into_entry().units.into_iter().collect();
        if !units.is_subset(&closes) { continue; }
        let progress = rtdb_erasure::progress::EraseProgressRecords::new(site.store.as_ref(), &site.domain).evidence(site.database, later).await?;
        read.insert(later, (closes, progress));
    }
    let positions: BTreeMap<u64, Position<'_>> = std::iter::once((position, Position { units: &units, evidence }))
        .chain(read.iter().map(|(at, (closes, progress))| (*at, Position { units: closes, evidence: progress })))
        .collect();
    Ok(settle(position, &positions).map(|receipt| {
        let later = receipt.positions.iter().filter(|at| **at != position)
            .filter_map(|at| read.get(at).map(|(_, progress)| (*at, progress.clone()))).collect();
        (receipt, later)
    }))
}

/// Transient receipt facts from independently settled erase jobs.
/// A stream can owe log punctures for more than one job and settles only when all of them are accounted for.
struct MemberPurge {
    progress: EraseEvidence,
    logs: BTreeMap<Uuid, bool>,
    landings_judged: bool,
}

impl MemberPurge {
    async fn read(site: &rtdb_writer::EraseSite, issuer: Uuid, position: u64, progress: EraseEvidence) -> Result<Self> {
        let mut logs = BTreeMap::new();
        for &database in progress.covered.keys() {
            let unlogged = rtdb_fold_persisted::ledger::erase_ledger::unlogged_punctures(site.store.as_ref(), &site.domain, issuer, database).await?;
            logs.insert(database, !unlogged.contains(position));
        }
        let landings_judged = progress.landings_judged();
        Ok(Self { progress, logs, landings_judged })
    }

    /// The receipt's surface counts are the work attributed to the erase, each pass counted once (SHARD-v2 R53): a rewrite at
    /// a later position that discharged it counts here once, however many erases it discharged.
    fn attribute(&mut self, work: rtdb_erasure::progress::RewriteWork) {
        self.progress.patched = work.patched;
        self.progress.punctured = work.punctured;
        self.progress.sketch_pages = work.sketch_pages;
        self.progress.index_sections = work.index_sections;
    }

    fn include(&mut self, member: Self) -> Result<()> {
        let add = |left: u64, right: u64| left.checked_add(right).ok_or_else(|| {
            Anomaly::from_code(rtdb_erasure::errors::ERASE_PROGRESS, "The family purge receipt exceeds its surface count")
        });
        self.progress.patched = add(self.progress.patched, member.progress.patched)?;
        self.progress.punctured = add(self.progress.punctured, member.progress.punctured)?;
        self.progress.sketch_pages = add(self.progress.sketch_pages, member.progress.sketch_pages)?;
        self.progress.index_sections = add(self.progress.index_sections, member.progress.index_sections)?;
        self.progress.settled = self.progress.settled.zip(member.progress.settled).map(|(left, right)| left.max(right));
        self.progress.audited.extend(member.progress.audited);
        self.progress.keyrings.extend(member.progress.keyrings);
        self.progress.landed.extend(member.progress.landed);
        self.progress.judged.extend(member.progress.judged);
        self.landings_judged &= member.landings_judged;
        for (database, logged) in member.logs {
            self.logs.entry(database).and_modify(|settled| *settled &= logged).or_insert(logged);
        }
        Ok(())
    }
}

/// Whether every shard database `entry` names confirmed the totals the erase kept (SHARD-v2 ix-guard, R28): each owner shard
/// holds the payload-free counts of the places it owns, and the purge receipt lists each shard's own. An erase that kept no
/// total, or a database of one shard, owes none and the entry alone settles it.
fn carries_confirmed(entry: &rtdb_fold_persisted::ledger::erase_ledger::Entry, evidence: &rtdb_erasure::progress::EraseEvidence) -> bool {
    let shards: std::collections::BTreeSet<[u8; 16]> = entry.shards.iter().copied().collect();
    evidence.confirmed_kept_totals(&shards, &entry.kept_totals).is_some()
}

async fn retired_routers(
    site: &rtdb_writer::EraseSite, issuer: uuid::Uuid, position: u64,
    entry: &rtdb_fold_persisted::ledger::erase_ledger::Entry, evidence: &rtdb_erasure::progress::EraseEvidence,
) -> Result<Option<std::collections::BTreeSet<RouterRetirement>>> {
    let models = rtdb_tx::typed::routers::router_models_table();
    if !entry.tables.iter().any(|(table, _)| *table == models) { return Ok(Some(Default::default())); }
    let (_, subjects) = rtdb_fold_persisted::ledger::erase_ledger::subjects(site.store.as_ref(), &site.domain, issuer, position).await?;
    let models = subjects.reach(&models).unwrap_or_default();
    // Every shard database that held a copy retires it: the purge waits on each, not on the first to report (SHARD-v2).
    let members: std::collections::BTreeSet<[u8; 16]> = std::iter::once(*issuer.as_bytes()).chain(entry.shards.iter().copied()).collect();
    Ok(evidence.retired_routers(&members, rtdb_value::coord::Version(position), models.into_keys()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use rtdb_keys::names::{KeyringId, LineageId};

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
                (retired.0, Discharge::Disposed { end: 4 }),
                (clear.0, Discharge::Clear { at: 11, pass: [6; 16] }),
            ].into(),
            positions: [10, 11, 12].into(),
            ..FamilyReceipt::default()
        };
        assert_eq!(durable_settlement(10, &evidence, Some(&family)), DurableSettlement {
            members: [
                (issuer, MemberDischarge::CoveredThrough(16)),
                (child, MemberDischarge::RewrittenAt(12)),
                (retired, MemberDischarge::DisposedEnd(4)),
                (clear, MemberDischarge::ClearAt(11)),
            ].into(),
            key_shredded_positions: [10, 11, 12].into(),
        });
    }

    #[test]
    fn a_family_purge_receipt_includes_each_jobs_surfaces_and_counts_a_shared_log_once() {
        let issuer = Uuid::from_u128(10);
        let shared = Uuid::from_u128(11);
        let child = Uuid::from_u128(12);
        let ring = |id| KeyringId { lineage: LineageId([id; 16]), keyring: [id; 16] };
        let mut purge = MemberPurge {
            progress: EraseEvidence {
                patched: 1, punctured: 2, sketch_pages: 3, index_sections: 4, settled: Some(5),
                audited: ["issuer".to_owned()].into(), keyrings: [ring(1)].into(),
                landed: ["landing".to_owned()].into(), ..EraseEvidence::default()
            },
            logs: BTreeMap::from([(issuer, true), (shared, false)]),
            landings_judged: false,
        };
        purge.include(MemberPurge {
            progress: EraseEvidence {
                patched: 10, punctured: 20, sketch_pages: 30, index_sections: 40, settled: Some(50),
                audited: ["child".to_owned()].into(), keyrings: [ring(1), ring(2)].into(),
                landed: ["landing".to_owned()].into(), judged: ["landing".to_owned()].into(),
                ..EraseEvidence::default()
            },
            logs: BTreeMap::from([(shared, true), (child, true)]),
            landings_judged: true,
        }).unwrap();
        assert_eq!(purge.logs, BTreeMap::from([(issuer, true), (shared, false), (child, true)]));
        let progress = &purge.progress;
        assert_eq!((progress.patched, progress.punctured, progress.sketch_pages, progress.index_sections), (11, 22, 33, 44));
        assert_eq!(progress.keyrings, BTreeSet::from([ring(1), ring(2)]));
        assert_eq!(progress.audited, BTreeSet::from(["child".to_owned(), "issuer".to_owned()]));
        assert_eq!(progress.settled, Some(50));
        assert!(!purge.landings_judged);

        purge.include(MemberPurge { progress: EraseEvidence::default(), logs: BTreeMap::new(), landings_judged: true }).unwrap();
        assert_eq!(purge.progress.settled, None);
    }
}
