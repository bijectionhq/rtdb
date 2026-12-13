//! The re-purge of a root a successor inherited, before it serves (R60 RE5(b), [`crate::repurge`]).

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_fold_persisted::catalog::BoundedCatalog;
use rtdb_fold_persisted::ledger::erase_ledger;
use rtdb_unit_store::keyrings::PublicationKeys;
use rtdb_unit_store::reclaim_ledger::CollectionRecords;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use super::audit::{AuditRecord, ErasureAudit};
use super::plan::{ErasePlan, Erased, Member, family};
use super::swap::{self, EraseSwap};
use super::{EraseOutcome, ErasureIncident, LineageSuccessors};
use crate::progress::{EraseProgress, EraseProgressRecords};
use crate::repurge::{InheritedRoot, Repurged, due_erases, due_units};
use crate::passes::collector::Collector;

impl Collector {
    /// Re-purges `inherited`, a root its successor inherited, before the successor serves anything (R60 RE5(b)).
    ///
    /// It reads the root's purge frontier of each closed unit and, from the erase ledger and the progress records of every
    /// database of `inherited.chain` (and of the root's keys and predecessor), the newest K11 completion of each closed unit
    /// at the predecessor. For each unit whose frontier is absent or below that completion ([`due_units`]), it re-runs K11 over
    /// the inherited files for every erase that closes the unit: the Bloom filter, then the exact set, and, where a file may
    /// hold one of the erase's units, the erase job's rewrite of the successor's files alone, every other member of the
    /// issuer's family counted as covered through its newest root, so the punctures spare what any of them still reads. The
    /// rewrite is claimed under the successor, so the erase's purge receipt names it, and for a placed successor (`s′`) the
    /// claim awaits a durable root of the successor that records the purge frontier (RE5(a)).
    ///
    /// Call contract: the caller (the restore and loss paths of a placed database) calls it once the successor's database
    /// holds the inherited root and before the successor serves any read or write, and serves nothing while it fails; it is
    /// idempotent, so a caller that failed calls it again. The comparison never reads an erase's ledger position.
    ///
    /// Fails `rtdb.erasure/repurge-incomplete` where a rewrite left an erased unit reachable, a reached page was lost, or the
    /// audit could not finish within its page budget, and with what a read of the ledger, the progress records or a root failed
    /// with.
    pub async fn repurge_inherited(&self, inherited: &InheritedRoot) -> Result<Repurged> {
        let store = Arc::clone(self.storage.store());
        let domain = self.storage.domain_name().to_owned();
        let cache = crate::storage::page_cache(self.storage.options().cache_bytes, &self.storage.options().memory);
        let catalog = BoundedCatalog::install(inherited.root.clone(), store.clone(), self.storage.object_names(inherited.keys).await?, cache, self.storage.head_codec()).await?;
        rtdb_fold_persisted::ledger::retirement::require_lineage_basis(&store, &domain, inherited.keys, catalog.at().0).await?;
        let successors = LineageSuccessors::resolved(Arc::clone(&store), self.storage.units().clone(), inherited.keys, &inherited.chain);
        let catalog = Arc::new(catalog.with_successors(Arc::new(successors)));
        let frontiers = self.storage.open_head(&catalog)?.map(|meta| meta.purge_frontiers().clone()).unwrap_or_default();

        // Every ledger whose erase reaches the root, each once, nearest first.
        let mut issuers: Vec<Uuid> = Vec::new();
        for database in std::iter::once(inherited.keys).chain(inherited.chain.iter().copied()).chain(std::iter::once(inherited.predecessor)) {
            if !issuers.contains(&database) { issuers.push(database); }
        }
        let progress = EraseProgressRecords::new(store.as_ref(), &domain);
        let predecessor = *inherited.predecessor.as_bytes();
        let mut erases: Vec<(Uuid, u64, Vec<[u8; 32]>)> = Vec::new();
        let mut completions = Vec::new();
        for issuer in issuers {
            for position in erase_ledger::listed(store.as_ref(), &domain, issuer).await? {
                let Some(entry) = erase_ledger::written_entry(store.as_ref(), &domain, issuer, position).await? else { continue };
                if entry.units.is_empty() { continue; }
                if let Some(completion) = progress.evidence(issuer, position).await?.completion(&predecessor) {
                    completions.push((entry.units.clone(), completion));
                }
                erases.push((issuer, position, entry.units));
            }
        }
        let units = due_units(&frontiers, completions.iter().map(|(units, completion)| (units.as_slice(), *completion)));
        let mut repurged = Repurged { units, rewritten: BTreeMap::new() };
        if repurged.units.is_empty() { return Ok(repurged); }

        let chain: Vec<Uuid> = if inherited.keys == inherited.successor { inherited.chain.clone() } else {
            std::iter::once(inherited.keys).chain(inherited.chain.iter().copied()).collect()
        };
        let member = Member::inherited(inherited, catalog, chain);
        let rerun = due_erases(erases.iter().map(|(issuer, position, units)| (*issuer, *position, units.as_slice())), &repurged.units);
        for (issuer, position) in rerun {
            if let Some(outcome) = self.repurge_erase(issuer, position, &member, inherited.placed).await? {
                repurged.rewritten.insert((issuer, position), outcome);
            }
        }
        Ok(repurged)
    }

    /// K11 of the erase at `position` of `issuer` over `successor`'s inherited files alone (R60 RE5(b)): `None` where no file
    /// may hold one of the erase's units, else the rewrite, claimed under the successor before it starts and recorded under the
    /// same pass once it lands, then audited.
    async fn repurge_erase(&self, issuer: Uuid, position: u64, successor: &Member, placed: bool) -> Result<Option<EraseOutcome>> {
        let domain = self.storage.domain_name().to_owned();
        let store = Arc::clone(self.storage.store());
        let (entry, subjects) = erase_ledger::subjects(store.as_ref(), &domain, issuer, position).await?;
        if !self.may_hold_units(&successor.catalog, &entry.units).await? {
            return Ok(None);
        }
        let plan = ErasePlan::over(&self.storage);
        let mut members = plan.members(issuer).await?;
        let own = members.iter().find(|member| member.database == issuer)
            .ok_or_else(|| Anomaly::from_code(crate::errors::ERASE_ISSUER_UNROOTED, "The issuer of an erase to re-purge has no root"))?;
        let own_meta = self.storage.open_head(&own.catalog)?
            .ok_or_else(|| Anomaly::from_code(crate::errors::ERASE_JOB, "A root records no fold metadata"))?;
        let lost = rtdb_unit_store::crypt::lineage::loss_links(store.as_ref(), std::iter::once(issuer).chain(own.chain.iter().copied())).await?;
        let family = family(issuer, &lost);
        let writer_epoch = CollectionRecords::new(store.as_ref()).registered_epoch(issuer).await?;
        let marks = Arc::new(PublicationKeys::new(Arc::clone(self.storage.units().keys()), own_meta.lineage_id()));
        let marking = self.storage.units().sealing(Arc::clone(&marks),
            rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&store), issuer, 0));
        // Only the successor's inherited files are walked; every other member counts as covered through its newest root, and
        // still counts for what the punctures may take.
        let covered: BTreeMap<Uuid, u64> = members.iter().filter(|member| member.database != successor.database)
            .map(|member| (member.database, member.through.0)).collect();
        members.retain(|member| member.database != successor.database);
        members.push(successor.clone());

        let database = *successor.database.as_bytes();
        let pass = Uuid::new_v4().into_bytes();
        let claim = EraseProgress::RewriteClaimed {
            pass, owners: BTreeSet::from([database]), clear: BTreeSet::new(), retired: BTreeSet::new(), staged: BTreeSet::new(),
            checkpointed: if placed { BTreeSet::from([database]) } else { BTreeSet::new() },
        };
        let records = EraseProgressRecords::new(marking.as_ref(), &domain);
        records.write(issuer, position, &claim).await?;
        marks.publish().await?;
        if placed { self.storage.after_settlement_input(issuer, position, None).await?; }

        let auditor = ErasureAudit::over(&self.storage);
        let progress = EraseProgressRecords::new(store.as_ref(), &domain);
        let record = AuditRecord { store: Arc::clone(&marking), domain: &domain, issuer, position };
        let mut content = auditor.content_audit(&subjects, &entry.units, progress.audited(issuer, position).await?, Some(record));
        let erased = Erased { issuer, position, subjects: &subjects, closed_units: &entry.units };
        let intent = swap::PunctureIntent { marking: marking.as_ref(), marks: marks.as_ref(), domain: &domain, issuer, position };
        let swap = EraseSwap::over(&self.storage, &self.time);
        let mut outcome = swap.rebuild(&erased, &family, writer_epoch, &members, &covered, entry.erase_by, &mut content, &intent).await?;
        if outcome.punctured > 0 {
            erase_ledger::record_punctured(marking.as_ref(), &domain, issuer, position).await?;
        }
        if let Some(swept) = outcome.swept(pass, true) {
            records.write(issuer, position, &swept).await?;
            marks.publish().await?;
            if placed { self.storage.after_settlement_input(issuer, position, None).await?; }
        }
        swap.judge_punctures(marking.as_ref(), &domain, issuer, position, entry.erase_by, &mut outcome).await?;
        let mut incidents = Vec::new();
        for (object, pages) in &outcome.lost {
            let incident = ErasureIncident::LostPage { issuer, position, object: object.clone(), pages: pages.clone(), erase_by: entry.erase_by };
            incident.raise(self.storage.incidents());
            incidents.push(incident);
        }
        if !outcome.reached.is_empty() {
            content.after_swap(self.storage.unshared_buffers(self.storage.options().buffer_bytes));
            let audit = auditor.audit_erased_content(&erased, &family, &mut content).await?;
            let incomplete = audit.failed() || audit.unfinished;
            outcome.audit = Some(audit);
            if incomplete {
                return Err(Anomaly::from_code(crate::errors::REPURGE_INCOMPLETE,
                    format!("The re-purge of {}'s inherited root left the erase at {position} of {issuer} reachable", successor.database)));
            }
        }
        marks.publish().await?;
        if placed { self.storage.after_settlement_input(issuer, position, None).await?; }
        if !incidents.is_empty() {
            return Err(Anomaly::from_code(crate::errors::REPURGE_INCOMPLETE,
                format!("The re-purge of {}'s inherited root cannot rewrite the erase at {position} of {issuer}: {incidents:?}", successor.database)));
        }
        Ok(Some(outcome))
    }
}
