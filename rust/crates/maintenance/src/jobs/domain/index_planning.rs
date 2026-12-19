//! Index section planning from an admitted catalog root.

use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_effects::Monotonic;
use rtdb_fold_core::erasure::ErasurePolicy;
use rtdb_erase_ledger::erase_ledger;
use rtdb_catalog::{Decision, Retirement, PublishRecord, derived_retirement, read_cold_manifest};
use rtdb_index::section::SectionKey;
use rtdb_fold_persisted::{catalog::PageCache, derived_kinds::DerivedKinds, head::HeadState, index::{Maintained, unsectioned}};
use rtdb_keys::{StorageDomain, lineage::LineageSecrets};
use rtdb_unit_store::{cache::BufferPool, unit_store::UnitStore};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, id::TableRef};

use uuid::Uuid;

/// The rehydrations one planning pass offers per table. Each returns up to [`rtdb_catalog::MAX_COLD_MANIFEST_RUNS`]
/// runs to the hot catalog, and a pass plans one only for a table whose hot runs already carry every maintained key's
/// section, so a table's archive comes back one manifest at a time, each backfilled before the next.
const REHYDRATIONS_PER_PASS: usize = 1;

/// The stays-cold verdicts [`StaysCold`] remembers; past it a further manifest is read again on each pass.
const STAYS_COLD_MEMO: usize = 4096;

/// Passive memo of the cold manifests, by content digest, that a rehydration can never return because a run has no
/// published descriptor to return under (`ColdRunEntry::rehydrated` refuses it). The manifest's immutable bytes decide
/// that verdict, so planning skips the manifest without reading it again. A verdict that depends on the head (a cap, a
/// restore, settlement) is never remembered.
#[derive(Default)]
pub(super) struct StaysCold(std::sync::Mutex<std::collections::BTreeSet<[u8; 32]>>);

impl StaysCold {
    fn knows(&self, digest: &[u8; 32]) -> bool {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).contains(digest)
    }

    fn remember(&self, digest: [u8; 32]) {
        let mut known = self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if known.len() < STAYS_COLD_MEMO { known.insert(digest); }
    }
}

use super::{DomainJobs, JobRequest, JobRoot, JobWriter, Removal, SectionPlan, SuccessorSource};
use crate::{MergeConfig, unit_purge::UnitPurge};

impl DomainJobs {
    /// The jobs of `domain`, over `units` as stored (the read cache applied, unconfined, so every fork family's files
    /// are read), installing roots through `page_cache` under each database's lineage secret from `lineage_secrets`,
    /// reading each database's files through the successors `successors` serves, and building the derived artefacts of
    /// `derived_kinds` within `memory`. `erase_ledger_bytes` bounds what one job reads of a chain's ledgers.
    #[expect(clippy::too_many_arguments, reason = "each is a separate port the host assembles; no bundle type carries them")]
    pub fn new(
        domain: StorageDomain, units: UnitStore, page_cache: Arc<PageCache>, lineage_secrets: Arc<dyn LineageSecrets>,
        successors: Arc<dyn SuccessorSource>, derived_kinds: DerivedKinds, memory: Arc<MemoryBudget>, erase_ledger_bytes: u64,
        monotonic: Arc<dyn Monotonic>,
    ) -> Self {
        let store: Arc<UnitStore> = Arc::new(units.clone());
        let removal = Removal { purge: UnitPurge::new(ErasurePolicy::default()), standing: None };
        Self {
            domain, head_codec: &rtdb_fold_persisted::BaseHead, units, store, page_cache, lineage_secrets, successors, derived_kinds, memory,
            merge_config: MergeConfig::default(), erase_ledger_bytes, monotonic, removal, stays_cold: StaysCold::default(),
        }
    }

    pub(super) async fn maintained(&self, head: &HeadState, storage: &Arc<BufferPool>, table: &TableRef) -> Result<Maintained> {
        self.derived_kinds.sections().maintained(head, storage, table).await
    }

    /// Publishes an exact-name retirement from the root's retained definition history.
    pub(in crate::jobs) async fn retire_stage_sections(
        &self, db_id: Uuid, root: JobRoot, table: &TableRef, writer: &dyn JobWriter,
    ) -> Result<bool> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(false) };
        let head = self.root_head(db_id, &catalog).await?;
        let Some(record) = self.stage_retirement(&head, table).await? else { return Ok(false); };
        let chain = self.catalog_chain(db_id, &catalog).await?;
        let ledger = erase_ledger::mark(self.store.as_ref(), self.domain.as_str(), &chain).await?;
        let decision = writer.publish_job(&root, record, ledger).await?;
        Ok(!matches!(decision, Decision::Applied | Decision::AlreadyApplied | Decision::TableRetired))
    }

    /// The exact names detached in the supplied owner's catalog and retained definition fold.
    pub async fn stage_retirement(&self, head: &HeadState, table: &TableRef) -> Result<Option<PublishRecord>> {
        let catalog = head.catalog();
        let Some(entry) = catalog.table_catalog().entry(table) else { return Ok(None) };
        let tries = catalog.tries(table).await?;
        if !tries.files().iter().any(|file| file.descriptor.index_objects().next().is_some()) {
            return Ok(None);
        }
        let storage = self.section_storage();
        let detached = self.derived_kinds.sections().detached_stages(head, &storage, table).await?;
        let retirements: std::collections::BTreeSet<_> = tries.files().iter()
            .flat_map(|file| file.descriptor.index_objects())
            .filter_map(|(identity, name)| detached.contains(&identity).then_some(name))
            .collect();
        if retirements.is_empty() { return Ok(None); }
        derived_retirement(entry.oid, catalog.at(), retirements.into_iter().map(Retirement::File).collect(), Vec::new()).map(Some)
    }

    /// The rehydration of the first cold manifests of `table` at `head` that a key of `keys` maintained on the table
    /// reaches (only `manifest` where named), at most [`REHYDRATIONS_PER_PASS`], planned at `root`: the manifest's runs owe
    /// the key sections that backfill cannot reach while they are cold. A manifest whose erasure settlement lags the
    /// table's last erase waits for it; one with a run that cannot return under its recorded descriptor (remembered in
    /// [`StaysCold`], never read again), or that the head would refuse to rehydrate (a restore or an inherited cap clips a
    /// run), stays cold, and every read of the key keeps refusing `section-missing` while it does.
    pub(in crate::jobs) async fn cold_rehydrations(
        &self, db_id: Uuid, root: JobRoot, head: &HeadState, table: &TableRef, keys: &[SectionKey], manifest: Option<&str>,
    ) -> Result<Vec<PublishRecord>> {
        let Some(generation) = keys.iter().filter(|key| key.table == *table).map(|key| key.generation).min() else {
            return Ok(Vec::new());
        };
        let catalog = head.catalog();
        let (Some(archive), Some(entry)) = (head.cold_archive(table), catalog.table_catalog().entry(table)) else {
            return Ok(Vec::new());
        };
        if catalog.retirement(table).is_some() { return Ok(Vec::new()); }
        let settled = catalog.last_erase(table).unwrap_or(Version(0));
        let mut records = Vec::new();
        for summary in archive.manifests.iter().filter(|summary| summary.reaches(generation)
            && summary.erase_settled_through >= settled
            && manifest.is_none_or(|named| summary.manifest_key.as_str() == named))
        {
            if records.len() == REHYDRATIONS_PER_PASS { break; }
            if self.stays_cold.knows(&summary.manifest_sha256) { continue; }
            let loaded = read_cold_manifest(self.store.as_ref(), &summary.manifest_key, &self.memory).await?;
            if loaded.summary(summary.manifest_key.clone())? != *summary {
                return Err(Anomaly::from_code(rtdb_catalog::errors::COLD_MANIFEST, "A cold manifest differs from its root's archive"));
            }
            if loaded.entries.iter().any(|run| run.rehydrated().is_err()) {
                self.stays_cold.remember(summary.manifest_sha256);
                continue;
            }
            let record = PublishRecord::cold_rehydration_of(
                entry.oid, catalog.at(), *db_id.as_bytes(), table, root.digest, root.through, root.frontier(),
                &summary.manifest_key, &loaded,
            )?;
            if record.cold_rehydration().is_some_and(|cold| head.check_cold_rehydration(cold).is_ok()) {
                records.push(record);
            }
        }
        Ok(records)
    }

    /// The rehydration `table`'s cold manifest `manifest` at `head` still owes, if `root` offers it.
    pub(in crate::jobs) async fn build_cold_rehydration(
        &self, db_id: Uuid, root: JobRoot, head: &HeadState, table: &TableRef, manifest: &str,
    ) -> Result<Option<PublishRecord>> {
        let storage = self.section_storage();
        let maintained = self.maintained(head, &storage, table).await?;
        Ok(self.cold_rehydrations(db_id, root, head, table, &maintained.keys, Some(manifest)).await?.pop())
    }

    /// The missing index sections at `root`, each published independently.
    pub async fn section_requests(&self, db_id: Uuid, root: JobRoot) -> Result<SectionPlan> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(SectionPlan::default()); };
        let chain = self.catalog_chain(db_id, &catalog).await?;
        let ledger = erase_ledger::mark(self.store.as_ref(), self.domain.as_str(), &chain).await?;
        let head = self.root_head(db_id, &catalog).await?;
        let storage = self.section_storage();
        let mut plan = SectionPlan::default();
        for table in catalog.tables() {
            let table_plan = async {
                let resident = head.make_resident(std::slice::from_ref(table)).await?;
                let cold = resident.cold_archive(table).is_some();
                if resident.snapshot().trie_entries(table).is_empty() && !cold { return Ok(()); }
                let maintained = self.maintained(&resident, &storage, table).await?;
                let planned = plan.requests.len();
                for key in &maintained.keys {
                    for trie in unsectioned(resident.snapshot(), key) {
                        plan.requests.push(JobRequest::sections(*db_id.as_bytes(), root, ledger.clone(), key.clone(), trie.key.to_string()));
                    }
                }
                // The table's hot backfill runs first: a rehydration waits for a pass that plans no section of the table.
                if cold && plan.requests.len() == planned {
                    for record in self.cold_rehydrations(db_id, root, &resident, table, &maintained.keys, None).await? {
                        let Some(rehydration) = record.cold_rehydration() else { continue };
                        plan.requests.push(JobRequest::cold_rehydration(
                            *db_id.as_bytes(), root, ledger.clone(), table.clone(), rehydration.summary.manifest_key.to_string(),
                        ));
                    }
                }
                Ok(())
            }.await;
            if let Err(error) = table_plan {
                plan.unreadable.push((table.clone(), error));
            }
        }
        Ok(plan)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stays_cold_verdict_is_remembered_by_digest_up_to_its_bound() {
        let memo = StaysCold::default();
        assert!(!memo.knows(&[1; 32]));
        memo.remember([1; 32]);
        assert!(memo.knows(&[1; 32]) && !memo.knows(&[2; 32]));
        for index in 0..STAYS_COLD_MEMO as u32 {
            let mut digest = [0; 32];
            digest[..4].copy_from_slice(&index.to_be_bytes());
            memo.remember(digest);
        }
        memo.remember([9; 32]);
        assert!(!memo.knows(&[9; 32]), "a full memo reads further manifests again rather than grow");
    }
}
