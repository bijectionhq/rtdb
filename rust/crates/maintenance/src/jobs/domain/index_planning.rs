//! Index section planning from an admitted catalog root.

#[path = "index_planning_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod index_planning_step;

use std::{collections::BTreeSet, sync::Arc};

use rtdb_budget::memory::MemoryBudget;
use bijection_effects::Monotonic;
use rtdb_fold_core::erasure::{ErasurePolicy, LedgerMark};
use rtdb_erase_ledger::erase_ledger;
use rtdb_catalog::{CatalogTrie, Decision, Retirement, PublishRecord, derived_retirement};
use rtdb_index::section::SectionKey;
use crate::derived_kinds::DerivedKinds;
use rtdb_fold_persisted::{catalog::{CatalogFile, PageCache}, head::HeadState, index::{Maintained, unsectioned}};
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_keys::lineage::LineageSecrets;
use rtdb_unit_store::{cache::BufferPool, unit_store::UnitStore};
use rtdb_storage_encoding::{coord::Version, object::ObjectName};
use {rtdb_value::error::Result, rtdb_storage_encoding::id::TableRef};

use uuid::Uuid;

use rtdb_erase_ledger::coverage::ErasureCoverage;
use rtdb_fold_persisted::catalog::roots::SuccessorSource;
use super::{DomainJobs, JobRequest, JobRoot, JobWriter, JobPlan, Removal};
use crate::{MergeConfig, unit_purge::UnitPurge, walk::each};

/// Whether the catalog holds a retirement now, by this publication or an earlier one.
fn is_settled(decision: &Decision) -> bool {
    index_planning_step::retirement_settled(matches!(decision, Decision::Applied), matches!(decision, Decision::AlreadyApplied))
}

fn has_index(files: &[CatalogFile]) -> bool {
    files.iter().any(|file| file.descriptor.index_objects().next().is_some())
}

/// The index objects of `files` whose identity is `detached`.
fn detached_objects(files: &[CatalogFile], detached: &BTreeSet<[u8; 32]>) -> BTreeSet<ObjectName> {
    files.iter().flat_map(|file| file.descriptor.index_objects())
        .filter_map(|(identity, name)| index_planning_step::retire_name(detached.contains(&identity), name)).collect()
}

impl DomainJobs {
    /// The jobs of `domain`, over `units` as stored (the read cache applied, unconfined, so every fork family's files
    /// are read), installing roots through `page_cache` under each database's lineage secret from `lineage_secrets`,
    /// reading each database's files through the successors `successors` serves, and building the derived artefacts of
    /// `derived_kinds` within `memory`.
    /// `erasure` is the deployment's erasure policy, which every node and worker plans and builds the physical removal
    /// under: it has no default, so a role that builds jobs cannot silently plan them under another policy (lane 14,
    /// wave-4 census D1). `masking_marks` say which of an ancestor's erases count, and for the same reason have no default:
    /// a planner of a domain that keeps marks passes them, and a worker, which plans nothing, or a domain without marks
    /// passes `None`.
    #[expect(clippy::too_many_arguments, reason = "each is a separate port the host assembles; no bundle type carries them")]
    pub fn new(
        merge_config: MergeConfig,
        domain: StorageDomain, units: UnitStore, page_cache: Arc<PageCache>, lineage_secrets: Arc<dyn LineageSecrets>,
        successors: Arc<dyn SuccessorSource>, derived_kinds: DerivedKinds, memory: Arc<MemoryBudget>,
        monotonic: Arc<dyn Monotonic>, coverage: Arc<dyn ErasureCoverage>, erasure: ErasurePolicy,
        masking_marks: Option<erase_ledger::MaskingMarks>,
    ) -> Self {
        let store: Arc<UnitStore> = Arc::new(units.clone());
        let removal = Removal { purge: UnitPurge::new(erasure), standing: None, paces: Default::default() };
        Self {
            domain, head_codec: &rtdb_fold_persisted::BaseHead, units, store, page_cache, lineage_secrets, successors, derived_kinds, memory,
            merge_config, masking_marks, monotonic, removal, coverage,
            observer: Arc::new(crate::LoggingCompactionObserver), refusals: Default::default(),
        }
    }

    pub(super) async fn maintained(&self, head: &HeadState, storage: &Arc<BufferPool>, table: &TableRef) -> Result<Maintained> {
        self.derived_kinds.sections().maintained(head, storage, table).await
    }

    /// Publishes an exact-name retirement from the root's retained definition history.
    pub(in crate::jobs) async fn retire_stage_sections(
        &self, db_id: Uuid, root: JobRoot, table: &TableRef, writer: &dyn JobWriter,
    ) -> Result<bool> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(index_planning_step::retry_retirement(None)) };
        let head = self.root_head(db_id, &catalog).await?;
        let Some(record) = self.stage_retirement(&head, table).await? else { return Ok(index_planning_step::retry_retirement(None)); };
        let chain = self.catalog_chain(db_id, &catalog).await?;
        let ledger = self.counted_erases(&chain).await?;
        let decision = writer.publish_job(&root, record, ledger).await?;
        Ok(index_planning_step::retry_retirement(Some(is_settled(&decision))))
    }

    /// The exact names detached in the supplied owner's catalog and retained definition fold.
    pub async fn stage_retirement(&self, head: &HeadState, table: &TableRef) -> Result<Option<PublishRecord>> {
        let catalog = head.catalog();
        let Some(entry) = catalog.table_catalog().entry(table) else { return Ok(None) };
        let tries = catalog.tries(table).await?;
        if index_planning_step::skip_discovery(has_index(tries.files())) { return Ok(None); }
        let storage = self.section_storage();
        let detached = self.derived_kinds.sections().detached_stages(head, &storage, table).await?;
        let retirements = detached_objects(tries.files(), &detached);
        if !index_planning_step::publish_retirement(retirements.len()) { return Ok(None); }
        derived_retirement(entry.oid, catalog.at(), retirements.into_iter().map(Retirement::File).collect(), Vec::new()).map(Some)
    }

    pub(super) fn cold_section_archive<'a>(
        head: &'a HeadState, table: &TableRef,
    ) -> Option<(&'a rtdb_catalog::ColdArchiveRoot, Version)> {
        let archive = head.cold_archive(table)?;
        let last = head.catalog().last_erase(table).map(|version| version.0);
        Some((archive, Version(index_planning_step::erase_floor(last))))
    }

    pub(super) fn owes_cold_section(summary: &rtdb_catalog::ColdManifestSummary, key: &SectionKey, last_erase: Version) -> bool {
        crate::jobs::section_step::owes_cold(summary.covers(key), summary.erase_settled_through.0, last_erase.0)
    }

    /// The manifests of `key`'s table's cold archive at `head` whose runs owe `key`'s section, at most
    /// four manifests per pass: each reaches the key's generation without recording it, and its erasure settlement
    /// reaches the table's latest erase (one that lags waits for settlement). Every read of the key refuses
    /// `section-missing` until each such manifest's successor lands.
    pub(super) fn owed_cold_sections<'a>(
        head: &'a HeadState, key: &'a SectionKey, turn: u64,
    ) -> impl Iterator<Item = &'a rtdb_catalog::ColdManifestSummary> {
        Self::cold_section_archive(head, &key.table).into_iter().flat_map(move |(archive, last_erase)| {
            crate::job::planning_order(&archive.manifests, turn)
                .filter(move |summary| Self::owes_cold_section(summary, key, last_erase))
                .take(index_planning_step::cold_limit(archive.manifests.len()))
        })
    }

    async fn table_sections(
        &self, db_id: Uuid, root: JobRoot, ledger: &LedgerMark, resident: &HeadState, storage: &Arc<BufferPool>, table: &TableRef,
    ) -> Result<Vec<JobRequest>> {
        let mut requests = Vec::new();
        let maintained = self.maintained(resident, storage, table).await?;
        for key in &maintained.keys {
            for trie in unsectioned(resident.snapshot(), key) {
                self.note_failed_section(db_id, table, trie, key);
                requests.push(JobRequest::sections(*db_id.as_bytes(), root, ledger.clone(), key.clone(), trie.key.to_string()));
            }
            for summary in Self::owed_cold_sections(resident, key, root.turn) {
                requests.push(JobRequest::cold_sections(
                    *db_id.as_bytes(), root, ledger.clone(), key.clone(), summary.manifest_key.to_string(),
                ));
            }
        }
        Ok(requests)
    }

    /// Counts the section `key` of `trie` as unbuilt where its last build failed and no row is to blame.
    fn note_failed_section(&self, db_id: Uuid, table: &TableRef, trie: &CatalogTrie, key: &SectionKey) {
        let failure = trie.index_sections().failure(key).map(|failure| (&failure.code, failure.row.is_some()));
        if let Some(code) = index_planning_step::unbuilt_code(failure) {
            self.note_unbuilt(db_id, table, Some(&trie.key.to_string()), code);
        }
    }

    /// The cold erase settlements and the missing sections of `table`, where it has files in either store.
    async fn table_requests(
        &self, db_id: Uuid, root: JobRoot, ledger: &LedgerMark, head: &HeadState, storage: &Arc<BufferPool>, table: &TableRef,
    ) -> Result<(Vec<JobRequest>, Result<Vec<JobRequest>>)> {
        let resident = head.make_resident(std::slice::from_ref(table)).await?;
        let cold = resident.cold_archive(table).is_some();
        let current = resident.snapshot().trie_catalog().has_current_tries(table);
        if !index_planning_step::plan_table(current, cold) { return Ok((Vec::new(), Ok(Vec::new()))); }
        // A table whose sections cannot be planned still settles its cold erases.
        let settlements = Self::cold_erasure_requests(db_id, root, ledger, &resident, table);
        let sections = self.table_sections(db_id, root, ledger, &resident, storage, table).await;
        Ok((settlements, sections))
    }

    /// The missing index sections at `root`, each published independently, and the cold erase settlements cold sections
    /// wait on.
    pub async fn section_requests(&self, db_id: Uuid, root: JobRoot) -> Result<JobPlan> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(JobPlan::default()); };
        let chain = self.catalog_chain(db_id, &catalog).await?;
        let ledger = self.counted_erases(&chain).await?;
        let head = self.root_head(db_id, &catalog).await?;
        let storage = self.section_storage();
        let (head, ledger, storage) = (&head, &ledger, &storage);
        let walk = each(catalog.tables(), move |table| self.table_requests(db_id, root, ledger, head, storage, table)).await;
        let mut plan = JobPlan::default();
        let mut owing: BTreeSet<TableRef> = walk.failed.iter().map(|(table, _)| (*table).clone()).collect();
        for (table, (settlements, sections)) in walk.done {
            plan.requests.extend(settlements);
            if index_planning_step::still_owing(&sections) { owing.insert(table.clone()); }
            plan.add(table, sections);
        }
        self.refusals.owing_sections(db_id, &owing);
        plan.unreadable.extend(walk.failed.into_iter().map(|(table, error)| (table.clone(), error)));
        Ok(plan)
    }
}
