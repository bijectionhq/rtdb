//! Wall time for index preparation leases.

use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_effects::{Monotonic, WallClock};
use rtdb_fold_core::erasure::ErasurePolicy;
use rtdb_fold_persisted::{catalog::{Decision, PageCache, Retirement, PublishRecord, derived_retirement}, derived::DerivedKinds, head::HeadState, index::{Maintained, unsectioned}, ledger::erase_ledger};
use rtdb_keys::{StorageDomain, lineage::LineageSecrets};
use rtdb_unit_store::{cache::BufferPool, unit_store::UnitStore};
use rtdb_value::{error::Result, id::TableRef, timestamp::Timestamp};

use uuid::Uuid;

use super::{DomainJobs, JobRequest, JobRoot, JobWriter, Removal, SectionPlan, SuccessorSource};
use crate::unit_purge::UnitPurge;

pub(super) struct StageExpiryClock(Arc<dyn WallClock>);

impl DomainJobs {
    /// The jobs of `domain`, over `units` as stored (the read cache applied, unconfined, so every fork family's files
    /// are read), installing roots through `page_cache` under each database's lineage secret from `lineage_secrets`,
    /// reading each database's files through the successors `successors` serves, and building the derived artefacts of
    /// `derived_kinds` within `memory`. `erase_ledger_bytes` bounds what one job reads of a chain's ledgers.
    #[expect(clippy::too_many_arguments, reason = "each is a separate port the host assembles; no bundle type carries them")]
    pub fn new(
        domain: StorageDomain, units: UnitStore, page_cache: Arc<PageCache>, lineage_secrets: Arc<dyn LineageSecrets>,
        successors: Arc<dyn SuccessorSource>, derived_kinds: DerivedKinds, memory: Arc<MemoryBudget>, erase_ledger_bytes: u64,
        monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>,
    ) -> Self {
        let store: Arc<UnitStore> = Arc::new(units.clone());
        let removal = Removal { purge: UnitPurge::new(ErasurePolicy::default()), standing: None };
        Self {
            domain, head_codec: &rtdb_fold_persisted::BaseHead, units, store, page_cache, lineage_secrets, successors, derived_kinds, memory,
            erase_ledger_bytes, monotonic, stage_clock: StageExpiryClock(wall), removal,
            parked_redactions: Default::default(),
        }
    }

    pub(super) async fn maintained(&self, head: &HeadState, storage: &Arc<BufferPool>, table: &TableRef) -> Result<Maintained> {
        let now = Timestamp(self.stage_clock.0.now().as_micros());
        self.derived_kinds.sections().maintained(head, storage, now, table).await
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

    /// The missing index sections at `root`, each published independently.
    pub async fn section_requests(&self, db_id: Uuid, root: JobRoot) -> Result<SectionPlan> {
        let Some(catalog) = self.root_catalog(db_id, root).await? else { return Ok(SectionPlan::default()); };
        let chain = self.catalog_chain(db_id, &catalog).await?;
        let ledger = erase_ledger::mark(self.store.as_ref(), self.domain.as_str(), &chain).await?;
        let head = self.root_head(db_id, &catalog).await?;
        let storage = self.section_storage();
        let stage_time = Timestamp(self.stage_clock.0.now().as_micros());
        let mut plan = SectionPlan::default();
        for table in catalog.tables() {
            let table_plan = async {
                let resident = head.make_resident(std::slice::from_ref(table)).await?;
                if resident.snapshot().trie_entries(table).is_empty() { return Ok(()); }
                let maintained = self.derived_kinds.sections().maintained(&resident, &storage, stage_time, table).await?;
                for key in maintained.keys {
                    for trie in unsectioned(resident.snapshot(), &key) {
                        plan.requests.push(JobRequest::sections(*db_id.as_bytes(), root, ledger.clone(), key.clone(), trie.key.to_string()));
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
