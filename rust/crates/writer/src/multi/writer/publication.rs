use std::{collections::BTreeSet, sync::Arc};

use bytes::Bytes;
use logkeeper_contract::Lsn;
use rtdb_blob::key::ObjectKey;
use rtdb_fold_persisted::{
    cow_tree::{AllocatedPageStore, PageReader},
    history::{StagingPageReader, StagingRoot},
};
use rtdb_format::cow_page::{PageDescriptor, RootRef};
use rtdb_unit_store::{
    allocation::ObjectAllocator, keyrings::KeyringRegions,
    reclaim_ledger::{CollectionRecords, StagedPayloadKey}, unit_name::UnitName, unit_store::UnitStore,
};
use rtdb_value::{error::Result, object::PhysicalObjectName, unit_digest::ProtectedUnits};
use uuid::Uuid;

use super::super::{WriterCore, flush::Publication};

/// Passive page allocation during one ordered edit of the staging root.
pub(super) struct PublicationPages {
    reader: Arc<UnitStore>,
    output: Publication,
    allocator: ObjectAllocator,
    database: Uuid,
    epoch: u64,
    lineage: rtdb_keys::names::LineageId,
    next: Lsn,
}

/// Retires the key custody of every protected staged payload `database` claimed under a writer epoch at or below `epoch` that
/// no root of `roots` references (R37): the one staging root at N = 1, every owner's in a database of shards (SHARD-v2 R37,
/// R57 §7), where a part lives at the owner of its cells, a handoff installs it at the receiver before the giver retires it,
/// and a seat appends what home posted it. A payload any root names keeps its key; a newer writer's claim is left to that
/// writer; a custody record of another lineage is refused.
pub(in crate::multi) async fn retire_unheld_payloads(
    store: &Arc<UnitStore>, database: Uuid, epoch: u64, lineage: rtdb_keys::names::LineageId, roots: &[StagingRoot],
) -> Result<()> {
    let records = CollectionRecords::new(store);
    let mut after = None;
    let mut held: Option<BTreeSet<PhysicalObjectName>> = None;
    loop {
        let (page, next) = records.staged_payload_page(database, after.as_ref()).await?;
        if held.is_none() && !page.is_empty() {
            let reader = StagingPageReader::new(store);
            let mut every = BTreeSet::new();
            for root in roots {
                every.extend(root.protected_payloads(&reader).await?);
            }
            held = Some(every);
        }
        for payload in page {
            if payload.epoch > epoch || held.as_ref().is_some_and(|held| held.contains(&payload.address)) {
                continue;
            }
            if payload.seal.lineage != lineage {
                return Err(rtdb_value::error::Anomaly::from_code(
                    rtdb_unit_store::errors::COLLECTION_KEY, "The staged payload key belongs to another lineage"));
            }
            records.retire_staged_payload(database, payload).await?;
        }
        let Some(cursor) = next else { return Ok(()); };
        after = Some(cursor);
    }
}

impl WriterCore {
    /// The caller holds the single-log order point after settling all ambiguous appends.
    /// Compare custody with the installed root so a prepared edit, lost reply or older checkpoint cannot retire a live part.
    pub(in crate::multi) async fn retire_staged_payload_keys(&self) -> Result<()> {
        if self.is_sharded() || self.options.shards.get() != 1 { return Ok(()); }
        let authority = self.authority()?;
        if !self.flush_read().settled_for_flush(authority)? { return Err(rtdb_log::no_writer()); }
        let root = self.state().transactions.head().meta.staging_root().clone();
        retire_unheld_payloads(&self.store, self.options.database, authority.epoch.0, self.options.units.lineage(), &[root]).await
    }

    /// Removes active parts that carry a unit closed by an ordered erase, then settles their keys and orphan allocations.
    pub(in crate::multi) async fn discard_stages_closed_at(&mut self, position: u64) -> Result<()> {
        if self.is_sharded() || self.options.shards.get() != 1 { return Ok(()); }
        let Some(owed) = self.state().transactions.owed_notice().filter(|owed| owed.at().0 == position) else {
            return Ok(());
        };
        let closed: std::collections::BTreeSet<_> = owed.units().iter().copied()
            .map(rtdb_value::unit_digest::UnitDigest).collect();
        if closed.is_empty() { return Ok(()); }
        let pages = self.publication_pages()?;
        let directory = crate::publication::Directory::new(&pages, &self.options.memory);
        let root = self.state().transactions.head().meta.staging_root();
        if let Some(removal) = directory.discard_closed_units(root, &closed).await? {
            pages.finish().await?;
            let epoch = self.authority()?;
            self.writes().append_sections(epoch, rtdb_history::Entry::single(&removal.edit)?).await?;
        }
        self.retire_staged_payload_keys().await
    }

    pub(super) fn publication_pages(&self) -> Result<PublicationPages> {
        let authority = self.authority()?;
        if !self.flush_read().settled_for_flush(authority)? {
            return Err(rtdb_log::no_writer());
        }
        Ok(PublicationPages {
            reader: Arc::clone(&self.store),
            output: self.flush_read().publications()?.publication(),
            allocator: ObjectAllocator::fresh(),
            database: self.options.database,
            epoch: authority.epoch.0,
            lineage: self.options.units.lineage(),
            next: rtdb_log::segment_log::next(self.state().head)?,
        })
    }
}

impl PublicationPages {
    pub(super) async fn finish(&self) -> Result<()> { Ok(self.output.keys.publish().await?) }

    async fn upload(&self, descriptor: PageDescriptor, bytes: Bytes, protected: Option<&ProtectedUnits>) -> Result<PhysicalObjectName> {
        descriptor.validate()?;
        let address = self.allocator.allocate()?;
        let key = ObjectKey::new(address.to_string())?;
        let records = CollectionRecords::new(&self.reader);
        // The next uncheckpointed position protects the allocation across a lost append acknowledgement or writer change.
        records.claim_log_tail(self.database, self.next.0, std::slice::from_ref(&key)).await?;
        if let Some(units) = protected {
            let seal = self.output.keys.assign(&key).await?.seal;
            records.claim_staged_payload(
                self.database, StagedPayloadKey { address, epoch: self.epoch, seal, units: units.clone() },
            ).await?;
        }
        self.output.store.put_unit(&UnitName::new(key)?, &rtdb_seal::layout::FIXED, bytes).await?;
        Ok(address)
    }
}

#[async_trait::async_trait]
impl PageReader for PublicationPages {
    async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
        StagingPageReader::new(&self.reader).get_page(page).await
    }
}

#[async_trait::async_trait]
impl AllocatedPageStore for PublicationPages {
    async fn put_allocated(&self, descriptor: PageDescriptor, bytes: Bytes) -> Result<PhysicalObjectName> {
        self.upload(descriptor, bytes, None).await
    }

    async fn put_staged_payload(
        &self, descriptor: PageDescriptor, bytes: Bytes, units: &ProtectedUnits,
    ) -> Result<PhysicalObjectName> {
        self.upload(descriptor, bytes, Some(units)).await
    }
}

/// The writer's allocated-page port as the staging ground it supplies the shard runtime of a database of shards with
/// ([`crate::plane::Plane::publication`], SHARD-v2 R37): the same tail claim and sealed upload as its own staging.
#[async_trait::async_trait]
impl crate::publication::StagingPages for PublicationPages {
    fn store(&self) -> &dyn AllocatedPageStore { self }

    async fn finish(&self) -> Result<()> { Ok(self.output.keys.publish().await?) }

    async fn retire_unheld_payloads(&self, roots: &[StagingRoot]) -> Result<()> {
        retire_unheld_payloads(&self.reader, self.database, self.epoch, self.lineage, roots).await
    }

    async fn staged_payload_retired(&self, page: &RootRef) -> Result<bool> {
        let object = ObjectKey::new(page.object_key())?;
        let header = self.reader.header_of(&object).await?;
        let seal = header.seal;
        if header.length != page.length || seal.lineage != self.lineage {
            return Ok(false);
        }
        let keys = self.reader.keys();
        let ring = keys.fresh(&object, seal).await?;
        if !ring.objects().any(|(ordinal, name)| ordinal == u32::from(seal.object) && name == object.as_str()) {
            return Ok(false);
        }
        let page_count = header.page_count().max(1);
        if keys.lost_pages(&object, seal, page_count).await?.len() != page_count as usize {
            return Ok(false);
        }
        // The freshly witnessed punctures precede settlement, which acknowledges them in the recovery region.
        Ok(matches!(keys.settle(seal.ring()).await?, KeyringRegions::Live | KeyringRegions::Retired))
    }
}

impl WriterCore {
    /// `pages` as the staging ground of one operation of the shard runtime, charged against `limit` (SHARD-v2 R37, R57 §7).
    pub(super) fn ground_of(&self, pages: PublicationPages, limit: u64) -> crate::publication::StagingGround {
        crate::publication::StagingGround { pages: Arc::new(pages), memory: Arc::clone(&self.options.memory), limit }
    }

    /// Allocates staging directory pages for a seated owner's handoff, under Home's current publication authority.
    #[allow(clippy::too_many_arguments)]
    pub fn handoff_staging_ground(
        reader: Arc<UnitStore>, output: Publication, database: Uuid, epoch: u64,
        lineage: rtdb_keys::names::LineageId, next: Lsn,
        memory: Arc<rtdb_budget::memory::MemoryBudget>, limit: u64,
    ) -> crate::publication::StagingGround {
        let pages = PublicationPages { reader, output, allocator: ObjectAllocator::fresh(), database, epoch, lineage, next };
        crate::publication::StagingGround { pages: Arc::new(pages), memory, limit }
    }

    /// A staging ground over this writer's allocated-page port, for one operation of the shard runtime that edits a shard's
    /// staging root (a handoff that carries staged parts with their cells, SHARD-v2 R57 §7): it serves that operation only.
    pub fn staging_ground(&self) -> Result<crate::publication::StagingGround> {
        let pages = self.publication_pages()?;
        Ok(self.ground_of(pages, self.options.staging_stock_bytes))
    }
}
