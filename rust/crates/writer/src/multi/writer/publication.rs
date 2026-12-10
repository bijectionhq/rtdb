use std::sync::Arc;

use bytes::Bytes;
use logkeeper_contract::Lsn;
use rtdb_blob::key::ObjectKey;
use rtdb_fold_persisted::{
    cow_tree::{AllocatedPageStore, PageReader},
    history::StagingPageReader,
};
use rtdb_format::cow_page::{PageDescriptor, RootRef};
use rtdb_unit_store::{
    allocation::ObjectAllocator, reclaim_ledger::CollectionRecords, unit_name::UnitName, unit_store::UnitStore,
};
use rtdb_value::{error::Result, object::PhysicalObjectName};
use uuid::Uuid;

use super::super::{WriterCore, flush::Publication};

/// Passive page allocation during one ordered edit of the staging root.
pub(super) struct PublicationPages {
    reader: Arc<UnitStore>,
    output: Publication,
    allocator: ObjectAllocator,
    database: Uuid,
    next: Lsn,
}

impl WriterCore {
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
            next: rtdb_log::segment_log::next(self.state().head)?,
        })
    }
}

impl PublicationPages {
    pub(super) async fn finish(&self) -> Result<()> { self.output.keys.publish().await }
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
        descriptor.validate()?;
        let address = self.allocator.allocate()?;
        let key = ObjectKey::new(address.to_string())?;
        // The writer holds the order point while it prepares this root. Its next uncheckpointed
        // position protects the allocation across a lost append acknowledgement or writer change.
        CollectionRecords::new(&self.reader).claim_log_tail(self.database, self.next.0, std::slice::from_ref(&key)).await?;
        self.output.store.put_unit(&UnitName::new(key)?, &rtdb_seal::layout::FIXED, bytes).await?;
        Ok(address)
    }
}

/// The writer's allocated-page port as the staging ground it supplies the shard runtime of a database of shards with
/// ([`crate::plane::Plane::publication`], SHARD-v2 R37): the same tail claim and sealed upload as its own staging.
#[async_trait::async_trait]
impl crate::publication::StagingPages for PublicationPages {
    fn store(&self) -> &dyn AllocatedPageStore { self }

    async fn finish(&self) -> Result<()> { self.output.keys.publish().await }
}

impl WriterCore {
    /// `pages` as the staging ground of one operation of the shard runtime, charged against `limit` (SHARD-v2 R37, R57 §7).
    pub(super) fn ground_of(&self, pages: PublicationPages, limit: u64) -> crate::publication::StagingGround {
        crate::publication::StagingGround { pages: Arc::new(pages), memory: Arc::clone(&self.options.memory), limit }
    }

    /// A staging ground over this writer's allocated-page port, for one operation of the shard runtime that edits a shard's
    /// staging root (a handoff that carries staged parts with their cells, SHARD-v2 R57 §7): it serves that operation only.
    pub fn staging_ground(&self) -> Result<crate::publication::StagingGround> {
        let pages = self.publication_pages()?;
        Ok(self.ground_of(pages, self.options.staging_stock_bytes))
    }
}
