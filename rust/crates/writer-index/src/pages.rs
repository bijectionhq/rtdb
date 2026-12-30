//! One ordered staging edit owns its page allocations until the caller finishes the upload.

use std::sync::{Arc, Mutex, PoisonError};
use bytes::Bytes;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_cow_tree::{AllocatedPageStore, PageReader, StagedPageStore, cow_page::{PageDescriptor, RootRef}};
use rtdb_fold_persisted::history::StagingPageReader;
use rtdb_keys::keyrings::PublicationKeys;
use rtdb_storage_encoding::coord::Lsn;
use rtdb_reclaim_ledger::collection::{CollectionRecords, StagedPayloadKey};
use rtdb_unit_store::{allocation::ObjectAllocator, unit_store::UnitStore};
use rtdb_unit_contract::unit_name::UnitName;
use rtdb_storage_encoding::{key_id::ProtectedUnits, object::PhysicalObjectName};
use rtdb_value::error::Result;
use uuid::Uuid;

use crate::publication_flow_step;

/// Passive page allocation during one ordered edit of the staging root.
pub struct PublicationPages {
    reader: Arc<UnitStore>,
    output: Arc<UnitStore>,
    keys: Arc<PublicationKeys>,
    allocator: ObjectAllocator,
    database: Uuid,
    epoch: u64,
    next: Lsn,
    /// The protected payloads whose custody is recorded and whose bytes wait for [`Self::finish`].
    payloads: Mutex<Vec<(UnitName, Bytes)>>,
}

impl PublicationPages {
    pub fn new(
        reader: Arc<UnitStore>, output: Arc<UnitStore>, keys: Arc<PublicationKeys>, database: Uuid, epoch: u64, next: Lsn,
    ) -> Result<Self> {
        let allocator = reader.object_allocator()?;
        Ok(Self { reader, output, keys, allocator, database, epoch, next, payloads: Mutex::default() })
    }

    pub fn next_position(&self) -> Lsn { self.next }

    /// Uploads the protected payloads, then names every page of this edit in its keyring.
    pub async fn finish(&self) -> Result<()> {
        let payloads = std::mem::take(&mut *self.payloads.lock().unwrap_or_else(PoisonError::into_inner));
        for (name, bytes) in payloads {
            self.output.put_unit(&name, &rtdb_storage_encoding::page_layout::FIXED, bytes).await?;
        }
        Ok(self.keys.publish().await?)
    }

    pub fn holds_payloads(&self) -> bool {
        publication_flow_step::publication_holds_payloads(self.payloads.lock().unwrap_or_else(PoisonError::into_inner).len())
    }

    async fn upload(&self, descriptor: PageDescriptor, bytes: Bytes, protected: Option<&ProtectedUnits>) -> Result<PhysicalObjectName> {
        descriptor.validate()?;
        let address = self.allocator.allocate()?;
        let key = ObjectKey::new(address.to_string())?;
        let records = CollectionRecords::new(&self.reader);
        // The next uncheckpointed position protects the allocation across a lost append acknowledgement or writer change.
        records.claim_log_tail(self.database, self.next, std::slice::from_ref(&key)).await?;
        if let Some(units) = protected {
            let seal = self.keys.assign(&key).await?.seal;
            records.claim_staged_payload(
                self.database, StagedPayloadKey { address, epoch: self.epoch, seal, units: units.clone() },
            ).await?;
            self.payloads.lock().unwrap_or_else(PoisonError::into_inner).push((UnitName::new(key)?, bytes));
            return Ok(address);
        }
        self.output.put_unit(&UnitName::new(key)?, &rtdb_storage_encoding::page_layout::FIXED, bytes).await?;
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
}

#[async_trait::async_trait]
impl StagedPageStore for PublicationPages {
    async fn put_staged_payload(
        &self, descriptor: PageDescriptor, bytes: Bytes, units: &ProtectedUnits,
    ) -> Result<PhysicalObjectName> {
        self.upload(descriptor, bytes, Some(units)).await
    }
}
