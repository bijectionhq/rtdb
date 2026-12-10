use std::{collections::BTreeSet, sync::Arc};

use bytes::Bytes;
use rtdb_budget::memory::MemoryBudget;
use rtdb_value::unit_digest::UnitDigest;
use rtdb_blob::key::ObjectKey;
use rtdb_format::cow_page::RootRef;
use rtdb_store::ObjectRead;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::Result;

use crate::cow_tree::{self, PageReader};

use super::{PartBody, StagingPartRef, StagingRoot};

/// The key of the ordered unit-custody index: a unit digest, a zero byte, then a part's opaque directory address. One layout
/// for the editor that maintains the index and every reader of it.
pub fn unit_custody_key(unit: UnitDigest, address: &[u8]) -> Vec<u8> {
    let mut key = unit.0.to_vec();
    key.push(0);
    key.extend_from_slice(address);
    key
}

pub struct StagingPageReader<'a> {
    store: &'a UnitStore,
}

impl<'a> StagingPageReader<'a> {
    pub fn new(store: &'a UnitStore) -> Self { Self { store } }
}

#[async_trait::async_trait]
impl PageReader for StagingPageReader<'_> {
    async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
        page.validate()?;
        let key = ObjectKey::new(page.object_key())?;
        Ok(self.store.read_object(&key, ObjectRead::Range(0..page.length)).await?)
    }
}

impl StagingRoot {
    /// Current protected allocations, read from the authenticated directory without opening any staged body.
    pub async fn protected_payloads(&self, pages: &dyn PageReader) -> Result<BTreeSet<rtdb_value::object::PhysicalObjectName>> {
        let mut held = BTreeSet::new();
        if let Some(directory) = self.directory() {
            cow_tree::reachable_with_rows(pages, directory, |row| {
                if let PartBody::Protected(chunks) = StagingPartRef::decode(&row.value)?.body {
                    held.extend(chunks.into_iter().map(|chunk| chunk.address));
                }
                Ok(())
            }).await?;
        }
        Ok(held)
    }

    /// Whether a part this root holds carries one of `units`, looked up through the ordered unit-custody index (one range per
    /// unit), never the directory and no staged body (SHARD-v2 R53, R37): the purge receipt of an erase that closes one waits
    /// until each such part is discarded or abandoned, and is not held by a part that carries none of them.
    pub async fn carries_units(
        &self, pages: &dyn PageReader, memory: &Arc<MemoryBudget>, units: &BTreeSet<UnitDigest>,
    ) -> Result<bool> {
        let Some(custody) = self.unit_custody() else { return Ok(false); };
        for unit in units {
            let range = unit_custody_key(*unit, &[])..{
                let mut end = unit.0.to_vec();
                end.push(1);
                end
            };
            if !cow_tree::scan(pages, custody, range, memory).await?.is_empty() { return Ok(true); }
        }
        Ok(false)
    }

    /// Includes every directory page, authenticated part body page and abandonment receipt page.
    pub async fn reachable_objects(&self, pages: &dyn PageReader) -> Result<BTreeSet<ObjectKey>> {
        let mut objects = BTreeSet::new();
        if let Some(directory) = self.directory() {
            let mut parts = Vec::new();
            let directory_pages = cow_tree::reachable_with_rows(pages, directory, |row| {
                parts.push(StagingPartRef::decode(&row.value)?);
                Ok(())
            }).await?;
            append(&mut objects, directory_pages)?;
            for body in parts {
                append(&mut objects, body.reachable_pages(pages).await?)?;
            }
        }
        if let Some(abandoned) = self.abandoned() {
            append(&mut objects, cow_tree::reachable(pages, abandoned).await?)?;
        }
        if let Some(custody) = self.unit_custody() {
            append(&mut objects, cow_tree::reachable(pages, custody).await?)?;
        }
        Ok(objects)
    }
}

impl StagingPartRef {
    /// Allocations kept by this part. Protected payload pages can already be punctured.
    pub async fn reachable_pages(&self, pages: &dyn PageReader) -> Result<Vec<RootRef>> {
        match &self.body {
            PartBody::Tree(root) => cow_tree::reachable(pages, root).await,
            PartBody::Protected(chunks) => Ok(chunks.clone()),
        }
    }
}

fn append(objects: &mut BTreeSet<ObjectKey>, pages: Vec<RootRef>) -> Result<()> {
    for page in pages { objects.insert(ObjectKey::new(page.object_key())?); }
    Ok(())
}
