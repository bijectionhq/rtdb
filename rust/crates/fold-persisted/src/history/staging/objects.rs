use std::collections::BTreeSet;

use bytes::Bytes;
use rtdb_blob::key::ObjectKey;
use rtdb_format::cow_page::RootRef;
use rtdb_store::ObjectRead;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::Result;

use crate::cow_tree::{self, PageReader};

use super::{PartBody, StagingPartRef, StagingRoot};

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

    /// Whether a part this root's directory names carries one of `units`, read from the authenticated directory without opening
    /// any staged body (SHARD-v2 R53, R37): the purge receipt of an erase that closes one waits until each such part is discarded
    /// or abandoned.
    pub async fn carries_units(&self, pages: &dyn PageReader, units: &BTreeSet<rtdb_value::unit_digest::UnitDigest>) -> Result<bool> {
        let mut carries = false;
        if let Some(directory) = self.directory() {
            cow_tree::reachable_with_rows(pages, directory, |row| {
                carries |= !StagingPartRef::decode(&row.value)?.units.is_disjoint(units);
                Ok(())
            }).await?;
        }
        Ok(carries)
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
