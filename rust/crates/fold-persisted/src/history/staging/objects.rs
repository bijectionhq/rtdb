use std::{collections::BTreeSet, sync::Arc};

use bytes::Bytes;
use rtdb_budget::memory::MemoryBudget;
use rtdb_storage_encoding::key_id::KeyId;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_cow_tree::cow_page::{RootRef, Row};
use rtdb_store::ObjectRead;
use rtdb_unit_contract::recovery_point::{Reached, Recorded};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::Result;

use rtdb_cow_tree::{PageReader, ReachablePages};

use super::{PartBody, StagingPartRef, StagingRoot, staging_range};

#[path = "objects_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod objects_step;

pub struct StagingPageReader<'a> {
    store: &'a UnitStore,
}

impl<'a> StagingPageReader<'a> {
    pub fn new(store: &'a UnitStore) -> Self { Self { store } }
}

#[async_trait::async_trait]
impl PageReader for StagingPageReader<'_> {
    async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
        let key = ObjectKey::new(page.object_key())?;
        Ok(self.store.read_object(&key, ObjectRead::Range(objects_step::page_bytes(page.length))).await?)
    }
}

impl StagingRoot {
    /// Current protected allocations, read from the authenticated directory without opening any staged body.
    pub async fn protected_payloads(&self, pages: &dyn PageReader) -> Result<BTreeSet<rtdb_storage_encoding::object::PhysicalObjectName>> {
        let mut held = BTreeSet::new();
        if let Some(directory) = self.directory() {
            let mut walk = ReachablePages::new(directory);
            while let Some((_, rows)) = walk.next(pages).await? {
                if let Some(rows) = rows {
                    for row in rows.into_rows(None) {
                        if let PartBody::Protected { chunks, .. } = StagingPartRef::decode(&row.value)?.body {
                            held.extend(chunks.into_iter().map(|chunk| chunk.address));
                        }
                    }
                }
            }
        }
        Ok(held)
    }

    /// Whether a part this root holds carries one of `units`, looked up through the ordered unit-custody index (one range per
    /// unit), never the directory and no staged body (SHARD-v2 R53, R37): the purge receipt of an erase that closes one waits
    /// until each such part is discarded or abandoned, and is not held by a part that carries none of them.
    pub async fn carries_units(
        &self, pages: &dyn PageReader, memory: &Arc<MemoryBudget>, units: &BTreeSet<KeyId>,
    ) -> Result<bool> {
        let Some(custody) = self.unit_custody() else { return Ok(false); };
        for unit in units {
            let range = staging_range(&unit.0);
            let mut held = false;
            rtdb_cow_tree::visit(pages, custody, range, memory, |_| { held = true; Ok(false) }).await?;
            if held { return Ok(true); }
        }
        Ok(false)
    }

    /// Includes every directory page, authenticated part body page and abandonment receipt page.
    pub async fn reachable_objects(&self, pages: &dyn PageReader) -> Result<BTreeSet<ObjectKey>> {
        let mut objects = BTreeSet::new();
        self.visit_reachable_objects(pages, |page| {
            objects.insert(page.key);
            std::future::ready(Ok(true))
        }).await?;
        Ok(objects)
    }

    /// Returns false when the visitor ends the walk at an authenticated object.
    pub(crate) async fn visit_reachable_objects<F>(
        &self, pages: &dyn PageReader, mut visit: impl FnMut(Reached) -> F + Send,
    ) -> Result<bool>
    where F: Future<Output = Result<bool>> + Send,
    {
        if let Some(directory) = self.directory() && !visit_directory(pages, directory, &mut visit).await? { return Ok(false); }
        for root in self.release_ledger().into_iter().chain(self.unit_custody()) {
            if !visit_tree_pages(pages, root, &mut visit).await? { return Ok(false); }
        }
        Ok(true)
    }
}

impl StagingPartRef {
    /// Allocations kept by this part. Protected payload pages can already be punctured.
    pub async fn reachable_pages(&self, pages: &dyn PageReader) -> Result<Vec<RootRef>> {
        match &self.body {
            PartBody::Tree(root) => rtdb_cow_tree::reachable(pages, root).await,
            PartBody::Protected { chunks, .. } => Ok(chunks.clone()),
        }
    }
}

/// A page of a tree, with the digest that its parent records. A page is one whole unit.
fn opened(page: &RootRef) -> Result<Reached> {
    Ok(Reached { key: ObjectKey::new(page.object_key())?, recorded: Recorded::Opened(page.digest.0) })
}

/// Visits each page of the directory and then what its rows name, before the next page is read.
async fn visit_directory<F>(
    pages: &dyn PageReader, directory: &RootRef, mut visit: impl FnMut(Reached) -> F + Send,
) -> Result<bool>
where F: Future<Output = Result<bool>> + Send,
{
    let mut walk = ReachablePages::new(directory);
    while let Some((page, rows)) = walk.next(pages).await? {
        if !visit(opened(&page)?).await? { return Ok(false); }
        let Some(rows) = rows else { continue };
        for row in rows.into_rows(None) {
            if !visit_part(pages, &row, &mut visit).await? { return Ok(false); }
        }
    }
    Ok(true)
}

/// Visits what one row of the directory names. No page of a protected part is opened.
async fn visit_part<F>(
    pages: &dyn PageReader, row: &Row, mut visit: impl FnMut(Reached) -> F + Send,
) -> Result<bool>
where F: Future<Output = Result<bool>> + Send,
{
    let part = StagingPartRef::decode(&row.value)?;
    match part.body {
        PartBody::Tree(root) => {
            if !visit_tree_pages(pages, &root, &mut visit).await? { return Ok(false); }
        }
        PartBody::Protected { chunks, .. } => {
            for chunk in chunks {
                let recorded = Recorded::OpenedUntilErased(chunk.digest.0);
                if !visit(Reached { key: ObjectKey::new(chunk.object_key())?, recorded }).await? { return Ok(false); }
            }
        }
    }
    Ok(true)
}

async fn visit_tree_pages<F>(
    pages: &dyn PageReader, root: &RootRef, visit: &mut (impl FnMut(Reached) -> F + Send),
) -> Result<bool>
where F: Future<Output = Result<bool>> + Send,
{
    let mut walk = ReachablePages::new(root);
    while let Some((page, _)) = walk.next(pages).await? {
        if !visit(opened(&page)?).await? { return Ok(false); }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_cow_tree::{Edit, PackedPageStore};

    struct DirectoryOnly<'a> {
        pages: &'a PackedPageStore,
        directory: RootRef,
    }

    #[async_trait::async_trait]
    impl PageReader for DirectoryOnly<'_> {
        async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
            if *page == self.directory {
                self.pages.get_page(page).await
            } else {
                PackedPageStore::default().get_page(page).await
            }
        }
    }

    #[tokio::test]
    async fn staged_membership_visits_unit_custody_and_propagates_a_visitor_error() {
        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let body = b"part";
        let part = StagingPartRef::store_body(
            &pages, &memory, body, [6; 32], BTreeSet::new(),
        ).await.unwrap();
        let directory = rtdb_cow_tree::apply(
            &pages, None, vec![Edit::Put(Row { key: vec![1], value: part.encode() })], &memory,
        ).await.unwrap().unwrap();
        let custody = rtdb_cow_tree::apply(
            &pages, None, vec![Edit::Put(Row { key: vec![2], value: vec![3] })], &memory,
        ).await.unwrap().unwrap();
        let key = ObjectKey::new(custody.object_key()).unwrap();
        let root = StagingRoot::new(Some(directory), 1, None, Some(custody)).unwrap();
        assert!(root.reachable_objects(&pages).await.unwrap().contains(&key));

        let error = super::super::invalid();
        let result = root.visit_reachable_objects(&pages, |object| {
            std::future::ready(if object.key == key { Err(error.clone()) } else { Ok(true) })
        }).await;
        assert_eq!(result.unwrap_err().code.name, error.code.name);
    }

    #[tokio::test]
    async fn staged_membership_stops_on_a_match_and_requires_a_complete_negative_walk() {
        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let body = b"part";
        let part = StagingPartRef::store_body(
            &pages, &memory, body, [6; 32], BTreeSet::new(),
        ).await.unwrap();
        let directory = rtdb_cow_tree::apply(
            &pages, None, vec![Edit::Put(Row { key: vec![1], value: part.encode() })], &memory,
        ).await.unwrap().unwrap();
        let key = ObjectKey::new(directory.object_key()).unwrap();
        let root = StagingRoot::new(Some(directory.clone()), 1, None, None).unwrap();
        let reader = DirectoryOnly { pages: &pages, directory };
        assert!(!root.visit_reachable_objects(&reader, |page| std::future::ready(Ok(page.key != key))).await.unwrap());
        assert!(root.visit_reachable_objects(&reader, |_| std::future::ready(Ok(true))).await.is_err());
        assert!(root.reachable_objects(&pages).await.unwrap().contains(&key));
    }
}
