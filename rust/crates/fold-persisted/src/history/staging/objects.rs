use std::{collections::BTreeSet, sync::Arc};

use bytes::Bytes;
use rtdb_budget::memory::MemoryBudget;
use rtdb_value::unit_digest::UnitDigest;
use rtdb_blob::key::ObjectKey;
use rtdb_format::cow_page::RootRef;
use rtdb_store::ObjectRead;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::Result;

use crate::cow_tree::{self, PageReader, ReachablePages};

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
            let mut walk = ReachablePages::new(directory);
            while let Some((_, rows)) = walk.next(pages).await? {
                if let Some(rows) = rows {
                    for row in rows.into_rows(None) {
                        if let PartBody::Protected(chunks) = StagingPartRef::decode(&row.value)?.body {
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
        self.visit_reachable_objects(pages, |key| {
            objects.insert(key);
            std::future::ready(Ok(true))
        }).await?;
        Ok(objects)
    }

    /// Returns false when the visitor ends the walk at an authenticated object.
    pub(crate) async fn visit_reachable_objects<F>(
        &self, pages: &dyn PageReader, mut visit: impl FnMut(ObjectKey) -> F + Send,
    ) -> Result<bool>
    where F: Future<Output = Result<bool>> + Send,
    {
        if let Some(directory) = self.directory() {
            let mut walk = ReachablePages::new(directory);
            while let Some((page, rows)) = walk.next(pages).await? {
                if !visit(ObjectKey::new(page.object_key())?).await? { return Ok(false); }
                if let Some(rows) = rows {
                    for row in rows.into_rows(None) {
                        let part = StagingPartRef::decode(&row.value)?;
                        match part.body {
                            PartBody::Tree(root) => {
                                if !visit_tree_pages(pages, &root, &mut visit).await? { return Ok(false); }
                            }
                            PartBody::Protected(chunks) => {
                                for chunk in chunks {
                                    if !visit(ObjectKey::new(chunk.object_key())?).await? { return Ok(false); }
                                }
                            }
                        }
                    }
                }
            }
        }
        for root in self.abandoned().into_iter().chain(self.unit_custody()) {
            if !visit_tree_pages(pages, root, &mut visit).await? { return Ok(false); }
        }
        Ok(true)
    }
}

impl StagingPartRef {
    /// The exact key-custodied allocations of this staged body, without opening it.
    pub fn protected_payload_pages(&self) -> Option<&[RootRef]> {
        match &self.body {
            PartBody::Tree(_) => None,
            PartBody::Protected(chunks) => Some(chunks),
        }
    }

    /// Allocations kept by this part. Protected payload pages can already be punctured.
    pub async fn reachable_pages(&self, pages: &dyn PageReader) -> Result<Vec<RootRef>> {
        match &self.body {
            PartBody::Tree(root) => cow_tree::reachable(pages, root).await,
            PartBody::Protected(chunks) => Ok(chunks.clone()),
        }
    }
}

async fn visit_tree_pages<F>(
    pages: &dyn PageReader, root: &RootRef, visit: &mut (impl FnMut(ObjectKey) -> F + Send),
) -> Result<bool>
where F: Future<Output = Result<bool>> + Send,
{
    let mut walk = ReachablePages::new(root);
    while let Some((page, _)) = walk.next(pages).await? {
        if !visit(ObjectKey::new(page.object_key())?).await? { return Ok(false); }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cow_tree::{Edit, NoSummary, PackedPageStore};
    use rtdb_format::cow_page::Row;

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
            &pages, &memory, body, StagingPartRef::digest_body(body), BTreeSet::new(),
        ).await.unwrap();
        let directory = cow_tree::apply(
            &pages, None, vec![Edit::Put(Row { key: vec![1], value: part.encode() })], &NoSummary, &memory,
        ).await.unwrap().unwrap();
        let custody = cow_tree::apply(
            &pages, None, vec![Edit::Put(Row { key: vec![2], value: vec![3] })], &NoSummary, &memory,
        ).await.unwrap().unwrap();
        let key = ObjectKey::new(custody.object_key()).unwrap();
        let root = StagingRoot::new(Some(directory), 1, None, Some(custody)).unwrap();
        assert!(root.reachable_objects(&pages).await.unwrap().contains(&key));

        let error = super::super::invalid();
        let result = root.visit_reachable_objects(&pages, |object| {
            std::future::ready(if object == key { Err(error.clone()) } else { Ok(true) })
        }).await;
        assert_eq!(result.unwrap_err().code.name, error.code.name);
    }

    #[tokio::test]
    async fn staged_membership_stops_on_a_match_and_requires_a_complete_negative_walk() {
        let pages = PackedPageStore::default();
        let memory = MemoryBudget::new(1 << 20);
        let body = b"part";
        let part = StagingPartRef::store_body(
            &pages, &memory, body, StagingPartRef::digest_body(body), BTreeSet::new(),
        ).await.unwrap();
        let directory = cow_tree::apply(
            &pages, None, vec![Edit::Put(Row { key: vec![1], value: part.encode() })], &NoSummary, &memory,
        ).await.unwrap().unwrap();
        let key = ObjectKey::new(directory.object_key()).unwrap();
        let root = StagingRoot::new(Some(directory.clone()), 1, None, None).unwrap();
        let reader = DirectoryOnly { pages: &pages, directory };
        assert!(!root.visit_reachable_objects(&reader, |page| std::future::ready(Ok(page != key))).await.unwrap());
        assert!(root.visit_reachable_objects(&reader, |_| std::future::ready(Ok(true))).await.is_err());
        assert!(root.reachable_objects(&pages).await.unwrap().contains(&key));
    }
}
