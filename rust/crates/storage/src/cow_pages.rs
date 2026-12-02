use std::sync::Arc;

use bytes::Bytes;
use parking_lot::Mutex;
use rtdb_format::{
    cow_tree::{PageAddress, PageDigest, PageStore, RootRef, page_children, page_key},
    keys::PhysicalObjectName,
};
use rtdb_reclaim::{Edge, Edges, Position};
use rtdb_types::{Anomaly, Result};

use crate::{
    ObjectKey, ObjectStore,
    cache::BufferPool,
    reclaim::{
        allocate::{AllocationWriter, StoredAllocation},
        names::ObjectCoordinate,
    },
};

pub struct ObjectPageStore {
    pub store: Arc<dyn ObjectStore>,
    pub storage: Arc<BufferPool>,
    pub prefix: String,
}

impl ObjectPageStore {
    async fn read_page(&self, key: ObjectKey, length: u64) -> Result<Bytes> {
        let lease = if self.store.supports_scan_ranges(&key) {
            if self.storage.scan_length(&key).await? != length {
                return Err(Anomaly::fault(
                    "rtdb.storage/cow-page-length",
                    "Directory page length differs from its reference",
                ));
            }
            self.storage.get_scan_range(&key, 0..length).await?
        } else {
            self.storage.get(&key).await?
        };
        Ok(Bytes::from_owner(lease))
    }
}

#[async_trait::async_trait]
impl PageStore for ObjectPageStore {
    async fn get(&self, digest: PageDigest, length: u64) -> Result<Bytes> {
        self.read_page(ObjectKey::new(page_key(&self.prefix, digest))?, length)
            .await
    }

    async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
        self.read_page(ObjectKey::new(page.object_key(&self.prefix))?, page.length)
            .await
    }

    async fn put(&self, digest: PageDigest, bytes: Bytes) -> Result<()> {
        let key = ObjectKey::new(page_key(&self.prefix, digest))?;
        // A store that frames objects compares encodings, and two encodings of one content-addressed page differ.
        match self.store.put(&key, bytes.clone()).await {
            Err(crate::Error::ConflictingObject(_)) if self.store.get(&key).await? == bytes => {
                Ok(())
            }
            result => Ok(result?),
        }
    }
}

/// Writes directory pages for one build and keeps their allocation receipts through publication.
pub struct AllocatedPages<'a> {
    reader: &'a ObjectPageStore,
    writer: &'a AllocationWriter,
    head: Position,
    history: &'a (dyn Edges + Sync),
    written: Mutex<Vec<StoredAllocation>>,
}

impl<'a> AllocatedPages<'a> {
    pub fn new(
        reader: &'a ObjectPageStore,
        writer: &'a AllocationWriter,
        head: Position,
        history: &'a (dyn Edges + Sync),
    ) -> Self {
        Self {
            reader,
            writer,
            head,
            history,
            written: Mutex::new(Vec::new()),
        }
    }

    /// Returns allocations for release once history covers the new root or the build has drained.
    pub fn into_allocations(self) -> Vec<StoredAllocation> {
        self.written.into_inner()
    }
}

#[async_trait::async_trait]
impl PageStore for AllocatedPages<'_> {
    async fn get(&self, digest: PageDigest, length: u64) -> Result<Bytes> {
        self.reader.get(digest, length).await
    }

    async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
        self.reader.get_page(page).await
    }

    async fn put(&self, _: PageDigest, _: Bytes) -> Result<()> {
        Err(Anomaly::unsupported(
            "rtdb.storage/allocated-pages",
            "The build requires a fresh allocation address for its page",
        ))
    }

    async fn put_allocated(&self, reference: &RootRef, bytes: Bytes) -> Result<PhysicalObjectName> {
        let edges = page_children(bytes.clone(), reference)?
            .into_iter()
            .map(|child| {
                let PageAddress::Allocated(name) = child.address else {
                    return Err(Anomaly::incorrect(
                        "rtdb.storage/unregistered-page-child",
                        "Rebuild digest-addressed directory pages before publishing an allocated parent",
                    ));
                };
                Ok(Edge {
                    name: ObjectCoordinate::Default(name).name(),
                    digest: child.digest.0,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let written = self
            .writer
            .put_at(self.head, self.history, &edges, bytes)
            .await?;
        let name = written.name;
        let recorded_digest = written.digest;
        self.written.lock().push(written);
        if recorded_digest != reference.digest.0 {
            return Err(Anomaly::fault(
                "rtdb.storage/cow-page-digest",
                "The allocated page and its reference have different digests",
            ));
        }
        Ok(name)
    }
}

pub struct FreshPages<'a> {
    pub store: &'a dyn ObjectStore,
    pub prefix: &'a str,
}

impl FreshPages<'_> {
    async fn read_page(&self, key: ObjectKey, length: u64) -> Result<Bytes> {
        let length = usize::try_from(length)
            .map_err(|error| Anomaly::fault("rtdb.storage/cow-page-length", error.to_string()))?;
        Ok(self.store.get_fresh_exact(&key, length).await?)
    }
}

#[async_trait::async_trait]
impl PageStore for FreshPages<'_> {
    async fn get(&self, digest: PageDigest, length: u64) -> Result<Bytes> {
        self.read_page(ObjectKey::new(page_key(self.prefix, digest))?, length)
            .await
    }

    async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
        self.read_page(ObjectKey::new(page.object_key(self.prefix))?, page.length)
            .await
    }

    async fn put(&self, _: PageDigest, _: Bytes) -> Result<()> {
        Err(Anomaly::unsupported(
            "rtdb.storage/read-only-pages",
            "The page store is read only",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemoryStore;
    use std::{collections::BTreeMap, ops::RangeInclusive};

    use crate::{
        reclaim::ledger::{Ledger, ReclamationLedger},
        sealing::cipher::Cipher,
    };
    use rtdb_format::cow_tree::{self, Edit, NoSummary, Row};
    use rtdb_reclaim::{EdgeSet, Incarnation, SourcePosition, SourceWatermarks, Src};
    use rtdb_types::MemoryBudget;

    struct EmptyHistory;

    impl SourceWatermarks for EmptyHistory {
        fn intake_at(&self, _: &Src, _: Position) -> Option<SourcePosition> {
            None
        }
    }

    impl Edges for EmptyHistory {
        fn catalog(&self, _: RangeInclusive<Position>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }

        fn replica(&self, _: RangeInclusive<Position>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }

        fn source(&self, _: &Src, _: RangeInclusive<SourcePosition>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }

        fn source_heads(&self) -> Option<&BTreeMap<Src, SourcePosition>> {
            static EMPTY: BTreeMap<Src, SourcePosition> = BTreeMap::new();
            Some(&EMPTY)
        }
    }

    #[tokio::test]
    async fn allocated_cow_pages_have_distinct_storage_addresses_and_matching_receipts() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let pages = ObjectPageStore {
            storage: Arc::new(BufferPool::new(Arc::clone(&store), 1 << 20)),
            store: Arc::clone(&store),
            prefix: "tables/public$docs/entity-directory".into(),
        };
        let ledger = Arc::new(ReclamationLedger::new(
            Ledger::memory(),
            Incarnation([15; 32]),
            Arc::new(Cipher::new(&[2; 32]).unwrap()),
        ));
        ledger.initialize(1, Bytes::new()).await.unwrap();
        let writer = AllocationWriter::new(ledger, Arc::clone(&store));
        let build = AllocatedPages::new(&pages, &writer, 0, &EmptyHistory);
        let row = Row {
            key: vec![0],
            value: vec![1],
        };
        let memory = MemoryBudget::new(1 << 20);
        let mut roots = Vec::new();
        for _ in 0..2 {
            let root = cow_tree::apply_allocated(
                &build,
                None,
                vec![Edit::Put(row.clone())],
                &NoSummary,
                &memory,
            )
            .await
            .unwrap()
            .unwrap();
            roots.push(root);
        }
        assert_eq!(roots[0].digest, roots[1].digest);
        assert_ne!(roots[0].address, roots[1].address);

        let fresh = FreshPages {
            store: store.as_ref(),
            prefix: &pages.prefix,
        };
        let receipts = build.into_allocations();
        assert_eq!(roots.len(), receipts.len());
        for (root, receipt) in roots.into_iter().zip(receipts) {
            assert_eq!(root.address, PageAddress::Allocated(receipt.name));
            assert_eq!(root.digest.0, receipt.digest);
            for reader in [&pages as &dyn PageStore, &fresh as &dyn PageStore] {
                assert_eq!(
                    cow_tree::scan(reader, &root, vec![0]..vec![1], &memory)
                        .await
                        .unwrap(),
                    [row.clone()]
                );
            }
        }
    }

    #[tokio::test]
    async fn an_allocated_cow_parent_refuses_an_unregistered_legacy_child() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let pages = ObjectPageStore {
            storage: Arc::new(BufferPool::new(Arc::clone(&store), 16 << 20)),
            store: Arc::clone(&store),
            prefix: "tables/public$docs/entity-directory".into(),
        };
        let ledger = Arc::new(ReclamationLedger::new(
            Ledger::memory(),
            Incarnation([15; 32]),
            Arc::new(Cipher::new(&[2; 32]).unwrap()),
        ));
        ledger.initialize(1, Bytes::new()).await.unwrap();
        let writer = AllocationWriter::new(Arc::clone(&ledger), store);
        let build = AllocatedPages::new(&pages, &writer, 0, &EmptyHistory);
        let row = |index: usize| Row {
            key: (index as u32).to_be_bytes().into(),
            value: vec![1],
        };
        let memory = MemoryBudget::new(16 << 20);
        let (legacy, _) = cow_tree::apply(
            &pages,
            None,
            (0..=cow_tree::MAX_LEAF_ROWS)
                .map(|index| Edit::Put(row(index)))
                .collect(),
            &NoSummary,
            &memory,
        )
        .await
        .unwrap();
        let error = cow_tree::apply_allocated(
            &build,
            legacy.as_ref(),
            vec![Edit::Put(row(0))],
            &NoSummary,
            &memory,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "rtdb.storage/unregistered-page-child");
        let uploaded = build.into_allocations();
        let state = ledger.read().await.unwrap().state().to_image();
        assert_eq!(state.allocations.len(), 1);
        assert!(
            state
                .allocations
                .contains_key(&ObjectCoordinate::Default(uploaded[0].name).name())
        );
    }

    #[tokio::test]
    async fn a_published_page_is_read_by_digest_through_storage() {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let pooled = ObjectPageStore {
            storage: Arc::new(BufferPool::new(store.clone(), 1 << 20)),
            store,
            prefix: "tables/public$docs/entity-directory".into(),
        };
        let memory = MemoryBudget::new(1 << 20);
        let row = Row {
            key: vec![0],
            value: vec![1],
        };
        let (root, _) = cow_tree::apply(
            &pooled,
            None,
            vec![Edit::Put(row.clone())],
            &NoSummary,
            &memory,
        )
        .await
        .unwrap();
        let root = root.unwrap();
        let fresh = FreshPages {
            store: pooled.store.as_ref(),
            prefix: &pooled.prefix,
        };
        for pages in [&pooled as &dyn PageStore, &fresh] {
            assert_eq!(
                cow_tree::scan(pages, &root, vec![0]..vec![1], &memory)
                    .await
                    .unwrap(),
                [row.clone()]
            );
        }
    }
}
