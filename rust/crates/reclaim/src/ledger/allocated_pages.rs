use bytes::Bytes;
use parking_lot::Mutex;
use rtdb_budget::kernel::Edge;
use rtdb_columnar::object_keys::PhysicalObjectName;
use rtdb_fold_persisted::cow_tree::{AllocatedPageStore, PageReader};
use rtdb_format::cow_page::{PageDescriptor, RootRef, page_children};
use rtdb_value::error::{Anomaly, Result};

use crate::{Edges, Position};

use super::{
    allocate::{AllocationWriter, StoredAllocation},
    names::ObjectCoordinate,
};

/// Writes directory pages for one build and keeps their allocation receipts through publication.
pub struct AllocatedPages<'a> {
    reader: &'a dyn PageReader,
    writer: &'a AllocationWriter,
    head: Position,
    history: &'a (dyn Edges + Sync),
    written: Mutex<Vec<StoredAllocation>>,
}

impl<'a> AllocatedPages<'a> {
    pub fn new(
        reader: &'a dyn PageReader,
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
impl PageReader for AllocatedPages<'_> {
    async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
        self.reader.get_page(page).await
    }
}

#[async_trait::async_trait]
impl AllocatedPageStore for AllocatedPages<'_> {
    async fn put_allocated(&self, page: PageDescriptor, bytes: Bytes) -> Result<PhysicalObjectName> {
        let edges = page_children(bytes.clone(), page)?
            .into_iter()
            .map(|child| Edge {
                name: ObjectCoordinate::Default(child.address).name(),
                digest: child.digest.0,
            })
            .collect::<Vec<_>>();
        let written = self
            .writer
            .put_at(self.head, self.history, &edges, bytes)
            .await?;
        let name = written.name;
        let recorded_digest = written.digest;
        self.written.lock().push(written);
        if recorded_digest != page.digest.0 {
            return Err(Anomaly::fault(
                "rtdb.storage/cow-page-digest",
                "The allocated page and its reference have different digests",
            ));
        }
        Ok(name)
    }
}

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectRead;
    use std::{collections::BTreeMap, ops::RangeInclusive, sync::Arc};

    use super::*;
    use super::super::ReclamationLedger;
    use rtdb_blob::key::ObjectKey;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_fold_persisted::cow_tree::{self, Edit, NoSummary};
    use rtdb_format::cow_page::Row;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_unit_store::cipher::Cipher;
    use rtdb_unit_store::{ObjectStore, ledger::Ledger};
    use {
        crate::{EdgeSet, SourcePosition, SourceWatermarks},
        rtdb_budget::kernel::{DatabaseId, Src},
    };

    struct StoredPages {
        store: Arc<dyn ObjectStore>,
    }

    #[async_trait::async_trait]
    impl PageReader for StoredPages {
        async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
            Ok(self.store.read_object(&ObjectKey::new(page.object_key())?, ObjectRead::Whole).await?)
        }
    }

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
        let pages = StoredPages { store: Arc::clone(&store) };
        let ledger = Arc::new(ReclamationLedger::new(
            Ledger::memory(),
            DatabaseId([15; 32]),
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
            let root = cow_tree::apply(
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

        let receipts = build.into_allocations();
        assert_eq!(roots.len(), receipts.len());
        for (root, receipt) in roots.into_iter().zip(receipts) {
            assert_eq!(root.address, receipt.name);
            assert_eq!(root.digest.0, receipt.digest);
            assert_eq!(
                cow_tree::scan(&pages, &root, vec![0]..vec![1], &memory)
                    .await
                    .unwrap(),
                [row.clone()]
            );
        }
    }
}
