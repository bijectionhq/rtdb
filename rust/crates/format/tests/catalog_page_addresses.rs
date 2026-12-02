use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Mutex,
};

use bytes::Bytes;
use rtdb_columnar::MemoryBudget;
use rtdb_format::{
    catalog::{CheckpointContents, TableBlock, TableEntry},
    cow_tree::{self, Edit, NoSummary, PageAddress, PageDigest, PageStore, RootRef, Row},
    entity_directory,
    keys::PhysicalObjectName,
    log::proto::EntityDirectoryRoot,
};
use rtdb_types::{Anomaly, AnomalyCategory, Result, TableRef};
use uuid::Uuid;

#[derive(Default)]
struct Pages(Mutex<BTreeMap<String, Bytes>>);

impl Pages {
    fn read(&self, key: &str) -> Result<Bytes> {
        self.0
            .lock()
            .unwrap()
            .get(key)
            .cloned()
            .ok_or_else(|| Anomaly::new(AnomalyCategory::NotFound, "test/missing", "Page missing"))
    }
}

#[async_trait::async_trait]
impl PageStore for Pages {
    async fn get(&self, digest: PageDigest, _: u64) -> Result<Bytes> {
        self.read(&cow_tree::page_key("legacy", digest))
    }

    async fn put(&self, digest: PageDigest, bytes: Bytes) -> Result<()> {
        self.0
            .lock()
            .unwrap()
            .insert(cow_tree::page_key("legacy", digest), bytes);
        Ok(())
    }

    async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
        match page.address {
            PageAddress::Digest => self.get(page.digest, page.length).await,
            PageAddress::Allocated(name) => self.read(&name.to_string()),
        }
    }

    async fn put_allocated(&self, _: &RootRef, bytes: Bytes) -> Result<PhysicalObjectName> {
        let mut pages = self.0.lock().unwrap();
        let name = PhysicalObjectName {
            incarnation: Uuid::from_u128(0x00000000_0000_4000_8000_000000000001),
            sequence: pages.len() as u64,
        };
        assert!(pages.insert(name.to_string(), bytes).is_none());
        Ok(name)
    }
}

#[tokio::test]
async fn replay_checkpoint_keeps_allocated_and_legacy_page_addresses() {
    let pages = Pages::default();
    let memory = MemoryBudget::new(16 << 20);
    let put = |index: usize, value: u8| {
        Edit::Put(Row {
            key: (index as u64).to_be_bytes().to_vec(),
            value: vec![value],
        })
    };
    let (legacy, _) = cow_tree::apply(
        &pages,
        None,
        (0..=cow_tree::MAX_LEAF_ROWS)
            .map(|index| put(index, 0))
            .collect(),
        &NoSummary,
        &memory,
    )
    .await
    .unwrap();
    let root = cow_tree::apply_allocated(
        &pages,
        legacy.as_ref(),
        vec![put(0, 1)],
        &NoSummary,
        &memory,
    )
    .await
    .unwrap()
    .unwrap();
    let children = cow_tree::page_children(pages.get_page(&root).await.unwrap(), &root).unwrap();
    let (PageAddress::Allocated(root_name), [allocated, legacy]) =
        (root.address, children.as_slice())
    else {
        panic!("expected an allocated root with two children");
    };
    let PageAddress::Allocated(child_name) = allocated.address else {
        panic!("the rewritten child needs its allocation address");
    };
    assert_eq!(legacy.address, PageAddress::Digest);

    let table = TableEntry::new(16_384, TableRef::new("public", "example")).unwrap();
    let prefix = entity_directory::prefix(&table.slug);
    let directory = EntityDirectoryRoot {
        root: Some(root.encode()),
        through_block: Some(0),
        source_rows: Some(cow_tree::MAX_LEAF_ROWS as i64 + 1),
        allocation: Some(vec![1; 16]),
        writer_fence: Some(1),
        erase_frontier_digest: Some(vec![2; 32]),
        ..Default::default()
    };
    let block = TableBlock::from_parts(Default::default(), &Default::default(), 0, Vec::new())
        .unwrap()
        .with_entity_directory(Some(directory), Vec::new());
    let files = block
        .checkpoint_trie_files_with_pages(&table, CheckpointContents::Replay, &pages)
        .await
        .unwrap();
    assert_eq!(
        files,
        BTreeSet::from([
            root_name.to_string(),
            child_name.to_string(),
            cow_tree::page_key(&prefix, legacy.digest),
        ])
    );
}
