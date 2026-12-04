use async_trait::async_trait;
use rtdb_index::read::Read;
use rtdb_index::meta::Cut;
use rtdb_session::{HeldQueryRead, QueryCapture, SessionCapture};
use rtdb_types::{Result, TableRef};

use rtdb_session::cut;

use crate::{Database, serving::QueryHead};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlacedQueryCapture(pub(crate) QueryCapture<Database, QueryHead>);

impl PlacedQueryCapture {
    pub fn is_log(&self) -> bool { matches!(&self.0, QueryCapture::DbLog(_)) }
}

impl SessionCapture for PlacedQueryCapture {
    fn clock_floor(&self) -> Option<rtdb_types::Instant> { self.0.clock_floor() }
}

#[async_trait]
impl HeldQueryRead for QueryHead {
    fn cut(&self) -> Cut { self.cut }

    async fn resident(&self, tables: &[TableRef]) -> Result<Read> {
        cut::resident(&self.head, self.cut, tables).await
    }
}

#[cfg(test)]
mod capture_tests {
    use rtdb_store::ObjectStore as _;
    use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::Duration};

    use rtdb_columnar::MemoryBudget;
    use rtdb_format::{PublishRecord, data::{StoredEvent, StoredOperation}, log::proto::publication};
    use rtdb_types::object_keys::TrieKey;
    use rtdb_index::pages::{CatalogEvent, PageCache};
    use rtdb_index::head::HeadState;
    use rtdb_index_live::{LiveIndex, StagedWrite, TableWrite};
    use rtdb_index_live::IndexBatch;
    use rtdb_index::meta::FoldMeta;
    use rtdb_query::StatementResidency;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_keys::storage::{ObjectStore};
    use rtdb_trie::TrieConfig;
    use rtdb_types::{
        EntityId, Interval, StructFields, TableRef, Timestamp, TransactionKey, TxId, Value,
        kernel::{DatabaseId, ObjectName, ObjectRef, Pos, Publication},
    };

    use rtdb_session::{CaptureResidency, LogQueryCapture};
    use crate::serving::QueryHead;
    use rtdb_session::cut::{self, HeadResidency};
    use rtdb_session::{ChangeImages, ChangeOrder, Changes};

    fn docs() -> TableRef { TableRef::new("public", "docs") }
    fn other() -> TableRef { TableRef::new("public", "other") }
    fn registry() -> rtdb_fold::table_catalog::TableCatalog {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        HeadState::empty(DatabaseId([3; 32]), FoldMeta::new([1; 16]), &store, PageCache::new(MemoryBudget::new(1 << 20)), TrieConfig::default(),
            rtdb_testkit::keys::lineage_keys()).catalog.table_catalog().with_entries_for([docs(), other()]).unwrap()
    }

    fn put(live: &LiveIndex, table: &TableRef, id: i64, memory: &Arc<MemoryBudget>) -> LiveIndex {
        let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: rtdb_testkit::keys::lineage_keys().table(table).of(&EntityId::Integer(id)),
            system_from: Timestamp(id), valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(id))])), recency: None };
        let batch = IndexBatch::copy_events(&[event], &StructFields::new(), memory).unwrap();
        let key = TransactionKey { tx_id: TxId(id), system_time: Timestamp(id) };
        let staged = StagedWrite::new(key, live.latest_completed_tx(), BTreeMap::from([(table.clone(), TableWrite::new(StructFields::new(), Some(batch)))])).unwrap();
        live.apply(&staged).unwrap()
    }

    fn flush(table: TableRef, hi: u64, seq: u64) -> CatalogEvent {
        let output = ObjectRef { name: ObjectName { database_id: DatabaseId([9; 32]), seq }, digest: [seq as u8; 32] };
        let descriptor = publication::File {
            data: Some(publication::PhysicalObject { sealed: None, name: Some(output.name.into()), sha256: Some(output.digest.to_vec()), length: Some(64), version: None }),
            metadata: Some(publication::PhysicalObject { sealed: None,
                name: Some(ObjectName { seq: seq + 100, ..output.name }.into()),
                sha256: Some(vec![1; 32]),
                length: Some(32),
                version: None,
            }),
            trie_key: Some(TrieKey::l0(Pos(hi)).unwrap().to_string()),
            ..Default::default()
        };
        let publication = Publication { table_oid: registry().entry(&table).unwrap().oid, base: Pos(0), inputs: vec![], tail: Some((Pos(0), Pos(hi))), outputs: vec![output],
            drop_markers_below: None, absorbs_erase: None, horizon: None };
        CatalogEvent::Publish(PublishRecord::new(&publication, vec![descriptor]).unwrap())
    }

    /// A head whose catalog holds a file for each of two tables, installed from its image so that neither is resident.
    async fn installed_head() -> HeadState {
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let memory = MemoryBudget::new(1 << 24);
        let empty = HeadState::empty(DatabaseId([3; 32]), FoldMeta::new([1; 16]), &store,
            PageCache::new(MemoryBudget::new(1 << 20)), TrieConfig::default(), rtdb_testkit::keys::lineage_keys());
        let live = put(&put(&LiveIndex::new(None, TrieConfig::default()), &docs(), 1, &memory), &other(), 2, &memory).seal();
        let registered = empty.catalog.with_allocations_of(&registry()).unwrap();
        let flushed = HeadState::from_parts(registered, Arc::clone(&empty.meta), live, rtdb_testkit::keys::lineage_keys()).unwrap()
            .step(Pos(3), &flush(docs(), 2, 10)).unwrap()
            .step(Pos(4), &flush(other(), 2, 11)).unwrap();
        let delta = flushed.image().unwrap().with_sealed_sketches(store.as_ref()).await.unwrap().write_delta(&empty.catalog, Pos(4)).unwrap();
        for (key, bytes) in delta.objects().unwrap() { store.put(&key, bytes).await.unwrap(); }
        HeadState::install(delta.root().unwrap(), &store, PageCache::new(MemoryBudget::new(1 << 20)),
            LiveIndex::new(None, TrieConfig::default()), rtdb_testkit::keys::lineage_keys()).await.unwrap()
    }

    #[tokio::test]
    async fn a_statement_makes_only_the_tables_it_scans_resident_in_a_capture() {
        let head = installed_head().await;
        assert!(head.snapshot.trie_entries(&docs()).is_empty() && head.snapshot.trie_entries(&other()).is_empty());
        let cut = head.cut();
        let capture = Arc::new(LogQueryCapture {
            attachment: std::sync::Weak::<crate::Database>::new(),
            read: QueryHead { head, cut, custody_groups: Default::default(), custody_scan: None, key_generation: None },
        });
        let residency = CaptureResidency::new(capture, "xtdb", std::iter::empty());

        let partitions = residency.resident("xtdb", &[docs()]).await.unwrap().unwrap();
        assert_eq!(partitions.len(), 1);
        assert_eq!(partitions[0].trie_entries(&docs()).len(), 1);
        assert!(partitions[0].trie_entries(&other()).is_empty());
    }

    #[tokio::test]
    async fn an_exact_read_statement_makes_only_the_tables_it_scans_resident() {
        let head = installed_head().await;
        let cut = head.cut();
        let read = QueryHead { head, cut, custody_groups: Default::default(), custody_scan: None, key_generation: Some(1) };
        let residency = HeadResidency::new(read, "xtdb");

        let partitions = residency.resident("xtdb", &[other()]).await.unwrap().unwrap();
        assert_eq!(partitions.len(), 1);
        assert_eq!(partitions[0].trie_entries(&other()).len(), 1);
        assert!(partitions[0].trie_entries(&docs()).is_empty());
        assert_eq!(residency.resident("elsewhere", &[other()]).await.unwrap_err().code, "rtdb/head-residency");
    }

    #[tokio::test]
    async fn a_changes_read_makes_only_its_tables_resident() {
        let head = installed_head().await;
        let changes = Changes {
            tables: BTreeSet::from([docs()]), after: None, until: None, order: ChangeOrder::Ascending, images: ChangeImages::Both,
            limit: 1, wait: Duration::ZERO,
        };

        let snapshot = cut::read(&head, head.cut(), &cut::Reads::Tables(changes.read_tables())).await.unwrap();
        assert_eq!(snapshot.trie_entries(&docs()).len(), 1);
        assert!(snapshot.trie_entries(&other()).is_empty());
    }
}
