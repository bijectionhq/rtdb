use std::sync::Arc;

use async_trait::async_trait;
use rtdb_types::{Anomaly, Result, Timestamp};

pub struct LogQueryCapture {
    pub(crate) attachment: std::sync::Weak<crate::Database>,
    pub(crate) read: crate::serving::QueryHead,
}

impl std::fmt::Debug for LogQueryCapture {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LogQueryCapture").field("cut", &self.read.cut).finish_non_exhaustive()
    }
}

impl LogQueryCapture {
    /// The capture's partition with `tables` resident.
    pub(crate) async fn resident(&self, tables: &[rtdb_types::TableRef]) -> Result<rtdb_index::read::Read> {
        crate::serving::cut::resident(&self.read, tables).await
    }
}

/// A log capture's residency for the statements of one query context: the capture's own database from its head, and
/// any other database the context holds as the context captured it.
pub(crate) struct CaptureResidency {
    pub(crate) capture: Arc<LogQueryCapture>,
    pub(crate) database: String,
    pub(crate) others: std::collections::BTreeSet<String>,
}

impl CaptureResidency {
    pub(crate) fn new(capture: Arc<LogQueryCapture>, database: &str, catalog: &rtdb_query::CatalogSnapshot) -> Result<Self> {
        let others = catalog.database_names().filter(|name| *name != database).map(str::to_owned).collect();
        Ok(Self { capture, database: database.to_owned(), others })
    }
}

#[async_trait]
impl rtdb_query::StatementResidency for CaptureResidency {
    async fn resident(&self, database: &str, tables: &[rtdb_types::TableRef]) -> Result<Option<Vec<rtdb_index::read::Read>>> {
        if database == self.database { return Ok(Some(vec![self.capture.resident(tables).await?])); }
        if !self.others.contains(database) {
            return Err(Anomaly::fault("rtdb/capture-residency", "The statement scans a database its context did not capture"));
        }
        Ok(None)
    }
}

/// A read inside a read-write transaction: the snapshot its first statement read, with its own writes so far.
pub struct TransactionCapture {
    pub(crate) attachment: std::sync::Weak<crate::Database>,
    pub(crate) read: rtdb_index::read::Read,
    /// What delivery is held to, as for any SQL read: the snapshot without the transaction's writes.
    pub(crate) inflight: rtdb_index_meta::erase_inflight::InflightBasis,
    pub(crate) groups: std::collections::BTreeSet<rtdb_index_meta::CustodyGroupId>,
    pub(crate) claim_reads: Arc<rtdb_query::ClaimReads>,
    /// The stand-in for the writer's system time the transaction's writes resolve at, which its reads take as their clock.
    pub(crate) current_time: Timestamp,
}

impl std::fmt::Debug for TransactionCapture {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TransactionCapture").field("cut", &self.read.cut()).finish_non_exhaustive()
    }
}

#[derive(Clone, Debug)]
pub enum QueryCapture {
    DbLog(Arc<LogQueryCapture>),
    Transaction(Arc<TransactionCapture>),
}

impl PartialEq for QueryCapture {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::DbLog(left), Self::DbLog(right)) => Arc::ptr_eq(left, right),
            (Self::Transaction(left), Self::Transaction(right)) => Arc::ptr_eq(left, right),
            _ => false,
        }
    }
}

impl Eq for QueryCapture {}

impl rtdb_session::SessionCapture for QueryCapture {
    fn clock_floor(&self) -> Option<rtdb_types::Instant> {
        match self {
            Self::DbLog(db_log) => Some(db_log.read.cut.system_time.into()),
            Self::Transaction(_) => None,
        }
    }
}

#[cfg(test)]
mod capture_tests {
    use rtdb_store::ObjectStore as _;
    use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::Duration};

    use rtdb_columnar::MemoryBudget;
    use rtdb_format::{PublishRecord, data::{StoredEvent, StoredOperation}, log::proto::publication};
    use rtdb_types::object_keys::TrieKey;
    use rtdb_index_pages::{CatalogEvent, PageCache};
    use rtdb_index::head::HeadState;
    use rtdb_index_live::{LiveIndex, StagedWrite, TableWrite};
    use rtdb_index_live::IndexBatch;
    use rtdb_index_meta::FoldMeta;
    use rtdb_query::StatementResidency;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_storage::{ObjectStore};
    use rtdb_trie::TrieConfig;
    use rtdb_types::{
        EntityId, Interval, StructFields, TableRef, Timestamp, TransactionKey, TxId, Value,
        kernel::{DatabaseId, ObjectName, ObjectRef, Pos, Publication},
    };

    use super::{CaptureResidency, LogQueryCapture};
    use crate::serving::{ChangeImages, ChangeOrder, Changes, QueryHead, cut::{self, HeadResidency}};

    fn docs() -> TableRef { TableRef::new("public", "docs") }
    fn other() -> TableRef { TableRef::new("public", "other") }
    fn registry() -> rtdb_index_catalog::TableCatalog {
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
        let delta = flushed.image().unwrap().with_sealed_sketches(&store).await.unwrap().write_delta(&empty.catalog, Pos(4)).unwrap();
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
            attachment: std::sync::Weak::new(),
            read: QueryHead { head, cut, custody_groups: Default::default(), custody_scan: None, key_generation: None },
        });
        let residency = CaptureResidency { capture, database: "xtdb".into(), others: BTreeSet::new() };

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

        let snapshot = cut::read(&head, head.cut(), &changes.reads()).await.unwrap();
        assert_eq!(snapshot.trie_entries(&docs()).len(), 1);
        assert!(snapshot.trie_entries(&other()).is_empty());
    }
}
