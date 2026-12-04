mod support;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_format::{
    database::proto::DatabaseConfig,
    envelope::{SourceBody, SourceMessage, chained::{ChainedBody, ChainedReplicaFrame}},
    keys::CURRENT_STORAGE_VERSION,
    log::proto,
    PublishRecord,
};
use rtdb_index::{PartitionState, catalog::{BoundedCatalog, Decision, Limits, PageCache}};
use rtdb_maintenance::{CatalogSource, CompactionDriver, CompactionPublisher, MergeConfig, SegmentCompactor};
use rtdb_replication::{ChangedBatch, INSTALL_REFUSED, NativeServingHandle, REPLAY_BOUNDED, ReplicationConfig, ReplicationHandle};
use rtdb_storage::{ObjectKey, ObjectStore, log::Log};
use rtdb_temporal::time_map::batches_table;
use rtdb_tx::{SourceTransaction, SubmitOptions, TxOp};
use rtdb_types::{OverloadCause, Result, StorageEpoch, kernel::Pos};
use support::{Harness, docs, documents};
use tokio_util::sync::CancellationToken;

fn attached(meta: &rtdb_index::fold_meta::FoldMeta) -> Vec<String> {
    meta.attached_databases().map(|(name, _)| name.to_owned()).collect()
}

#[tokio::test]
async fn recovery_after_a_flush_without_a_block_index_restores_attachment_and_format_floor() {
    let harness = Harness::new();
    let running = harness.start_with(true).await;
    running.write(&harness, "INSERT INTO docs (_id, text) VALUES (1, 'kept')").await.unwrap();
    let attach = SourceMessage::Protobuf(SourceBody::AttachDatabase(proto::AttachDatabase {
        db_name: Some("secondary".into()), config: Some(DatabaseConfig::default()),
    }));
    let last = running.submit(&harness, &attach).await.unwrap();
    running.flush(&harness, last).await;
    let flushed = running.head();
    assert_eq!(attached(&flushed.meta), ["secondary"]);
    let oid = flushed.snapshot.table_entry(&docs()).unwrap().oid;
    let rows = documents(&flushed, &running.storage, &harness.memory, &docs()).await;
    assert_eq!(rows.len(), 1);
    running.stop().await;

    let reopened = harness.open().await.unwrap();
    let root_published = reopened.root_published.as_ref().unwrap();
    assert!(root_published.root_publish.through.0 >= u64::try_from(last.tx_id.0).unwrap());
    let publication_at = root_published.at;
    let head = reopened.partition.value().head().unwrap();
    assert_eq!(attached(&head.meta), ["secondary"], "the root carries the fold's metadata");
    assert_eq!(head.meta.format_floor(), flushed.meta.format_floor());
    assert!(head.meta.format_floor() <= rtdb_format::FORMAT_VERSION);
    assert_eq!(head.snapshot.table_entry(&docs()).unwrap().oid, oid);
    assert_eq!(documents(&head, &harness.storage(), &harness.memory, &docs()).await, rows);
    drop(reopened);

    let serving = harness.start_with(true).await;
    assert!(serving.handle.status().installed.is_some_and(|prefix| prefix.replica >= publication_at));
    assert_eq!(attached(&serving.head().meta), ["secondary"], "serving rebases onto the reopened metadata");
    serving.stop().await;
}

#[tokio::test]
async fn a_flush_cut_ending_at_an_interactive_transaction_is_published_and_reopens_from_its_root() {
    let harness = Harness::new().interactive();
    let running = harness.start().await;
    running.write_interactive(&harness, "INSERT INTO docs (_id, text) VALUES (1, 'first')").await.unwrap();
    let last = running.write_interactive(&harness, "INSERT INTO docs (_id, text) VALUES (2, 'second')").await.unwrap();
    running.flush(&harness, last).await;
    let root_published = running.handle.status().root_published.unwrap();
    assert_eq!(root_published.root_publish.through, Pos(u64::try_from(last.tx_id.0).unwrap()), "the cut ends at the interactive transaction");
    let rows = documents(&running.head(), &running.storage, &harness.memory, &docs()).await;
    assert_eq!(rows.len(), 2);
    running.stop().await;

    let reopened = harness.open().await.unwrap();
    assert_eq!(reopened.root_published.unwrap().root_publish.through, root_published.root_publish.through);
    let value = reopened.partition.value();
    assert_eq!(value.live_row_count(), 0, "both rows were read from the root's files");
    assert_eq!(documents(&value.head().unwrap(), &harness.storage(), &harness.memory, &docs()).await, rows);
}

#[tokio::test]
async fn recovery_keeps_the_replica_prefix_when_flushes_have_no_committed_trim_floor() {
    let harness = Harness::new();
    let floor = harness.replica.retained_floor().await.unwrap();
    let running = harness.start().await;

    let first = running
        .write(&harness, "INSERT INTO docs (_id, text) VALUES (1, 'first')")
        .await
        .unwrap();
    running.flush(&harness, first).await;
    let older = running.handle.status().root_published.unwrap();

    let second = running
        .write(&harness, "INSERT INTO docs (_id, text) VALUES (2, 'second')")
        .await
        .unwrap();
    running.flush(&harness, second).await;
    let newer = running.handle.status().root_published.unwrap();
    assert!(newer.at > older.at);
    assert!(newer.root_publish.through > older.root_publish.through);
    running.stop().await;

    assert_eq!(harness.replica.retained_floor().await.unwrap(), floor);
    let opened = harness.open().await.unwrap();
    assert_eq!(opened.root_published, Some(newer));
    let head = opened.partition.value().head().unwrap();
    assert_eq!(
        documents(&head, &harness.storage(), &harness.memory, &docs())
            .await
            .len(),
        2
    );
}

struct HeadCatalog(Arc<PartitionState>);
impl CatalogSource for HeadCatalog {
    fn catalog(&self) -> Arc<BoundedCatalog> { self.0.value().head().unwrap().catalog }
}
struct LeaderPublisher(ReplicationHandle);
#[async_trait]
impl CompactionPublisher for LeaderPublisher {
    async fn publish(&self, publication: PublishRecord) -> Result<Decision> {
        self.0.term().expect("the driver leads").publish(publication).await
    }
}

/// The batches of `(from, to]`, once the serving view has flushed through `to`.
async fn changes(serving: &NativeServingHandle, from: Pos, to: Pos) -> Vec<ChangedBatch> {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match serving.changes_from_files(from, to).await {
                Ok(read) => break read.batches,
                Err(error) if error.code == "rtdb/change-feed-unflushed" => tokio::time::sleep(Duration::from_millis(5)).await,
                Err(error) => panic!("{error:?}"),
            }
        }
    }).await.expect("the serving view reaches the flush")
}

#[tokio::test]
async fn the_change_feed_from_files_reads_the_same_batches_across_a_compaction() {
    let harness = Harness::new();
    let running = harness.start_with(true).await;
    let mut written = Vec::new();
    for id in 1..=2 {
        let key = running.write(&harness, &format!("INSERT INTO docs (_id, text) VALUES ({id}, 'row')")).await.unwrap();
        running.flush(&harness, key).await;
        written.push(Pos(u64::try_from(key.tx_id.0).unwrap()));
    }

    let executor = Arc::new(SegmentCompactor::new(Arc::clone(&harness.store) as _, Arc::clone(&running.partition) as _,
        Arc::clone(&harness.memory), CURRENT_STORAGE_VERSION, StorageEpoch(0), MergeConfig::default()).unwrap());
    let (compaction, compactions) = CompactionDriver::new(Arc::new(HeadCatalog(Arc::clone(&running.partition))), executor,
        Arc::new(LeaderPublisher(running.handle.clone())), 1, 1, false).unwrap();
    let cancellation = CancellationToken::new();
    let task = tokio::spawn(compaction.run(cancellation.clone()));
    compactions.compact_all().await.unwrap();
    cancellation.cancel();
    task.await.unwrap().unwrap();
    let tries = running.head().snapshot.trie_entries(&batches_table()).into_iter().map(|trie| trie.key.level()).collect::<Vec<_>>();
    assert!(!tries.is_empty() && tries.iter().all(|level| *level > 0), "the batch-time tries were compacted out of L0: {tries:?}");

    // A third flush after the compaction moves the serving view past it.
    let key = running.write(&harness, "INSERT INTO docs (_id, text) VALUES (3, 'row')").await.unwrap();
    running.flush(&harness, key).await;
    written.push(Pos(u64::try_from(key.tx_id.0).unwrap()));
    let serving = running.serving.as_ref().unwrap();
    let all = changes(serving, Pos(0), written[2]).await;
    assert_eq!(all.iter().map(|batch| Pos(batch.cut.basis.position())).collect::<Vec<_>>(), written);
    let after_first = changes(serving, written[0], written[2]).await;
    assert_eq!(after_first.iter().map(|batch| Pos(batch.cut.basis.position())).collect::<Vec<_>>(), written[1..]);
    assert_eq!(after_first[0].previous, all[0].cut, "the cut before the range is the first batch's, read from the compacted file");
    running.stop().await;
}

#[tokio::test]
async fn a_quarantined_open_serves_the_state_before_its_poisoned_record_and_refuses_writes() {
    let harness = Harness::new();
    let running = harness.start().await;
    let rooted = running.write(&harness, "INSERT INTO docs (_id, text) VALUES (1, 'in the root')").await.unwrap();
    running.flush(&harness, rooted).await;
    running.write(&harness, "INSERT INTO docs (_id, text) VALUES (2, 'after the root')").await.unwrap();
    let good = documents(&running.head(), &running.storage, &harness.memory, &docs()).await;
    assert_eq!(good.len(), 2);
    running.stop().await;

    let poison = harness.replica.enqueue(bytes::Bytes::from_static(b"not a replica record"), harness.tick()).await.unwrap()
        .durable().await.unwrap();
    let poison = Pos::from_zero_based_offset(poison.offset.0).unwrap();
    assert!(harness.open().await.is_err(), "replaying everything reads the poisoned record");

    let quarantined = harness.follow_through(Pos(poison.0 - 1)).await;
    assert_eq!(documents(&quarantined.head(), &quarantined.storage, &harness.memory, &docs()).await, good,
        "the last good state is the root and the records above it, short of the poison");
    let refused = quarantined.write(&harness, "INSERT INTO docs (_id, text) VALUES (3, 'refused')").await.unwrap_err();
    assert_eq!(refused.code, REPLAY_BOUNDED);
    quarantined.stop().await;
}

#[tokio::test]
async fn a_bounded_open_over_a_byte_offset_log_serves_through_the_last_record_below_a_bound_between_records() {
    let directory = tempfile::tempdir().unwrap();
    let harness = Harness::new().local_replica(directory.path().join("REPLICA_LOG"));
    let running = harness.start().await;
    let rooted = running.write(&harness, "INSERT INTO docs (_id, text) VALUES (1, 'in the root')").await.unwrap();
    running.flush(&harness, rooted).await;
    running.write(&harness, "INSERT INTO docs (_id, text) VALUES (2, 'after the root')").await.unwrap();
    let good = documents(&running.head(), &running.storage, &harness.memory, &docs()).await;
    running.stop().await;

    let poison = harness.replica_log().enqueue(bytes::Bytes::from_static(b"not a replica record"), harness.tick()).await.unwrap()
        .durable().await.unwrap();
    let poison = Pos::from_zero_based_offset(poison.offset.0).unwrap();
    let quarantined = harness.follow_through(Pos(poison.0 - 1)).await;
    assert!(quarantined.handle.status().replay_held, "the bound falls inside the record before the poison");
    assert_eq!(documents(&quarantined.head(), &quarantined.storage, &harness.memory, &docs()).await, good);
    quarantined.stop().await;
}

#[tokio::test]
async fn a_root_whose_catalog_cannot_be_read_is_refused_at_its_publication_on_reopen() {
    let harness = Harness::new();
    let running = harness.start().await;
    let last = running.write(&harness, "INSERT INTO docs (_id, text) VALUES (1, 'poisoned')").await.unwrap();
    let before = harness.object_keys().await;
    running.flush(&harness, last).await;
    let root_published = running.handle.status().root_published.unwrap();
    running.stop().await;

    harness.corrupt_objects_except(&before).await;
    let refused = harness.open().await.err().expect("the root is refused");
    assert_eq!(refused.code, INSTALL_REFUSED);
    assert_eq!(refused.context["position"], serde_json::json!(root_published.at.offset() + 1), "the refusal names the publication");
    assert!(refused.context.contains_key("reason"));
}

const BOUNDED_U: u64 = 256 << 10;
const BOUNDED_MEMORY: usize = 4 << 20;
const BOUNDED_PAGES: usize = 256 << 10;
const BOUNDED_CACHE: usize = 256 << 10;

/// The writer's tracked bytes, the catalog page cache among them, are within its budget.
fn within_budget(harness: &Harness) {
    let used = harness.memory.used_bytes();
    assert!(harness.pages.retained_bytes() <= BOUNDED_PAGES, "the page cache stays within its share");
    assert!(harness.pages.retained_bytes() <= used, "the page cache is charged to the budget");
    assert!(used <= harness.memory.limit_bytes() && harness.memory.peak_bytes() <= harness.memory.limit_bytes());
}

#[tokio::test]
async fn a_database_larger_than_its_budgets_runs_within_them_and_reopens() {
    let config = ReplicationConfig { limits: Limits { unpublished_bytes: BOUNDED_U, l0_files_per_table: 4096 }, ..Default::default() };
    let harness = Harness::with(config, BOUNDED_MEMORY, BOUNDED_CACHE, BOUNDED_PAGES);
    let running = harness.start().await;
    let text = "x".repeat(32 << 10);
    let budgets = BOUNDED_MEMORY + usize::try_from(BOUNDED_U).unwrap() + BOUNDED_CACHE;
    let rows = budgets / text.len() + 1;
    let mut last = None;
    let mut written = 0_usize;
    for id in 0..rows {
        let sql = format!("INSERT INTO docs (_id, text) VALUES ({id}, '{text}')");
        loop {
            match running.write(&harness, &sql).await {
                Ok(key) => { last = Some(key); written += sql.len(); break; }
                Err(error) if error.overload_cause() == Some(OverloadCause::UnpublishedBytes) => {
                    running.flush(&harness, last.expect("a budget that admits one row")).await;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                Err(error) => panic!("{error:?}"),
            }
        }
        assert!(running.partition.value().live_batch_bytes() <= BOUNDED_U, "the live index stays within U");
        within_budget(&harness);
    }
    running.flush(&harness, last.unwrap()).await;
    assert!(written > budgets, "the database outgrows every budget together");
    within_budget(&harness);
    running.stop().await;

    let reopened = harness.open().await.unwrap();
    let head = reopened.partition.value().head().unwrap();
    assert_eq!(documents(&head, &harness.storage(), &harness.memory, &docs()).await.len(), rows);
    within_budget(&harness);
}

#[tokio::test]
async fn a_write_over_the_unpublished_budget_is_refused_overloaded_before_any_effect() {
    let config = ReplicationConfig { limits: Limits { unpublished_bytes: 64 << 10, l0_files_per_table: 4096 }, ..Default::default() };
    let harness = Harness::with(config, BOUNDED_MEMORY, BOUNDED_CACHE, BOUNDED_PAGES);
    let running = harness.start().await;
    running.write(&harness, "INSERT INTO docs (_id, text) VALUES (1, 'small')").await.unwrap();
    harness.quiesce().await;

    let source = harness.source.latest().unwrap();
    let replica = harness.replica.latest().unwrap();
    let progress = running.handle.progress().current();
    let live = running.partition.value().live_batch_bytes();
    let rows = documents(&running.head(), &running.storage, &harness.memory, &docs()).await;
    let memory = harness.memory.used_bytes();

    let sql = format!("INSERT INTO docs (_id, text) VALUES (2, '{}')", "x".repeat(128 << 10));
    let transaction = SourceTransaction::new(vec![TxOp::Sql { sql, args: None }], SubmitOptions::default(), &harness.memory).unwrap();
    let refused = running.handle.submit_source_encoded(transaction.encode().unwrap().into_bytes(), harness.tick()).await.unwrap_err();
    assert_eq!(refused.overload_cause(), Some(OverloadCause::UnpublishedBytes));
    harness.quiesce().await;

    assert_eq!(harness.source.latest().unwrap(), source, "no source record");
    assert_eq!(harness.replica.latest().unwrap(), replica, "no replica record");
    assert_eq!(running.handle.progress().current().tx_key, progress.tx_key);
    assert_eq!(running.partition.value().live_batch_bytes(), live);
    assert_eq!(documents(&running.head(), &running.storage, &harness.memory, &docs()).await, rows);
    assert_eq!(harness.memory.used_bytes(), memory, "the refused request's reservation is released");
    running.stop().await;
}

/// A store over a `MemoryStore` that answers reads of a punctured object as a sealed unit whose key an erase destroyed.
struct Puncturing { inner: Arc<rtdb_storage::MemoryStore>, punctured: parking_lot::Mutex<std::collections::BTreeSet<ObjectKey>> }

impl Puncturing {
    fn puncture(&self, key: ObjectKey) { self.punctured.lock().insert(key); }

    fn open(&self, key: &ObjectKey) -> rtdb_storage::Result<()> {
        if self.punctured.lock().contains(key) { return Err(rtdb_storage::Error::KeyPunctured { key: key.to_string() }); }
        Ok(())
    }
}

#[async_trait]
impl ObjectStore for Puncturing {
    fn open_reclamation_ledger(&self, database: rtdb_storage::reclaim::kernel::DatabaseId, cipher: Arc<rtdb_storage::sealing::cipher::Cipher>)
        -> Result<rtdb_storage::reclaim::ledger::ReclamationLedger> {
        self.inner.open_reclamation_ledger(database, cipher)
    }
    async fn reclaim_unreachable_object(&self, key: &ObjectKey) -> rtdb_storage::Result<bool> { self.inner.reclaim_unreachable_object(key).await }
    fn permits_shared_read_cache(&self) -> bool { true }
    async fn search_staging_owner(&self) -> Result<Option<rtdb_format::search_manifest::SearchStagingOwner>> { Ok(None) }
    async fn head(&self, key: &ObjectKey) -> rtdb_storage::Result<rtdb_storage::StoredObject> { self.inner.head(key).await }
    async fn get(&self, key: &ObjectKey) -> rtdb_storage::Result<Bytes> {
        self.open(key)?;
        self.inner.get(key).await
    }
    async fn get_expecting_sealed(&self, key: &ObjectKey, expected: &rtdb_storage::ExpectedObject) -> rtdb_storage::Result<Bytes> {
        self.open(key)?;
        self.inner.get_expecting_sealed(key, expected).await
    }
    async fn get_fresh_exact(&self, key: &ObjectKey, length: usize) -> rtdb_storage::Result<Bytes> {
        self.open(key)?;
        self.inner.get_fresh_exact(key, length).await
    }
    async fn get_range(&self, key: &ObjectKey, range: std::ops::Range<u64>) -> rtdb_storage::Result<Bytes> {
        self.open(key)?;
        self.inner.get_range(key, range).await
    }
    async fn put(&self, key: &ObjectKey, bytes: Bytes) -> rtdb_storage::Result<()> { self.inner.put(key, bytes).await }
    async fn create_ledger_revision(&self, revision: &rtdb_storage::reclaim::ledger::StoreLedgerRevision, bytes: Bytes) -> rtdb_storage::Result<()> {
        self.inner.create_ledger_revision(revision, bytes).await
    }
    async fn latest_ledger_revision(&self, base: &ObjectKey) -> rtdb_storage::Result<Option<u64>> { self.inner.latest_ledger_revision(base).await }
    async fn create_allocated(&self, allocation: rtdb_storage::reclaim::allocate::ReservedAllocation, bytes: Bytes)
        -> rtdb_storage::Result<Option<rtdb_types::PhysicalObjectPublication>> {
        self.inner.create_allocated(allocation, bytes).await
    }
    async fn put_file(&self, key: &ObjectKey, source: &std::path::Path) -> rtdb_storage::Result<()> { self.inner.put_file(key, source).await }
    async fn list(&self, directory: Option<&ObjectKey>) -> rtdb_storage::Result<Vec<rtdb_storage::StoredObject>> { self.inner.list(directory).await }
    async fn delete(&self, key: &ObjectKey) -> rtdb_storage::Result<()> { self.inner.delete(key).await }
    async fn delete_granted(&self, deletion: rtdb_storage::reclaim::deletion::GrantedDeletion)
        -> rtdb_storage::Result<rtdb_storage::reclaim::deletion::ConfirmedDeletion> {
        self.inner.delete_granted(deletion).await
    }
}

#[tokio::test]
async fn a_writer_whose_sketch_page_an_erase_punctured_drops_its_sketches_and_keeps_publishing() {
    let harness = Harness::new();
    let objects = Arc::new(Puncturing { inner: Arc::clone(&harness.store), punctured: Default::default() });
    let mut harness = harness.over(Arc::clone(&objects) as Arc<dyn ObjectStore>);
    let running = harness.start().await;
    let first = running.write(&harness, "INSERT INTO docs (_id, text) VALUES (1, 'salary')").await.unwrap();
    running.flush(&harness, first).await;
    let head = running.head();
    let oid = head.snapshot.table_entry(&docs()).unwrap().oid;
    let key = head.catalog.sketch_page_key(oid).unwrap().expect("the root names the table's sketch page");
    running.stop().await;

    objects.puncture(key);
    harness.pages = PageCache::new(harness.memory.scope_with_limit(1 << 24));
    let running = harness.start().await;
    assert!(running.head().catalog.sketches_unavailable(), "the reopened root names a sketch page the writer cannot read");
    let second = running.write(&harness, "INSERT INTO docs (_id, text) VALUES (2, 'other')").await.unwrap();
    running.flush(&harness, second).await;
    assert!(!running.head().catalog.sketches_unavailable(), "the published root names only sketch pages the writer encoded");
    let drops = harness.replica_records().await.into_iter()
        .filter_map(|record| ChainedReplicaFrame::decode(record.payload).ok())
        .filter(|frame| matches!(&frame.body, ChainedBody::SketchesDropped(tables) if tables.iter().any(|table| table.oid == oid)))
        .count();
    assert_eq!(drops, 1, "the drop is a logged record every replica folds");
    running.stop().await;
}

#[tokio::test]
async fn recovery_reopens_a_retained_local_log() -> rtdb_storage::Result<()> {
    use std::{fs, time::Duration};

    use bytes::Bytes;
    use rtdb_storage::{
        Error,
        log::{LocalLog, LocalLogOptions, Log, LogOffset, ReadOnlyLocalLog, SharedLog},
        object_store::ReadReservation,
    };
    use rtdb_types::{Timestamp, kernel::Pos};
    use tokio_util::sync::CancellationToken;

    let options = || LocalLogOptions {
        maximum_message_bytes: 4096,
        queue_capacity: 2,
    };
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("REPLICA_LOG");
    let (log, writer) = LocalLog::open(&path, options())?;
    let stop = CancellationToken::new();
    let worker = tokio::spawn(writer.run(stop.clone()));
    let previous = log
        .enqueue(Bytes::from(vec![0xBC; 700]), Timestamp(41))
        .await?
        .durable()
        .await?;
    let payload = Bytes::from_static(b"surviving frame");
    let surviving = log
        .enqueue_stored(payload.clone(), Timestamp(42))
        .await?
        .durable()
        .await?;
    stop.cancel();
    worker.await.unwrap()?;
    drop(log);

    let lineage = uuid::Uuid::new_v4();
    let before = fs::read(&path).unwrap();
    let first = surviving.metadata.offset;
    let mut retained = Vec::from(*b"\x1aRTDBJ02");
    retained.extend_from_slice(lineage.as_bytes());
    retained.extend_from_slice(&1u64.to_be_bytes());
    retained.extend_from_slice(&previous.offset.0.to_be_bytes());
    retained.extend_from_slice(&first.0.to_be_bytes());
    retained.extend_from_slice(&before[first.0 as usize..]);
    assert!(retained.len() < before.len());
    fs::write(&path, retained).unwrap();

    let (writer_log, writer) = LocalLog::open(&path, options())?;
    let reader = ReadOnlyLocalLog::open(&path, Default::default())?;
    for log in [&*writer_log as &dyn Log, &*reader as &dyn Log] {
        let start = log.retained_replay_start().await?.unwrap();
        assert_eq!(log.log_lineage(), Some(lineage));
        assert_eq!(log.latest()?, first);
        assert_eq!((start.after, start.first), (previous.offset, first));
        assert_eq!(log.position_at_offset(previous.offset)?, Pos(1));
        assert_eq!(log.position_at_offset(first)?, Pos(2));
        assert_eq!(log.offset_at_position(Pos(2))?, first);
        assert!(
            matches!(log.tail(LogOffset(-1)).await, Err(Error::UnavailableLogRange {
            requested: -1, first_retained,
        }) if first_retained == first.0)
        );
        assert!(
            matches!(log.read_range(previous.offset, first).await, Err(Error::UnavailableLogRange {
            requested, first_retained,
        }) if requested == previous.offset.0 && first_retained == first.0)
        );
        let mut tail = log.tail(previous.offset).await?;
        let next = tail.poll_head(Duration::ZERO).await?.unwrap();
        let record = tail
            .read_stored_head(next, ReadReservation::new(next.allocation_bound, ()))
            .await?;
        assert_eq!(record.record.metadata, surviving.metadata);
        assert_eq!(record.record.payload, payload);
        assert_eq!(record.digest, surviving.digest);
    }

    let stop = CancellationToken::new();
    let worker = tokio::spawn(writer.run(stop.clone()));
    let appended = writer_log
        .enqueue(Bytes::from_static(b"new append"), Timestamp(43))
        .await?
        .durable()
        .await?;
    assert_eq!(appended.offset, LogOffset(before.len() as i64));
    assert_eq!(writer_log.position_at_offset(appended.offset)?, Pos(3));
    assert_eq!(reader.position_at_offset(appended.offset)?, Pos(3));
    stop.cancel();
    worker.await.unwrap()?;
    Ok(())
}
