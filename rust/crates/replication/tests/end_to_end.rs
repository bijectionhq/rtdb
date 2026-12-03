mod support;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::TryStreamExt;
use rtdb_format::{
    database::proto::DatabaseConfig,
    envelope::{SourceBody, SourceMessage},
    keys::CURRENT_STORAGE_VERSION,
    log::proto,
    PublishRecord,
};
use rtdb_index::{PartitionState, catalog::{BoundedCatalog, Decision, Limits}};
use rtdb_maintenance::{CatalogSource, CompactionDriver, CompactionPublisher, MergeConfig, SegmentCompactor};
use rtdb_replication::{ChangedBatch, INSTALL_REFUSED, NativeServingHandle, REPLAY_BOUNDED, ReplicationConfig, ReplicationHandle};
use rtdb_storage::log::Log;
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
    let announced = reopened.announced.as_ref().unwrap();
    assert!(announced.announce.through.0 >= u64::try_from(last.tx_id.0).unwrap());
    let announcement_at = announced.at;
    let head = reopened.partition.value().head().unwrap();
    assert_eq!(attached(&head.meta), ["secondary"], "the root carries the fold's metadata");
    assert_eq!(head.meta.format_floor(), flushed.meta.format_floor());
    assert!(head.meta.format_floor() <= rtdb_format::FORMAT_VERSION);
    assert_eq!(head.snapshot.table_entry(&docs()).unwrap().oid, oid);
    assert_eq!(documents(&head, &harness.storage(), &harness.memory, &docs()).await, rows);
    drop(reopened);

    let serving = harness.start_with(true).await;
    assert!(serving.handle.status().installed.is_some_and(|prefix| prefix.replica >= announcement_at));
    assert_eq!(attached(&serving.head().meta), ["secondary"], "serving rebases onto the reopened metadata");
    serving.stop().await;
}

#[tokio::test]
async fn a_flush_cut_ending_at_an_interactive_transaction_is_announced_and_reopens_from_its_root() {
    let harness = Harness::new().interactive();
    let running = harness.start().await;
    running.write_interactive(&harness, "INSERT INTO docs (_id, text) VALUES (1, 'first')").await.unwrap();
    let last = running.write_interactive(&harness, "INSERT INTO docs (_id, text) VALUES (2, 'second')").await.unwrap();
    running.flush(&harness, last).await;
    let announced = running.handle.status().announced.unwrap();
    assert_eq!(announced.announce.through, Pos(u64::try_from(last.tx_id.0).unwrap()), "the cut ends at the interactive transaction");
    let rows = documents(&running.head(), &running.storage, &harness.memory, &docs()).await;
    assert_eq!(rows.len(), 2);
    running.stop().await;

    let reopened = harness.open().await.unwrap();
    assert_eq!(reopened.announced.unwrap().announce.through, announced.announce.through);
    let value = reopened.partition.value();
    assert_eq!(value.live_row_count(), 0, "both rows were read from the root's files");
    assert_eq!(documents(&value.head().unwrap(), &harness.storage(), &harness.memory, &docs()).await, rows);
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
            match serving.changes_from_files(from, to).try_collect::<Vec<_>>().await {
                Ok(batches) => break batches,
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
async fn a_root_whose_catalog_cannot_be_read_is_refused_at_its_announcement_on_reopen() {
    let harness = Harness::new();
    let running = harness.start().await;
    let last = running.write(&harness, "INSERT INTO docs (_id, text) VALUES (1, 'poisoned')").await.unwrap();
    let before = harness.object_keys().await;
    running.flush(&harness, last).await;
    let announced = running.handle.status().announced.unwrap();
    running.stop().await;

    harness.corrupt_objects_except(&before).await;
    let refused = harness.open().await.err().expect("the root is refused");
    assert_eq!(refused.code, INSTALL_REFUSED);
    assert_eq!(refused.context["position"], serde_json::json!(announced.at.offset() + 1), "the refusal names the announcement");
    assert!(refused.context.contains_key("reason"));
}

const BOUNDED_U: u64 = 256 << 10;
const BOUNDED_MEMORY: usize = 4 << 20;
const BOUNDED_PAGES: usize = 256 << 10;
const BOUNDED_CACHE: usize = 256 << 10;

/// The holder's tracked bytes, the catalog page cache among them, are within its budget.
fn within_budget(harness: &Harness) {
    let used = harness.memory.used_bytes();
    assert!(harness.pages.retained_bytes() <= BOUNDED_PAGES, "the page cache stays within its share");
    assert!(harness.pages.retained_bytes() <= used, "the page cache is charged to the budget");
    assert!(used <= harness.memory.limit_bytes() && harness.memory.peak_bytes() <= harness.memory.limit_bytes());
}

#[tokio::test]
async fn a_database_larger_than_its_budgets_runs_within_them_and_reopens() {
    let config = ReplicationConfig { limits: Limits { unannounced_bytes: BOUNDED_U, l0_files_per_table: 4096 }, ..Default::default() };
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
                Err(error) if error.overload_cause() == Some(OverloadCause::UnannouncedBytes) => {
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
async fn a_write_over_the_unannounced_budget_is_refused_overloaded_before_any_effect() {
    let config = ReplicationConfig { limits: Limits { unannounced_bytes: 64 << 10, l0_files_per_table: 4096 }, ..Default::default() };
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
    assert_eq!(refused.overload_cause(), Some(OverloadCause::UnannouncedBytes));
    harness.quiesce().await;

    assert_eq!(harness.source.latest().unwrap(), source, "no source record");
    assert_eq!(harness.replica.latest().unwrap(), replica, "no replica record");
    assert_eq!(running.handle.progress().current().tx_key, progress.tx_key);
    assert_eq!(running.partition.value().live_batch_bytes(), live);
    assert_eq!(documents(&running.head(), &running.storage, &harness.memory, &docs()).await, rows);
    assert_eq!(harness.memory.used_bytes(), memory, "the refused request's reservation is released");
    running.stop().await;
}
