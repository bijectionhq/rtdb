use std::collections::BTreeMap;
use std::io::Read;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_format::{
    PublishRecord,
    ipc::ArrowFileWriter,
    keys::{PhysicalObjectName, TrieKey, published_object_key},
    log::proto::publication,
    metadata::MetadataBuilder,
    page_directory::PageDirectory,
};
use rtdb_index::catalog::{BoundedCatalog, page_key};
use rtdb_index::{
    BlockPages, FrozenLive, IndexBatch, LiveTable, StoredEvent, StoredOperation, TableWrite,
};
use rtdb_storage::{ObjectKey, ObjectStore, reclaim::names::legacy_incarnation};
use rtdb_temporal::time_map::{
    BATCH_LABELS, BATCH_POS, BATCH_T, batch_iid, batches_columns, batches_table,
};
use rtdb_trie::{TrieConfig, TrieNode};
use rtdb_types::{
    Anomaly, EventPosition, Interval, Result, StructFields, TimeUnit, TxId, Value,
    kernel::{ObjectName, ObjectRef, Pos, Publication},
};
use sha2::{Digest as _, Sha256};
use tokio_util::sync::CancellationToken;

/// When the live index is cut: at `bytes` of live rows, or once its oldest batch is `max_age` old.
/// Park and fork cut regardless of either.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FlushPolicy {
    pub bytes: u64,
    pub max_age: Duration,
}

impl FlushPolicy {
    /// Half the unannounced budget, so that admission keeps accepting while one cut is in flight.
    pub fn for_budget(unannounced_bytes: u64, max_age: Duration) -> Self {
        Self {
            bytes: (unannounced_bytes / 2).max(1),
            max_age,
        }
    }

    pub fn due(&self, live_bytes: u64, oldest: Option<Duration>) -> bool {
        live_bytes >= self.bytes || oldest.is_some_and(|age| age >= self.max_age)
    }
}

/// Writes one level-0 file per frozen table, holding that table's rows of `(flushed, hi]`, and returns the `Publish`
/// record each table's file is published by.
///
/// `through` is the log position of the record that applied `frozen.hi()`: every tail ends there.
pub async fn flush_cut(
    frozen: &FrozenLive,
    through: Pos,
    catalog: &BoundedCatalog,
    store: &Arc<dyn ObjectStore>,
    memory: &Arc<MemoryBudget>,
) -> Result<Vec<PublishRecord>> {
    let hi = frozen.hi();
    if u64::try_from(hi.tx_id.0) != Ok(through.0) {
        return Err(invalid(
            "The frozen transaction is at a different log position",
        ));
    }
    let batch_table = batches_table();
    let mut tables = frozen
        .tables()
        .filter(|(_, table)| table.row_count() != 0)
        .map(|(name, table)| (name, table.as_ref()))
        .collect::<BTreeMap<_, _>>();
    if tables.contains_key(&batch_table) {
        return Err(invalid(
            "The frozen data contains the reserved batch-time table",
        ));
    }
    let batch_rows =
        if frozen.batches().is_empty() || catalog.flushed(&batch_table) == Some(through) {
            None
        } else {
            Some(batch_time_rows(frozen, memory)?)
        };
    if let Some(batch_rows) = &batch_rows {
        tables.insert(&batch_table, batch_rows);
    }

    if tables.keys().any(|table| {
        catalog
            .flushed(table)
            .is_some_and(|flushed| flushed > through)
    }) {
        return Err(invalid(
            "The frozen cut precedes a table's flushed position",
        ));
    }
    let mut names = FreshNames::new();
    let mut publications = Vec::new();
    for (table, live) in tables {
        let flushed = catalog.flushed(table).unwrap_or_default();
        if flushed == through {
            continue;
        }
        let file = write_l0(live, through, store, memory, &mut names).await?;
        let publication = Publication {
            table: table.clone(),
            base: through,
            inputs: Vec::new(),
            tail: Some((flushed, through)),
            outputs: vec![ObjectRef::try_from(&file)?],
            drop_markers_below: None,
            absorbs_erase: None,
        };
        publications.push(PublishRecord::new(&publication, vec![file])?);
    }
    Ok(publications)
}

fn batch_time_rows(frozen: &FrozenLive, memory: &Arc<MemoryBudget>) -> Result<LiveTable> {
    let table = batches_table();
    let schema = batches_columns();
    let mut live = LiveTable::new(table, TrieConfig::default());
    for (&at, batch) in frozen.batches() {
        let label_bytes = batch.labels.iter().try_fold(1024_usize, |total, label| {
            total
                .checked_add(label.len())?
                .checked_add(std::mem::size_of::<Value>())
        });
        let _labels = memory.reserve(
            label_bytes.ok_or_else(|| invalid("Batch labels exceed addressable memory"))?,
        )?;
        let event =
            StoredEvent {
                position: Some(EventPosition {
                    transaction: TxId(i64::try_from(at).map_err(|_| {
                        invalid("Batch position exceeds the event coordinate range")
                    })?),
                    ordinal: 0,
                }),
                origin: None,
                entity_key: None,
                iid: batch_iid(at),
                system_from: batch.t,
                commit_position: 0,
                valid_time: Interval::ALL,
                operation: StoredOperation::Put(StructFields::from([
                    (BATCH_POS.into(), Value::U64(at)),
                    (
                        BATCH_T.into(),
                        Value::Timestamp {
                            value: batch.t.0,
                            unit: TimeUnit::Microsecond,
                            timezone: Some("UTC".into()),
                        },
                    ),
                    (
                        BATCH_LABELS.into(),
                        Value::Set(batch.labels.iter().cloned().map(Value::Binary).collect()),
                    ),
                ])),
                recency: None,
            };
        let rows = IndexBatch::copy_events(&[event], &schema, memory)?;
        live = live.append(&TableWrite::new(schema.clone(), Some(rows)), batch.t)?;
    }
    Ok(live)
}

/// Writes the catalog pages named since `since`, ending with the top page named for the cut `through`, and returns the
/// root an `Announce` with that `through` names.
pub async fn write_root(
    catalog: &BoundedCatalog,
    since: &BoundedCatalog,
    through: Pos,
    store: &Arc<dyn ObjectStore>,
) -> Result<ObjectRef> {
    let delta = catalog.write_delta(since, through)?;
    for (name, bytes) in &delta.pages {
        store.put(&page_key(name)?, bytes.clone()).await?;
    }
    delta
        .root()
        .ok_or_else(|| invalid("A catalog delta always ends with its top page"))
}

async fn write_l0(
    live: &LiveTable,
    through: Pos,
    store: &Arc<dyn ObjectStore>,
    memory: &Arc<MemoryBudget>,
    names: &mut FreshNames,
) -> Result<publication::File> {
    let cancellation = CancellationToken::new();
    let trie = TrieKey::l0(through)?;
    let temporary = tempfile::NamedTempFile::new().map_err(io_error)?;
    let handle = temporary.reopen().map_err(io_error)?;
    let mut writer = None;
    let mut metadata = MetadataBuilder::new(false, false);
    let mut retained = Vec::new();
    let pages = live.block_pages(memory)?;
    let mut write =
        |page: &arrow_array::RecordBatch| write_file_page(&mut writer, &handle, memory, page);
    write_node(
        live.trie().root(),
        &pages,
        memory,
        &mut write,
        &mut metadata,
        &mut retained,
        &cancellation,
    )
    .await?;
    let mut file = writer
        .ok_or_else(|| invalid("A nonempty live table produced no pages"))?
        .finish()?;
    let directory = PageDirectory::capture(&mut file, memory)?;
    rtdb_storage::sync_file(&file, store.apple_sync()).map_err(io_error)?;
    drop(file);
    let (data_digest, data_length) = digest_file(temporary.path()).await?;
    let data_name = names.next();
    store
        .put_file(&ObjectKey::new(data_name.to_string())?, temporary.path())
        .await?;

    let _serialization = memory.reserve(metadata_serialization_bound(&metadata, &directory)?)?;
    let (metadata_file, summary) = metadata.finish()?;
    let (bytes, run_index) = metadata_file.write_run_index(&directory, Vec::new())?;
    let metadata_digest: [u8; 32] = Sha256::digest(&bytes).into();
    let metadata_length = bytes.len() as u64;
    let metadata_name = names.next();
    store
        .put(
            &ObjectKey::new(metadata_name.to_string())?,
            Bytes::from(bytes),
        )
        .await?;

    Ok(publication::File {
        data: Some(physical(data_name, data_digest, data_length)),
        metadata: Some(physical(metadata_name, metadata_digest, metadata_length)),
        trie_key: Some(trie.to_string()),
        summary: Some(publication::Summary {
            metadata: Some(summary),
            ..Default::default()
        }),
        run_index: Some(run_index.into()),
        ..Default::default()
    })
}

/// Names under a producer incarnation drawn for this cut alone, so no two cuts, nor a retried cut, reuse a name.
struct FreshNames {
    incarnation: uuid::Uuid,
    sequence: u64,
}

impl FreshNames {
    fn new() -> Self {
        Self {
            incarnation: uuid::Uuid::new_v4(),
            sequence: 0,
        }
    }

    fn next(&mut self) -> PhysicalObjectName {
        let name = PhysicalObjectName {
            incarnation: self.incarnation,
            sequence: self.sequence,
        };
        self.sequence += 1;
        name
    }
}

fn physical(
    name: PhysicalObjectName,
    digest: [u8; 32],
    length: u64,
) -> publication::PhysicalObject {
    publication::PhysicalObject { sealed: None,
        name: Some(
            ObjectName {
                incarnation: legacy_incarnation(name.incarnation),
                seq: name.sequence,
            }
            .into(),
        ),
        sha256: Some(digest.to_vec()),
        length: Some(length),
        version: None,
    }
}

/// The store key a published name resolves to, which is where its producer wrote it.
pub fn object_key(name: ObjectName) -> Result<ObjectKey> {
    Ok(ObjectKey::new(published_object_key(name)?)?)
}

async fn digest_file(path: &std::path::Path) -> Result<([u8; 32], u64)> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let mut file = std::fs::File::open(&path).map_err(io_error)?;
        let mut hash = Sha256::new();
        let mut buffer = vec![0; 1 << 16];
        let mut length = 0u64;
        loop {
            let read = file.read(&mut buffer).map_err(io_error)?;
            if read == 0 {
                break;
            }
            hash.update(&buffer[..read]);
            length += read as u64;
        }
        Ok((hash.finalize().into(), length))
    })
    .await
    .map_err(|error| Anomaly::fault("rtdb.replication/flush-io", error.to_string()))?
}

fn write_node<'a>(
    node: &'a TrieNode,
    pages: &'a BlockPages<'a>,
    memory: &'a Arc<MemoryBudget>,
    write: &'a mut (impl FnMut(&arrow_array::RecordBatch) -> Result<()> + Send),
    metadata: &'a mut MetadataBuilder,
    retained: &'a mut Vec<Arc<MemoryReservation>>,
    cancellation: &'a CancellationToken,
) -> BoxFuture<'a, Result<usize>> {
    Box::pin(async move {
        check_cancelled(cancellation)?;
        match node {
            TrieNode::Branch { children, .. } => {
                let mut offsets = [None; 4];
                for (offset, child) in offsets.iter_mut().zip(children) {
                    if let Some(child) = child {
                        *offset = Some(
                            write_node(
                                child,
                                pages,
                                memory,
                                write,
                                metadata,
                                retained,
                                cancellation,
                            )
                            .await?,
                        );
                    }
                }
                metadata.write_iid_branch(offsets)
            }
            TrieNode::Leaf(leaf) => {
                let rows = leaf.sorted_rows(pages.live_table())?;
                let batch = pages.copy(&rows)?;
                write(batch.batch())?;
                let (index, charge) = metadata.write_leaf_reserved(batch.batch(), memory)?;
                retained.push(charge);
                tokio::task::yield_now().await;
                Ok(index)
            }
        }
    })
}

fn write_file_page(
    writer: &mut Option<ArrowFileWriter>,
    temporary: &std::fs::File,
    memory: &Arc<MemoryBudget>,
    page: &arrow_array::RecordBatch,
) -> Result<()> {
    if writer.is_none() {
        let file = temporary.try_clone().map_err(io_error)?;
        *writer = Some(ArrowFileWriter::new_reserved(
            file,
            page.schema_ref().as_ref(),
            memory,
        )?);
    }
    writer.as_mut().expect("Opened page writer").write(page)
}

pub(crate) fn metadata_serialization_bound(
    metadata: &MetadataBuilder,
    directory: &PageDirectory,
) -> Result<usize> {
    metadata
        .serialization_bound()?
        .checked_add(directory.serialization_bound()?)
        .ok_or_else(|| invalid("Primary metadata allocation exceeds addressable memory"))
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::fault("rtdb.replication/invalid-flush", message.to_string())
}
fn io_error(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.replication/flush-io", error.to_string())
}
fn check_cancelled(cancellation: &CancellationToken) -> Result<()> {
    if cancellation.is_cancelled() {
        Err(crate::progress::cancelled())
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cut_is_due_at_the_byte_threshold_or_the_age_limit() {
        let policy = FlushPolicy::for_budget(1_000, Duration::from_secs(60));
        assert_eq!(policy.bytes, 500);
        assert!(!policy.due(499, Some(Duration::from_secs(59))));
        assert!(policy.due(500, None));
        assert!(policy.due(0, Some(Duration::from_secs(60))));
        assert!(!policy.due(0, None));
    }

    #[tokio::test]
    async fn recovery_flush_publishes_batch_times_even_without_user_rows() {
        use rtdb_index::{
            LiveIndex, StagedWrite, TableCatalog,
            catalog::{CatalogEvent, PageCache},
        };
        use rtdb_storage::MemoryStore;
        use rtdb_types::{Timestamp, TransactionKey, kernel::Incarnation};

        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let catalog = BoundedCatalog::empty(
            Incarnation([3; 32]),
            TableCatalog::default(),
            &store,
            PageCache::new(MemoryBudget::new(1 << 20)),
        );
        let memory = MemoryBudget::new(1 << 22);
        let first = TransactionKey {
            tx_id: TxId(1),
            system_time: Timestamp(40),
        };
        let last = TransactionKey {
            tx_id: TxId(3),
            system_time: Timestamp(42),
        };
        let first_write = StagedWrite::new(first, None, BTreeMap::new())
            .unwrap()
            .with_labels(vec![b"red".to_vec()]);
        let last_write = StagedWrite::new(last, Some(first), BTreeMap::new())
            .unwrap()
            .with_labels(vec![b"blue".to_vec(), b"red".to_vec()]);
        let frozen = LiveIndex::new(None, TrieConfig::default())
            .apply(&first_write)
            .unwrap()
            .apply(&last_write)
            .unwrap()
            .freeze(last)
            .unwrap();
        let times = batch_time_rows(&frozen, &memory).unwrap();
        let last_row = times.row(1).unwrap().event().unwrap();
        assert_eq!(last_row.iid, batch_iid(3));
        assert_eq!(last_row.system_from, Timestamp(42));
        let StoredOperation::Put(values) = last_row.operation else {
            panic!("a batch time is a stored row");
        };
        assert_eq!(values.get(BATCH_POS), Some(&Value::U64(3)));
        assert_eq!(
            values.get(BATCH_LABELS),
            Some(&Value::Set(vec![
                Value::Binary(b"blue".to_vec()),
                Value::Binary(b"red".to_vec()),
            ]))
        );

        let error = flush_cut(&frozen, Pos(2), &catalog, &store, &memory)
            .await
            .unwrap_err();
        assert_eq!(error.code, "rtdb.replication/invalid-flush");
        let records = flush_cut(&frozen, Pos(3), &catalog, &store, &memory)
            .await
            .unwrap();
        assert_eq!(records.len(), 1);
        let record = records.into_iter().next().unwrap();
        assert_eq!(record.publication().table, batches_table());
        assert_eq!(record.publication().tail, Some((Pos(0), Pos(3))));
        assert_eq!(
            record.wire().outputs[0].trie_key.as_deref(),
            Some(TrieKey::l0(Pos(3)).unwrap().to_string().as_str()),
        );
        assert_eq!(
            record.wire().outputs[0]
                .summary
                .as_ref()
                .unwrap()
                .metadata
                .as_ref()
                .unwrap()
                .row_count,
            Some(2),
        );
        let applied = catalog
            .step(Pos(4), &CatalogEvent::Publish(record))
            .unwrap();
        assert!(
            flush_cut(&frozen, Pos(3), &applied, &store, &memory)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn a_fresh_name_resolves_to_the_key_it_was_written_under() {
        let mut names = FreshNames::new();
        let first = names.next();
        let second = names.next();
        assert_ne!(first, second);
        let kernel = ObjectName {
            incarnation: legacy_incarnation(first.incarnation),
            seq: first.sequence,
        };
        assert_eq!(object_key(kernel).unwrap().as_str(), first.to_string());
    }
}
