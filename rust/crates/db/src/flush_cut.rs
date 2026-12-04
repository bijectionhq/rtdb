use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::future::BoxFuture;
use rtdb_columnar::{MemoryBudget, MemoryReservation, OwnedBatch};
use rtdb_format::{
    PublishRecord,
    data::{EVENT_POSITION_FIELD, EventBatch, PieceKey, append_event_ordinals, commit_position_field},
    ipc::ArrowFileWriter,
    keys::{PhysicalObjectName, TrieKey, published_object_key},
    log::proto::{TemporalMetadata, publication},
    metadata::MetadataBuilder,
    page_directory::PageDirectory,
    page_layout::ObjectForm,
};
use rtdb_index::catalog::BoundedCatalog;
use rtdb_index::{
    BlockPages, FrozenLive, IndexBatch, LiveTable, StoredEvent, StoredOperation, TableWrite,
};
use rtdb_storage::{ObjectKey, ObjectStore, StoredUnit, UnitName, reclaim::names::legacy_database_id};
use rtdb_temporal::time_map::{
    BATCH_LABELS, BATCH_POS, BATCH_T, batch_iid, batches_columns, batches_table,
};
use rtdb_trie::{Summary, TrieConfig, TrieNode, summarize_derived};
use rtdb_types::{
    Anomaly, EventPosition, Interval, Result, StatsSeed, StructFields, TableRef, TimeUnit, TxId, Value,
    kernel::{Coord, ObjectName, ObjectRef, Pos, Publication},
};
use tokio_util::sync::CancellationToken;

/// When the live index is cut: at `bytes` of live rows, or once its oldest batch is `max_age` old.
/// Park and fork cut regardless of either.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FlushPolicy {
    pub bytes: u64,
    pub max_age: Duration,
}

impl FlushPolicy {
    /// Half the unpublished budget, so that admission keeps accepting while one cut is in flight.
    pub fn for_budget(unpublished_bytes: u64, max_age: Duration) -> Self {
        Self {
            bytes: (unpublished_bytes / 2).max(1),
            max_age,
        }
    }

    pub fn due(&self, live_bytes: u64, oldest: Option<Duration>) -> bool {
        live_bytes >= self.bytes || oldest.is_some_and(|age| age >= self.max_age)
    }
}

/// Where each `Publish` of a flush cut writes its objects. Every publication has its own keyring, so a sealing
/// implementation hands out a store sealing under a fresh one per call, and keeps it to record the publication's object
/// names before its `Publish` is appended.
pub trait PublicationStores: Send + Sync {
    /// The store the publication of `table`'s file writes through. Called once per table the cut publishes.
    fn publication(&self, table: &TableRef) -> Arc<dyn ObjectStore>;
}

impl<F: Fn(&TableRef) -> Arc<dyn ObjectStore> + Send + Sync> PublicationStores for F {
    fn publication(&self, table: &TableRef) -> Arc<dyn ObjectStore> {
        self(table)
    }
}

/// Writes one level-0 file per frozen table, holding that table's rows of `(flushed, hi]`, each through the store
/// `stores` gives its publication, and returns the `Publish` record each table's file is published by.
///
/// `through` is the log position of the record that applied `frozen.hi()`: every tail ends there.
/// Each file's meta blooms hash under `seed`, the database's lineage's.
/// `catalog`'s registry holds every frozen table's oid, which its publication names it by.
pub async fn flush_cut(
    frozen: &FrozenLive,
    through: Pos,
    catalog: &BoundedCatalog,
    stores: &dyn PublicationStores,
    memory: &Arc<MemoryBudget>,
    seed: StatsSeed,
) -> Result<Vec<PublishRecord>> {
    flush_cut_in_layout(
        frozen, through, catalog, stores, memory, seed, PageCoordinates::Position,
    )
    .await
}

/// Writes a frozen cut for readers that consume the exact assigned event ordinals.
/// The publication still covers the original replica positions of its rows.
pub async fn flush_cut_with_event_ordinals(
    frozen: &FrozenLive,
    through: Pos,
    catalog: &BoundedCatalog,
    stores: &dyn PublicationStores,
    memory: &Arc<MemoryBudget>,
    seed: StatsSeed,
) -> Result<Vec<PublishRecord>> {
    let mut previous = frozen.flushed().map(|key| key.system_time);
    for batch in frozen.batches().values() {
        if previous.is_some_and(|time| time >= batch.t) {
            return Err(invalid(
                "Canonical flush requires strictly increasing batch times",
            ));
        }
        previous = Some(batch.t);
    }
    flush_cut_in_layout(
        frozen,
        through,
        catalog,
        stores,
        memory,
        seed,
        PageCoordinates::Ordinal(frozen),
    )
    .await
}

#[derive(Clone, Copy)]
enum PageCoordinates<'a> {
    Position,
    Ordinal(&'a FrozenLive),
}

async fn flush_cut_in_layout(
    frozen: &FrozenLive,
    through: Pos,
    catalog: &BoundedCatalog,
    stores: &dyn PublicationStores,
    memory: &Arc<MemoryBudget>,
    seed: StatsSeed,
    coordinates: PageCoordinates<'_>,
) -> Result<Vec<PublishRecord>> {
    let hi = frozen.hi();
    if u64::try_from(hi.tx_id.0) != Ok(through.0) {
        return Err(invalid(
            "The frozen transaction is at a different log position",
        ));
    }
    let batch_table = batches_table();
    let tables = frozen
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
    let tables = batch_rows
        .iter()
        .map(|rows| (&batch_table, rows))
        .chain(tables.iter().map(|(&table, &rows)| (table, rows)));
    if tables.clone().any(|(table, _)| {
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
        let table_oid = catalog.table_catalog().require_entry(table)?.oid;
        let file = write_l0(
            live, through, &stores.publication(table), memory, seed, &mut names, coordinates,
        )
        .await?;
        let publication = Publication {
            table_oid,
            base: through,
            inputs: Vec::new(),
            tail: Some((flushed, through)),
            outputs: vec![ObjectRef::try_from(&file)?],
            drop_markers_below: None,
            absorbs_erase: None,
            horizon: None,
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

/// Writes the catalog pages named since `since`, its sketch pages first, ending with the top page named for the cut
/// `through`, and returns the root an `RootPublish` with that `through` names with the image it is the root of: `catalog`
/// holding each sketch page by the digest storing it gave, which is what the root commits to.
pub async fn write_root(
    catalog: &BoundedCatalog,
    since: &BoundedCatalog,
    through: Pos,
    store: &Arc<dyn ObjectStore>,
) -> Result<(ObjectRef, BoundedCatalog)> {
    let sealed = catalog.with_sealed_sketches(store).await?;
    let delta = sealed.write_delta(since, through)?;
    for (key, bytes) in delta.objects()? {
        store.put_unit(&UnitName::new(key)?, ObjectForm::Opaque, bytes).await?;
    }
    let root = delta
        .root()
        .ok_or_else(|| invalid("A catalog delta always ends with its top page"))?;
    Ok((root, sealed))
}

async fn write_l0(
    live: &LiveTable,
    through: Pos,
    store: &Arc<dyn ObjectStore>,
    memory: &Arc<MemoryBudget>,
    seed: StatsSeed,
    names: &mut FreshNames,
    coordinates: PageCoordinates<'_>,
) -> Result<publication::File> {
    let cancellation = CancellationToken::new();
    let trie = TrieKey::l0(through)?;
    let temporary = tempfile::NamedTempFile::new().map_err(io_error)?;
    let handle = temporary.reopen().map_err(io_error)?;
    let mut writer = None;
    let mut metadata = MetadataBuilder::new(false, false, seed);
    let mut retained = Vec::new();
    let pages = live.block_pages(memory)?;
    let mut write = |page: &arrow_array::RecordBatch| match coordinates {
        PageCoordinates::Position => write_file_page(&mut writer, &handle, memory, page),
        PageCoordinates::Ordinal(frozen) => {
            let canonical = ordinal_page(page, frozen, memory)?;
            write_file_page(&mut writer, &handle, memory, canonical.batch())
        }
    };
    let (_, covered) = write_node(
        live.trie().root(),
        &pages,
        memory,
        &mut write,
        &mut metadata,
        &mut retained,
        &cancellation,
    )
    .await?;
    let covered = covered.ok_or_else(|| invalid("A nonempty live table produced no summary"))?;
    let mut file = writer
        .ok_or_else(|| invalid("A nonempty live table produced no pages"))?
        .finish()?;
    let directory = PageDirectory::capture(&mut file, memory)?;
    rtdb_storage::sync_file(&file, store.apple_sync()).map_err(io_error)?;
    drop(file);
    let data_name = names.next();
    let data = store
        .put_unit_file(&UnitName::new(ObjectKey::new(data_name.to_string())?)?, ObjectForm::ArrowIpc, temporary.path())
        .await?;

    let _serialization = memory.reserve(metadata_serialization_bound(&metadata, &directory)?)?;
    let iids = metadata.iid_prefixes();
    let custody = metadata.custody();
    let (metadata_file, mut summary) = metadata.finish()?;
    let (bytes, run_index) = metadata_file.write_run_index(&directory, Vec::new())?;
    let metadata_name = names.next();
    let metadata = store
        .put_unit(
            &UnitName::new(ObjectKey::new(metadata_name.to_string())?)?,
            ObjectForm::Opaque,
            Bytes::from(bytes),
        )
        .await?;

    let (first_valid_from, last_valid_from) = covered.valid_from_range();
    let (first_valid_to, last_valid_to) = covered.valid_to_range();
    let (first_system_from, last_system_from) = covered.system_from_range();
    summary.temporal_metadata = Some(rtdb_format::catalog_time::coarsened(TemporalMetadata {
        min_valid_from: Some(first_valid_from.0),
        max_valid_from: Some(last_valid_from.0),
        min_valid_to: Some(first_valid_to.0),
        max_valid_to: Some(last_valid_to.0),
        min_system_from: Some(first_system_from.0),
        max_system_from: Some(last_system_from.0),
    }));
    Ok(publication::File {
        data: Some(physical(data_name, data)),
        metadata: Some(physical(metadata_name, metadata)),
        trie_key: Some(trie.to_string()),
        summary: Some(
            publication::Summary {
                metadata: Some(summary),
                may_hold_erase: Some(covered.may_hold_erase()),
                positions: covered.position_range().map(|(first, last)| {
                    publication::PositionRange {
                        first: Some(first.0),
                        last: Some(last.0),
                    }
                }),
                ..Default::default()
            }
            .with_iid_prefixes(iids)
            .with_custody(&custody),
        ),
        run_index: Some(run_index.into()),
        ..Default::default()
    })
}

/// Names under a producer database id drawn for this cut alone, so no two cuts, nor a retried cut, reuse a name.
struct FreshNames {
    database_id: uuid::Uuid,
    sequence: u64,
}

impl FreshNames {
    fn new() -> Self {
        Self {
            database_id: uuid::Uuid::new_v4(),
            sequence: 0,
        }
    }

    fn next(&mut self) -> PhysicalObjectName {
        let name = PhysicalObjectName {
            database_id: self.database_id,
            sequence: self.sequence,
        };
        self.sequence += 1;
        name
    }
}

fn physical(name: PhysicalObjectName, stored: StoredUnit) -> publication::PhysicalObject {
    publication::PhysicalObject {
        sealed: stored.sealed_under(),
        name: Some(
            ObjectName {
                database_id: legacy_database_id(name.database_id),
                seq: name.sequence,
            }
            .into(),
        ),
        sha256: Some(stored.sha256.to_vec()),
        length: Some(stored.length),
        version: None,
    }
}

/// The store key a published name resolves to, which is where its producer wrote it.
pub fn object_key(name: ObjectName) -> Result<ObjectKey> {
    Ok(ObjectKey::new(published_object_key(name)?)?)
}

fn write_node<'a>(
    node: &'a TrieNode,
    pages: &'a BlockPages<'a>,
    memory: &'a Arc<MemoryBudget>,
    write: &'a mut (impl FnMut(&arrow_array::RecordBatch) -> Result<()> + Send),
    metadata: &'a mut MetadataBuilder,
    retained: &'a mut Vec<Arc<MemoryReservation>>,
    cancellation: &'a CancellationToken,
) -> BoxFuture<'a, Result<(usize, Option<Summary>)>> {
    Box::pin(async move {
        check_cancelled(cancellation)?;
        match node {
            TrieNode::Branch { children, .. } => {
                let mut offsets = [None; 4];
                let mut covered = None;
                for (offset, child) in offsets.iter_mut().zip(children) {
                    if let Some(child) = child {
                        let (index, summary) = write_node(
                            child,
                            pages,
                            memory,
                            write,
                            metadata,
                            retained,
                            cancellation,
                        )
                        .await?;
                        *offset = Some(index);
                        covered = summarize_derived(covered.into_iter().chain(summary));
                    }
                }
                Ok((metadata.write_iid_branch(offsets)?, covered))
            }
            TrieNode::Leaf(leaf) => {
                let rows = leaf.sorted_rows(pages.live_table())?;
                let batch = pages.copy(&rows)?;
                write(batch.batch())?;
                let (index, charge, summary) =
                    metadata.write_leaf_with_summary_reserved(batch.batch(), memory)?;
                retained.push(charge);
                tokio::task::yield_now().await;
                Ok((index, summary))
            }
        }
    })
}

fn ordinal_page(
    page: &arrow_array::RecordBatch,
    frozen: &FrozenLive,
    memory: &Arc<MemoryBudget>,
) -> Result<OwnedBatch> {
    let columns = page
        .num_columns()
        .checked_mul(256)
        .ok_or_else(|| invalid("Flush page schema exceeds addressable memory"))?;
    let bytes = page
        .num_rows()
        .checked_mul(size_of::<u64>())
        .and_then(|bytes| bytes.checked_add(columns))
        .and_then(|bytes| bytes.checked_add(4096))
        .ok_or_else(|| invalid("Flush page coordinates exceed addressable memory"))?;
    let scratch = memory.reserve(bytes)?;
    let events = EventBatch::new(page.clone())?;
    let mut ordinals = Vec::with_capacity(page.num_rows());
    let mut previous = None;
    for row in 0..page.num_rows() {
        let event = events.header(row)?;
        let position = event
            .position
            .ok_or_else(|| invalid("Flush event has no assigned position"))?;
        let batch = u64::try_from(position.transaction.0)
            .ok()
            .and_then(|at| frozen.batches().get(&at))
            .filter(|batch| batch.t == event.system_from)
            .ok_or_else(|| invalid("Flush event time differs from its frozen batch"))?;
        let at = Coord {
            t: batch.t,
            ord: position.ordinal,
        };
        let key = PieceKey::new(event.iid, at, event.valid_time.lower());
        if previous.is_some_and(|previous| previous >= key) {
            return Err(invalid(
                "Canonical flush page is outside its strict piece order",
            ));
        }
        previous = Some(key);
        ordinals.push(at.ord);
    }
    let commit_position = commit_position_field();
    let projection: Vec<_> = page
        .schema_ref()
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| {
            field.name() != EVENT_POSITION_FIELD && field.name() != commit_position.name()
        })
        .map(|(index, _)| index)
        .collect();
    let projected = page
        .project(&projection)
        .map_err(|error| invalid(error.to_string()))?;
    let projected = OwnedBatch::with_funded_columns(projected, scratch);
    append_event_ordinals(&projected, &ordinals, memory)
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
    Anomaly::fault("rtdb.replication/invalid-flush", message)
}
fn io_error(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.replication/flush-io", error.to_string())
}
fn cancelled() -> Anomaly {
    Anomaly::new(rtdb_types::AnomalyCategory::Interrupted, "xtdb/ingestion-interrupted", "Replication operation was cancelled")
}
fn check_cancelled(cancellation: &CancellationToken) -> Result<()> {
    if cancellation.is_cancelled() {
        Err(cancelled())
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rtdb_storage::ObjectRead;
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
            catalog::{CatalogEvent, pages::read::PageCache},
        };
        use rtdb_storage::MemoryStore;
        use rtdb_types::{Timestamp, TransactionKey, kernel::DatabaseId};

        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let catalog = BoundedCatalog::empty(
            DatabaseId([3; 32]),
            TableCatalog::default().with_system_tables().unwrap(),
            &store,
            rtdb_types::ObjectNameKey::for_tests(),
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

        let stores = |_: &TableRef| Arc::clone(&store);
        let error = flush_cut(&frozen, Pos(2), &catalog, &stores, &memory, rtdb_types::StatsSeed::for_tests())
            .await
            .unwrap_err();
        assert_eq!(error.code, "rtdb.replication/invalid-flush");
        let records = flush_cut(&frozen, Pos(3), &catalog, &stores, &memory, rtdb_types::StatsSeed::for_tests())
            .await
            .unwrap();
        assert_eq!(records.len(), 1);
        let record = records.into_iter().next().unwrap();
        assert_eq!(catalog.published_table(&record).unwrap(), &batches_table());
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
        let summary = record.wire().outputs[0].summary.as_ref().unwrap();
        assert_eq!(
            summary.positions,
            Some(publication::PositionRange {
                first: Some(1),
                last: Some(3),
            })
        );
        assert_eq!(
            summary.iid_prefixes().unwrap(),
            Some(rtdb_format::IidPrefixRange::covering(
                batch_iid(1),
                batch_iid(3)
            ))
        );
        assert_eq!(summary.may_hold_erase, Some(false));
        assert_eq!(summary.custody().unwrap(), rtdb_format::CustodyIndex::none(), "a file of no protected row lists no custody group");
        let applied = catalog
            .step(Pos(4), &CatalogEvent::Publish(record))
            .unwrap();
        assert!(
            flush_cut(&frozen, Pos(3), &applied, &stores, &memory, rtdb_types::StatsSeed::for_tests())
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn recovery_flush_orders_batch_times_before_user_files() {
        use rtdb_index::{HeadState, TransactionBuffer, catalog::pages::read::PageCache, fold_meta::FoldMeta};
        use rtdb_storage::MemoryStore;
        use rtdb_types::{TableRef, Timestamp, TransactionKey, kernel::DatabaseId};

        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let memory = MemoryBudget::new(1 << 24);
        let head = HeadState::empty(
            DatabaseId([3; 32]),
            FoldMeta::new([2; 16]),
            &store,
            PageCache::new(Arc::clone(&memory)),
            TrieConfig::default(),
            rtdb_types::LineageKeys::for_tests(),
        );
        let key = TransactionKey {
            tx_id: TxId(1),
            system_time: Timestamp(10),
        };
        let table = TableRef::new("a", "documents");
        assert!(table < batches_table());
        let mut tx =
            TransactionBuffer::new(head.snapshot.clone(), key, Arc::clone(&memory)).unwrap();
        tx.put(
            table.clone(),
            StructFields::from([("_id".into(), Value::I64(1))]),
            Interval::ALL,
        )
        .unwrap();
        let staged = tx.stage().unwrap();
        let live = head.live().apply(&staged).unwrap();
        let frozen = live.freeze(key).unwrap();
        let tables = staged.register_tables(head.snapshot.table_catalog()).unwrap();
        let catalog = head.catalog.with_allocations_of(&tables).unwrap();
        let stores = |_: &TableRef| Arc::clone(&store);
        let records = flush_cut(
            &frozen,
            Pos(1),
            &catalog,
            &stores,
            &memory,
            head.snapshot.stats_seed(),
        )
        .await
        .unwrap();
        let names = records
            .iter()
            .map(|record| catalog.published_table(record).unwrap().clone())
            .collect::<Vec<_>>();
        assert_eq!(names, [batches_table(), table]);
        let summary = records[1].wire().outputs[0].summary.as_ref().unwrap();
        assert_eq!(
            summary.positions,
            Some(publication::PositionRange {
                first: Some(1),
                last: Some(1),
            })
        );
    }

    #[tokio::test]
    async fn recovery_flush_writes_assigned_ordinals_and_preserves_replica_position_bounds() {
        use rtdb_format::{data::EventCoordinates, ipc::ArrowFile};
        use rtdb_index::{HeadState, TransactionBuffer, catalog::pages::read::PageCache, fold_meta::FoldMeta};
        use rtdb_storage::MemoryStore;
        use rtdb_types::{Timestamp, TransactionKey, kernel::DatabaseId};

        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let memory = MemoryBudget::new(1 << 24);
        let head = HeadState::empty(
            DatabaseId([3; 32]),
            FoldMeta::new([2; 16]),
            &store,
            PageCache::new(Arc::clone(&memory)),
            TrieConfig::default(),
            rtdb_types::LineageKeys::for_tests(),
        );
        let key = TransactionKey {
            tx_id: TxId(3),
            system_time: Timestamp(10),
        };
        let table = TableRef::new("public", "docs");
        let mut tx =
            TransactionBuffer::new(head.snapshot.clone(), key, Arc::clone(&memory)).unwrap();
        for id in [1, 2] {
            tx.put(
                table.clone(),
                StructFields::from([("_id".into(), Value::I64(id))]),
                Interval::ALL,
            )
            .unwrap();
        }
        let staged = tx.stage().unwrap();
        let frozen = head.live().apply(&staged).unwrap().freeze(key).unwrap();
        let tables = staged
            .register_tables(head.snapshot.table_catalog())
            .unwrap();
        let catalog = head.catalog.with_allocations_of(&tables).unwrap();
        let stores = |_: &TableRef| Arc::clone(&store);
        let publications = flush_cut_with_event_ordinals(
            &frozen,
            Pos(3),
            &catalog,
            &stores,
            &memory,
            head.snapshot.stats_seed(),
        )
        .await
        .unwrap();
        assert_eq!(publications.len(), 2);
        for publication in &publications {
            let descriptor = &publication.wire().outputs[0];
            let reference = ObjectRef::try_from(descriptor).unwrap();
            let bytes = store
                .read_object(&object_key(reference.name).unwrap(), ObjectRead::Expecting(&reference.digest))
                .await
                .unwrap();
            let mut file = ArrowFile::open(bytes.to_vec().into(), None).unwrap();
            let mut actual = Vec::new();
            for page in 0..file.page_count() {
                let batch = file.read_page(page).unwrap();
                let coordinates = EventCoordinates::new(&batch).unwrap();
                actual.extend((0..batch.num_rows()).map(|row| coordinates.at(row).unwrap()));
            }
            actual.sort_unstable();
            let first = Coord {
                t: key.system_time,
                ord: 0,
            };
            if catalog.published_table(publication).unwrap() == &table {
                assert_eq!(actual, [first, Coord { ord: 1, ..first }]);
            } else {
                assert_eq!(actual, [first]);
            }
            assert_eq!(
                descriptor.summary.as_ref().unwrap().positions,
                Some(publication::PositionRange {
                    first: Some(3),
                    last: Some(3),
                })
            );
        }
    }

    #[tokio::test]
    async fn recovery_flush_refuses_to_convert_two_transactions_with_the_same_time() {
        use rtdb_index::{LiveIndex, StagedWrite, TableCatalog, catalog::pages::read::PageCache};
        use rtdb_storage::MemoryStore;
        use rtdb_types::{Timestamp, TransactionKey, kernel::DatabaseId};

        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let memory = MemoryBudget::new(1 << 22);
        let catalog = BoundedCatalog::empty(
            DatabaseId([3; 32]),
            TableCatalog::default().with_system_tables().unwrap(),
            &store,
            rtdb_types::ObjectNameKey::for_tests(),
            PageCache::new(Arc::clone(&memory)),
        );
        let first = TransactionKey {
            tx_id: TxId(1),
            system_time: Timestamp(10),
        };
        let last = TransactionKey {
            tx_id: TxId(2),
            ..first
        };
        let live = LiveIndex::new(None, TrieConfig::default())
            .apply(&StagedWrite::new(first, None, BTreeMap::new()).unwrap())
            .unwrap()
            .apply(&StagedWrite::new(last, Some(first), BTreeMap::new()).unwrap())
            .unwrap();
        let frozen = live.freeze(last).unwrap();
        let unused = |_: &TableRef| -> Arc<dyn ObjectStore> {
            panic!("a tied cut must be refused before writing files")
        };
        let error = flush_cut_with_event_ordinals(
            &frozen,
            Pos(2),
            &catalog,
            &unused,
            &memory,
            StatsSeed::for_tests(),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "rtdb.replication/invalid-flush");
    }

    #[test]
    fn a_fresh_name_resolves_to_the_key_it_was_written_under() {
        let mut names = FreshNames::new();
        let first = names.next();
        let second = names.next();
        assert_ne!(first, second);
        let kernel = ObjectName {
            database_id: legacy_database_id(first.database_id),
            seq: first.sequence,
        };
        assert_eq!(object_key(kernel).unwrap().as_str(), first.to_string());
    }
}
