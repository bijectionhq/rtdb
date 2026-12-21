
use rtdb_unit_store::{allocation::{FileNames, ObjectAllocator}, unit_store::UnitStore};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::{StreamExt, future::BoxFuture, stream::FuturesOrdered};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::{ipc::ArrowFileWriter, metadata::MetadataBuilder, page_directory::PageDirectory};
use rtdb_format::trie::proto::TemporalMetadata;
use rtdb_catalog::{PublishRecord, SegmentUnits, proto::publication};
use rtdb_format::table_keys::TrieKey;
use rtdb_value::object::{PhysicalObjectName, published_object_key};
use rtdb_layout::FIXED;
use rtdb_format::ipc::pages::ARROW_FILE;
use rtdb_fold_persisted::catalog::BoundedCatalog;
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_fold_persisted::live::{BlockPages, FrozenLive, LiveTable, TableWrite};
use rtdb_index::section::SectionKey;
use rtdb_index::section::Section;
use rtdb_fold_persisted::live::IndexBatch;
use rtdb_blob::key::ObjectKey;
use rtdb_unit_store::unit_name::UnitName;
use rtdb_fold_core::temporal::time_map::{BATCH_LABELS, BATCH_POS, BATCH_T, batch_iid, batches_columns, batches_table};
use rtdb_fold_core::temporal::table_class::{TableClass, table_class};
use rtdb_format::trie::{Summary, TrieConfig, TrieNode, summarize_derived};
use {
    rtdb_value::{error::{Anomaly, Result}, time::{EventPosition, Interval}, id::{StatsSeed, TableRef}, ordered::StructFields, logical::TimeUnit, coord::Version, position::TxId, value::Value},
    rtdb_value::object::{ObjectName, ObjectRef}, rtdb_catalog::publish::Publication,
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
        live_bytes >= self.bytes
            || oldest.is_some_and(|age| age >= self.max_age)
            || (live_bytes > 0 && rtdb_effects::buggify!("writer.flush.tiny_threshold", 80_000))
    }
}

/// Where each `Publish` of a flush cut writes its objects. Every publication has its own keyring, so a sealing
/// implementation hands out a store sealing under a fresh one per call, and keeps it to record the publication's object
/// names before its `Publish` is appended.
pub trait PublicationStores: Send + Sync {
    /// The store the publication of `table`'s file writes through. Called once per table the cut publishes.
    fn publication(&self, table: &TableRef) -> Arc<UnitStore>;
}

impl<F: Fn(&TableRef) -> Arc<UnitStore> + Send + Sync> PublicationStores for F {
    fn publication(&self, table: &TableRef) -> Arc<UnitStore> {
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
    through: Version,
    catalog: &BoundedCatalog,
    stores: &dyn PublicationStores,
    memory: &Arc<MemoryBudget>,
    seed: StatsSeed,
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
    // Only the cutting stream writes its stream-local rows, from its own batches below; a frozen table never holds them.
    if tables.keys().any(|&table| table_class(table) == TableClass::StreamLocal) {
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
    // Keep at most two files in preparation. Ordered collection preserves the batch-time
    // prefix and catalog order even when a later object store finishes first.
    let mut producers = BTreeSet::new();
    let mut pending = FuturesOrdered::new();
    let mut publications = Vec::new();
    for (table, live) in tables {
        let flushed = catalog.flushed(table).unwrap_or_default();
        if flushed == through { continue; }
        let table_oid = catalog.table_catalog().require_entry(table)?.oid;
        let store = stores.publication(table);
        let names = store.object_allocator()?;
        if !producers.insert(names.database_id()) {
            return Err(invalid("Two flush outputs received the same producer namespace"));
        }
        let reserved = names.reserve_file()?;
        // Reserve the next file before polling the first, even on the serial fault path.
        if !pending.is_empty() && rtdb_effects::buggify!("writer.flush.serial_table_upload", 250_000) {
            publications.push(pending.next().await.expect("pending table")?);
        }
        pending.push_back(async move {
            let mut file = write_l0(live, Vec::new(), through, &store, memory, seed, reserved).await?;
            // The table's index sections, frozen with its rows, are written beside its file and sealed with it (wave 46 I1).
            let sections: Vec<_> = frozen.sections(table).map(|(key, head)| (key.clone(), head.section())).collect();
            file.sections = write_sections(sections, &store, &names).await?;
            let publication = Publication {
                table_oid,
                // Planned at the catalog position of the cut's own record, which at one stream is the version `through`.
                base: rtdb_value::coord::Lsn(through.0),
                inputs: Vec::new(),
                tail: Some((flushed, through)),
                outputs: vec![ObjectRef::try_from(&file)?],
                drop_markers_below: None,
                absorbs_erase: None,
                horizon: None,
            };
            PublishRecord::new(&publication, vec![file])
        });
        if pending.len() == 2 {
            publications.push(pending.next().await.expect("pending table")?);
        }
    }
    while let Some(record) = pending.next().await {
        publications.push(record?);
    }
    Ok(publications)
}

/// The stream-local `rtdb$batches` rows of this stream's own frozen batches, keyed by each batch's version.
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
                admission: None,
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

/// `part` is the trie partition every row of `live` falls in: empty but for a shard flushing placed rows.
pub(crate) async fn write_l0(
    live: &LiveTable,
    part: Vec<u8>,
    through: Version,
    store: &Arc<UnitStore>,
    memory: &Arc<MemoryBudget>,
    seed: StatsSeed,
    reserved: FileNames,
) -> Result<publication::File> {
    let cancellation = CancellationToken::new();
    let trie = TrieKey::l0_in(part, through)?;
    let temporary = tempfile::NamedTempFile::new().map_err(io_error)?;
    let handle = temporary.reopen().map_err(io_error)?;
    let mut writer = None;
    let mut metadata = MetadataBuilder::new(false, false, seed);
    let mut units = SegmentUnits::for_table(live.table());
    let is_receipts = *live.table() == rtdb_fold_core::temporal::time_map::receipts_table();
    let mut earliest_retry_horizon: Option<rtdb_value::timestamp::Timestamp> = None;
    let mut retained = Vec::new();
    let pages = live.block_pages(memory)?;
    let mut write = |page: &arrow_array::RecordBatch| {
        units.observe_page(page, memory)?;
        if is_receipts {
            observe_receipt_horizons(page, &mut earliest_retry_horizon)?;
        }
        write_file_page(&mut writer, &handle, memory, page)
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
    #[cfg(target_vendor = "apple")]
    if std::env::var("RTDB_APPLE_SYNC").ok().is_some_and(|v| v.trim().eq_ignore_ascii_case("fsync")) {
        use std::os::fd::AsRawFd;
        unsafe extern "C" {
            fn fsync(fd: std::ffi::c_int) -> std::ffi::c_int;
        }
        if unsafe { fsync(file.as_raw_fd()) } != 0 {
            return Err(io_error(std::io::Error::last_os_error()));
        }
    } else {
        file.sync_all().map_err(io_error)?;
    }
    #[cfg(not(target_vendor = "apple"))]
    file.sync_all().map_err(io_error)?;
    drop(file);
    let data = put_output(store, reserved.data, Output::Arrow(temporary.path())).await?;

    let _serialization = memory.reserve(metadata_serialization_bound(&metadata, &directory)?)?;
    let iids = metadata.iid_prefixes();
    let (metadata_file, mut summary) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS)?;
    let (bytes, run_index) = metadata_file.write_run_index(&directory, Vec::new())?;
    let metadata = put_output(store, reserved.metadata, Output::Fixed(Bytes::from(bytes))).await?;

    let (first_valid_from, last_valid_from) = covered.valid_from_range();
    let (first_valid_to, last_valid_to) = covered.valid_to_range();
    let (first_system_from, last_system_from) = covered.system_from_range();
    summary.record_format(rtdb_format::DataFormat::ArrowIpc);
    summary.temporal_metadata = Some(rtdb_format::catalog_time::coarsened(TemporalMetadata {
        min_valid_from: Some(first_valid_from.0),
        max_valid_from: Some(last_valid_from.0),
        min_valid_to: Some(first_valid_to.0),
        max_valid_to: Some(last_valid_to.0),
        min_system_from: Some(first_system_from.0),
        max_system_from: Some(last_system_from.0),
    }, rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS));
    let evidence = units.finish()?;
    let unit_set = rtdb_catalog::put_unit_set(store, reserved.unit_set, &evidence.set).await?;
    Ok(publication::File {
        data: Some(data),
        metadata: Some(metadata),
        unit_count: unit_set.as_ref().map(|_| evidence.set.len() as u64),
        unit_set,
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
                earliest_retry_horizon: earliest_retry_horizon.map(|time| time.0),
                ..Default::default()
            }
            .with_iid_prefixes(iids),
        ),
        run_index: Some(run_index.into()),
        unit_filter: Some(evidence.filter),
        ..Default::default()
    })
}

fn observe_receipt_horizons(
    page: &arrow_array::RecordBatch,
    earliest: &mut Option<rtdb_value::timestamp::Timestamp>,
) -> Result<()> {
    use rtdb_fold_core::temporal::time_map::RECEIPT_KEY;
    use rtdb_format::{batch::EventBatch, event::EncodedEvent as _};
    use rtdb_value::{logical::{LogicalType, ScalarType}, time::EventOp};

    let events = EventBatch::new(page.clone())?;
    let binary = LogicalType::Scalar(ScalarType::Binary);
    for row in 0..events.len() {
        let horizon = if let Some(horizon) = events.retry_horizon(row) {
            Some(horizon)
        } else if events.header(row)?.op == EventOp::Put {
            let event = events.borrow_event(row)?;
            match event.put_cell(RECEIPT_KEY, &binary)?.as_ref() {
                Value::Binary(key) => rtdb_value::retry_identity::RetryIdentity::horizon_of_ledger_bytes(key)?,
                _ => None,
            }
        } else {
            None
        };
        if let Some(horizon) = horizon {
            *earliest = Some(earliest.map_or(horizon, |min| min.min(horizon)));
        }
    }
    Ok(())
}

/// Writes each index section beside the file it is published with (wave 46 I1, `dev/architecture/index.md`): one opaque
/// object each, named under the cut's fresh names and recorded in the file's descriptor under its projection identity
/// and table generation. A section with no entry is written too: the file then provably holds none of the index's.
pub(crate) async fn write_sections(
    sections: Vec<(SectionKey, Section)>, store: &Arc<UnitStore>, names: &ObjectAllocator,
) -> Result<Vec<publication::IndexSection>> {
    let mut written = Vec::new();
    for (key, section) in sections {
        let object = put_output(store, names.allocate()?, Output::Fixed(Bytes::from(section.encode()))).await?;
        written.push(publication::IndexSection {
            identity: Some(key.identity.to_vec()), generation: Some(key.generation), object: Some(object),
        });
    }
    Ok(written)
}

enum Output<'a> {
    Arrow(&'a std::path::Path),
    Fixed(Bytes),
}

/// Bind the descriptor at the upload boundary so the caller cannot pair a
/// reservation with a receipt from another file or index section.
async fn put_output(store: &UnitStore, name: PhysicalObjectName, body: Output<'_>) -> Result<publication::PhysicalObject> {
    let unit = UnitName::new(ObjectKey::new(name.to_string())?)?;
    let stored = match body {
        Output::Arrow(path) => store.put_unit_file(&unit, &ARROW_FILE, path).await?,
        Output::Fixed(bytes) => store.put_unit(&unit, &FIXED, bytes).await?,
    };
    let sealed = stored.sealed.ok_or_else(|| invalid("A flush output has no publication seal"))?;
    Ok(publication::PhysicalObject {
        sealed: rtdb_catalog::sealed_under(Some((sealed.seal, sealed.pages))),
        name: Some(name.history_name().into()),
        sha256: Some(stored.sha256.to_vec()),
        length: Some(stored.length),
        version: None,
    })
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
                write(batch.as_record_batch())?;
                let (index, charge, summary) =
                    metadata.write_leaf_with_summary_reserved(batch.as_record_batch(), memory)?;
                retained.push(charge);
                tokio::task::yield_now().await;
                Ok((index, summary))
            }
        }
    })
}

fn write_file_page(
    writer: &mut Option<ArrowFileWriter<std::fs::File>>,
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
    Anomaly::from_code(rtdb_fold_persisted::errors::INVALID_FLUSH, message)
}
fn io_error(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::FLUSH_IO, error.to_string())
}
fn cancelled() -> Anomaly {
    Anomaly::from_code(crate::errors::INGESTION_INTERRUPTED, "Replication operation was cancelled")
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
    use rtdb_store::ObjectRead;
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
        use rtdb_catalog::CatalogEvent;
        use rtdb_fold_persisted::sections::{CatalogPublish, FlushCut, RootCovered, RootPublish};
        use rtdb_value::{coord::Lsn, schema::Schema};
        use rtdb_fold_persisted::catalog::PageCache;
        use rtdb_fold_persisted::live::{LiveIndex, StagedWrite};
        use rtdb_catalog::TableCatalog;
        use {rtdb_value::{timestamp::Timestamp, position::TransactionKey}, rtdb_value::coord::SpaceId};

        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let catalog = BoundedCatalog::empty(
            SpaceId([3; 32]),
            TableCatalog::default().with_system_tables().unwrap(),
            store.clone(),
            rtdb_keys::memory::object_name_key(),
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
        let error = flush_cut(&frozen, Version(2), &catalog, &stores, &memory, rtdb_keys::memory::stats_seed())
            .await
            .unwrap_err();
        assert_eq!(error.code.name, "rtdb.replication/invalid-flush");
        let records = flush_cut(&frozen, Version(3), &catalog, &stores, &memory, rtdb_keys::memory::stats_seed())
            .await
            .unwrap();
        assert_eq!(records.len(), 1);
        let record = records.into_iter().next().unwrap();
        assert_eq!(catalog.published_table(&record).unwrap(), &batches_table());
        assert_eq!(record.publication().tail, Some((Version(0), Version(3))));
        assert_eq!(
            record.wire().outputs[0].trie_key.as_deref(),
            Some(TrieKey::l0(Version(3)).unwrap().to_string().as_str()),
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
        assert_eq!(summary.metadata.as_ref().unwrap().data_format, Some(rtdb_format::trie::proto::trie_metadata::Encoding::ArrowIpc as i32));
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
        assert_eq!(
            [FlushCut::NAME, CatalogPublish::NAME, RootPublish::NAME, RootCovered::NAME],
            ["rtdb.fold.FlushCut", "rtdb.fold.CatalogPublish", "rtdb.fold.RootPublish", "rtdb.fold.RootCovered"],
        );
        let section = CatalogPublish(record);
        let reopened = CatalogPublish::try_decode(&section.encode().unwrap()).unwrap();
        assert_eq!(reopened, section);
        let file = &reopened.0.wire().outputs[0];
        let body = file.descriptor_body();
        let data = ObjectRef::try_from(file).unwrap();
        let metadata = file.metadata.as_ref().unwrap();
        let metadata = ObjectRef {
            name: metadata.name.clone().unwrap().try_into().unwrap(),
            digest: metadata.sha256.as_deref().unwrap().try_into().unwrap(),
        };
        let applied = catalog
            .step(Version(4), &CatalogEvent::Publish(reopened.0))
            .unwrap();
        let sealed = applied.with_sealed_sketches(&store).await.unwrap();
        let delta = sealed.write_delta(&catalog, Lsn(3)).unwrap();
        let root = delta.root().unwrap();
        assert_eq!(root.name.seq, 0xc000_0000_0000_0003);
        assert_eq!(root.digest, sealed.top_digest(Lsn(3)).unwrap());
        let graph = delta.life_edges().unwrap();
        let (leaf, edges) = graph.iter().find(|(_, edges)| edges.contains(&data)).unwrap();
        assert!(edges.contains(&metadata));
        let (_, bytes) = delta.pages.iter().find(|(name, _)| name == leaf).unwrap();
        assert_eq!(&bytes[..8], &1u64.to_le_bytes());
        assert_eq!(&bytes[8..16], &(body.len() as u64).to_le_bytes());
        assert_eq!(&bytes[16..16 + body.len()], body.as_slice());
        let life = &bytes[16 + body.len()..];
        assert_eq!(&life[..8], &1u64.to_le_bytes());
        assert_eq!(&life[8..40], &data.name.space.bytes());
        assert_eq!(&life[40..48], &data.name.seq.to_le_bytes());
        assert_eq!(&life[48..56], &4u64.to_le_bytes());
        assert_eq!(life[56], 0);
        assert_eq!(&life[57..65], &1u64.to_le_bytes());
        assert_eq!(&life[65..], &[3; 64]);
        assert!(
            flush_cut(&frozen, Version(3), &applied, &stores, &memory, rtdb_keys::memory::stats_seed())
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn recovery_flush_orders_batch_times_before_user_files() {
        use rtdb_fold_persisted::HeadState;
        use rtdb_fold_persisted::live::TransactionBuffer;
        use rtdb_fold_persisted::catalog::PageCache;
        use rtdb_fold_persisted::history::DbHead;
        use {rtdb_value::{id::TableRef, timestamp::Timestamp, position::TransactionKey}, rtdb_value::coord::SpaceId};

        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let memory = MemoryBudget::new(1 << 24);
        let head = HeadState::empty(
            SpaceId([3; 32]),
            DbHead::genesis([2; 16]),
            &store,
            PageCache::new(Arc::clone(&memory)),
            TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        );
        let key = TransactionKey {
            tx_id: TxId(1),
            system_time: Timestamp(10),
        };
        let table = TableRef::new("a", "documents");
        assert!(table < batches_table());
        let mut tx =
            TransactionBuffer::new(head.snapshot().clone(), key, Arc::clone(&memory)).unwrap();
        tx.put(
            table.clone(),
            StructFields::from([("_id".into(), Value::I64(1))]),
            Interval::ALL,
        )
        .unwrap();
        let other = TableRef::new("z", "later");
        tx.put(
            other.clone(),
            StructFields::from([("_id".into(), Value::I64(2))]),
            Interval::ALL,
        ).unwrap();
        let staged = tx.stage().unwrap();
        let live = head.live().apply(&staged).unwrap();
        let frozen = live.freeze(key).unwrap();
        let tables = staged.register_tables(head.snapshot().table_catalog()).unwrap();
        let catalog = head.catalog().with_allocations_of(&tables).unwrap();
        let stores = |_: &TableRef| Arc::clone(&store);
        let records = flush_cut(
            &frozen,
            Version(1),
            &catalog,
            &stores,
            &memory,
            head.snapshot().stats_seed(),
        )
        .await
        .unwrap();
        let names = records
            .iter()
            .map(|record| catalog.published_table(record).unwrap().clone())
            .collect::<Vec<_>>();
        assert_eq!(names, [batches_table(), table, other]);
        let mut producers = BTreeSet::new();
        for record in &records {
            let file = &record.wire().outputs[0];
            let data = ObjectRef::try_from(file).unwrap().name;
            let metadata: ObjectName = file.metadata.as_ref().unwrap().name.clone().unwrap().try_into().unwrap();
            for object in file.objects() {
                let name: ObjectName = object.name.clone().unwrap().try_into().unwrap();
                let unit = UnitName::new(object_key(name).unwrap()).unwrap();
                let (opened, digest) = store.read_for_recovery(&unit).await.unwrap();
                assert_eq!(object.sha256.as_deref(), Some(digest.as_slice()));
                assert_eq!(object.length, Some(opened.len() as u64));
                assert!(object.sealed.as_ref().and_then(publication::SealedUnder::seal).is_some());
            }
            assert_eq!(data.seq, 0);
            assert_eq!(metadata.seq, 1);
            assert_eq!(data.space, metadata.space);
            assert!(producers.insert(PhysicalObjectName::from_history_name(data).unwrap().database_id));
        }
        let summary = records[1].wire().outputs[0].summary.as_ref().unwrap();
        assert_eq!(
            summary.positions,
            Some(publication::PositionRange {
                first: Some(1),
                last: Some(1),
            })
        );
    }


    #[test]
    fn a_fresh_name_resolves_to_the_key_it_was_written_under() {
        let names = rtdb_unit_store::memory::writer().object_allocator().unwrap();
        let first = names.allocate().unwrap();
        let second = names.allocate().unwrap();
        assert_ne!(first, second);
        let kernel = first.history_name();
        assert_eq!(object_key(kernel).unwrap().as_str(), first.to_string());
    }
}
