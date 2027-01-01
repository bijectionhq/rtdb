use rtdb_value::error::public;
use super::*;
use std::io::Cursor;
use std::fs::File;
use bytes::Bytes;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_catalog::{DroppedBelow, ForkCap, RetryFloor, io::{open_input, read_page}};
use rtdb_format::{EventFile, batch::copy_compaction_batch, ipc::ArrowFile, metadata::MetadataFile};
use rtdb_format_keys::{DataFormat, table_keys::TrieKey};
use {rtdb_value::error::Kind, rtdb_storage_encoding::{logical::{LogicalType, RunEndWidth, ScalarType}, ordered::StructFields}};
use super::input_io::{INPUT_WINDOW_BYTES, PrimaryReader, if_memory_available};
use rtdb_unit_store::input_io::create_file;
use rtdb_format::event::StoredOperation;
use rtdb_format::event::StoredEvent;
use rtdb_format::batch::build_event_batch;
use rtdb_storage_encoding::id::Iid;
use {rtdb_storage_encoding::{id::TableRef, value::Value}, rtdb_value::time::Interval};

fn input_name(sequence: u64) -> rtdb_storage_encoding::object::ObjectName {
    rtdb_storage_encoding::object::PhysicalObjectName { database_id: uuid::Uuid::from_u128(0x4000_8000_0000_0000_0001), sequence }.history_name()
}

fn input_key(sequence: u64) -> ObjectKey { input_key_of(uuid::Uuid::from_u128(0x4000_8000_0000_0000_0001), sequence) }

fn input_key_of(database_id: uuid::Uuid, sequence: u64) -> ObjectKey {
    ObjectKey::new(rtdb_storage_encoding::object::PhysicalObjectName { database_id, sequence }.to_string()).unwrap()
}

/// `rows` as one page, whose put schema holds the columns of every put among them.
fn stored_page(rows: &[StoredEvent], iid_encoding: Option<RunEndWidth>) -> Result<arrow_array::RecordBatch> {
    let puts: Vec<LogicalType> = rows.iter().filter_map(|row| match &row.operation {
        StoredOperation::Put(document) => Some(Value::Struct(document.clone()).logical_type()),
        _ => None,
    }).collect();
    let fields = if puts.is_empty() { None } else {
        let LogicalType::Struct(fields) = LogicalType::join_all(&puts) else { return Err(crate::invalid("The puts are no structs")) };
        Some(fields)
    };
    build_event_batch(rows, fields, iid_encoding)
}

fn spill_region(limit: u64) -> Arc<SpillRegion> {
    SpillRegion::in_directory(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), limit).unwrap()
}

#[test]
fn receipt_reclamation_refuses_a_substituted_horizon_before_redaction() -> Result<()> {
    use rtdb_fold_core::temporal::time_map::RECEIPT_KEY;
    use rtdb_fold_persisted::live::receipt_horizon;
    use rtdb_domain::retry_identity::{INVALID_RETRY_IDENTITY, RetryIdentity};

    let receipt = |n, key| StoredEvent {
        position: None, origin: None, commit_position: 0, entity_key: None,
        iid: Iid([n; 16]), system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([(RECEIPT_KEY.into(), Value::Binary(key))])),
    };
    let rows = [
        receipt(1, RetryIdentity::bounded(Timestamp(100), [1; 16])?.into_bytes()),
        receipt(2, RetryIdentity::perpetual([2; 16])?.into_bytes()),
        receipt(3, vec![1; 24]),
    ];
    let batch = EventBatch::new(stored_page(&rows, None)?)?;
    let mut events = batch.page_events()?;
    for event in &mut events {
        event.retry_horizon = Some(Timestamp(99));
        assert_eq!(receipt_horizon(event).unwrap_err().code, INVALID_RETRY_IDENTITY);
    }
    let bounded = &mut events[0];
    bounded.retry_horizon = None;
    bounded.retry_horizon = receipt_horizon(bounded)?;
    assert_eq!(bounded.retry_horizon, Some(Timestamp(100)));
    bounded.redact([1; 32], 0);
    assert_eq!(receipt_horizon(bounded)?, Some(Timestamp(100)));
    bounded.retry_horizon = Some(Timestamp(-1));
    assert_eq!(receipt_horizon(bounded).unwrap_err().code, INVALID_RETRY_IDENTITY);
    bounded.mask_as(EventOp::Delete);
    assert_eq!(receipt_horizon(bounded)?, None);
    bounded.mask_as(EventOp::Erase);
    assert_eq!(receipt_horizon(bounded)?, None);
    Ok(())
}

#[test]
fn layout_uses_recency_and_iid_runs_for_every_historical_partition() {
    let plain = OutputSchema { put: None, iid_encoding: None, recency: false, include_origins: false, include_units: false, include_retry_horizons: false, positions: EventPositionLayout::Unpositioned, redacted_leg: false };
    let partition = CivilDate::from_ymd(1970, 1, 5).unwrap();
    let historical = plain.clone().with_recency_layout(Some(partition)).schema().unwrap();
    let current = plain.with_recency_layout(None).schema().unwrap();
    assert!(historical.field_with_name("_recency").is_ok());
    assert!(matches!(historical.field_with_name("_iid").unwrap().data_type(), DataType::RunEndEncoded(_, _)));
    assert!(current.field_with_name("_recency").is_err());
    assert_eq!(current.field_with_name("_iid").unwrap().data_type(), &DataType::FixedSizeBinary(16));
}

#[test]
fn layout_preserves_stored_recency_and_fills_an_unknown_bound_from_the_source() {
    let source = CivilDate::from_ymd(1970, 1, 5).unwrap();
    let ceiling = Timestamp(4 * 86_400_000_000);
    assert_eq!(preserved_recency(false, Some(Timestamp(17)), Some(source), ceiling).unwrap(), Timestamp(17));
    assert_eq!(preserved_recency(false, None, Some(source), ceiling).unwrap(), ceiling);
    assert!(preserved_recency(false, Some(Timestamp(ceiling.0 + 1)), Some(source), ceiling).is_err());
    assert!(preserved_recency(true, Some(Timestamp(17)), Some(source), ceiling).is_err(), "a capped source's dates are not copied");
}

#[test]
fn layout_keeps_an_unrepresentable_historical_partition_current() {
    assert_eq!(historical_partition(Timestamp(Timestamp::MAX.0 - 1), RecencyPartition::Week).unwrap(), None);
    assert_eq!(historical_partition(Timestamp(1), RecencyPartition::Week).unwrap(),
        Some(CivilDate::from_ymd(1970, 1, 5).unwrap()));
}

/// The database whose files these tests rewrite.
const OWNER: rtdb_storage_encoding::coord::DatabaseId = rtdb_storage_encoding::coord::DatabaseId([1; 16]);

fn task_job(recency_mode: RecencyMode) -> Result<CompactionJob> {
    use rtdb_storage_encoding::coord::Version;

    Ok(CompactionJob {
        table: TableRef::new("public", "docs"), base: Version(4), inputs: Vec::new(), part: Vec::new(),
        output: TrieKey::compacted(1, None, Vec::new(), [&TrieKey::l0(Version(3))?])?, recency_mode,
        absorbs_erase: None, horizon: None, certifies_pruning: false, retry_floor: None, dropped_below: None, mask: None, purge: None,
    })
}

fn task_run(memory: Arc<MemoryBudget>, job: &CompactionJob) -> Result<(SegmentCompactor, MergeRun<'_>)> {
    let compactor = SegmentCompactor::new(
        OWNER, rtdb_unit_store::memory::writer(),
        Arc::new(rtdb_fold_persisted::PartitionState::empty(rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys())?),
        memory, MergeConfig::new(std::env::temp_dir()), rtdb_effects::system::monotonic(),
    )?;
    let positions = EventPositionLayout::Unpositioned;
    let schema = OutputSchema {
        put: None, iid_encoding: None, recency: false, include_origins: false, include_units: false,
        include_retry_horizons: false, positions, redacted_leg: false,
    };
    let initial = MergeOutput::pending(spill_region(u64::MAX), None, &[], schema);
    let executor = Arc::new(compactor.clone());
    Ok((compactor, MergeRun {
        job, read_job: Arc::new(ReadJob::of(job)), executor, positions, historical_ceiling: None, outputs: vec![initial], recording: None,
        last_by_date: BTreeMap::new(), tallies: vec![Tally::default()], marker: false, survivors: None,
    }))
}

#[test]
fn a_ranged_read_owns_the_row_rules_and_shares_the_captured_mask() -> Result<()> {
    use rtdb_storage_encoding::coord::Version;

    fn off_task<T: Send + Sync + 'static>(_: &T) {}
    let mut job = task_job(RecencyMode::Partition)?;
    let mask = Arc::new(rtdb_fold_core::erasure::LineageErasures::default());
    job.dropped_below = Some(DroppedBelow(Version(2)));
    job.retry_floor = Some(RetryFloor(Timestamp(17)));
    job.mask = Some(Arc::clone(&mask));
    let settings = ReadJob::of(&job);
    drop(job);
    off_task(&settings);
    assert_eq!(settings.table, TableRef::new("public", "docs"));
    assert_eq!(settings.dropped_below, Some(DroppedBelow(Version(2))));
    assert_eq!(settings.retry_floor, Some(RetryFloor(Timestamp(17))));
    assert!(Arc::ptr_eq(settings.mask.as_ref().unwrap(), &mask));
    Ok(())
}

#[test]
fn task_paths_fund_only_the_selected_physical_rows_of_spanning_pages() -> Result<()> {
    let rows: Vec<_> = (0..768u16).map(|row| StoredEvent {
        position: None, origin: None, commit_position: 0, entity_key: None,
        iid: Iid([((row / 3) as u8).reverse_bits(); 16]), system_from: Timestamp(i64::from(row)),
        valid_time: Interval::ALL, recency: None, operation: StoredOperation::DELETE,
    }).collect();
    for encoding in [None, Some(RunEndWidth::I16), Some(RunEndWidth::I32), Some(RunEndWidth::I64)] {
        let batch = stored_page(&rows, encoding)?;
        for path in [vec![], vec![0], vec![3, 3], vec![1, 0, 1, 1, 3], [1, 2, 3, 0].repeat(16)] {
            let expected: Vec<_> = rows.iter().enumerate().filter(|(_, row)| planner::matches_path(row.iid, &path)).collect();
            let path = TaskPath::of(&path)?;
            let peak = page_events_bound((expected.len() + 1).min(rows.len()))?;
            let memory = MemoryBudget::new(peak);
            let mut charges = Vec::new();
            let selected = path.read(&batch, &memory, &mut charges, std::convert::identity)?;
            assert_eq!(selected.len(), expected.len());
            assert_eq!(selected.capacity(), expected.len());
            assert_eq!(memory.used_bytes(), if expected.is_empty() { 0 } else { page_events_bound(expected.len())? });
            for (event, (ordinal, original)) in selected.iter().zip(expected) {
                assert_eq!(event.page_ordinal(), ordinal);
                assert_eq!(event.header(), original.header());
            }
            drop(selected);
            charges.clear();
            assert_eq!(memory.used_bytes(), 0);
            let short = MemoryBudget::new(peak - 1);
            let error = path.read(&batch, &short, &mut charges, |_| panic!()).err().unwrap();
            assert!(error.is_memory_exhausted());
            assert!(charges.is_empty());
            assert_eq!(short.used_bytes(), 0);
        }
    }
    assert!(TaskPath::of(&[4]).is_err());
    assert!(TaskPath::of(&[0; 65]).is_err());
    Ok(())
}

#[test]
fn a_damaged_header_after_the_selected_rows_still_refuses_the_page() -> Result<()> {
    let rows = [0u8, 255].map(|n| StoredEvent {
        position: None, origin: None, commit_position: 0, entity_key: None,
        iid: Iid([n; 16]), system_from: Timestamp(10), valid_time: Interval::from_micros(0, 2).unwrap(),
        recency: None, operation: StoredOperation::DELETE,
    });
    let batch = stored_page(&rows, None)?;
    let mut columns = batch.columns().to_vec();
    columns[batch.schema().index_of("_valid_to").unwrap()] =
        Arc::new(arrow_array::TimestampMicrosecondArray::from(vec![2, -1]).with_timezone("UTC"));
    let damaged = arrow_array::RecordBatch::try_new(batch.schema(), columns).unwrap();
    let memory = MemoryBudget::new(page_events_bound(2)?);
    for part in [0, 1] {
        let mut charges = Vec::new();
        let reported = std::cell::Cell::new(false);
        let result = TaskPath::of(&[part])?.read(&damaged, &memory, &mut charges, |error| {
            reported.set(true);
            error
        });
        assert!(result.is_err() && reported.get());
        assert!(charges.is_empty());
        assert_eq!(memory.used_bytes(), 0);
    }
    Ok(())
}

#[test]
fn index_survivors_validate_even_a_late_non_put_header_on_a_run_encoded_page() -> Result<()> {
    use rtdb_fold_core::erasure::LineageErasures;
    use rtdb_typed_index::seek::Index;

    let rows = [StoredOperation::DELETE, StoredOperation::Erase, StoredOperation::DELETE].map(|operation| StoredEvent {
        position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([7; 16]), system_from: Timestamp(10),
        valid_time: Interval::from_micros(0, 2).unwrap(), recency: None, operation,
    });
    let table = TableRef::new("public", "rows");
    let mask = LineageErasures::default();
    let memory = MemoryBudget::new(1 << 20);
    for encoding in [None, Some(RunEndWidth::I16), Some(RunEndWidth::I32), Some(RunEndWidth::I64)] {
        let mut survivors = IndexSurvivors { kind: Index::Changes, kept: BTreeSet::new() };
        let batch = stored_page(&rows, encoding)?;
        survivors.collect_index_page(&EventBatch::new(batch.clone())?, None, &mask, &table, &memory)?;
        assert!(survivors.kept.is_empty());
        let mut columns = batch.columns().to_vec();
        columns[batch.schema().index_of("_valid_to").unwrap()] =
            Arc::new(arrow_array::TimestampMicrosecondArray::from(vec![2, 2, -1]).with_timezone("UTC"));
        let damaged = EventBatch::new(arrow_array::RecordBatch::try_new(batch.schema(), columns).unwrap())?;
        let expected = damaged.header(2).unwrap_err();
        let refused = survivors.collect_index_page(&damaged, None, &mask, &table, &memory).unwrap_err();
        assert_eq!(refused.code, expected.code);
    }
    Ok(())
}

#[test]
fn source_ranks_keep_input_order_for_equal_scan_keys() -> Result<()> {
    use rtdb_storage_encoding::coord::Version;

    let keys = [3, 1, 1, 2].map(|n| TrieKey::l0(Version(n)).unwrap());
    assert_eq!(precedence_of(keys.iter())?, [3, 0, 1, 2]);
    assert!(precedence_of(keys[..0].iter())?.is_empty());
    Ok(())
}

#[tokio::test]
async fn a_full_date_rolls_over_independently_of_interleaved_outputs() -> Result<()> {
    let job = task_job(RecencyMode::Partition)?;
    let (compactor, mut run) = task_run(MemoryBudget::new(32 << 20), &job)?;
    let token = CancellationToken::new();
    let first = Timestamp(1);
    let second = Timestamp(8 * 86_400_000_000);
    assert_eq!(compactor.output_of(&mut run, first, &token)?, 1);
    assert_eq!(compactor.output_of(&mut run, second, &token)?, 2);
    assert_eq!(compactor.output_of(&mut run, Timestamp(2), &token)?, 1);
    run.outputs[1].bytes = compactor.config.dated_output_target();
    assert_eq!(compactor.output_of(&mut run, first, &token)?, 3);
    assert_eq!(compactor.output_of(&mut run, second, &token)?, 2);
    assert_eq!(compactor.output_of(&mut run, Timestamp::MAX, &token)?, 0);
    assert_eq!(compactor.output_of(&mut run, first, &token)?, 3);
    assert_eq!(run.outputs[3].recency, run.outputs[1].recency);
    assert_eq!(run.outputs[3].nth, 1);
    assert!(matches!(run.outputs[1].pages, MergePages::Spilled(_)));
    assert_eq!(run.last_by_date.len(), 2);
    Ok(())
}

#[tokio::test]
async fn publication_keeps_dated_slots_in_creation_order_even_when_the_primary_disappears() -> Result<()> {
    let token = CancellationToken::new();
    for (prune, current) in [(false, false), (true, false), (true, true)] {
        let mut job = task_job(RecencyMode::Partition)?;
        job.horizon = prune.then_some(Timestamp(0));
        let (compactor, mut run) = task_run(MemoryBudget::new(32 << 20), &job)?;
        let mut row = versions(&[(0, StoredOperation::DELETE)]);
        if current {
            run.outputs[0].write(&page(&row), &[], &compactor.config, &compactor.memory, &token)?;
        }
        for time in [1, 8 * 86_400_000_000, 2] {
            let slot = compactor.output_of(&mut run, Timestamp(time), &token)?;
            row[0].recency = Some(Timestamp(time));
            let output = &mut run.outputs[slot];
            output.write(&page(&row), &[], &compactor.config, &compactor.memory, &token)?;
            output.bytes = compactor.config.dated_output_target();
        }
        let mut expected = run.outputs.iter().map(|output| (output.recency, output.nth)).collect::<Vec<_>>();
        assert_eq!(expected.len(), 4);
        assert_eq!(expected[1].0, expected[3].0);
        assert_eq!(expected[3].1, 1);
        if prune && !current { expected.remove(0); }
        expected.sort_by_key(|(date, _)| date.is_none());
        let allocation = run.outputs.as_ptr();
        let (outputs, primary) = compactor.finished_outputs(&job, run.outputs, &token)?;
        assert_eq!(primary, expected.iter().position(|(date, _)| date.is_none()));
        assert!(outputs.iter().map(|output| (output.recency, output.nth)).eq(expected));
        let outputs = Vec::from(outputs);
        assert_eq!(outputs.as_ptr(), allocation);
    }
    Ok(())
}

#[tokio::test]
async fn a_preserved_date_is_primary_unless_pruned_away() -> Result<()> {
    let date = Some(CivilDate::from_epoch_day(1)?);
    for prune in [false, true] {
        let mut job = task_job(RecencyMode::Preserve)?;
        job.output = TrieKey::new(1, date, Vec::new(), job.base)?;
        job.horizon = prune.then_some(Timestamp(0));
        let (compactor, run) = task_run(MemoryBudget::new(32 << 20), &job)?;
        let first = &run.outputs[0];
        let output = MergeOutput::pending(first.spill.clone(), date, &[], first.schema.clone().with_recency_layout(date));
        let (outputs, primary) = compactor.finished_outputs(&job, vec![output], &CancellationToken::new())?;
        assert_eq!(primary, (!prune).then_some(0));
        assert_eq!(outputs.len(), usize::from(!prune));
    }
    Ok(())
}

#[tokio::test]
async fn erase_markers_survive_filtering_to_times_shared_across_pages() -> Result<()> {
    let plan = MergePlan { tasks: Vec::new(), source_precedence: vec![1, 0] };
    let deletes = || page(&versions(&[(20, StoredOperation::DELETE)]));
    let erases = || page(&versions(&[(20, StoredOperation::Erase), (10, StoredOperation::Erase)]));
    let shared = |taken: &TaskRows| -> Result<Vec<bool>> {
        let mut heap = planner::RowHeap::new(&taken.rows, taken.erase_times)?;
        Ok(std::iter::from_fn(|| heap.next().map(|_| heap.shared_erase())).collect())
    };
    for mode in [RecencyMode::Partition, RecencyMode::Preserve] {
        let job = task_job(mode)?;
        let (compactor, mut run) = task_run(MemoryBudget::new(1), &job)?;
        let lone = compactor.take_rows(run.job, &plan, vec![(0, 0, erases())], &mut run.marker)?;
        assert!(run.marker);
        assert_eq!(shared(&lone)?, [false, false]);
        let plain = compactor.take_rows(run.job, &plan, vec![(0, 1, deletes())], &mut run.marker)?;
        assert!(run.marker && matches!(plain.erase_times, EraseTimes::Ignore));
        run.marker = false;
        let both = compactor.take_rows(run.job, &plan, vec![(0, 2, deletes()), (1, 0, erases())], &mut run.marker)?;
        assert!(run.marker);
        assert_eq!(both.sources, [(0, 2), (1, 0)]);
        assert_eq!(both.rows[0].source_precedence, 1);
        let dated = mode == RecencyMode::Partition;
        assert_eq!(shared(&both)?, [dated, dated, false]);
        let pruning_job = CompactionJob { horizon: Some(Timestamp(30)), ..task_job(mode)? };
        let pruning = compactor.take_rows(&pruning_job, &plan, vec![(1, 0, deletes()), (0, 0, erases())], &mut run.marker)?;
        assert_eq!(shared(&pruning)?, [true, true, false]);
        assert_eq!(compactor.memory.used_bytes(), 0);
    }
    Ok(())
}

#[test]
fn erase_lookahead_agrees_with_counting_all_rows_of_each_time() -> Result<()> {
    use crate::compact::key::same_time_key;
    use rtdb_storage_encoding::{position::TxId, time::EventPosition};

    let mut streams = Vec::new();
    for source in 0..37usize {
        let mut rows = Vec::new();
        for id in 0..8u8 {
            for time in [90, 50, 20, 10] {
                let count = if time == 50 { 3 } else { (source + usize::from(id) + time as usize) % 4 };
                for ordinal in (0..count).rev() {
                    let erase = id % 2 == 0 && source == 36 && ordinal == 0;
                    rows.push(StoredEvent {
                        position: Some(EventPosition { transaction: TxId(37 - source as i64), ordinal: ordinal as u64 }),
                        origin: None, commit_position: 0, entity_key: None, iid: Iid([id; 16]), system_from: Timestamp(time),
                        valid_time: Interval::ALL, recency: None,
                        operation: if erase { StoredOperation::Erase } else { StoredOperation::DELETE },
                    });
                }
            }
        }
        streams.push(planner::PageRows { source_precedence: source, events: page(&rows) });
    }
    let mut expected = BTreeMap::new();
    for row in streams.iter().flat_map(|stream| &stream.events) {
        let (count, erase) = expected.entry(same_time_key(row)).or_insert((0usize, false));
        *count += 1;
        *erase |= row.op == EventOp::Erase;
    }
    for rotation in [0, 1, 5, 11, 19] {
        streams.rotate_left(rotation);
        let mut heap = planner::RowHeap::new(&streams, EraseTimes::Track)?;
        let mut observed = 0;
        while let Some((stream, row)) = heap.next() {
            let (count, erase) = expected[&same_time_key(&streams[stream].events[row])];
            assert_eq!(heap.shared_erase(), erase && count > 1);
            observed += 1;
        }
        assert_eq!(observed, expected.values().map(|(count, _)| *count).sum::<usize>());
    }
    Ok(())
}

#[tokio::test]
async fn dealing_charges_each_kept_row_until_the_task_releases_them() -> Result<()> {
    let mut events = versions(&[(100, StoredOperation::DELETE), (100, StoredOperation::Erase)]);
    events[1].iid = Iid([1; 16]);
    let taken = TaskRows {
        rows: vec![planner::PageRows { source_precedence: 0, events: page(&events) }],
        sources: vec![(0, 0)], erase_times: EraseTimes::Ignore,
    };
    let bytes = 2 * KEPT_ROW_BYTES;
    let memory = MemoryBudget::new(bytes);
    let job = task_job(RecencyMode::Preserve)?;
    let (compactor, mut run) = task_run(Arc::clone(&memory), &job)?;
    let token = CancellationToken::new();
    let (dealt, charge) = compactor.deal_rows(&[], &taken, None, &mut run, &token)?;
    assert_eq!(dealt.into_outputs()[0].1.len(), 2);
    assert_eq!(charge.bytes(), bytes);
    assert_eq!(memory.used_bytes(), bytes);
    drop(charge);
    assert_eq!(memory.used_bytes(), 0);

    let limited = MemoryBudget::new(bytes - 1);
    let (compactor, mut run) = task_run(Arc::clone(&limited), &job)?;
    let error = compactor.deal_rows(&[], &taken, None, &mut run, &token).err().unwrap();
    assert!(error.is_memory_exhausted());
    assert_eq!(limited.used_bytes(), 0);
    Ok(())
}

#[tokio::test]
async fn resolved_pages_release_replaced_and_capped_rows_before_the_next_read_and_yield() -> Result<()> {
    use bijection_effects::{Pause, Tick};
    use rtdb_storage_encoding::coord::Version;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Observe {
        clock: Arc<dyn Monotonic>,
        memory: Arc<MemoryBudget>,
        held: AtomicUsize,
    }

    impl Monotonic for Observe {
        fn now(&self) -> Tick { self.clock.now() }
        fn sleep_until(&self, deadline: Tick) -> Pause<'_> { self.clock.sleep_until(deadline) }
        fn cooperate(&self) -> Pause<'_> { self.clock.cooperate() }
        fn yield_now(&self) -> Pause<'_> {
            self.held.store(self.memory.used_bytes(), Ordering::Relaxed);
            self.clock.yield_now()
        }
    }

    let memory = MemoryBudget::new(8 << 20);
    let job = task_job(RecencyMode::Preserve)?;
    let (mut compactor, mut run) = task_run(Arc::clone(&memory), &job)?;
    let mut events = versions(&[(100, StoredOperation::DELETE), (100, StoredOperation::DELETE)]);
    events[0].valid_time = Interval::from_micros(1, 2)?;
    events[1].valid_time = Interval::from_micros(0, 3)?;
    let batch = stored_page(&events, None)?;
    let bytes: Arc<[u8]> = rtdb_ipc::write_file(batch.schema_ref(), std::slice::from_ref(&batch), &memory)?.into();
    let data = PrimaryReader { published: false, _opening: memory.reserve(bytes.len())?, reader: EventFile::Arrow(ArrowFile::open(bytes, None)?) };
    let mut input = InputSegment { name: input_name(1), data_key: input_key(1), data, key: TrieKey::l0(Version(3))?,
        cap: None, data_digest: [0; 32], rows: Some(2), units: Default::default(), unread: None };
    let place = planner::Page { segment: 0, page: 0, times: Default::default() };
    let mut tally = Tally::default();
    let mut charges = Vec::new();
    let resolved = compactor.masked_page(&run.read_job, &mut input, place, &TaskPath::Whole, run.positions, false, None, &mut charges, &mut tally)?;
    assert_eq!((tally.read, tally.split, resolved.len(), charges.len()), (2, 1, 3, 1));
    let paid = page_events_bound(0)? + 2 * resolved.iter().map(row_bytes).collect::<Result<Vec<_>>>()?.into_iter().sum::<usize>();
    assert_eq!(charges[0].bytes(), paid);
    input.cap = Some(ForkCap { at: 1, position: 1, system_time: Timestamp(99), valid_time: None });
    let empty = compactor.masked_page(&run.read_job, &mut input, place, &TaskPath::Whole, run.positions, false, None, &mut charges, &mut tally)?;
    assert_eq!((tally.read, tally.capped, empty.len(), empty.capacity()), (4, 2, 0, 0));
    assert_eq!((charges.len(), charges[0].bytes()), (1, paid));
    drop((resolved, charges));

    let observed = Arc::new(Observe { clock: compactor.monotonic.clone(), memory: Arc::clone(&memory), held: AtomicUsize::new(usize::MAX) });
    compactor.monotonic = observed.clone();
    input.cap = None;
    let mut inputs = vec![input];
    let plan = MergePlan { tasks: vec![planner::Task::single(vec![place])], source_precedence: vec![0] };
    let initial = run.outputs.pop().unwrap();
    let result = compactor.merge_tasks(&job, &mut inputs, &plan, initial, None, None, &CancellationToken::new()).await?;
    assert_eq!(observed.held.load(Ordering::Relaxed), memory.used_bytes());
    drop((inputs, result));
    assert_eq!(memory.used_bytes(), 0);
    Ok(())
}

#[tokio::test]
async fn compact_retains_erase_in_current_without_an_admitted_floor() -> Result<()> {
    use rtdb_storage_encoding::coord::Version;

    let memory = MemoryBudget::new(8 << 20);
    let compactor = SegmentCompactor::new(
        OWNER,
        rtdb_unit_store::memory::writer(),
        Arc::new(rtdb_fold_persisted::PartitionState::empty(rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys())?),
        Arc::clone(&memory),
        MergeConfig::new(std::env::temp_dir()),
        rtdb_effects::system::monotonic(),
    )?;
    let rows = [(3, StoredOperation::DELETE), (2, StoredOperation::Erase), (1, StoredOperation::DELETE)].map(|(time, operation)| StoredEvent {
        position: None, origin: None, commit_position: 0, entity_key: None,
        iid: Iid([0; 16]), system_from: Timestamp(time), valid_time: Interval::ALL, recency: None, operation,
    });
    let batch = build_event_batch(&rows, None, None)?;
    let bytes: Arc<[u8]> = rtdb_ipc::write_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30))?.into();
    let plan = MergePlan {
        tasks: vec![planner::Task::single(vec![planner::Page { segment: 0, page: 0, times: Default::default() }])],
        source_precedence: vec![0],
    };
    let schema = OutputSchema { put: None, iid_encoding: None, recency: false, include_origins: false, include_units: false, include_retry_horizons: false, positions: EventPositionLayout::Unpositioned, redacted_leg: false };
    for (table, recency_mode) in [
        (TableRef::new("xt", "idempotency_receipts"), RecencyMode::Preserve),
        (TableRef::new("public", "docs"), RecencyMode::Partition),
    ] {
        let data = PrimaryReader { published: false, _opening: memory.reserve(bytes.len())?, reader: EventFile::Arrow(ArrowFile::open(Arc::clone(&bytes), None)?) };
        let mut inputs = vec![InputSegment { name: input_name(1), data_key: input_key(1), data, key: TrieKey::l0(Version(3))?, cap: None, data_digest: [0; 32], rows: None, units: Default::default(), unread: None }];
        let job = CompactionJob {
            table, base: Version(4), inputs: Vec::new(), part: Vec::new(),
            output: TrieKey::compacted(1, None, Vec::new(), [&inputs[0].key])?, recency_mode,
            absorbs_erase: None, horizon: None, certifies_pruning: false, retry_floor: None, dropped_below: None, mask: None, purge: None,
        };
        let initial = MergeOutput::pending(spill_region(0), None, &[], schema.clone());
        let output = compactor.merge_tasks(&job, &mut inputs, &plan, initial, None, None, &CancellationToken::new()).await?.outputs;
        let [current] = output.as_slice() else { panic!("expected one current output") };
        let MergePages::Retained(pages) = &current.pages else { panic!("expected a retained page") };
        let [page] = pages.batches.as_slice() else { panic!("expected one page") };
        let events = EventBatch::new(page.as_record_batch().clone())?;
        assert_eq!(current.recency, None);
        assert_eq!(events.len(), 2);
        assert_eq!(events.read_event(0)?, rows[0]);
        assert_eq!(events.read_event(1)?, rows[1]);
    }
    Ok(())
}

/// The events one `Preserve` merge of `rows`, as a single level-0 input, writes under `horizon`.
async fn merged_under(rows: &[StoredEvent], horizon: Option<Timestamp>) -> Result<Vec<StoredEvent>> {
    merged_capped(rows, horizon, None).await
}

/// [`merged_under`], over the receipts table once the planning root folded the witnessed bound `floor`.
async fn merged_receipts(rows: &[StoredEvent], floor: Option<Timestamp>) -> Result<Vec<StoredEvent>> {
    merged_by(rows, None, |job| {
        job.table = rtdb_fold_core::temporal::time_map::receipts_table();
        job.retry_floor = floor.map(RetryFloor);
    }).await
}

/// Unrun.
#[tokio::test]
async fn a_merge_leaves_out_every_row_below_the_last_drop_and_an_erase_with_the_rows_it_covers() -> Result<()> {
    use rtdb_storage_encoding::{position::TxId, time::EventPosition};

    let event = |iid: u8, transaction: i64, operation: StoredOperation| StoredEvent {
        position: Some(EventPosition { transaction: TxId(transaction), ordinal: 0 }), origin: None,
        commit_position: 0, entity_key: None, iid: Iid([iid; 16]), system_from: Timestamp(transaction * 10),
        valid_time: Interval::ALL, recency: None, operation,
    };
    let versions = |events: Vec<StoredEvent>| events.into_iter()
        .map(|event| (event.iid.0[0], event.position.unwrap().transaction.0)).collect::<Vec<_>>();
    let rows = [
        event(1, 7, StoredOperation::DELETE), event(1, 3, StoredOperation::Erase), event(1, 2, StoredOperation::DELETE),
        event(2, 5, StoredOperation::Erase), event(2, 4, StoredOperation::DELETE),
    ];
    let below = |below: Option<u64>| merged_by(&rows, None, move |job| {
        job.table = TableRef::new("public", "docs");
        job.dropped_below = below.map(|below| DroppedBelow(rtdb_storage_encoding::coord::Version(below)));
    });
    assert_eq!(versions(below(None).await?), [(1, 7), (1, 3), (2, 5)], "without a drop an erase stays");
    assert_eq!(versions(below(Some(5)).await?), [(1, 7), (2, 5)], "an erase in the later generation stays");
    assert_eq!(versions(below(Some(8)).await?), []);
    Ok(())
}

/// [`merged_under`], with the input a fork ancestor's file read under `cap`.
async fn merged_capped(rows: &[StoredEvent], horizon: Option<Timestamp>, cap: Option<ForkCap>) -> Result<Vec<StoredEvent>> {
    merged_by(rows, cap, |job| job.horizon = horizon).await
}

async fn merged_by(rows: &[StoredEvent], cap: Option<ForkCap>, alter: impl FnOnce(&mut CompactionJob)) -> Result<Vec<StoredEvent>> {
    merged_recording(rows, rows.len() as u64, cap, alter).await
}

#[test]
fn a_rewrite_finds_the_rows_that_lie_outside_the_bounds_of_their_leaf() -> Result<()> {
    let row = |iid: u8, system: i64, from: i64, to: i64| -> Result<StoredEvent> {
        Ok(StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([iid; 16]),
            system_from: Timestamp(system), valid_time: rtdb_value::time::Interval::new(Timestamp(from), Timestamp(to))?, recency: None,
            operation: StoredOperation::DELETE,
        })
    };
    let batch = build_event_batch(&[row(1, 5, 0, 10)?, row(2, 6, 0, 10)?, row(3, 5, 0, 11)?], None, None)?;
    let events = EventBatch::new(batch)?.page_events()?;
    let place = |most_valid_to: i64, most_system_from: i64| planner::Page { segment: 0, page: 0, times: rtdb_format::LeafTimes {
        most_valid_to: Some(Timestamp(most_valid_to)), most_system_from: Some(Timestamp(most_system_from)), ..Default::default()
    } };
    assert_eq!(place(11, 6).passed_over(&events), 0);
    assert_eq!(place(10, 6).passed_over(&events), 1);
    assert_eq!(place(10, 5).passed_over(&events), 2);
    Ok(())
}

/// [`merged_by`], with an input whose file records `recorded` rows.
async fn merged_recording(
    rows: &[StoredEvent], recorded: u64, cap: Option<ForkCap>, alter: impl FnOnce(&mut CompactionJob),
) -> Result<Vec<StoredEvent>> {
    use rtdb_storage_encoding::coord::Version;

    let memory = MemoryBudget::new(8 << 20);
    let compactor = SegmentCompactor::new(
        OWNER,
        rtdb_unit_store::memory::writer(),
        Arc::new(rtdb_fold_persisted::PartitionState::empty(rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys())?),
        Arc::clone(&memory),
        MergeConfig::new(std::env::temp_dir()),
        rtdb_effects::system::monotonic(),
    )?;
    let batch = stored_page(rows, None)?;
    let bytes: Arc<[u8]> = rtdb_ipc::write_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30))?.into();
    let plan = MergePlan {
        tasks: vec![planner::Task::single(vec![planner::Page { segment: 0, page: 0, times: Default::default() }])],
        source_precedence: vec![0],
    };
    let data = PrimaryReader { published: false, _opening: memory.reserve(bytes.len())?, reader: EventFile::Arrow(ArrowFile::open(Arc::clone(&bytes), None)?) };
    let mut inputs = vec![InputSegment { name: input_name(1), data_key: input_key(1), data, key: TrieKey::l0(Version(3))?, cap, data_digest: [0; 32], rows: Some(recorded), units: Default::default(), unread: None }];
    let mut job = CompactionJob {
        table: TableRef::new("xt", "idempotency_receipts"), base: Version(4), inputs: Vec::new(), part: Vec::new(),
        output: TrieKey::compacted(1, None, Vec::new(), [&inputs[0].key])?, recency_mode: RecencyMode::Preserve,
        absorbs_erase: None, horizon: None, certifies_pruning: false, retry_floor: None, dropped_below: None, mask: None, purge: None,
    };
    alter(&mut job);
    let schema = OutputSchema {
        put: merged_put_schema(&inputs)?.map(Arc::new), iid_encoding: None, recency: false, include_origins: false,
        include_units: false,
        include_retry_horizons: job.table == rtdb_fold_core::temporal::time_map::receipts_table(),
        positions: EventPositionLayout::from_schema(batch.schema_ref()), redacted_leg: false,
    };
    let initial = MergeOutput::pending(spill_region(0), None, &[], schema);
    let output = compactor.merge_tasks(&job, &mut inputs, &plan, initial, None, None, &CancellationToken::new()).await?.outputs;
    let [current] = output.as_slice() else { panic!("expected one current output") };
    let MergePages::Retained(pages) = &current.pages else { return Ok(Vec::new()) };
    let mut events = Vec::new();
    for page in &pages.batches {
        let batch = EventBatch::new(page.as_record_batch().clone())?;
        for index in 0..batch.len() {
            events.push(batch.read_event(index)?);
        }
    }
    Ok(events)
}

#[tokio::test]
async fn a_rewrite_refuses_a_file_that_records_another_count_and_names_it_with_both_counts() {
    let row = StoredEvent {
        position: None, origin: None, commit_position: 0, entity_key: None,
        iid: Iid([1; 16]), system_from: Timestamp(1), valid_time: Interval::ALL, recency: None, operation: StoredOperation::DELETE,
    };
    let error = merged_recording(std::slice::from_ref(&row), 2, None, |_| {}).await.unwrap_err();
    assert_eq!(error.code, crate::errors::UNACCOUNTED);
    let refused = UnaccountedFile::refused_by(&error);
    let [file] = refused.as_slice() else { panic!("one input is refused") };
    assert_eq!((file.name().unwrap(), file.recorded, file.read), (input_name(1), Some(2), Some(1)));
    assert_eq!(merged_recording(&[row], 1, None, |_| {}).await.unwrap().len(), 1);
}

#[tokio::test]
async fn compaction_drops_only_the_receipts_whose_key_shows_a_horizon_the_witnessed_bound_reached() -> Result<()> {
    use rtdb_fold_core::temporal::time_map::RECEIPT_KEY;
    use rtdb_domain::retry_identity::RetryIdentity;

    let receipt = |n: u8, key: Option<Vec<u8>>| StoredEvent {
        position: None, origin: None, commit_position: 0, entity_key: None,
        iid: Iid([n; 16]), system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([(RECEIPT_KEY.into(), key.map_or(Value::Null, Value::Binary))])),
    };
    let rows = [
        receipt(1, Some(RetryIdentity::bounded(Timestamp(100), [1; 16])?.into_bytes())),
        receipt(2, Some(RetryIdentity::bounded(Timestamp(101), [1; 16])?.into_bytes())),
        receipt(3, Some(RetryIdentity::perpetual([0xff; 16])?.into_bytes())),
        receipt(4, None),
    ];
    let kept = |events: Vec<StoredEvent>| events.iter().map(|event| event.iid.0[0]).collect::<Vec<_>>();
    assert_eq!(kept(merged_receipts(&rows, None).await?), [1, 2, 3, 4], "no witnessed bound reclaims nothing");
    assert_eq!(kept(merged_receipts(&rows, Some(Timestamp(99))).await?), [1, 2, 3, 4]);
    assert_eq!(kept(merged_receipts(&rows, Some(Timestamp(100))).await?), [2, 3, 4]);
    assert_eq!(kept(merged_receipts(&rows, Some(Timestamp::MAX)).await?), [3, 4], "a perpetual key and a row without its key stay");
    Ok(())
}

#[tokio::test]
async fn redacted_bounded_receipts_reclaim_at_their_horizon_while_redacted_perpetual_receipts_stay() -> Result<()> {
    use rtdb_fold_core::erasure::LineageErasures;
    use rtdb_fold_core::temporal::time_map::{RECEIPT_KEY, RECEIPT_UNITS, receipts_table};
    use {rtdb_storage_encoding::{coord::Version, position::TxId, time::EventPosition, key_id::KeyId}, rtdb_domain::retry_identity::{BoundedIdentity, PerpetualIdentity}};

    let memory = MemoryBudget::new(8 << 20);
    let compactor = SegmentCompactor::new(
        OWNER,
        rtdb_unit_store::memory::writer(),
        Arc::new(rtdb_fold_persisted::PartitionState::empty(rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys())?),
        Arc::clone(&memory),
        MergeConfig::new(std::env::temp_dir()),
        rtdb_effects::system::monotonic(),
    )?;
    let units = Value::List(vec![Value::Binary(b"closed".to_vec())].into());
    let receipt = |n: u8, key: Vec<u8>| StoredEvent {
        position: Some(EventPosition { transaction: TxId(3), ordinal: u64::from(n) }),
        origin: None, commit_position: 0, entity_key: None,
        iid: Iid([n; 16]), system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([
            (RECEIPT_KEY.into(), Value::Binary(key)),
            (RECEIPT_UNITS.into(), units.clone()),
        ])),
    };
    let rows = [
        receipt(1, BoundedIdentity::new(Timestamp(100), [1; 16])?.into_bytes()),
        receipt(2, PerpetualIdentity::new([0x22; 16])?.into_bytes()),
    ];
    let batch = stored_page(&rows, None)?;
    let bytes: Arc<[u8]> = rtdb_ipc::write_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30))?.into();
    let plan = MergePlan {
        tasks: vec![planner::Task::single(vec![planner::Page { segment: 0, page: 0, times: Default::default() }])],
        source_precedence: vec![0],
    };
    let mut erased = LineageErasures::default();
    erased.close_units([KeyId::of(b"closed").0], Timestamp(5));
    let mask = Arc::new(erased);
    let table = receipts_table();

    // Pass 1: erasure redacts both receipts while floor < 100; bounded row keeps its `_retry_horizon`.
    let data = PrimaryReader { published: false, _opening: memory.reserve(bytes.len())?, reader: EventFile::Arrow(ArrowFile::open(Arc::clone(&bytes), None)?) };
    let mut inputs = vec![InputSegment { name: input_name(1), data_key: input_key(1), data, key: TrieKey::l0(Version(3))?, cap: None, data_digest: [7; 32], rows: None, units: Default::default(), unread: None }];
    let job = CompactionJob {
        table: table.clone(), base: Version(4), inputs: Vec::new(), part: Vec::new(),
        output: TrieKey::compacted(1, None, Vec::new(), [&inputs[0].key])?, recency_mode: RecencyMode::Preserve,
        absorbs_erase: None, horizon: None, certifies_pruning: false, retry_floor: Some(RetryFloor(Timestamp(99))),
        dropped_below: None, mask: Some(Arc::clone(&mask)), purge: None,
    };
    let schema = OutputSchema {
        put: merged_put_schema(&inputs)?.map(Arc::new), iid_encoding: None, recency: false,
        include_origins: false, include_units: false, include_retry_horizons: true,
        positions: EventPositionLayout::Positioned, redacted_leg: false,
    }.with_unit_redaction(&job);
    let initial = MergeOutput::pending(spill_region(u64::MAX), None, &[], schema);
    let redacted_out = compactor.merge_tasks(&job, &mut inputs, &plan, initial, None, None, &CancellationToken::new()).await?.outputs;
    let mut redacted = redacted_out.into_iter().next().unwrap();
    redacted.finish(&memory, &CancellationToken::new())?;
    let redacted_normalized = redacted
        .normalize(&table, &MergeConfig::new(std::env::temp_dir()), &memory, StatsSeed::from_subkey(&[0; 32]), &CancellationToken::new())?;
    assert_eq!(redacted_normalized.summary.earliest_retry_horizon, Some(100),
        "redacted bounded receipt preserves earliest_retry_horizon in file summary");

    let mut redacted_bytes = Vec::new();
    std::io::Read::read_to_end(&mut redacted_normalized.data.open().map_err(crate::invalid)?, &mut redacted_bytes).map_err(crate::invalid)?;
    let redacted_bytes: Arc<[u8]> = redacted_bytes.into();

    // Pass 2: once witnessed floor reaches 100, the redacted bounded receipt reclaims while the redacted perpetual stays.
    let data2 = PrimaryReader { published: false, _opening: memory.reserve(redacted_bytes.len())?, reader: EventFile::Arrow(ArrowFile::open(Arc::clone(&redacted_bytes), None)?) };
    let mut inputs2 = vec![InputSegment { name: input_name(1), data_key: input_key(1), data: data2, key: TrieKey::compacted(1, None, Vec::new(), [TrieKey::l0(Version(3))?].iter())?, cap: None, data_digest: [8; 32], rows: None, units: Default::default(), unread: None }];
    let job2 = CompactionJob {
        table: table.clone(), base: Version(5), inputs: Vec::new(), part: Vec::new(),
        output: inputs2[0].key.clone().after_epoch(0).unwrap(), recency_mode: RecencyMode::Preserve,
        absorbs_erase: None, horizon: None, certifies_pruning: false, retry_floor: Some(RetryFloor(Timestamp(100))),
        dropped_below: None, mask: None, purge: None,
    };
    let schema2 = OutputSchema {
        put: merged_put_schema(&inputs2)?.map(Arc::new), iid_encoding: None, recency: false,
        include_origins: false, include_units: false, include_retry_horizons: true,
        positions: EventPositionLayout::Positioned, redacted_leg: true,
    };
    let initial2 = MergeOutput::pending(spill_region(u64::MAX), None, &[], schema2);
    let reclaimed_out = compactor.merge_tasks(&job2, &mut inputs2, &plan, initial2, None, None, &CancellationToken::new()).await?.outputs;
    let mut reclaimed = reclaimed_out.into_iter().next().unwrap();
    reclaimed.finish(&memory, &CancellationToken::new())?;
    let reclaimed_normalized = reclaimed
        .normalize(&table, &MergeConfig::new(std::env::temp_dir()), &memory, StatsSeed::from_subkey(&[0; 32]), &CancellationToken::new())?;
    assert_eq!(reclaimed_normalized.summary.earliest_retry_horizon, None,
        "after reclaiming the redacted bounded receipt, only perpetual rows remain so earliest_retry_horizon clears");
    let mut final_bytes = Vec::new();
    std::io::Read::read_to_end(&mut reclaimed_normalized.data.open().map_err(crate::invalid)?, &mut final_bytes).map_err(crate::invalid)?;
    let mut reader = ArrowFile::open(Arc::from(final_bytes), None)?;
    let page = EventBatch::new(reader.read_page(0)?)?;
    assert_eq!(page.len(), 1);
    assert_eq!(page.iid(0)?, Iid([2; 16]));
    assert_eq!(page.read_event(0)?.operation, StoredOperation::Redacted);
    assert_eq!(page.retry_horizon(0), None);
    Ok(())
}

/// The `_units` column of a typed table (`rtdb_schema::model::UNITS`), which this crate does not depend on.
const UNITS_COLUMN: &str = "_units";

#[tokio::test]
async fn a_closed_unit_reads_as_erased_before_and_after_compaction() -> Result<()> {
    use rtdb_fold_core::{erasure::LineageErasures, temporal::{HistoryResolver, ResolvedImage}};
    use rtdb_catalog::unit_fingerprint;
    use rtdb_fold_persisted::erasure::masked_stored_event;
    use rtdb_storage_encoding::{coord::Version, position::TxId, time::EventPosition, key_id::KeyId};
    use rtdb_value::time::TemporalBounds;

    let memory = MemoryBudget::new(8 << 20);
    let compactor = SegmentCompactor::new(
        OWNER,
        rtdb_unit_store::memory::writer(),
        Arc::new(rtdb_fold_persisted::PartitionState::empty(rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys())?),
        Arc::clone(&memory),
        MergeConfig::new(std::env::temp_dir()),
        rtdb_effects::system::monotonic(),
    )?;
    let units_type = Value::List(vec![Value::Binary(vec![1])].into()).logical_type();
    let fields = StructFields::from([(UNITS_COLUMN.into(), units_type)]);
    let row = |n: u8, units: &[&[u8]]| StoredEvent {
        position: Some(EventPosition { transaction: TxId(3), ordinal: u64::from(n) }),
        origin: None, commit_position: 0, entity_key: None, iid: Iid([n; 16]),
        system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([(
            UNITS_COLUMN.into(), Value::List(units.iter().map(|unit| Value::Binary(unit.to_vec())).collect::<Vec<_>>().into()),
        )])),
    };
    let closed = StoredEvent { valid_time: Interval::from_micros(20, 30)?, ..row(1, &[b"gone", b"shared"]) };
    let older = StoredEvent {
        system_from: Timestamp(9), position: Some(EventPosition { transaction: TxId(2), ordinal: 1 }),
        ..row(1, &[b"kept"])
    };
    let rows = [closed.clone(), older, row(2, &[b"kept", b"shared"]), row(3, &[b"other", b"gone"])];
    let batch = build_event_batch(&rows, Some(fields.clone()), None)?;
    let input_page = EventBatch::new(batch.clone())?;
    let original = (0..input_page.len()).map(|row| input_page.read_event(row)).collect::<Result<Vec<_>>>()?;
    let bytes: Arc<[u8]> = rtdb_ipc::write_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30))?.into();
    let plan = MergePlan {
        tasks: vec![planner::Task::single(vec![planner::Page { segment: 0, page: 0, times: Default::default() }])],
        source_precedence: vec![0],
    };
    let mut erased = LineageErasures::default();
    erased.close_units([KeyId::of(b"gone").0], Timestamp(100));
    let erased = Arc::new(erased);
    let data = PrimaryReader { published: false, _opening: memory.reserve(bytes.len())?, reader: EventFile::Arrow(ArrowFile::open(Arc::clone(&bytes), None)?) };
    let mut inputs = vec![InputSegment { name: input_name(1), data_key: input_key(1), data, key: TrieKey::l0(Version(3))?, cap: None, data_digest: [0; 32], rows: None, units: Default::default(), unread: None }];
    let job = CompactionJob {
        table: TableRef::new("public", "docs"), base: Version(5), inputs: Vec::new(), part: Vec::new(),
        output: TrieKey::compacted(1, None, Vec::new(), [&inputs[0].key])?, recency_mode: RecencyMode::Preserve,
        absorbs_erase: None, horizon: None, certifies_pruning: false, retry_floor: None, dropped_below: None, mask: Some(Arc::clone(&erased)), purge: Some(Timestamp(5)),
    };
    let cancellation = CancellationToken::new();
    let schema = OutputSchema {
        put: Some(Arc::new(fields)), iid_encoding: None, recency: false,
        include_origins: false, include_units: false, include_retry_horizons: false, positions: EventPositionLayout::Positioned, redacted_leg: false,
    }.with_unit_redaction(&job);
    let mut initial = MergeOutput::pending(spill_region(u64::MAX), None, &[], schema);
    initial.start_spill(&memory, &cancellation)?;
    let output = compactor.merge_tasks(&job, &mut inputs, &plan, initial, None, None, &cancellation).await?.outputs;
    let [mut current] = <[MergeOutput; 1]>::try_from(output).ok().expect("expected one current output");
    current.finish(&memory, &cancellation)?;
    let normalized = current.normalize(&job.table, &MergeConfig::new(std::env::temp_dir()), &memory, rtdb_keys::memory::stats_seed(), &cancellation)?;
    let mut file = ArrowFile::open(normalized.data.read_all().map_err(crate::invalid)?.into(), None)?;
    let mut merged = Vec::new();
    for page in 0..file.page_count() {
        let events = EventBatch::new(file.read_page(page)?)?;
        for index in 0..events.len() { merged.push(events.read_event(index)?); }
    }
    let answer = |events: &[StoredEvent], valid_at| -> Result<_> {
        let bounds = TemporalBounds { valid_time: Interval::at(Timestamp(valid_at))?, system_time: Interval::at(Timestamp(110))? };
        let mut resolver = HistoryResolver::new_in(bounds, true, Arc::clone(&memory));
        let mut images = Vec::new();
        for event in events.iter().filter(|event| event.iid == closed.iid) {
            if let Some(event) = masked_stored_event(&erased, &job.table, event.clone()) {
                resolver.visit_winners(&event.header(), |image, _| {
                    images.push(image);
                    Ok(())
                })?;
            }
        }
        Ok(images)
    };
    for (valid_at, image) in [(25, ResolvedImage::Erased), (35, ResolvedImage::Value)] {
        let before = answer(&original, valid_at)?;
        assert_eq!(before, [image]);
        assert_eq!(answer(&merged, valid_at)?, before);
    }
    assert_eq!(merged[0], StoredEvent { operation: StoredOperation::Redacted, ..closed });
    assert_eq!(merged[3], StoredEvent { operation: StoredOperation::Redacted, ..rows[3].clone() });
    let held = |unit: &[u8]| normalized.unit_set.contains(unit_fingerprint(&KeyId::of(unit).0));
    assert!(held(b"kept") && held(b"shared"), "the units of the rows that remain stay in the set");
    assert!(!held(b"gone") && !held(b"other"), "no unit of a removed version stays in the output's set");
    Ok(())
}

/// The mask names no row here, only the closed unit, as for a row that no ledger entry names.
#[tokio::test]
async fn a_merge_sketches_no_value_of_a_row_whose_unit_is_closed() -> Result<()> {
    use rtdb_fold_core::erasure::LineageErasures;
    use rtdb_storage_encoding::{coord::Version, position::TxId, time::EventPosition, key_id::KeyId};

    let memory = MemoryBudget::new(8 << 20);
    let compactor = SegmentCompactor::new(
        OWNER,
        rtdb_unit_store::memory::writer(),
        Arc::new(rtdb_fold_persisted::PartitionState::empty(rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys())?),
        Arc::clone(&memory),
        MergeConfig::new(std::env::temp_dir()),
        rtdb_effects::system::monotonic(),
    )?;
    let units = |unit: &[u8]| Value::List(vec![Value::Binary(unit.to_vec())].into());
    let fields = StructFields::from([
        (UNITS_COLUMN.into(), units(b"kept").logical_type()), ("name".into(), LogicalType::Scalar(ScalarType::Utf8)),
    ]);
    let row = |n: u8, unit: &[u8], name: &str| StoredEvent {
        position: Some(EventPosition { transaction: TxId(3), ordinal: u64::from(n) }),
        origin: None, commit_position: 0, entity_key: None, iid: Iid([n; 16]),
        system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([(UNITS_COLUMN.into(), units(unit)), ("name".into(), Value::Utf8(name.into()))])),
    };
    let rows = [row(1, b"gone", "erased"), row(2, b"kept", "left")];
    let batch = build_event_batch(&rows, Some(fields.clone()), None)?;
    let bytes: Arc<[u8]> = rtdb_ipc::write_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30))?.into();
    let plan = MergePlan {
        tasks: vec![planner::Task::single(vec![planner::Page { segment: 0, page: 0, times: Default::default() }])],
        source_precedence: vec![0],
    };
    let mut erased = LineageErasures::default();
    erased.close_units([KeyId::of(b"gone").0], Timestamp(100));
    erased.read_own_through(Some(5));
    let input = crate::job::tests::input(1, rtdb_format::trie::FileClass::Current, None);
    assert!(input.admitted() < Version(5), "the input is tainted by the erase");
    let data = PrimaryReader { published: false, _opening: memory.reserve(bytes.len())?, reader: EventFile::Arrow(ArrowFile::open(Arc::clone(&bytes), None)?) };
    let mut inputs = vec![InputSegment { name: input_name(1), data_key: input_key(1), data, key: TrieKey::l0(Version(3))?, cap: None, data_digest: [0; 32], rows: None, units: Default::default(), unread: None }];
    let job = CompactionJob {
        table: TableRef::new("public", "docs"), base: Version(5), inputs: vec![input], part: Vec::new(),
        output: TrieKey::compacted(1, None, Vec::new(), [&inputs[0].key])?, recency_mode: RecencyMode::Preserve,
        absorbs_erase: Some(Version(5)), horizon: None, certifies_pruning: false, retry_floor: None, dropped_below: None, mask: Some(Arc::new(erased)), purge: None,
    };
    let schema = OutputSchema {
        put: Some(Arc::new(fields.clone())), iid_encoding: None, recency: false,
        include_origins: false, include_units: false, include_retry_horizons: false, positions: EventPositionLayout::Positioned, redacted_leg: false,
    }.with_unit_redaction(&job);
    let cancellation = CancellationToken::new();
    let initial = MergeOutput::pending(spill_region(u64::MAX), None, &[], schema);
    let output = compactor.merge_tasks(&job, &mut inputs, &plan, initial, None, None, &cancellation).await?.outputs;
    let [current] = <[MergeOutput; 1]>::try_from(output).ok().expect("expected one current output");
    let seed = rtdb_keys::memory::stats_seed();
    let normalized = current.normalize(&job.table, &MergeConfig::new(std::env::temp_dir()), &memory, seed, &cancellation)?;
    let written = MetadataFile::read_reader(normalized.metadata.open().map_err(crate::invalid)?)?.column_sketches()?
        .expect("a merge sketches its output");
    let sketch = |rows: &[StoredEvent]| -> Result<_> {
        let batch = build_event_batch(rows, Some(fields.clone()), None)?;
        Ok(rtdb_format::hll::from_event_batch(&batch, 0..batch.num_rows(), seed)?.remove("name"))
    };
    assert_eq!(written.get("name").cloned(), sketch(&rows[1..])?);
    assert_ne!(sketch(&rows)?, sketch(&rows[1..])?);
    Ok(())
}

#[tokio::test]
async fn an_erasure_rewrite_recomputes_the_bounds_and_bloom_its_erased_rows_set() -> Result<()> {
    use rtdb_format::{bloom::BloomFilter, metadata::MetadataNode};
    use rtdb_fold_core::erasure::{EraseMark, LineageErasures};
    use rtdb_storage_encoding::coord::Version;

    let memory = MemoryBudget::new(8 << 20);
    let compactor = SegmentCompactor::new(
        OWNER,
        rtdb_unit_store::memory::writer(),
        Arc::new(rtdb_fold_persisted::PartitionState::empty(rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys())?),
        Arc::clone(&memory),
        MergeConfig::new(std::env::temp_dir()),
        rtdb_effects::system::monotonic(),
    )?;
    let fields = StructFields::from([
        ("value".into(), LogicalType::Scalar(ScalarType::I64)), ("name".into(), LogicalType::Scalar(ScalarType::Utf8)),
    ]);
    let row = |n: u8, value: i64, name: &str| StoredEvent {
        position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([n; 16]),
        system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([("value".into(), Value::I64(value)), ("name".into(), Value::Utf8(name.into()))])),
    };
    let rows = [row(1, -100, "lowest"), row(2, 5, "kept"), row(3, 7, "kept"), row(4, 100, "highest")];
    let batch = build_event_batch(&rows, Some(fields.clone()), None)?;
    let bytes: Arc<[u8]> = rtdb_ipc::write_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30))?.into();
    let plan = MergePlan {
        tasks: vec![planner::Task::single(vec![planner::Page { segment: 0, page: 0, times: Default::default() }])],
        source_precedence: vec![0],
    };
    let schema = OutputSchema { put: Some(Arc::new(fields)), iid_encoding: None, recency: false, include_origins: false, include_units: false, include_retry_horizons: false, positions: EventPositionLayout::Unpositioned, redacted_leg: false };
    let table = TableRef::new("public", "docs");
    let mut erased = LineageErasures::default();
    erased.erase_through(&table, Iid([1; 16]), EraseMark { time: Timestamp(10), version: 0, ordinal: u64::MAX });
    erased.erase_through(&table, Iid([4; 16]), EraseMark { time: Timestamp(10), version: 0, ordinal: u64::MAX });
    erased.read_own_through(Some(5));
    let input = crate::job::tests::input(1, rtdb_format::trie::FileClass::Current, None);
    assert!(input.admitted() < Version(5), "the input is tainted by the erase");
    let data = PrimaryReader { published: false, _opening: memory.reserve(bytes.len())?, reader: EventFile::Arrow(ArrowFile::open(Arc::clone(&bytes), None)?) };
    let mut inputs = vec![InputSegment { name: input_name(1), data_key: input_key(1), data, key: TrieKey::l0(Version(3))?, cap: None, data_digest: [0; 32], rows: None, units: Default::default(), unread: None }];
    let job = CompactionJob {
        table, base: Version(5), inputs: vec![input], part: Vec::new(),
        output: TrieKey::compacted(1, None, Vec::new(), [&inputs[0].key])?, recency_mode: RecencyMode::Preserve,
        absorbs_erase: Some(Version(5)), horizon: None, certifies_pruning: false, retry_floor: None, dropped_below: None, mask: Some(Arc::new(erased)), purge: None,
    };
    let initial = MergeOutput::pending(spill_region(u64::MAX), None, &[], schema);
    let output = compactor.merge_tasks(&job, &mut inputs, &plan, initial, None, None, &CancellationToken::new()).await?.outputs;
    let [current] = <[MergeOutput; 1]>::try_from(output).ok().expect("expected one current output");
    let normalized = current.normalize(&rtdb_storage_encoding::id::TableRef::new("public", "rows"), &MergeConfig::new(std::env::temp_dir()), &memory, rtdb_keys::memory::stats_seed(), &CancellationToken::new())?;
    let metadata = MetadataFile::read_reader(normalized.metadata.open().map_err(crate::invalid)?)?;
    let leaves: Vec<_> = metadata.nodes().iter()
        .filter_map(|node| match node { MetadataNode::Leaf { columns, .. } => Some(columns), _ => None }).collect();
    let [columns] = leaves.as_slice() else { panic!("expected one page") };
    let statistics = columns.statistics()?;
    let value = statistics.root_column("value").expect("the page records its value column");
    assert_eq!((value.bound("numbers", "min"), value.bound("numbers", "max")), (Some(5.0), Some(7.0)),
        "the bounds the erased rows set are recomputed from the rows that remain");
    let name = statistics.root_column("name").and_then(|column| column.bloom()).expect("the page records a bloom of its names");
    let bloom = BloomFilter::from_bytes(name)?;
    assert!(bloom.contains_value(&Value::Utf8("kept".into()), rtdb_keys::memory::stats_seed())?);
    for erased in ["lowest", "highest"] {
        assert!(!bloom.contains_value(&Value::Utf8(erased.into()), rtdb_keys::memory::stats_seed())?, "the bloom no longer holds {erased}");
    }
    Ok(())
}

fn versions(operations: &[(i64, StoredOperation)]) -> Vec<StoredEvent> {
    operations.iter().map(|(time, operation)| StoredEvent {
        position: None, origin: None, commit_position: 0, entity_key: None,
        iid: Iid([0; 16]), system_from: Timestamp(*time), valid_time: Interval::ALL, recency: None, operation: operation.clone(),
    }).collect()
}

#[test]
fn a_pruning_merge_keeps_whole_only_the_rows_an_archived_run_holds_from_before_the_horizon() {
    let row = |id: u8, times: &[i64]| -> Vec<StoredEvent> {
        times.iter().map(|time| StoredEvent { iid: Iid([id; 16]), ..versions(&[(*time, StoredOperation::DELETE)]).remove(0) }).collect()
    };
    let read = row(1, &[2, 3]).iter().chain(&row(2, &[2, 3])).chain(&row(3, &[1, 2, 4]))
        .map(|event| (event.header().version(), event.valid_time.lower())).collect();
    let mut histories = BTreeMap::from([
        (Iid([1; 16]), row(1, &[1, 2, 3])), (Iid([2; 16]), row(2, &[2, 3])), (Iid([3; 16]), row(3, &[1, 2, 3, 4])),
    ]);
    let later = keep_rows_held_outside(&mut histories, &read, Timestamp(3));
    assert_eq!(histories, BTreeMap::from([(Iid([1; 16]), row(1, &[1, 2, 3]))]));
    assert_eq!(later, BTreeMap::from([(Iid([3; 16]), row(3, &[3]))]), "the version that starts at the horizon is still told");
}

#[test]
fn archived_fragments_are_judged_by_version_and_valid_start_on_both_sides_of_the_horizon() -> Result<()> {
    let mut row = versions(&[
        (i64::MAX, StoredOperation::DELETE), (0, StoredOperation::DELETE), (0, StoredOperation::DELETE),
        (0, StoredOperation::DELETE), (i64::MIN, StoredOperation::DELETE),
    ]);
    row[1].commit_position = 1;
    row[2].valid_time = Interval::from_micros(1, 2)?;
    let identity = |event: &StoredEvent| (event.header().version(), event.valid_time.lower());
    for _ in 0..row.len() {
        row.rotate_left(1);
        for mask in 0_u32..(1 << row.len()) {
            let read: BTreeSet<_> = row.iter().enumerate().filter(|(i, _)| mask & (1_u32 << *i) != 0)
                .map(|(_, event)| identity(event)).collect();
            let missing: Vec<_> = row.iter().filter(|event| !read.contains(&identity(event))).cloned().collect();
            for floor in [i64::MIN, 0, 1, i64::MAX] {
                let mut held = BTreeMap::from([(row[0].iid, row.clone())]);
                let later = keep_rows_held_outside(&mut held, &read, Timestamp(floor));
                if missing.iter().any(|event| event.system_from.0 < floor) {
                    assert_eq!(held[&row[0].iid], row);
                    assert!(later.is_empty());
                } else {
                    assert!(held.is_empty());
                    assert_eq!(later.get(&row[0].iid).map_or(&[][..], Vec::as_slice), missing.as_slice());
                }
            }
        }
    }
    Ok(())
}

#[test]
fn pruning_reuses_complete_histories_and_stably_joins_outputs_with_later_archive_events() -> Result<()> {
    let event = |id, time| StoredEvent { iid: Iid([id; 16]), ..versions(&[(time, StoredOperation::DELETE)]).remove(0) };
    let whole = BTreeMap::from([(Iid([1; 16]), vec![event(1, 5), event(1, 1)])]);
    let fragment = StoredEvent { valid_time: Interval::from_micros(3, 5)?, ..event(2, 4) };
    let later = BTreeMap::from([(Iid([2; 16]), vec![fragment.clone()]), (Iid([3; 16]), vec![event(3, 4)])]);
    let before = whole[&Iid([1; 16])].as_ptr();
    let mut histories = RowHistories::new();
    add_output_history(&mut histories, &whole, &[event(1, 5), event(2, 4), event(2, 1)]);
    add_output_history(&mut histories, &whole, &[event(1, 1), event(2, 6)]);
    assert_eq!(histories, BTreeMap::from([(Iid([2; 16]), vec![event(2, 4), event(2, 1), event(2, 6)])]));
    complete_histories(&mut histories, whole, later);
    assert_eq!(histories[&Iid([1; 16])].as_ptr(), before);
    assert_eq!(histories[&Iid([3; 16])], [event(3, 4)]);
    assert_eq!(histories[&Iid([2; 16])], [event(2, 6), event(2, 4), fragment, event(2, 1)]);
    Ok(())
}

#[tokio::test]
async fn compaction_keeps_versions_superseded_at_the_time_floor() -> Result<()> {
    use rtdb_storage_encoding::{position::TxId, time::EventPosition};

    let rows = versions(&[(40, StoredOperation::DELETE), (20, StoredOperation::DELETE), (10, StoredOperation::DELETE)]);
    assert_eq!(merged_under(&rows, None).await?, rows, "without a horizon every version is kept");
    assert_eq!(merged_under(&rows, Some(Timestamp(25))).await?, rows[..2],
        "a read at 25 or later sees the version from 20 or the one from 40, never the one from 10");
    assert_eq!(merged_under(&rows, Some(Timestamp(20))).await?, rows);
    assert_eq!(merged_under(&rows, Some(Timestamp(19))).await?, rows, "a read at 19 still sees the version from 10");
    let mut tied = versions(&[(20, StoredOperation::DELETE), (20, StoredOperation::DELETE), (10, StoredOperation::DELETE)]);
    for (row, version) in tied.iter_mut().zip([3, 2, 1]) {
        row.position = Some(EventPosition { transaction: TxId(version), ordinal: 1 });
    }
    assert_eq!(merged_under(&tied, Some(Timestamp(20))).await?, tied);
    assert_eq!(merged_under(&tied, Some(Timestamp(21))).await?, tied[..1]);
    Ok(())
}

#[tokio::test]
async fn retained_reader_and_fork_need_different_versions_across_delete_and_reinsert() -> Result<()> {
    let put = |stock| StoredOperation::Put(StructFields::from([("stock".into(), Value::I64(stock))]));
    let rows = versions(&[(40, put(3)), (30, StoredOperation::DELETE), (20, put(1)), (10, put(2))]);
    let fork = ForkCap { at: 2, position: 2, system_time: Timestamp(20), valid_time: None };
    for (cap, horizon, expected) in [
        (None, 15, &rows[..]),
        (None, 20, &rows[..]),
        (None, 25, &rows[..3]),
        (None, 35, &rows[..2]),
        (None, 45, &rows[..1]),
        (Some(fork), 15, &rows[2..]),
        (Some(fork), 25, &rows[2..3]),
    ] {
        let merged = merged_by(&rows, cap, |job| {
            job.table = TableRef::new("public", "stock");
            job.horizon = Some(Timestamp(horizon));
        }).await?;
        assert_eq!(merged, expected, "cap {cap:?}, horizon {horizon}");
    }
    Ok(())
}

#[tokio::test]
async fn a_capped_input_rewrite_excludes_later_versions_at_the_caps_time() -> Result<()> {
    use rtdb_storage_encoding::{position::TxId, time::EventPosition};

    let mut rows = versions(&[(20, StoredOperation::DELETE), (20, StoredOperation::DELETE)]);
    for (row, version) in rows.iter_mut().zip([3, 2]) {
        row.position = Some(EventPosition { transaction: TxId(version), ordinal: 1 });
    }
    let cap = ForkCap { at: 3, position: 2, system_time: Timestamp(20), valid_time: None };
    assert_eq!(merged_capped(&rows, None, Some(cap)).await?, merged_under(&rows[1..], None).await?);
    Ok(())
}

#[tokio::test]
async fn a_capped_input_merges_as_if_its_assertions_above_the_cap_were_never_written_and_keeps_its_erases() -> Result<()> {
    let rows = versions(&[
        (50, StoredOperation::DELETE), (40, StoredOperation::Erase), (20, StoredOperation::DELETE), (10, StoredOperation::DELETE),
    ]);
    let cap = |time| Some(ForkCap { at: 3, position: 1, system_time: Timestamp(time), valid_time: None });
    for horizon in [None, Some(Timestamp(45)), Some(Timestamp(15))] {
        assert_eq!(merged_capped(&rows, horizon, cap(20)).await?, merged_under(&rows[1..], horizon).await?,
            "under {horizon:?}, the assertion at 50 is the parent's after the cut and the erase at 40 still reaches the fork");
    }
    assert_eq!(merged_capped(&rows, None, cap(5)).await?, merged_under(&rows[1..2], None).await?,
        "a cap below every assertion leaves only the erase");
    Ok(())
}

#[tokio::test]
async fn a_horizon_keeps_a_finite_valid_version_still_current_in_system_time() -> Result<()> {
    let mut rows = versions(&[(10, StoredOperation::DELETE)]);
    rows[0].valid_time = Interval::from_micros(1, 5)?;
    assert_eq!(merged_under(&rows, Some(Timestamp(25))).await?, rows);
    Ok(())
}

#[tokio::test]
async fn a_horizon_requires_supersession_of_every_valid_slice() -> Result<()> {
    let mut rows = versions(&[(20, StoredOperation::DELETE), (10, StoredOperation::DELETE)]);
    rows[0].valid_time = Interval::from_micros(2, 5)?;
    rows[1].valid_time = Interval::from_micros(1, 5)?;
    assert_eq!(merged_under(&rows, Some(Timestamp(25))).await?, rows);

    rows[0].valid_time = rows[1].valid_time;
    assert_eq!(merged_under(&rows, Some(Timestamp(25))).await?, rows[..1]);
    Ok(())
}

#[tokio::test]
async fn a_horizon_lowered_to_a_holds_floor_keeps_the_versions_the_hold_reads() -> Result<()> {
    let rows = versions(&[(40, StoredOperation::DELETE), (20, StoredOperation::DELETE), (10, StoredOperation::DELETE)]);
    assert_eq!(merged_under(&rows, Some(Timestamp(15))).await?, rows,
        "under a history floor of 25 and a hold decided under a floor of 15, the version a read at 15 sees survives");
    Ok(())
}

#[tokio::test]
async fn a_horizon_above_an_erase_keeps_its_marker() -> Result<()> {
    let rows = versions(&[(30, StoredOperation::DELETE), (20, StoredOperation::Erase), (10, StoredOperation::DELETE)]);
    let merged = merged_under(&rows, Some(Timestamp(35))).await?;
    assert!(merged.contains(&rows[1]), "the erase marker masks older files' versions until they are rewritten");
    assert!(merged.contains(&rows[0]), "the version in force at the horizon is kept");
    assert!(!merged.contains(&rows[2]));
    Ok(())
}

#[tokio::test]
async fn an_erase_marker_above_the_horizon_survives_a_rewrite_of_its_newer_file_while_an_older_file_holds_an_earlier_event() -> Result<()> {
    // The older file's version from 10 is in no input: only the marker in the newer file masks it.
    let newer = versions(&[(30, StoredOperation::DELETE), (20, StoredOperation::Erase)]);
    let merged = merged_under(&newer, Some(Timestamp(35))).await?;
    assert!(merged.contains(&newer[1]), "the marker survives while an older file still holds an earlier event");
    assert!(merged.contains(&newer[0]));
    Ok(())
}

#[tokio::test]
async fn an_erase_goes_only_behind_a_newer_one_that_hides_the_same_rows_of_an_unread_file() -> Result<()> {
    let read = versions(&[(30, StoredOperation::Erase), (20, StoredOperation::Erase)]);
    let merged = merged_under(&read, None).await?;
    assert_eq!(merged, read[..1]);
    let unread = versions(&[(10, StoredOperation::DELETE)]);
    let joined: Vec<_> = merged.into_iter().chain(unread).collect();
    assert_eq!(merged_under(&joined, None).await?, read[..1], "the older file's version stays hidden");
    Ok(())
}

#[test]
fn default_compaction_spill_has_no_fixed_disk_quota() {
    let previous_limit = 16 * 1024 * 1024 * 1024;
    let spill = spill_region(MergeConfig::new(std::env::temp_dir()).temporary_byte_limit);
    assert!(spill.check_capacity(previous_limit + 1).is_ok());
}

#[test]
fn a_memory_refusal_is_recognised_by_its_kind_not_its_code() {
    let refused = MemoryBudget::new(1).reserve(2).map(drop);
    assert_eq!(if_memory_available(refused).unwrap(), None);
    let storage = rtdb_value::error::Anomaly::from_code(rtdb_value::error::Code::new("rtdb.storage/memory-limit", rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)), "full");
    assert_eq!(if_memory_available::<()>(Err(storage)).unwrap(), None);
    let code_only = rtdb_value::error::Anomaly::from_code(rtdb_value::error::Code::new("rtdb/memory-budget-exceeded", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)), "a code alone is not a refusal");
    assert_eq!(if_memory_available::<()>(Err(code_only)).unwrap_err().code.name, "rtdb/memory-budget-exceeded");
    assert!(MemoryBudget::new(1).try_reserve(2).is_none());
}

/// `bytes` published as a sealed unit on a memory leaf, its key, and what a catalog entry records of it.
async fn published_input(bytes: Bytes) -> Result<(Arc<rtdb_unit_store::unit_store::UnitStore>, ObjectKey, rtdb_store::ExpectedObject)> {
    let store = rtdb_unit_store::memory::writer();
    let key = ObjectKey::new("~objects/merge/data.arrow")?;
    let name = rtdb_unit_contract::unit_name::UnitName::new(key.clone())?;
    let stored = store.put_unit(&name, &rtdb_format::ipc::pages::ARROW_FILE, bytes).await?;
    assert!(stored.sealed.unwrap().pages >= 3);
    Ok((store, key, rtdb_store::ExpectedObject { sha256: stored.sha256, length: Some(stored.length) }))
}

#[tokio::test]
async fn compaction_primary_inputs_spill_at_the_shared_cap_and_release_bytes_before_output() -> Result<()> {
    let fields = StructFields::from([("value".into(), LogicalType::Scalar(ScalarType::I64))]);
    let event = StoredEvent {
        position: None, origin: None, commit_position: 0, iid: Iid([1; 16]), entity_key: None,
        system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([("value".into(), Value::I64(17))])),
    };
    let page = build_event_batch(&[event], Some(fields.clone()), None)?;
    let bytes = Bytes::from(rtdb_ipc::write_file(page.schema_ref(), std::slice::from_ref(&page), &rtdb_budget::memory::MemoryBudget::new(1 << 30))?);
    let size = bytes.len();
    let (store, key, object) = published_input(bytes).await?;
    let spill = spill_region(SpillRegion::sealed_size_for(size as u64).unwrap());
    let memory = MemoryBudget::new(8 << 20);
    let retained = memory.scope_with_limit(size);
    let cancellation = CancellationToken::new();
    let first = PrimaryData::stored(store.as_ref(), &key, Some(&object), &spill, size as u64, &memory, &retained, &cancellation).await?;
    assert!(spill.check_capacity(size as u64).is_ok());
    let second = PrimaryData::stored(store.as_ref(), &key, Some(&object), &spill, size as u64, &memory, &retained, &cancellation).await?;
    let mut first = first.read(&memory, &cancellation, Ok)?;
    let mut second = second.read(&memory, &cancellation, Ok)?;
    assert!(spill.check_capacity(1).is_err());
    assert_eq!(retained.used_bytes(), size);

    let batch = read_event_page(&mut first.reader, 0, &memory)?;
    let spilled = read_event_page(&mut second.reader, 0, &memory)?;
    assert_eq!(batch.as_record_batch(), spilled.as_record_batch());
    let events = EventBatch::new(batch.as_record_batch().clone())?.page_events()?;
    let output = copy_compaction_batch(&events, Some(fields), None, false, false, None, &memory)?;
    drop((first, second, batch, spilled));
    assert!(spill.check_capacity(size as u64).is_ok());
    assert_eq!(retained.used_bytes(), size);
    drop(events);
    assert_eq!(retained.used_bytes(), 0);
    assert_eq!(EventBatch::new(output.as_record_batch().clone())?.header(0)?.system_from, Timestamp(10));
    drop(output);
    assert_eq!(memory.used_bytes(), 0);
    Ok(())
}

#[tokio::test]
async fn primary_input_replays_its_consumer_from_spill_after_memory_pressure() -> Result<()> {
    let page = build_event_batch(&[StoredEvent {
        position: None, origin: None, commit_position: 0, iid: Iid([1; 16]), entity_key: None,
        system_from: Timestamp(10), valid_time: Interval::ALL, recency: None, operation: StoredOperation::DELETE,
    }], None, None)?;
    let bytes = Bytes::from(rtdb_ipc::write_file(page.schema_ref(), std::slice::from_ref(&page), &rtdb_budget::memory::MemoryBudget::new(1 << 30))?);
    let size = bytes.len();
    let (store, key, object) = published_input(bytes).await?;
    let spill = spill_region(SpillRegion::sealed_size_for(size as u64).unwrap());
    let memory = MemoryBudget::new(8 << 20);
    let retained = primary_data_budget(&memory);
    let cancellation = CancellationToken::new();
    let data = PrimaryData::stored(store.as_ref(), &key, Some(&object), &spill, size as u64,
        &memory, &retained, &cancellation).await?;
    let mut attempts = 0;
    data.read(&memory, &cancellation, |mut input| {
        attempts += 1;
        let batch = read_event_page(&mut input.reader, 0, &memory)?;
        if attempts == 1 {
            assert!(spill.check_capacity(size as u64).is_ok());
            assert_eq!(retained.used_bytes(), size);
            memory.reserve(memory.limit_bytes() - memory.used_bytes() + 1)?;
        }
        assert!(spill.check_capacity(1).is_err());
        assert_eq!(retained.used_bytes(), 0);
        let header = EventBatch::new(batch.as_record_batch().clone())?.header(0)?;
        assert_eq!(header.op, EventOp::Delete);
        assert_eq!(header.system_from, Timestamp(10));
        Ok(())
    })?;
    assert_eq!(attempts, 2);
    assert!(spill.check_capacity(size as u64).is_ok());
    assert_eq!(memory.used_bytes(), 0);
    Ok(())
}

#[tokio::test]
async fn an_input_that_is_downloaded_is_held_to_its_published_digest() -> Result<()> {
    let page = build_event_batch(&[StoredEvent {
        position: None, origin: None, commit_position: 0, iid: Iid([1; 16]), entity_key: None,
        system_from: Timestamp(10), valid_time: Interval::ALL, recency: None, operation: StoredOperation::DELETE,
    }], None, None)?;
    let bytes = Bytes::from(rtdb_ipc::write_file(page.schema_ref(), std::slice::from_ref(&page), &rtdb_budget::memory::MemoryBudget::new(1 << 30))?);
    let size = bytes.len() as u64;
    let (store, key, object) = published_input(bytes).await?;
    let another = rtdb_store::ExpectedObject { sha256: [7; 32], ..object };
    let memory = MemoryBudget::new(8 << 20);
    let nothing_retained = memory.scope_with_limit(0);
    let spill = spill_region(SpillRegion::sealed_size_for(size).unwrap());
    let cancellation = CancellationToken::new();
    let data = PrimaryData::stored(store.as_ref(), &key, Some(&object), &spill, size, &memory, &nothing_retained, &cancellation).await?;
    assert!(matches!(data, PrimaryData::Spilled { published: true, .. }));
    drop(data);
    assert!(PrimaryData::stored(store.as_ref(), &key, Some(&another), &spill, size, &memory, &nothing_retained, &cancellation).await.is_err());
    assert!(open_metadata(&store, &key, &another, &spill, size, &memory, &nothing_retained, &cancellation, None).await.is_err());
    assert!(spill.check_capacity(size).is_ok(), "what was refused is not kept");
    assert_eq!(memory.used_bytes(), 0);
    Ok(())
}

#[tokio::test]
async fn an_input_with_a_page_that_its_metadata_leaves_out_is_a_corrupt_object() -> Result<()> {
    let pages = [1, 2].map(|id| build_event_batch(&[StoredEvent {
        position: None, origin: None, commit_position: 0, iid: Iid([id; 16]), entity_key: None,
        system_from: Timestamp(10), valid_time: Interval::ALL, recency: None, operation: StoredOperation::DELETE,
    }], None, None).unwrap());
    let mut built = rtdb_format::metadata::MetadataBuilder::new(false, true, rtdb_keys::memory::stats_seed());
    built.write_leaf(&pages[0])?;
    let bytes = Bytes::from(built.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS)?.0.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30))?);
    let size = bytes.len() as u64;
    let (store, key, object) = published_input(bytes).await?;
    let memory = MemoryBudget::new(8 << 20);
    let metadata = open_metadata(&store, &key, &object, &spill_region(0), size, &memory, &memory.scope_with_limit(1 << 20),
        &CancellationToken::new(), None).await?;
    for (held, whole) in [(&pages[..], false), (&pages[..1], true)] {
        let bytes: Arc<[u8]> = rtdb_format::parquet::write_parquet_file(pages[0].schema_ref(), held, &rtdb_budget::memory::MemoryBudget::new(1 << 30))?.into();
        let mut data = PrimaryReader {
            published: true, _opening: memory.reserve(bytes.len())?, reader: EventFile::open_with_format(bytes, DataFormat::Parquet)?,
        };
        let refused = data.hold_to(&metadata, &memory).err();
        assert_eq!(refused.is_none(), whole);
        assert!(refused.is_none_or(|error| error.has_detail(public::CORRUPT_OBJECT)));
    }
    Ok(())
}

/// A store of the sealed units of a memory leaf read through `cache`, holding `bytes` published as the unit `key`.
async fn disk_cached_unit(cache: &Arc<rtdb_read_tiers::DiskCache>, key: &ObjectKey, bytes: Bytes) -> Result<Arc<UnitStore>> {
    let units = rtdb_unit_store::memory::units().with_disk_cache(Arc::clone(cache), ObjectKey::new("db")?);
    rtdb_unit_store::memory::publisher(&units, rtdb_keys::names::LineageId([4; 16]))
        .put_unit(&rtdb_unit_contract::unit_name::UnitName::new(key.clone())?, &rtdb_format::ipc::pages::ARROW_FILE, bytes).await?;
    Ok(Arc::new(units))
}

#[tokio::test(flavor = "multi_thread")]
async fn cached_compaction_pages_retain_one_funded_window_after_refill() -> Result<()> {
    let runtime = rtdb_effects::system::monotonic();
    use arrow_array::{ArrayRef, RecordBatch, StringArray};

    let page = |value: &str| RecordBatch::try_from_iter([("value", Arc::new(StringArray::from(vec![value])) as ArrayRef)]).map_err(crate::invalid);
    let first = page("first")?;
    let second = page("second")?;
    let crossing = page(&"x".repeat(INPUT_WINDOW_BYTES as usize))?;
    let last = page("last")?;
    let options = rtdb_arrow_ipc::writer::IpcWriteOptions::try_new(64, false, rtdb_arrow_ipc::MetadataVersion::V5).map_err(crate::invalid)?;
    let mut writer = rtdb_arrow_ipc::writer::FileWriter::try_new_with_options(Vec::new(), first.schema_ref(), options).map_err(crate::invalid)?;
    for page in [&first, &second, &crossing, &last] { writer.write(page).map_err(crate::invalid)?; }
    let bytes = Bytes::from(writer.into_inner().map_err(crate::invalid)?);
    let size = bytes.len() as u64;
    let tail_bytes = (size - INPUT_WINDOW_BYTES) as usize;
    let key = ObjectKey::new("~objects/merge/data.arrow")?;
    let directory = tempfile::tempdir().map_err(crate::invalid)?;
    let cache = rtdb_read_tiers::DiskCache::open(directory.path().join("cache"), 16 << 20, MemoryBudget::new(16 << 20), rtdb_effects::system::monotonic())?;
    let store = disk_cached_unit(&cache, &key, bytes).await?;
    let memory = MemoryBudget::new(32 << 20);
    let window_bytes = INPUT_WINDOW_BYTES as usize;
    let retained = primary_data_budget(&memory);
    let cancellation = CancellationToken::new();
    let spill = spill_region(0);

    for full_window_declined in [false, true] {
        let occupied = full_window_declined.then(|| retained.reserve(1)).transpose()?;
        let earlier_pages_retained = if full_window_declined { 0 } else { window_bytes };
        let last_page_retained = if full_window_declined { tail_bytes } else { 0 };
        let occupied_bytes = usize::from(full_window_declined);
        let data = PrimaryData::cached(&store, &key, None, &spill, size, &memory, &retained, &cancellation, &runtime).await?;
        assert!(matches!(data, PrimaryData::Ranged(_)));
        let (first_read, second_read, crossing_read, last_read) = {
            let memory = Arc::clone(&memory);
            let cancellation = cancellation.clone();
            bijection_effects::run_offloaded(runtime.as_ref(), move || data.read(&memory, &cancellation, |mut input| {
                let first = read_event_page(&mut input.reader, 0, &memory)?;
                let second = read_event_page(&mut input.reader, 1, &memory)?;
                let crossing = read_event_page(&mut input.reader, 2, &memory)?;
                let last = read_event_page(&mut input.reader, 3, &memory)?;
                Ok((first, second, crossing, last))
            })).await?
        };
        let expected_retained = earlier_pages_retained + last_page_retained + occupied_bytes;
        assert_eq!(retained.used_bytes(), expected_retained);
        assert_eq!(first_read.as_record_batch(), &first);
        assert_eq!(second_read.as_record_batch(), &second);
        assert_eq!(crossing_read.as_record_batch(), &crossing);
        assert_eq!(last_read.as_record_batch(), &last);
        drop(first_read);
        assert_eq!(retained.used_bytes(), expected_retained);
        drop(second_read);
        assert_eq!(retained.used_bytes(), last_page_retained + occupied_bytes);
        drop(last_read);
        assert_eq!(retained.used_bytes(), occupied_bytes);
        drop((crossing_read, occupied));
        assert_eq!(memory.used_bytes(), 0);
    }
    cache.close_and_wait().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn an_input_too_large_to_retain_is_read_through_a_store_that_keeps_its_scan_ranges_without_a_spill() -> Result<()> {
    let runtime = rtdb_effects::system::monotonic();
    let fields = StructFields::from([("value".into(), LogicalType::Scalar(ScalarType::Utf8))]);
    let event = StoredEvent {
        position: None, origin: None, commit_position: 0, iid: Iid([1; 16]), entity_key: None,
        system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([("value".into(), Value::Utf8("x".repeat(3 << 20)))])),
    };
    let page = build_event_batch(&[event], Some(fields), None)?;
    let bytes = Bytes::from(rtdb_ipc::write_file(page.schema_ref(), std::slice::from_ref(&page), &rtdb_budget::memory::MemoryBudget::new(1 << 30))?);
    let key = ObjectKey::new("~objects/merge/data.arrow")?;
    let directory = tempfile::tempdir().unwrap();
    let cache = rtdb_read_tiers::DiskCache::open(directory.path().join("cache"), 64 << 20, MemoryBudget::new(64 << 20), rtdb_effects::system::monotonic()).unwrap();
    let store = disk_cached_unit(&cache, &key, bytes.clone()).await?;
    assert!(store.keeps_scan_ranges(&key));
    let memory = MemoryBudget::new(64 << 20);
    let retained = primary_data_budget(&memory);
    let cancellation = CancellationToken::new();
    let spill = spill_region(0);

    let data = PrimaryData::cached(&store, &key, None, &spill, bytes.len() as u64, &memory, &retained, &cancellation, &runtime).await?;
    assert!(matches!(data, PrimaryData::Ranged(_)));
    let batch = {
        let memory = Arc::clone(&memory);
        let cancellation = cancellation.clone();
        bijection_effects::run_offloaded(runtime.as_ref(), move || {
            data.read(&memory, &cancellation, |mut input| read_event_page(&mut input.reader, 0, &memory))
        }).await?
    };
    let mut expected = ArrowFile::open(Arc::from(bytes.as_ref()), None)?;
    assert_eq!(batch.as_record_batch(), &expected.read_page(0)?);
    drop(batch);
    assert_eq!(memory.used_bytes(), 0);

    assert!(matches!(PrimaryData::cached(&store, &key, None, &spill, bytes.len() as u64, &memory, &memory.scope_with_limit(bytes.len()), &cancellation, &runtime).await?,
        PrimaryData::Retained { .. }), "an input that fits the retained budget is still retained");
    cache.close_and_wait().await;
    Ok(())
}

#[tokio::test]
async fn spanning_leaf_bounds_are_planned_once_and_replayed_in_recency_order() -> Result<()> {
    use rtdb_format::metadata::{LeafColumns, MetadataNode};

    let leaf = |data_page_index| MetadataNode::Leaf { data_page_index, columns: LeafColumns::new(Vec::new()) };
    let file = MetadataFile::from_nodes(vec![
        leaf(0), leaf(1), leaf(2),
        MetadataNode::IidBranch(vec![Some(1), None, Some(2), None]),
        leaf(3), leaf(4), leaf(5),
        MetadataNode::IidBranch(vec![None, Some(5), None, Some(6)]),
        MetadataNode::IidBranch(vec![None, None, Some(7), None]),
        MetadataNode::RecencyBranch(vec![(Timestamp(1), 0), (Timestamp(2), 3), (Timestamp(3), 8), (Timestamp::MAX, 4)]),
    ], true)?;
    let memory = MemoryBudget::new(32 << 20);
    let bytes = Bytes::from(file.write(&memory)?);
    let size = bytes.len() as u64;
    let (store, key, object) = published_input(bytes).await?;
    let input = open_metadata(&store, &key, &object, &spill_region(0), size, &memory, &memory, &CancellationToken::new(), None).await?;
    let tasks = planner::plan(std::slice::from_ref(&input), &[])?;
    let restricted = planner::plan(std::slice::from_ref(&input), &[2])?;
    drop(input);
    assert_eq!(tasks.iter().map(planner::Task::starting_pages).sum::<usize>(), 6);
    let expected: [(Vec<u8>, Vec<usize>); 7] = [
        (vec![0], vec![0, 1, 3]), (vec![1], vec![0, 3]),
        (vec![2, 0], vec![0, 2, 3]), (vec![2, 1], vec![0, 2, 4, 3]),
        (vec![2, 2], vec![0, 2, 3]), (vec![2, 3], vec![0, 2, 5, 3]),
        (vec![3], vec![0, 3]),
    ];
    for (plan, wanted) in [(&tasks, &expected[..]), (&restricted, &expected[2..6]), (&tasks, &expected[..])] {
        let mut carried = std::collections::VecDeque::new();
        assert_eq!(plan.len(), wanted.len());
        for (number, (task, (path, pages))) in plan.iter().zip(wanted).enumerate() {
            let requests = task.requests(number, &mut carried)?;
            assert_eq!(&task.path, path);
            assert_eq!(&requests.iter().map(|request| request.page).collect::<Vec<_>>(), pages);
        }
        assert!(carried.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn compaction_metadata_retains_original_bytes_up_to_the_job_limit() -> Result<()> {
    use rtdb_format::metadata::{LeafColumns, MetadataNode};

    let metadata = MetadataFile::from_nodes(vec![MetadataNode::Leaf {
        data_page_index: 3,
        columns: LeafColumns::new(Vec::new()),
    }], false)?;
    let bytes = Bytes::from(metadata.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30))?);
    let size = bytes.len();
    let (store, key, object) = published_input(bytes.clone()).await?;
    let memory = MemoryBudget::new(8 << 20);
    let retained = memory.scope_with_limit(size);
    let cancellation = CancellationToken::new();
    let spill = spill_region(SpillRegion::sealed_size_for(size as u64).unwrap());
    let first = open_metadata(&store, &key, &object, &spill, size as u64, &memory, &retained, &cancellation, None).await?;
    assert!(spill.check_capacity(size as u64).is_ok());
    assert_eq!(retained.used_bytes(), size);

    let second = open_metadata(&store, &key, &object, &spill, size as u64, &memory, &retained, &cancellation, None).await?;
    assert!(spill.check_capacity(size as u64).is_ok());
    assert_eq!(retained.used_bytes(), size);

    let inputs = [first, second];
    let tasks = planner::plan(&inputs, &[])?;
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].requests(0, &mut Default::default())?.iter().map(|page| (page.segment, page.page)).collect::<Vec<_>>(), [(0, 3), (1, 3)]);
    drop(inputs);
    assert_eq!(retained.used_bytes(), 0);
    assert_eq!(memory.used_bytes(), 0);
    Ok(())
}

#[tokio::test]
async fn compaction_keeps_small_compressed_primary_and_metadata_inputs_without_a_spill() -> Result<()> {
    use arrow_array::RecordBatch;
    use rtdb_arrow_ipc::{CompressionType, writer::{FileWriter, IpcWriteOptions}};
    use rtdb_format::metadata::{LeafColumns, MetadataNode};

    let event = StoredEvent {
        position: None, origin: None, commit_position: 0, iid: Iid([1; 16]), entity_key: None,
        system_from: Timestamp(10), valid_time: Interval::ALL, recency: None, operation: StoredOperation::DELETE,
    };
    let page = build_event_batch(&[event], None, None)?;
    let metadata = MetadataFile::from_nodes(vec![MetadataNode::Leaf {
        data_page_index: 0,
        columns: LeafColumns::new(Vec::new()),
    }], false)?;
    let mut reader = ArrowFile::open(metadata.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30))?.into(), None)?;
    let metadata_page = reader.read_page(0)?;

    let memory = MemoryBudget::new(256 << 20);
    let cancellation = CancellationToken::new();
    for codec in [CompressionType::LZ4_FRAME, CompressionType::ZSTD] {
        let compress = |batch: &RecordBatch| -> Result<Bytes> {
            let options = IpcWriteOptions::default().try_with_compression(Some(codec)).map_err(crate::invalid)?;
            let mut writer = FileWriter::try_new_with_options(Vec::new(), batch.schema_ref(), options).map_err(crate::invalid)?;
            writer.write(batch).map_err(crate::invalid)?;
            let bytes = Bytes::from(writer.into_inner().map_err(crate::invalid)?);
            assert!(!rtdb_ipc::inspect_file(&mut Cursor::new(bytes.as_ref()))?.uncompressed);
            Ok(bytes)
        };
        let data = compress(&page)?;
        let data_len = data.len();
        let (data, key, data_object) = published_input(data).await?;
        let (metadata_store, metadata_key, metadata_object) = published_input(compress(&metadata_page)?).await?;
        let metadata_len = metadata_store.head(&metadata_key).await?.size as usize;
        let data_budget = memory.scope_with_limit(data_len);
        let metadata_budget = memory.scope_with_limit(metadata_len);
        let spill = spill_region(0);

        let input = PrimaryData::stored(data.as_ref(), &key, Some(&data_object), &spill, data_len as u64,
            &memory, &data_budget, &cancellation).await?;
        let mut primary = input.read(&memory, &cancellation, Ok)?;
        let batch = read_event_page(&mut primary.reader, 0, &memory)?;
        let metadata = open_metadata(&metadata_store, &metadata_key, &metadata_object, &spill, metadata_len as u64,
            &memory, &metadata_budget, &cancellation, None).await?;
        let tasks = planner::plan(std::slice::from_ref(&metadata), &[])?;
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].requests(0, &mut Default::default())?[0].page, 0);
        assert_eq!(batch.as_record_batch(), &page);
        assert_eq!(data_budget.used_bytes(), data_len);
        drop((batch, primary, metadata));
        assert_eq!(memory.used_bytes(), 0);
    }
    Ok(())
}

fn page(events: &[StoredEvent]) -> Vec<PageEvent> { EventBatch::new(build_event_batch(events, None, None).unwrap()).unwrap().page_events().unwrap() }

#[test]
fn unique_ordered_l0_events_keep_their_original_intervals() {
    let event = |iid, lower, upper| StoredEvent {
        position: None, origin: None, commit_position: 0, entity_key: None,
        iid: Iid([iid; 16]),
        system_from: Timestamp(100),
        valid_time: Interval::from_micros(lower, upper).unwrap(),
        operation: StoredOperation::DELETE,
        recency: None,
    };
    let mut input = page(&[event(1, 10, 20), event(2, 20, 30)]);
    assert!(!needs_same_time_resolution(&input));
    let (resolved, _charges) = resolve_same_time(&input, &MemoryBudget::new(1 << 20), &mut |_| true).unwrap();
    assert_eq!(
        input.iter().map(EncodedEvent::header).collect::<Vec<_>>(),
        resolved.iter().map(EncodedEvent::header).collect::<Vec<_>>(),
    );
    input[1].iid = input[0].iid;
    assert!(needs_same_time_resolution(&input));
    input[1].iid = Iid([2; 16]);
    input[1].op = EventOp::Erase;
    assert!(needs_same_time_resolution(&input));
    input[1].op = EventOp::Delete;
    input[1].valid_time = Interval::from_micros(10, 10).unwrap();
    assert!(needs_same_time_resolution(&input));
    input[1].valid_time = Interval::ALL;
    input[1].system_from = Timestamp::MAX;
    assert!(needs_same_time_resolution(&input));
}

fn spill(schema: OutputSchema, memory: &Arc<MemoryBudget>) -> MergeOutput {
    let mut output = MergeOutput::pending(spill_region(u64::MAX), None, &[], schema);
    output.start_spill(memory, &CancellationToken::new()).unwrap();
    output
}

fn spilled_pages(output: &MergeOutput) -> &SpilledFile {
    let MergePages::Spilled(file) = &output.pages else { panic!("expected spilled pages") };
    file
}

fn normalized_contents(output: layout::Normalized) -> (Arc<[u8]>, MetadataFile) {
    (output.data.read_all().unwrap().into(), MetadataFile::read_reader(output.metadata.open().unwrap()).unwrap())
}

fn decoded_compaction_pages(data: Arc<[u8]>) -> Vec<Vec<([u8; 32], Option<Timestamp>)>> {
    let mut reader = ArrowFile::open(data, None).unwrap();
    (0..reader.page_count()).map(|index| {
        let page = EventBatch::new(reader.read_page(index).unwrap()).unwrap();
        (0..page.len()).map(|index| {
            let event = page.read_event(index).unwrap();
            (event.retained_history_fingerprint().unwrap(), event.recency)
        }).collect()
    }).collect()
}

fn assert_decoded_metadata_eq(actual: &MetadataFile, expected: &MetadataFile) {
    use rtdb_format::metadata::MetadataNode;

    assert_eq!(actual.schema(), expected.schema());
    assert_eq!(actual.nodes().len(), expected.nodes().len());
    for (actual, expected) in actual.nodes().iter().zip(expected.nodes()) {
        match (actual, expected) {
            (MetadataNode::Leaf { data_page_index: actual_index, columns: actual_columns },
                MetadataNode::Leaf { data_page_index: expected_index, columns: expected_columns }) => {
                assert_eq!(actual_index, expected_index);
                assert_eq!(serde_json::to_value(actual_columns.values().unwrap()).unwrap(),
                    serde_json::to_value(expected_columns.values().unwrap()).unwrap());
            }
            _ => assert_eq!(actual, expected),
        }
    }
}

#[test]
fn retained_compaction_pages_match_spill_geometry_and_event_witnesses() {
    use rtdb_storage_encoding::{time::{EventOrigin, EventPosition}, coord::Version, position::TxId};
    use rtdb_storage_encoding::logical::TimeUnit;

    let memory = MemoryBudget::new(32 << 20);
    let config = MergeConfig { page_size: 3, ..MergeConfig::new(std::env::temp_dir()) };
    let cancellation = CancellationToken::new();
    let fixed_width = [
        ("day", Value::DateDay(-2)),
        ("millis", Value::DateMilli(-1)),
        ("time", Value::Time { value: 100, unit: TimeUnit::Nanosecond, bit_width: 64 }),
        ("timestamp", Value::instant(-1067, TimeUnit::Nanosecond, "America/New_York")),
        ("duration", Value::Duration { value: -3, unit: TimeUnit::Microsecond }),
        ("uuid", Value::Uuid([0xab; 16])),
        ("fixed_binary", Value::FixedSizeBinary(vec![4, 5, 6])),
    ];
    let mut fields = StructFields::from([
        ("text".into(), LogicalType::Scalar(ScalarType::Utf8).maybe()),
        ("number".into(), LogicalType::Scalar(ScalarType::F64)),
    ]);
    for (name, value) in &fixed_width {
        fields.insert((*name).into(), value.logical_type());
    }
    let schema = OutputSchema {
        put: Some(Arc::new(fields)),
        iid_encoding: None, recency: false,
        include_origins: true, include_units: false, include_retry_horizons: false, positions: EventPositionLayout::Positioned, redacted_leg: false,
    };
    let rows = [
        StoredOperation::Put(StructFields::from([("text".into(), Value::Utf8("a".into())), ("number".into(), Value::F64(-0.0))])),
        StoredOperation::Put(StructFields::from([("text".into(), Value::Null), ("number".into(), Value::F64(1.0))])),
        StoredOperation::DELETE,
        StoredOperation::DELETE,
        StoredOperation::Put(StructFields::from([("text".into(), Value::Utf8("b".into())), ("number".into(), Value::F64(2.0))])),
    ].into_iter().enumerate().map(|(row, mut operation)| {
        if let StoredOperation::Put(document) = &mut operation {
            for (name, value) in &fixed_width {
                document.insert((*name).into(), value.clone());
            }
        }
        StoredEvent {
            iid: Iid([[0, 1, 16, 64, 65][row]; 16]), system_from: Timestamp(10 + row as i64),
            valid_time: Interval::from_micros(row as i64, 100).unwrap(),
            entity_key: None, commit_position: 0,
            origin: (row >= 2).then(|| EventOrigin::at([1; 16], row as u64, Version(1))),
            position: Some(EventPosition { transaction: TxId(1), ordinal: row as u64 }), recency: None, operation,
        }
    }).collect::<Vec<_>>();
    let input = EventBatch::new(build_event_batch(&rows, schema.put.as_deref().cloned(), None).unwrap()).unwrap();
    let events = input.page_events().unwrap();
    assert!(schema.supports_retention());
    for (tasks, lengths) in [
        (vec![(0..3, vec![0])], vec![3]),
        (vec![(0..2, vec![0, 0]), (2..3, vec![0, 1]), (3..5, vec![1])], vec![3, 2]),
    ] {
        let mut retained = MergeOutput::pending(spill_region(u64::MAX), None, &[], schema.clone());
        let mut spilled = spill(schema.clone(), &memory);
        for output in [&mut retained, &mut spilled] {
            for (rows, path) in &tasks {
                output.write(&events[rows.clone()], path, &config, &memory, &cancellation).unwrap();
            }
        }
        assert!(matches!(&retained.pages, MergePages::Retained(pages) if pages.batches.len() == tasks.len()));
        assert!(matches!(spilled.pages, MergePages::Writing(_)));

        let normalize = |mut output: MergeOutput| {
            output.finish(&memory, &cancellation).unwrap();
            normalized_contents(output.normalize(&rtdb_storage_encoding::id::TableRef::new("public", "rows"), &config, &memory, rtdb_keys::memory::stats_seed(), &cancellation).unwrap())
        };
        let (retained_data, retained_meta) = normalize(retained);
        let (spilled_data, spilled_meta) = normalize(spilled);
        assert_eq!(decoded_compaction_pages(Arc::clone(&retained_data)), decoded_compaction_pages(spilled_data));
        assert_decoded_metadata_eq(&retained_meta, &spilled_meta);
        let mut reader = ArrowFile::open(retained_data, None).unwrap();
        assert_eq!(reader.page_count(), lengths.len());
        let mut offset = 0;
        for (index, length) in lengths.into_iter().enumerate() {
            let page = EventBatch::new(reader.read_page(index).unwrap()).unwrap();
            assert_eq!(page.len(), length);
            let observed = (0..length).map(|row| page.read_event(row).unwrap()).collect::<Vec<_>>();
            assert_eq!(observed.as_slice(), &rows[offset..offset + length]);
            offset += length;
        }
        assert_eq!(memory.used_bytes(), 0);
    }
}

#[test]
fn a_merge_leaf_keeps_the_planned_prefix_and_both_recency_extremes() -> Result<()> {
    let rows = [5, -12, 8, 0].map(|time| StoredEvent {
        iid: Iid([0b01101100; 16]), system_from: Timestamp(0), valid_time: Interval::ALL,
        entity_key: None, commit_position: 0, position: None, origin: None,
        operation: StoredOperation::DELETE, recency: Some(Timestamp(time)),
    });
    let events = page(&rows);
    let path = [1, 2, 3, 0].repeat(16);
    let leaf = layout::Leaf::of(0, &path, &events)?;
    assert_eq!(leaf.recency, Some((Timestamp(-12), Timestamp(8))));
    assert_eq!(leaf.rows, events.len());
    assert_eq!(leaf.bytes, events.iter().map(|event| event.stored_bytes().unwrap()).sum::<usize>());
    assert!(layout::Leaf::of(0, &[1, 2, 2], &events).is_err());
    assert!(layout::Leaf::of(0, &[1; 65], &events).is_err());
    assert!(layout::Leaf::of(0, &[], &[]).is_err());
    Ok(())
}

#[test]
fn historical_replay_keeps_all_rows_across_sparse_recency_cells() -> Result<()> {
    use rtdb_format::metadata::MetadataNode;

    const SIX_HOURS: i64 = 6 * 3_600_000_000;
    let memory = MemoryBudget::new(16 << 20);
    let cancel = CancellationToken::new();
    let config = MergeConfig { page_size: 1, ..MergeConfig::new(std::env::temp_dir()) };
    let date = CivilDate::from_ymd(1970, 4, 1).unwrap();
    let schema = OutputSchema {
        put: None, iid_encoding: None, recency: false, include_origins: false, include_units: false, include_retry_horizons: false,
        positions: EventPositionLayout::Unpositioned, redacted_leg: false,
    }.with_recency_layout(Some(date));
    let mut output = MergeOutput::pending(spill_region(16 << 20), Some(date), &[], schema);
    output.start_spill(&memory, &cancel)?;
    let recencies = [0, SIX_HOURS, 3 * SIX_HOURS];
    for start in [0u8, 8, 16, 24] {
        let rows = (start..start + 8).map(|iid| StoredEvent {
            iid: Iid([iid; 16]), system_from: Timestamp(0), valid_time: Interval::ALL,
            entity_key: None, commit_position: 0, position: None, origin: None,
            operation: StoredOperation::DELETE,
            recency: Some(Timestamp(recencies[usize::from(iid) % recencies.len()])),
        }).collect::<Vec<_>>();
        output.write(&page(&rows), &[], &config, &memory, &cancel)?;
    }
    output.finish(&memory, &cancel)?;
    let output = output.normalize(
        &TableRef::new("public", "rows"), &config, &memory, rtdb_keys::memory::stats_seed(), &cancel,
    )?;
    let (data, metadata) = normalized_contents(output);
    let Some(MetadataNode::RecencyBranch(cells)) = metadata.nodes().last() else { panic!("missing recency cells"); };
    assert!(cells.iter().map(|(boundary, _)| boundary.0).eq(recencies));
    let mut reader = ArrowFile::open(data, None)?;
    let mut found = Vec::new();
    for index in 0..reader.page_count() {
        let batch = EventBatch::new(reader.read_page(index)?)?;
        for row in 0..batch.len() {
            let event = batch.read_event(row)?;
            found.push((event.iid.0[0], event.recency.unwrap().0));
        }
    }
    found.sort_unstable();
    assert!(found.into_iter().eq((0u8..32).map(|iid| (iid, recencies[usize::from(iid) % recencies.len()]))));
    Ok(())
}

#[test]
fn retained_historical_subtries_match_spill_with_iid_runs_and_recency_cells() {
    use arrow_array::{RunArray, types::Int32Type};
    use rtdb_format::metadata::MetadataNode;

    const SIX_HOURS: i64 = 6 * 3_600_000_000;
    let memory = MemoryBudget::new(32 << 20);
    let cancellation = CancellationToken::new();
    let date = CivilDate::from_ymd(1970, 1, 5).unwrap();
    let mut previous_layout = None;
    for recency in [false, true] {
        let config = MergeConfig { page_size: if recency { 4 } else { 8 }, ..MergeConfig::new(std::env::temp_dir()) };
        let schema = OutputSchema {
            put: None, iid_encoding: Some(RunEndWidth::I32), recency,
            include_origins: false, include_units: false, include_retry_horizons: false, positions: EventPositionLayout::Unpositioned, redacted_leg: false,
        };
        assert!(schema.supports_retention());
        let mut retained = MergeOutput::pending(spill_region(u64::MAX), Some(date), &[1], schema.clone());
        let mut spilled = MergeOutput::pending(spill_region(u64::MAX), Some(date), &[1], schema);
        spilled.start_spill(&memory, &cancellation).unwrap();
        for task in 0..16u8 {
            let path = vec![1, task / 4, task % 4];
            let iid = Iid([64 + (task << 2); 16]);
            let rows = [2, 1].map(|time| StoredEvent {
                iid, system_from: Timestamp(time), valid_time: Interval::ALL,
                entity_key: None, commit_position: 0, position: None, origin: None,
                operation: StoredOperation::DELETE,
                recency: recency.then_some(Timestamp(if task % 2 == 0 { 0 } else { SIX_HOURS })),
            });
            let events = page(&rows);
            for output in [&mut retained, &mut spilled] {
                output.write(&events, &path, &config, &memory, &cancellation).unwrap();
            }
        }
        let normalize = |mut output: MergeOutput| {
            output.finish(&memory, &cancellation).unwrap();
            normalized_contents(output.normalize(&rtdb_storage_encoding::id::TableRef::new("public", "rows"), &config, &memory, rtdb_keys::memory::stats_seed(), &cancellation).unwrap())
        };
        let (data, meta) = normalize(retained);
        let (spilled_data, spilled_meta) = normalize(spilled);
        let decoded = decoded_compaction_pages(Arc::clone(&data));
        assert_eq!(decoded, decoded_compaction_pages(spilled_data));
        assert_decoded_metadata_eq(&meta, &spilled_meta);

        let mut logical: Vec<_> = decoded.into_iter().flatten().map(|(witness, _)| witness).collect();
        logical.sort_unstable();
        if let Some(previous) = &previous_layout {
            assert_eq!(&logical, previous);
        }
        previous_layout = Some(logical);
        let Some(MetadataNode::IidBranch(root)) = meta.nodes().last() else { panic!("missing subtrie root") };
        assert_eq!(root.as_slice(), &[None, root[1], None, None]);
        let child = &meta.nodes()[root[1].unwrap()];
        if recency {
            let MetadataNode::RecencyBranch(cells) = child else { panic!("missing recency cells") };
            assert!(cells.iter().map(|(boundary, _)| *boundary).eq([Timestamp(0), Timestamp(SIX_HOURS)]));
        } else {
            assert!(matches!(child, MetadataNode::IidBranch(_)));
        }
        let mut data = ArrowFile::open(data, None).unwrap();
        assert_eq!(data.page_count(), if recency { 8 } else { 4 });
        for index in 0..data.page_count() {
            let batch = data.read_page(index).unwrap();
            let iids = batch.column_by_name("_iid").unwrap().as_any().downcast_ref::<RunArray<Int32Type>>().unwrap();
            let ends = if recency { &[2, 4][..] } else { &[2, 4, 6, 8][..] };
            assert_eq!(iids.run_ends().values(), ends);
        }
        assert_eq!(memory.used_bytes(), 0);
    }
}

#[test]
fn flat_compaction_pages_over_the_aggregate_retention_cap_spill_in_task_order() {
    let memory = MemoryBudget::new(64 << 20);
    let config = MergeConfig::new(std::env::temp_dir());
    let cancellation = CancellationToken::new();
    let schema = OutputSchema {
        put: Some(Arc::new(StructFields::from([("blob".into(), LogicalType::Scalar(ScalarType::Binary))]))),
        iid_encoding: None, recency: false,
        include_origins: false, include_units: false, include_retry_horizons: false, positions: EventPositionLayout::Unpositioned, redacted_leg: false,
    };
    assert!(schema.supports_retention());
    for (count, bytes) in [(1, RETAINED_MERGE_BYTES + 1), (2, RETAINED_MERGE_BYTES / 2 + 1)] {
        let mut output = MergeOutput::pending(spill_region(u64::MAX), None, &[], schema.clone());
        let events = (0..count).map(|index| StoredEvent {
            iid: Iid([64 * index as u8; 16]), system_from: Timestamp(1), valid_time: Interval::ALL,
            entity_key: None, commit_position: 0, origin: None, position: None, recency: None,
            operation: StoredOperation::Put(StructFields::from([("blob".into(), Value::Binary(vec![index as u8; bytes]))])),
        }).collect::<Vec<_>>();
        for (index, event) in events.iter().enumerate() {
            let input = EventBatch::new(build_event_batch(std::slice::from_ref(event), schema.put.as_deref().cloned(), None).unwrap()).unwrap();
            output.write(&input.page_events().unwrap(), &[index as u8], &config, &memory, &cancellation).unwrap();
            assert_eq!(matches!(output.pages, MergePages::Writing(_)), index + 1 == count);
        }
        output.finish(&memory, &cancellation).unwrap();
        assert_eq!(memory.used_bytes(), 0);
        let (mut reader, _reservation) = open_input(spilled_pages(&output).open().unwrap(), &memory).unwrap();
        assert_eq!(reader.page_count(), count);
        for (index, expected) in events.iter().enumerate() {
            let page = EventBatch::new(reader.read_page(index).unwrap()).unwrap();
            assert_eq!(page.len(), 1);
            assert_eq!(&page.read_event(0).unwrap(), expected);
        }
    }
}

#[test]
fn retained_compaction_pages_obey_cancellation_and_temporary_byte_limit() {
    let memory = MemoryBudget::new(8 << 20);
    let config = MergeConfig { page_size: 1, ..MergeConfig::new(std::env::temp_dir()) };
    let cancellation = CancellationToken::new();
    let schema = OutputSchema {
        put: None, iid_encoding: None, recency: false,
        include_origins: false, include_units: false, include_retry_horizons: false, positions: EventPositionLayout::Unpositioned, redacted_leg: false,
    };
    let events = [0, 64].map(|bucket| StoredEvent {
        iid: Iid([bucket; 16]), system_from: Timestamp(1), valid_time: Interval::ALL,
        entity_key: None, commit_position: 0, origin: None, position: None, recency: None,
        operation: StoredOperation::DELETE,
    });
    let spill = spill_region(SpillRegion::sealed_size_for(1).unwrap());
    let staged = || {
        let mut output = MergeOutput::pending(spill.clone(), None, &[], schema.clone());
        for (index, event) in events.iter().enumerate() {
            output.write(&page(std::slice::from_ref(event)), &[index as u8], &config, &memory, &cancellation).unwrap();
        }
        output.finish(&memory, &cancellation).unwrap();
        output
    };

    let cancelled = CancellationToken::new();
    cancelled.cancel();
    let error = staged().normalize(&rtdb_storage_encoding::id::TableRef::new("public", "rows"), &config, &memory, rtdb_keys::memory::stats_seed(), &cancelled).err().unwrap();
    assert_eq!(error.code, crate::closed().code);
    let error = staged().normalize(&rtdb_storage_encoding::id::TableRef::new("public", "rows"), &config, &memory, rtdb_keys::memory::stats_seed(), &cancellation).err().unwrap();
    assert!(error.message.as_deref().is_some_and(|message| message.contains("Scratch byte limit exceeded")), "{error:?}");
    assert!(spill.check_capacity(1).is_ok());
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn normalization_shares_the_disk_limit_with_merge_spill_and_releases_partial_outputs() {
    let memory = MemoryBudget::new(8 << 20);
    let config = MergeConfig::new(std::env::temp_dir());
    let cancellation = CancellationToken::new();
    let schema = OutputSchema {
        put: None, iid_encoding: None, recency: false,
        include_origins: false, include_units: false, include_retry_horizons: false, positions: EventPositionLayout::Unpositioned, redacted_leg: false,
    };
    let events = [StoredEvent {
        iid: Iid([1; 16]), system_from: Timestamp(1), valid_time: Interval::ALL,
        entity_key: None, commit_position: 0, origin: None, position: None, recency: None,
        operation: StoredOperation::DELETE,
    }];
    let staged = |spill| {
        let mut output = MergeOutput::pending(spill, None, &[], schema.clone());
        output.start_spill(&memory, &cancellation).unwrap();
        output.write(&page(&events), &[], &config, &memory, &cancellation).unwrap();
        output.finish(&memory, &cancellation).unwrap();
        output
    };
    let normalize = |output: MergeOutput| output.normalize(&rtdb_storage_encoding::id::TableRef::new("public", "rows"), &config, &memory, rtdb_keys::memory::stats_seed(), &cancellation);

    let output = staged(spill_region(u64::MAX));
    let merge_bytes = spilled_pages(&output).sealed_bytes();
    let merge_len = spilled_pages(&output).len();
    let normalized = normalize(output).unwrap();
    let expected = normalized.metadata.read_all().unwrap();
    let exact = merge_bytes + normalized.data.sealed_bytes() + normalized.metadata.sealed_bytes();
    let limited = spill_region(exact - 1);
    let error = normalize(staged(limited.clone())).err().unwrap();
    assert!(error.message.as_deref().is_some_and(|message| message.contains("Scratch byte limit exceeded")), "{error:?}");
    assert_eq!(limited.retained_bytes(), 0);

    let limited = spill_region(exact);
    let normalized = normalize(staged(limited.clone())).unwrap();
    assert_eq!(normalized.metadata.read_all().unwrap(), expected);
    assert_eq!(limited.retained_bytes(), exact - merge_bytes);
    assert!(limited.check_capacity(merge_len).is_ok());
    assert!(limited.check_capacity(merge_len + 1).is_err());
    drop(normalized);
    assert_eq!(limited.retained_bytes(), 0);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn normalization_reuses_a_spill_page_with_nullable_union_components() {
    use rtdb_storage_encoding::{logical::{ListKind, ScalarType}, value::Value};

    let directory = tempfile::tempdir().unwrap();
    let memory = MemoryBudget::new(32 << 20);
    let config = MergeConfig::new(std::env::temp_dir());
    let cancellation = CancellationToken::new();
    let values = [Value::FixedSizeList(vec![Value::F32(-0.0), Value::F64(f64::from_bits(0x7ff8_0000_0000_0042)), Value::Null].into()), Value::Null];
    let item = LogicalType::from_legs([LogicalType::Scalar(ScalarType::F32), LogicalType::Scalar(ScalarType::F64), LogicalType::Null]);
    let fields = Some(StructFields::from([("v".into(), LogicalType::List {
        kind: ListKind::FixedSizeList(3), element: Box::new(item),
    }.maybe())]));
    let events = values.into_iter().map(|value| StoredEvent { position: None,
        iid: Iid([1; 16]), system_from: Timestamp(10), valid_time: Interval::ALL,
        origin: None, commit_position: 0, entity_key: None, recency: None,
        operation: StoredOperation::Put(StructFields::from([("v".into(), value)])),
    }).collect::<Vec<_>>();
    let input = EventBatch::new(build_event_batch(&events, fields.clone(), None).unwrap()).unwrap();
    let schema = OutputSchema { put: fields.clone().map(Arc::new), iid_encoding: None, recency: false, include_origins: false, include_units: false, include_retry_horizons: false, positions: EventPositionLayout::Unpositioned, redacted_leg: false };
    assert!(!schema.supports_retention());
    let mut spill = spill(schema, &memory);
    spill.write(&input.page_events().unwrap(), &[], &config, &memory, &cancellation).unwrap();
    spill.finish(&memory, &cancellation).unwrap();

    let expected = rtdb_format::batch::copy_event_batch_with_recency(&events, fields.clone(), None, false).unwrap();
    let (mut reader, _reservation) = open_input(spilled_pages(&spill).open().unwrap(), &memory).unwrap();
    let decoded = read_page(&mut reader, 0, &memory).unwrap();
    assert_eq!(decoded.as_record_batch().schema(), expected.schema());
    let restored = rtdb_format::ipc::restore_spill_page_schema(decoded.as_record_batch(), expected.schema_ref()).unwrap().unwrap();
    let components = |batch: &arrow_array::RecordBatch| {
        use arrow_array::cast::AsArray;
        let op = batch.column_by_name("op").unwrap().as_union();
        let put = op.child(op.type_id(0)).as_struct();
        let values = put.column(0).as_fixed_size_list().values().as_union();
        values.child(values.type_id(0)).to_data().buffers()[0].as_ptr()
    };
    assert_eq!(components(decoded.as_record_batch()), components(&restored));
    let reference = directory.path().join("rebuilt.arrow");
    let mut writer = ArrowFileWriter::new_reserved(create_file(&reference).unwrap(), expected.schema_ref(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    writer.write_event_page(&expected, &memory).unwrap();
    writer.finish().unwrap();
    let mut metadata = rtdb_format::metadata::MetadataBuilder::new(false, true, rtdb_keys::memory::stats_seed()).sketching();
    metadata.write_leaf(&expected).unwrap();
    let (metadata, _) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();

    let output = layout::normalize(&spill, &rtdb_storage_encoding::id::TableRef::new("public", "rows"), &config, &memory, rtdb_keys::memory::stats_seed(), &cancellation).unwrap();
    assert_eq!(decoded_compaction_pages(output.data.read_all().unwrap().into()),
        decoded_compaction_pages(std::fs::read(&reference).unwrap().into()));
    let reference_pages = rtdb_format::page_directory::PageDirectory::capture(&mut File::open(reference).unwrap(), &memory).unwrap();
    let reference_metadata = metadata.write_run_index(&reference_pages, Vec::new(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap().0;
    let reference_metadata = MetadataFile::read(reference_metadata.into()).unwrap();
    let output_metadata = MetadataFile::read_reader(output.metadata.open().unwrap()).unwrap();
    assert_decoded_metadata_eq(&output_metadata, &reference_metadata);
}

#[test]
fn normalization_splits_and_coalesces_spill_ranges_without_changing_events() {
    use rtdb_storage_encoding::{logical::ScalarType, value::Value};

    let directory = tempfile::tempdir().unwrap();
    let memory = MemoryBudget::new(32 << 20);
    let cancellation = CancellationToken::new();
    let fields = Some(StructFields::from([("v".into(), LogicalType::list(LogicalType::Scalar(ScalarType::F64).maybe()).maybe())]));
    let events = [0, 1, 128, 129].into_iter().map(|first| {
        let mut iid = [0; 16];
        iid[0] = first;
        StoredEvent {
            position: None,
            iid: Iid(iid), system_from: Timestamp(10), valid_time: Interval::ALL,
            origin: None, commit_position: 0, entity_key: None, recency: None,
            operation: if first == 1 { StoredOperation::DELETE } else {
                StoredOperation::Put(StructFields::from([("v".into(), Value::list(vec![
                    Value::F64(-0.0), Value::Null, Value::F64(f64::from_bits(0x7ff8_0000_0000_0042)),
                ]))]))
            },
        }
    }).collect::<Vec<_>>();
    let output_schema = OutputSchema { put: fields.clone().map(Arc::new), iid_encoding: None, recency: false, include_origins: false, include_units: false, include_retry_horizons: false, positions: EventPositionLayout::Unpositioned, redacted_leg: false };
    let schema = output_schema.schema().unwrap();
    for (name, page_size) in [("split", 2), ("coalesce", 4)] {
        let directory = directory.path().join(name);
        std::fs::create_dir(&directory).unwrap();
        let config = MergeConfig { page_size, ..MergeConfig::new(std::env::temp_dir()) };
        let mut spill = spill(output_schema.clone(), &memory);
        let events_in = |events: &[StoredEvent]| {
            EventBatch::new(build_event_batch(events, fields.clone(), None).unwrap()).unwrap().page_events().unwrap()
        };
        if name == "split" {
            spill.write(&events_in(&events), &[], &config, &memory, &cancellation).unwrap();
        } else {
            spill.write(&events_in(&events[..2]), &[0], &config, &memory, &cancellation).unwrap();
            spill.write(&events_in(&events[2..]), &[2], &config, &memory, &cancellation).unwrap();
        }
        spill.finish(&memory, &cancellation).unwrap();

        let (mut reader, _reservation) = open_input(spilled_pages(&spill).open().unwrap(), &memory).unwrap();
        let pages = (0..spill.leaves.len()).map(|page| {
            let decoded = read_page(&mut reader, page, &memory).unwrap();
            EventBatch::new(decoded.as_record_batch().clone()).unwrap()
        }).collect::<Vec<_>>();
        let ranges = if name == "split" { vec![(&pages[0], 2..4)] } else { vec![(&pages[0], 0..2), (&pages[1], 0..2)] };
        assert!(rtdb_format::batch::copy_spill_event_ranges(&ranges, &memory).unwrap().is_some());

        let reference = directory.join("rebuilt.arrow");
        let mut writer = ArrowFileWriter::new_reserved(create_file(&reference).unwrap(), &schema, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let mut metadata = rtdb_format::metadata::MetadataBuilder::new(false, true, rtdb_keys::memory::stats_seed()).sketching();
        let mut leaves = Vec::new();
        for events in events.chunks(page_size) {
            let batch = rtdb_format::batch::copy_event_batch_with_recency(events, fields.clone(), None, false).unwrap();
            leaves.push(metadata.write_leaf(&batch).unwrap());
            writer.write_event_page(&batch, &memory).unwrap();
        }
        if name == "split" { metadata.write_iid_branch([Some(leaves[0]), None, Some(leaves[1]), None]).unwrap(); }
        let (metadata, _) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        writer.finish().unwrap();

        let output = layout::normalize(&spill, &rtdb_storage_encoding::id::TableRef::new("public", "rows"), &config, &memory, rtdb_keys::memory::stats_seed(), &cancellation).unwrap();
        assert_eq!(decoded_compaction_pages(output.data.read_all().unwrap().into()),
            decoded_compaction_pages(std::fs::read(&reference).unwrap().into()));
        let reference_pages = rtdb_format::page_directory::PageDirectory::capture(&mut File::open(reference).unwrap(), &memory).unwrap();
        let reference_metadata = metadata.write_run_index(&reference_pages, Vec::new(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap().0;
        let reference_metadata = MetadataFile::read(reference_metadata.into()).unwrap();
        let indexed = output.metadata.read_all().unwrap();
        let opened = MetadataFile::read_reserved(Cursor::new(indexed.clone()), Some((output.run_index.as_ref().expect("arrow run index"), indexed.len() as u64)), &memory).unwrap();
        let point = opened.point.unwrap().directory;
        for (page, rows) in events.chunks(page_size).enumerate() {
            let block = point.iid_block(page).unwrap().unwrap();
            let range = block.range();
            let membership = block.verify(&indexed[range.start as usize..range.end as usize]).unwrap();
            for event in &events {
                assert_eq!(membership.contains(event.iid), rows.iter().any(|row| row.iid == event.iid));
            }
        }
        let output_metadata = MetadataFile::read_reader(output.metadata.open().unwrap()).unwrap();
        assert_decoded_metadata_eq(&output_metadata, &reference_metadata);
    }
    assert_eq!(memory.used_bytes(), 0);
}




#[test]
fn compaction_retains_the_ordered_prefix_at_a_tied_sql_time() {
    use rtdb_storage_encoding::{time::EventPosition, position::TxId};
    use rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, value::Value};
    let memory = MemoryBudget::new(1 << 20);
    let events = [12, 11].map(|transaction| StoredEvent {
        position: Some(EventPosition { transaction: TxId(transaction), ordinal: 0 }),
        origin: None,
        commit_position: 0,
        entity_key: None,
        iid: Iid([1; 16]),
        system_from: Timestamp(100),
        valid_time: Interval::ALL,
        operation: StoredOperation::Put(StructFields::from([("value".into(), Value::I64(transaction))])),
        recency: None,
    });
    let fields = StructFields::from([("value".into(), LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::I64))]);
    let input = EventBatch::new(build_event_batch(&events, Some(fields), None).unwrap()).unwrap();
    let (surviving, _charges) = resolve_same_time(&input.page_events().unwrap(), &memory, &mut |_| true).unwrap();
    assert_eq!(surviving.iter().map(EncodedEvent::header).collect::<Vec<_>>(), events.map(|event| event.header()));
}

#[test]
fn the_events_of_a_large_page_hold_the_page_and_no_copy_of_it() {
    let fields = StructFields::from([("payload".into(), LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Binary))]);
    let batch = build_event_batch(&[StoredEvent { position: None,
        origin: None,
        commit_position: 0,
        entity_key: None,
        iid: Iid([1; 16]), system_from: Timestamp(100), valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([("payload".into(), rtdb_storage_encoding::value::Value::Binary(vec![7; 8 << 20]))])),
    }], Some(fields), None).unwrap();
    let bytes: Arc<[u8]> = rtdb_ipc::write_file(batch.schema_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap().into();
    let memory = MemoryBudget::new(20 << 20);
    let mut file = EventFile::Arrow(ArrowFile::open(bytes, None).unwrap());
    let page = read_event_page(&mut file, 0, &memory).unwrap();
    let charge = memory.reserve(input_io::page_events_bound(page.as_record_batch().num_rows()).unwrap()).unwrap();
    let events = EventBatch::new(page.as_record_batch().clone()).unwrap().page_events().unwrap();
    drop(page);
    assert!(memory.used_bytes() > 8 << 20, "the page stays charged while one of its events lives");
    // A merge keeps a clone of a row and charges its descriptor alone.
    let kept = events[0].clone();
    let descriptor = memory.reserve(KEPT_ROW_BYTES).unwrap();
    drop((events, charge));
    assert!(memory.used_bytes() > 8 << 20, "the page stays charged while a kept row points into it");
    assert!(kept.document_bytes().unwrap() >= 8 << 20);
    drop((kept, descriptor));
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn compaction_reserves_encoding_scratch_before_writing_a_page() {
    let fields = StructFields::from([("payload".into(), LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Binary))]);
    let input = build_event_batch(&[StoredEvent { position: None,
        origin: None,
        commit_position: 0,
        entity_key: None,
        iid: Iid([1; 16]), system_from: Timestamp(100), valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([("payload".into(), rtdb_storage_encoding::value::Value::Binary(vec![7; 1 << 20]))])),
    }], Some(fields), None).unwrap();
    let file = tempfile::tempfile().unwrap();
    let memory = MemoryBudget::new(1 << 20);
    let mut writer = ArrowFileWriter::new_reserved(file, input.schema_ref(), &memory).unwrap();
    let position = writer.bytes_written();
    let before = memory.used_bytes();

    let error = writer.write_event_page(&input, &memory).unwrap_err();

    assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
    assert_eq!(writer.bytes_written(), position);
    assert_eq!(memory.used_bytes(), before);
}

fn merge_event_headers<R>(
    streams: &[Vec<rtdb_format::trie::EventRow<R>>],
) -> Option<Vec<&rtdb_format::trie::EventRow<R>>> {
    let key = |(stream, row): row_heap::Head| {
        crate::compact::key::row_key(streams[stream][row].header, stream, row, stream)
    };
    let mut heads = row_heap::from_pages(streams.len(), |stream| streams[stream].len(), key)?;
    let mut events = Vec::new();
    while let Some(&(stream, _)) = heads.first() {
        let (page, row) = row_heap::take_minimum(&mut heads, streams[stream].len(), key);
        events.push(&streams[page][row]);
    }
    Some(events)
}

#[test]
fn compaction_heap_retains_equal_time_stream_precedence() {
    let event = |entity, system, source| rtdb_format::trie::EventRow {
        header: rtdb_storage_encoding::time::EventHeader {
            position: None,
            commit_position: 0,
            iid: Iid([entity; 16]),
            system_from: Timestamp(system),
            valid_time: Interval::ALL,
            op: EventOp::Put,
        },
        source,
    };
    let first = vec![
        event(1, 3, "a3"),
        event(1, 2, "a2-first"),
        event(2, 9, "b9"),
    ];
    let second = vec![
        event(1, 2, "a2-second"),
        event(1, 1, "a1"),
        event(3, 1, "c1"),
    ];
    let streams = [first, second];
    let merged = merge_event_headers(&streams).unwrap();
    assert_eq!(
        merged.iter().map(|row| row.source).collect::<Vec<_>>(),
        ["a3", "a2-first", "a2-second", "a1", "b9", "c1"]
    );
    assert!(merge_event_headers(&[vec![event(1, 1, "older"), event(1, 2, "newer")]]).is_none());
}

#[test]
fn compaction_heap_keeps_put_after_same_transaction_erase() {
    use rtdb_fold_persisted::PartitionState;
    use rtdb_format::event::StoredOperation;
    use rtdb_fold_persisted::live::TransactionBuffer;
    use rtdb_fold_core::temporal::HistoryResolver;
    use rtdb_storage_encoding::position::{TransactionKey, TxId};
    use {rtdb_storage_encoding::{id::EntityId, value::Value}, rtdb_value::time::TemporalBounds};

    let table = TableRef::new("public", "docs");
    let document = |value| {
        StructFields::from([
            ("_id".into(), Value::I64(1)),
            ("v".into(), Value::I64(value)),
        ])
    };
    let state = PartitionState::empty(rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 24);
    let key = TransactionKey {
        tx_id: TxId(0),
        system_time: Timestamp(100),
    };
    let mut tx =
        TransactionBuffer::new(state.resolving_snapshot(&[]).unwrap(), key, budget).unwrap();
    tx.put(table.clone(), document(10), Interval::ALL).unwrap();
    tx.delete(table.clone(), &EntityId::Integer(1), Interval::ALL)
        .unwrap();
    tx.put(table.clone(), document(20), Interval::ALL).unwrap();
    tx.erase(table.clone(), &EntityId::Integer(1)).unwrap();
    tx.put(table.clone(), document(30), Interval::ALL).unwrap();
    let snapshot = tx.snapshot().unwrap();
    let streams: Vec<_> = snapshot
        .segments(&table)
        .iter()
        .map(|segment| segment.ordered_events().unwrap())
        .collect();
    let mut resolver = HistoryResolver::new(TemporalBounds::default(), false);
    let mut documents = Vec::new();
    for event in merge_event_headers(&streams).unwrap() {
        for row in resolver
            .resolve(&event.header, event.source.clone())
            .unwrap()
        {
            if let StoredOperation::Put(document) = row.source.event().unwrap().operation {
                documents.push(document);
            }
        }
    }
    assert_eq!(documents, vec![document(30)]);
}

#[test]
fn row_heap_matches_flatten_and_sort_without_losing_occurrences() {
    use std::cmp::Reverse;

    let iids = [
        Iid([0, 255, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 255]),
        Iid([128, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]),
    ];
    let events: Vec<_> = iids.into_iter().flat_map(|iid| {
        [i64::MAX - 1, i64::MIN + 1].map(|system_from| StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None,
            iid,
            system_from: Timestamp(system_from),
            valid_time: Interval::from_micros(10, 20).unwrap(),
            operation: StoredOperation::DELETE,
            recency: None,
        })
    }).collect();

    let mut pages = vec![Vec::new()];
    for (index, event) in events.iter().enumerate() {
        pages.push(page(std::slice::from_ref(event)));
        for later in &events[index..] {
            pages.push(page(&[event.clone(), later.clone()]));
        }
    }

    let key = |event: &PageEvent| (event.iid, Reverse(event.system_from));
    for count in 0..=4 {
        for mut choice in 0..pages.len().pow(count) {
            let streams: Vec<_> = (0..count).map(|source_precedence| {
                let events = pages[choice % pages.len()].clone();
                choice /= pages.len();
                planner::PageRows { source_precedence: source_precedence as usize, events }
            }).collect();
            let lengths: Vec<_> = streams.iter().map(|page| page.events.len()).collect();
            let mut expected: Vec<_> = streams.iter().flat_map(|page| page.events.iter()).map(key).collect();
            expected.sort();

            let mut heap = planner::RowHeap::new(&streams, EraseTimes::Ignore).unwrap();
            let mut positions = vec![0; streams.len()];
            let mut observed = Vec::with_capacity(expected.len());
            while let Some((stream, row)) = heap.next() {
                assert!(!heap.shared_erase());
                assert_eq!(row, positions[stream], "merge skipped or repeated a row in a stream");
                positions[stream] += 1;
                observed.push(key(&streams[stream].events[row]));
            }
            assert_eq!(positions, lengths, "merge did not consume every input occurrence");
            assert_eq!(observed, expected, "merge order differs from sorting the input");
        }
    }

    for [later, earlier] in [[&events[1], &events[0]], [&events[2], &events[0]]] {
        let unsorted = [planner::PageRows { source_precedence: 0, events: page(&[later.clone(), earlier.clone()]) }];
        let error = planner::RowHeap::new(&unsorted, EraseTimes::Track).err().unwrap();
        assert_eq!(error.message.as_deref(), Some("Compaction page is not IID ascending and system-position descending"));
    }
}

#[test]
fn same_time_compaction_preserves_the_winning_put_or_delete_at_each_valid_time() {
    use rtdb_storage_encoding::{logical::ScalarType, value::Value};

    let intervals = [(0, 1), (0, 2), (0, 3), (1, 1), (1, 2), (1, 3), (2, 3)];
    let choices = intervals.len() * 2;
    let ordinal_type = LogicalType::Scalar(ScalarType::I64);
    let fields = StructFields::from([("ordinal".into(), ordinal_type.clone())]);
    let contains = |span: Interval, time: i64| span.lower().0 <= time && time < span.upper().0;
    let memory = MemoryBudget::new(1 << 20);

    for count in 0..=3 {
        for mut choice in 0..choices.pow(count) {
            let commands: Vec<_> = (0..count).map(|ordinal| {
                let selected = choice % choices;
                choice /= choices;
                let (lower, upper) = intervals[selected / 2];
                let operation = if selected % 2 == 0 {
                    StoredOperation::Put(StructFields::from([("ordinal".into(), Value::I64(i64::from(ordinal)))]))
                } else { StoredOperation::DELETE };
                StoredEvent { position: None,
                    origin: None,
                    commit_position: 0,
                    entity_key: None,
                    iid: Iid([1; 16]),
                    system_from: Timestamp(100),
                    valid_time: Interval::from_micros(lower, upper).unwrap(),
                    operation,
                    recency: None,
                }
            }).collect();
            let input = build_event_batch(&commands, Some(fields.clone()), None).unwrap();
            let input = EventBatch::new(input).unwrap().page_events().unwrap();
            let (resolved, charges) = resolve_same_time(&input, &memory, &mut |_| true).unwrap();

            for instant in -1..=4 {
                let expected = commands.iter().find(|row| contains(row.valid_time, instant)).map(|row| match &row.operation {
                    StoredOperation::Put(document) => Some(document.get("ordinal").unwrap().clone()),
                    StoredOperation::Delete(_) => None,
                    StoredOperation::Erase | StoredOperation::Redacted => unreachable!(),
                });
                let mut covering = resolved.iter().filter(|row| contains(row.valid_time, instant));
                let observed = covering.next().map(|row| match row.op {
                    EventOp::Put => Some(row.put_cell("ordinal", &ordinal_type).unwrap().into_owned()),
                    EventOp::Delete => None,
                    EventOp::Erase | EventOp::Redacted => unreachable!(),
                });
                assert!(covering.next().is_none(), "resolved same-time fragments overlap at {instant}");
                assert_eq!(observed, expected, "same-time resolution changed the winning command at {instant}");
            }

            drop((resolved, charges));
            assert_eq!(memory.used_bytes(), 0);
        }
    }
}

#[test]
fn same_time_fragments_and_erase_share_the_page_charge() -> Result<()> {
    let mut events = versions(&[(100, StoredOperation::DELETE), (100, StoredOperation::DELETE), (100, StoredOperation::Erase)]);
    events[0].valid_time = Interval::from_micros(1, 2)?;
    events[1].valid_time = Interval::from_micros(0, 3)?;
    events[2].iid = Iid([1; 16]);
    let input = page(&events);
    let memory = MemoryBudget::new(1 << 20);
    let (rows, charge) = resolve_same_time(&input, &memory, &mut |_| true)?;
    assert_eq!(rows.iter().map(|row| row.valid_time).collect::<Vec<_>>(), [
        events[0].valid_time, Interval::from_micros(0, 1)?, Interval::from_micros(2, 3)?, Interval::ALL,
    ]);
    assert_eq!(rows[3].op, EventOp::Erase);
    let bytes = 2 * (row_bytes(&input[0])? + 2 * row_bytes(&input[1])? + row_bytes(&input[2])?);
    assert_eq!(charge.bytes(), bytes);
    assert_eq!(memory.used_bytes(), bytes);
    drop((rows, charge));
    assert_eq!(memory.used_bytes(), 0);

    let limited = MemoryBudget::new(memory.peak_bytes() - 1);
    assert!(resolve_same_time(&input, &limited, &mut |_| true).unwrap_err().is_memory_exhausted());
    assert_eq!(limited.used_bytes(), 0);
    Ok(())
}

#[test]
fn same_time_compaction_resolves_a_lone_event_with_only_its_output_row() {
    let input = page(&[StoredEvent { position: None,
        origin: None,
        commit_position: 0,
        entity_key: None,
        iid: Iid([1; 16]),
        system_from: Timestamp(100),
        valid_time: Interval::from_micros(10, 20).unwrap(),
        operation: StoredOperation::DELETE,
        recency: None,
    }]);
    let output = row_bytes(&input[0]).unwrap() * 2;
    let memory = MemoryBudget::new(output - 1);
    let error = resolve_same_time(&input, &memory, &mut |_| true).err().unwrap();
    assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
    assert_eq!(memory.used_bytes(), 0);

    let memory = MemoryBudget::new(output);
    let (rows, charges) = resolve_same_time(&input, &memory, &mut |_| true).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].header(), input[0].header());
    assert_eq!(memory.used_bytes(), output);
    drop((rows, charges));
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn same_time_compaction_admits_the_ceiling_before_cloning_a_second_events_row() {
    let event = |lower, upper| StoredEvent { position: None,
        origin: None,
        commit_position: 0,
        entity_key: None,
        iid: Iid([1; 16]),
        system_from: Timestamp(100),
        valid_time: Interval::from_micros(lower, upper).unwrap(),
        operation: StoredOperation::DELETE,
        recency: None,
    };
    let input = page(&[event(10, 20), event(30, 40)]);
    let ceiling = 7 * std::mem::size_of::<Timestamp>() + 256;
    let output = row_bytes(&input[0]).unwrap() * 2;
    let limit = output + ceiling - 1;
    let memory = MemoryBudget::new(limit);
    let error = resolve_same_time(&input, &memory, &mut |_| true).err().unwrap();
    let expected = format!("Cannot reserve {ceiling} bytes from budget {limit} with {output} retained");
    assert_eq!(error.message.as_deref(), Some(expected.as_str()));
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn compaction_emits_rtdbdir3_with_salted_zone_maps_for_places_labels_and_units() {
    use rtdb_format::zone_map::{FLAG_PLACE_LABELS, ScopeDomain, ValidTimeRange, ZoneMapDecision, ZoneMapQuery};
    use rtdb_storage_encoding::key_id::KeyId;

    let memory = MemoryBudget::new(32 << 20);
    let cancellation = CancellationToken::new();
    let config = MergeConfig { page_size: 2, ..MergeConfig::new(std::env::temp_dir()) };

    let fields = StructFields::from([
        ("_id".into(), Value::Binary(Vec::new()).logical_type()),
        ("_key_prefix".into(), Value::Binary(Vec::new()).logical_type()),
        ("label".into(), Value::Binary(Vec::new()).logical_type()),
        ("_units".into(), Value::list(vec![Value::Binary(vec![1])]).logical_type()),
    ]);
    let make_row = |iid_prefix: u8, place: &[u8], label: &[u8], unit: &[u8], valid: (i64, i64)| StoredEvent {
        position: None,
        origin: None,
        commit_position: 0,
        entity_key: None,
        iid: Iid([iid_prefix; 16]),
        system_from: Timestamp(100),
        valid_time: Interval::new(Timestamp(valid.0), Timestamp(valid.1)).unwrap(),
        operation: StoredOperation::Put(StructFields::from([
            ("_id".into(), Value::Binary(rtdb_storage_encoding::row_key::row_key(place, &[iid_prefix]))),
            ("_key_prefix".into(), Value::Binary(place.to_vec())),
            ("label".into(), Value::Binary(label.to_vec())),
            ("_units".into(), Value::List(vec![Value::Binary(unit.to_vec())].into())),
        ])),
        recency: None,
    };

    // 4 rows split across 2 pages (`page_size = 2`) with distinct IID buckets, places, labels, units, and valid windows.
    let rows = vec![
        make_row(0x10, b"place-a", b"secret-a", b"unit-a", (100, 200)),
        make_row(0x20, b"place-a", b"secret-a", b"unit-a", (150, 250)),
        make_row(0x90, b"place-b", b"secret-b", b"unit-b", (500, 600)),
        make_row(0xA0, b"place-b", b"secret-b", b"unit-b", (550, 650)),
    ];
    let output_schema = OutputSchema {
        put: Some(Arc::new(fields.clone())),
        iid_encoding: None,
        recency: false,
        include_origins: false,
        include_units: false, include_retry_horizons: false,
        positions: EventPositionLayout::Unpositioned,
        redacted_leg: false,
    };
    let page_events = EventBatch::new(build_event_batch(&rows, Some(fields), None).unwrap())
        .unwrap()
        .page_events()
        .unwrap();

    let run_normalize = |label_column: Option<&str>, salt: Option<[u8; 32]>| {
        let mut out = spill(output_schema.clone(), &memory);
        out.label_column = label_column.map(str::to_owned);
        out.unit_salt = salt;
        out.write(&page_events, &[], &config, &memory, &cancellation).unwrap();
        out.finish(&memory, &cancellation).unwrap();
        let normalized = out
            .normalize(
                &TableRef::new("app", "orders"),
                &config,
                &memory,
                rtdb_keys::memory::stats_seed(),
                &cancellation,
            )
            .unwrap();
        let meta_bytes = normalized.metadata.read_all().unwrap();
        let opened = MetadataFile::read_reserved(
            Cursor::new(meta_bytes.clone()),
            Some((normalized.run_index.as_ref().expect("arrow run index"), meta_bytes.len() as u64)),
            &memory,
        )
        .unwrap();
        let dir = Arc::clone(&opened.point.expect("compaction emits PointDirectory").directory.pages);
        let mut encoded = Vec::new();
        dir.encode_into(&mut encoded).unwrap();
        assert!(encoded.starts_with(b"RTDBDIR3"), "compaction must emit RTDBDIR3 PageDirectory");
        dir
    };

    // 1. Ungoverned table (`label_column = None`): zone maps index `_key_prefix` + `_units` + valid-time.
    let dir_place_1 = run_normalize(None, Some([0x11; 32]));
    let dir_place_2 = run_normalize(None, Some([0x22; 32]));
    let zms_1 = dir_place_1.zone_maps().expect("RTDBDIR3 carries PageZoneMaps");
    let zms_2 = dir_place_2.zone_maps().expect("RTDBDIR3 carries PageZoneMaps");
    assert_eq!(zms_1.pages.len(), 2);
    assert_ne!(zms_1.zone_map_salt, zms_2.zone_map_salt, "independent compaction runs use distinct salts");
    for zm in &zms_1.pages {
        assert_ne!(zm.flags & FLAG_PLACE_LABELS, 0);
    }
    assert_eq!((zms_1.pages[0].min_valid_from, zms_1.pages[0].max_valid_to), (100, 250));
    assert_eq!((zms_1.pages[1].min_valid_from, zms_1.pages[1].max_valid_to), (500, 650));

    let only_place_b = ZoneMapQuery::unrestricted().with_places([b"place-b".to_vec()]);
    assert_eq!(dir_place_1.evaluate_zone_map_query(0, &only_place_b), ZoneMapDecision::SkipOutOfScope);
    assert_eq!(dir_place_1.evaluate_zone_map_query(1, &only_place_b), ZoneMapDecision::MayMatch);

    let narrow_window = ZoneMapQuery::unrestricted().with_valid_range(ValidTimeRange::half_open(520, 580).unwrap());
    assert_eq!(dir_place_1.evaluate_zone_map_query(0, &narrow_window), ZoneMapDecision::SkipValidTime);
    assert_eq!(dir_place_1.evaluate_zone_map_query(1, &narrow_window), ZoneMapDecision::MayMatch);

    let closed_unit_a = ZoneMapQuery::unrestricted().with_closed_units(vec![KeyId::of(b"unit-a").0]);
    assert_eq!(dir_place_1.evaluate_zone_map_query(0, &closed_unit_a), ZoneMapDecision::SkipAllErased);
    assert_eq!(dir_place_1.evaluate_zone_map_query(1, &closed_unit_a), ZoneMapDecision::MayMatch);

    // 2. Governed table (`label_column = Some("label")`): zone maps index scope labels.
    let dir_vis = run_normalize(Some("label"), Some([0x33; 32]));
    let zms_vis = dir_vis.zone_maps().expect("governed compaction emits PageZoneMaps");
    assert_eq!(zms_vis.pages.len(), 2);
    for zm in &zms_vis.pages {
        assert_eq!(zm.flags & FLAG_PLACE_LABELS, 0);
    }
    let only_secret_a = ZoneMapQuery::unrestricted().with_labels(ScopeDomain::Any, [b"secret-a".to_vec()]);
    assert_eq!(dir_vis.evaluate_zone_map_query(0, &only_secret_a), ZoneMapDecision::MayMatch);
    assert_eq!(dir_vis.evaluate_zone_map_query(1, &only_secret_a), ZoneMapDecision::SkipOutOfScope);
    // Cross-domain place query conservatively admits scope-label pages (zero false negatives).
    assert_eq!(dir_vis.evaluate_zone_map_query(0, &only_place_b), ZoneMapDecision::MayMatch);
}

#[tokio::test]
async fn compaction_merges_mixed_arrow_and_parquet_inputs_and_seals_cold_parquet_under_parquet_paging() -> Result<()> {
    use crate::compact::cold_tier::{
        ARCHIVE_COLD_ROW_GROUP_ROWS, ColdTableProfile, ColdTarget, ColdTierPolicy,
        INDEXED_COLD_ROW_GROUP_ROWS,
    };
    use rtdb_format::PARQUET_FILE;
    use rtdb_format::parquet::write_parquet_file;
    use rtdb_storage_encoding::coord::Version;

    let memory = MemoryBudget::new(64 * 1024 * 1024);
    let store = rtdb_unit_store::memory::writer();
    let cancellation = CancellationToken::new();
    let table = TableRef::new("public", "metrics");

    let put_fields = StructFields::from([
        ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
        ("metric".into(), LogicalType::Scalar(ScalarType::Utf8)),
    ]);
    let old_day = CivilDate::from_epoch_day(10)?;
    let old_recency = Timestamp(10 * 86_400_000_000 - 1_000);

    let parquet_rows = vec![
        StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None,
            iid: Iid([1; 16]), system_from: Timestamp(100), valid_time: Interval::ALL, recency: Some(old_recency),
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(1)),
                ("metric".into(), Value::Utf8("from-cold-parquet".into())),
            ])),
        },
        StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None,
            iid: Iid([3; 16]), system_from: Timestamp(100), valid_time: Interval::ALL, recency: Some(old_recency),
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(3)),
                ("metric".into(), Value::Utf8("cold-older".into())),
            ])),
        },
    ];
    let arrow_rows = vec![
        StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None,
            iid: Iid([2; 16]), system_from: Timestamp(200), valid_time: Interval::ALL, recency: Some(old_recency),
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(2)),
                ("metric".into(), Value::Utf8("from-hot-arrow".into())),
            ])),
        },
    ];

    let parquet_batch = build_event_batch(&parquet_rows, Some(put_fields.clone()), Some(RunEndWidth::I32))?;
    let arrow_batch = build_event_batch(&arrow_rows, Some(put_fields.clone()), Some(RunEndWidth::I32))?;

    let parquet_bytes: Arc<[u8]> = write_parquet_file(parquet_batch.schema_ref(), std::slice::from_ref(&parquet_batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30))?.into();
    let arrow_bytes: Arc<[u8]> = rtdb_ipc::write_file(arrow_batch.schema_ref(), std::slice::from_ref(&arrow_batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30))?.into();

    let compactor = SegmentCompactor::new(
        OWNER,
        Arc::clone(&store),
        Arc::new(rtdb_fold_persisted::PartitionState::empty(rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys())?),
        Arc::clone(&memory),
        MergeConfig::new(std::env::temp_dir()),
        rtdb_effects::system::monotonic(),
    )?;

    let seg_parquet = InputSegment {
        name: input_name(1), data_key: input_key(1),
        key: TrieKey::new(1, Some(old_day), Vec::new(), Version(1))?,
        data: PrimaryReader {
            published: true,
            _opening: memory.reserve(parquet_bytes.len())?,
            reader: EventFile::open_with_format(Arc::clone(&parquet_bytes), DataFormat::Parquet)?,
        },
        cap: None,
        data_digest: [1; 32],
        rows: None,
        units: Default::default(),
        unread: None,
    };
    let seg_arrow = InputSegment {
        name: input_name(2), data_key: input_key(2),
        key: TrieKey::new(1, Some(old_day), Vec::new(), Version(2))?,
        data: PrimaryReader {
            published: false,
            _opening: memory.reserve(arrow_bytes.len())?,
            reader: EventFile::open_with_format(Arc::clone(&arrow_bytes), DataFormat::ArrowIpc)?,
        },
        cap: None,
        data_digest: [2; 32],
        rows: None,
        units: Default::default(),
        unread: None,
    };
    let mut inputs = vec![seg_parquet, seg_arrow];
    let plan = MergePlan {
        tasks: vec![planner::Task::single(vec![
            planner::Page { segment: 0, page: 0, times: Default::default() },
            planner::Page { segment: 1, page: 0, times: Default::default() },
        ])],
        source_precedence: vec![0, 1],
    };
    let output_key = TrieKey::compacted(2, Some(old_day), Vec::new(), [&inputs[0].key, &inputs[1].key])?;
    let job = CompactionJob {
        table: table.clone(),
        base: Version(3),
        inputs: Vec::new(),
        part: Vec::new(),
        output: output_key.clone(),
        recency_mode: RecencyMode::Preserve,
        absorbs_erase: None,
        horizon: None,
        certifies_pruning: false,
        retry_floor: None,
        dropped_below: None,
        mask: None,
        purge: None,
    };
    let schema = OutputSchema {
        put: Some(Arc::new(put_fields)),
        iid_encoding: None,
        recency: false,
        include_origins: false,
        include_units: false,
        include_retry_horizons: false,
        positions: EventPositionLayout::Unpositioned,
        redacted_leg: false,
    }.with_recency_layout(Some(old_day));

    // Exercise both indexed (16,384) and archive (65,536) cold Parquet targets.
    let policy = ColdTierPolicy::default();
    let now = Timestamp(100 * 86_400_000_000);
    for (idx, (profile, expected_rg_rows)) in [
        (ColdTableProfile::Indexed, INDEXED_COLD_ROW_GROUP_ROWS),
        (ColdTableProfile::Archive, ARCHIVE_COLD_ROW_GROUP_ROWS),
    ].into_iter().enumerate() {
        let target: ColdTarget = policy.select_target_for_trie(&output_key, Some(old_recency), now, 1024, profile)?;
        assert_eq!(target.format, DataFormat::Parquet);
        assert_eq!(target.row_group_rows, expected_rg_rows);

        let initial = MergeOutput::pending(spill_region(u64::MAX), Some(old_day), &[], schema.clone());
        let mut outputs = compactor.merge_tasks(&job, &mut inputs, &plan, initial, None, None, &cancellation).await?.outputs;
        assert_eq!(outputs.len(), 1);
        let mut merged = outputs.pop().unwrap();
        merged.finish(&memory, &cancellation)?;
        let normalized = merged.normalize_with_target(&table, target, target, &memory, rtdb_keys::memory::stats_seed(), &cancellation)?;
        assert_eq!(normalized.format, DataFormat::Parquet);
        assert_eq!(normalized.summary.metadata.as_ref().unwrap().data_format, Some(rtdb_format::trie::proto::trie_metadata::Encoding::Parquet as i32));
        assert!(normalized.run_index.is_none());
        let metadata = MetadataFile::read_reader(normalized.metadata.open().unwrap())?;
        assert!(matches!(metadata.nodes(), [rtdb_format::metadata::MetadataNode::Leaf { data_page_index: 0, .. }]));
        assert!(normalized.compartment.is_none());
        assert!(normalized.unit_set.is_empty());

        // Seal the cold Parquet output through UnitStore under PARQUET_FILE Paging and read back via EventFile.
        let unit_key = ObjectKey::new(format!("~objects/00000000000040008000000000000009/{idx:02}")).unwrap();
        let unit_name = rtdb_unit_contract::unit_name::UnitName::new(unit_key.clone()).unwrap();
        let stored = store.put_unit_scratch(&unit_name, &PARQUET_FILE, &normalized.data).await?;
        assert!(stored.length > 12);

        let opened_bytes = store.read_object(&unit_key, rtdb_store::ObjectRead::Whole).await?;
        assert_eq!(rtdb_format::detect_format(&opened_bytes), Some(DataFormat::Parquet));
        let mut event_file = EventFile::open(Arc::from(opened_bytes.as_ref()))?;
        assert_eq!(event_file.format(), DataFormat::Parquet);
        assert_eq!(event_file.page_count(), 1);

        let decoded_batch = event_file.read_page(0)?;
        let events = EventBatch::new(decoded_batch)?;
        assert_eq!(events.len(), 3);
        assert_eq!(events.read_event(0)?.iid, Iid([1; 16]));
        assert_eq!(events.read_event(1)?.iid, Iid([2; 16]));
        assert_eq!(events.read_event(2)?.iid, Iid([3; 16]));
    }
    Ok(())
}

#[test]
fn arrow_and_parquet_judge_the_same_final_attachments_horizons_and_erase_markers() -> Result<()> {
    use rtdb_domain::retry_identity::RetryIdentity;
    use rtdb_fold_core::temporal::time_map::{RECEIPT_KEY, receipts_table};
    use rtdb_storage_encoding::key_id::{KeyId, UNITS};
    use crate::ColdTarget;

    let memory = MemoryBudget::new(32 << 20);
    let cancellation = CancellationToken::new();
    let config = MergeConfig::new(std::env::temp_dir());
    let day = CivilDate::from_epoch_day(1)?;
    let table = receipts_table();
    let fields = StructFields::from([
        (RECEIPT_KEY.into(), LogicalType::Scalar(ScalarType::Binary)),
        (UNITS.into(), Value::list(vec![Value::Binary(vec![1])]).logical_type()),
    ]);
    let schema = OutputSchema {
        put: Some(Arc::new(fields.clone())), iid_encoding: None, recency: false,
        include_origins: false, include_units: false, include_retry_horizons: false,
        positions: EventPositionLayout::Unpositioned, redacted_leg: false,
    }.with_recency_layout(Some(day));
    let put = |iid, horizon, unit: u8| -> Result<StoredEvent> {
        let key = RetryIdentity::bounded(Timestamp(horizon), [iid; 16])?.into_bytes();
        Ok(StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None,
            iid: Iid([iid; 16]), system_from: Timestamp(10), valid_time: Interval::ALL, recency: Some(Timestamp(20)),
            operation: StoredOperation::Put(StructFields::from([
                (RECEIPT_KEY.into(), Value::Binary(key)),
                (UNITS.into(), Value::list(vec![Value::Binary(vec![unit])])),
            ])),
        })
    };
    let first = put(1, 200, 1)?;
    let a = KeyId::of(&[1]);
    let b = KeyId::of(&[2]);
    for (last, held, owner, horizon, erase) in [
        (put(2, 100, 1)?, vec![a], Some(a), 100, false),
        (put(2, 100, 2)?, vec![a, b], None, 100, false),
        (StoredEvent { operation: StoredOperation::Erase, ..put(2, 100, 1)? }, vec![a], None, 200, true),
    ] {
        let mut out = MergeOutput::pending(spill_region(u64::MAX), Some(day), &[], schema.clone());
        let rows = EventBatch::new(build_event_batch(&[first.clone(), last], Some(fields.clone()), None)?)?;
        out.write(&rows.page_events()?, &[], &config, &memory, &cancellation)?;
        out.finish(&memory, &cancellation)?;
        let normalize = |target| layout::normalize_with_target(&out, &table, target, &memory, rtdb_keys::memory::stats_seed(), &cancellation);
        let arrow = normalize(ColdTarget::arrow(1))?;
        let parquet = normalize(ColdTarget { format: DataFormat::Parquet, row_group_rows: 1024 })?;
        assert!(arrow.run_index.is_some() && parquet.run_index.is_none());
        assert_eq!(arrow.compartment, None);
        assert_eq!(parquet.compartment, owner);
        assert_eq!(arrow.unit_filter, parquet.unit_filter);
        for result in [arrow, parquet] {
            assert_eq!(result.unit_set, rtdb_catalog::UnitSet::of_units(held.iter().copied()));
            assert_eq!(result.summary.earliest_retry_horizon, Some(horizon));
            assert_eq!(result.summary.may_hold_erase, Some(erase));
        }
    }
    assert_eq!(memory.used_bytes(), 0);
    Ok(())
}

#[test]
fn an_output_that_parquet_cannot_hold_is_written_warm_and_its_graduation_is_refused() {
    use crate::compact::cold_tier::{ColdTableProfile, ColdTarget, ColdTierPolicy};
    use rtdb_storage_encoding::coord::Version;
    use rtdb_storage_encoding::decimal_text::DecimalValue;

    let table = TableRef::new("public", "amounts");
    let (memory, cancellation, config) = (MemoryBudget::new(8 << 20), CancellationToken::new(), MergeConfig::new(std::env::temp_dir()));
    let day = CivilDate::from_epoch_day(10).unwrap();
    let recency = Timestamp(10 * 86_400_000_000 - 1_000);
    // The declared precision takes four bytes in Parquet, and the coefficient has five.
    let amount = Value::Decimal(DecimalValue::new((1_i128 << 32).to_be_bytes().to_vec(), 5, 0, 128).unwrap());
    let schema = OutputSchema {
        put: Some(Arc::new(StructFields::from([("amount".into(), amount.logical_type())]))),
        iid_encoding: None, recency: false, include_origins: false, include_units: false,
        include_retry_horizons: false, positions: EventPositionLayout::Unpositioned, redacted_leg: false,
    }.with_recency_layout(Some(day));
    let event = StoredEvent {
        position: None, origin: None, commit_position: 0, entity_key: None,
        iid: Iid([1; 16]), system_from: Timestamp(100), valid_time: Interval::ALL, recency: Some(recency),
        operation: StoredOperation::Put(StructFields::from([("amount".into(), amount)])),
    };
    let staged = || {
        let mut output = MergeOutput::pending(spill_region(u64::MAX), Some(day), &[], schema.clone());
        output.write(&page(std::slice::from_ref(&event)), &[], &config, &memory, &cancellation).unwrap();
        output.finish(&memory, &cancellation).unwrap();
        output
    };
    let key = TrieKey::new(1, Some(day), Vec::new(), Version(1)).unwrap();
    let cold = ColdTierPolicy::default()
        .select_target_for_trie(&key, Some(recency), Timestamp(100 * 86_400_000_000), config.page_size, ColdTableProfile::Archive).unwrap();
    assert_eq!(cold.format, DataFormat::Parquet);
    let written = |otherwise| staged().normalize_with_target(&table, cold, otherwise, &memory, rtdb_keys::memory::stats_seed(), &cancellation);
    let warm = written(ColdTarget::arrow(config.page_size)).unwrap();
    assert_eq!(warm.format, DataFormat::ArrowIpc);
    assert!(warm.run_index.is_some());
    assert!(crate::failure::refused_by_cold_form(&written(cold).err().unwrap()));
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn a_port_without_an_executor_runs_the_merge_on_its_caller_so_paused_timers_advance() -> Result<()> {
    use rtdb_blob::{
        AbortOutcome, BlobMeta, BlobStore, CreateOutcome, DeleteOutcome, ListContinuation, ListPage,
        NamespaceId, ReadContext, ReplaceOutcome, StagePayload, Tag, UploadToken,
    };
    use rtdb_storage_encoding::coord::Version;
    use std::ops::Range;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    struct DelayedBlobStore {
        inner: Arc<dyn BlobStore>,
        sleeps: Arc<AtomicUsize>,
        runtime: Arc<dyn Monotonic>,
    }

    #[async_trait::async_trait]
    impl BlobStore for DelayedBlobStore {
        fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
        async fn create(&self, key: &ObjectKey, bytes: Bytes) -> rtdb_unit_contract::Result<CreateOutcome> {
            self.sleeps.fetch_add(1, Ordering::Relaxed);
            self.runtime.sleep(Duration::from_secs(1)).await;
            self.inner.create(key, bytes).await
        }
        async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> rtdb_unit_contract::Result<ReplaceOutcome> {
            self.inner.replace(key, tag, bytes).await
        }
        async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> rtdb_unit_contract::Result<DeleteOutcome> {
            self.inner.delete_tagged(key, tag).await
        }
        async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> rtdb_unit_contract::Result<Bytes> {
            self.sleeps.fetch_add(1, Ordering::Relaxed);
            self.runtime.sleep(Duration::from_secs(1)).await;
            self.inner.read(key, range, ctx).await
        }
        async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> rtdb_unit_contract::Result<BlobMeta> {
            self.sleeps.fetch_add(1, Ordering::Relaxed);
            self.runtime.sleep(Duration::from_secs(1)).await;
            self.inner.head(key, ctx).await
        }
        async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> rtdb_unit_contract::Result<Option<(Bytes, Tag)>> {
            self.inner.get_tagged(key, ctx).await
        }
        async fn list_page(
            &self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext,
        ) -> rtdb_unit_contract::Result<ListPage> {
            self.inner.list_page(prefix, continuation, limit, ctx).await
        }
        async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> rtdb_unit_contract::Result<UploadToken> {
            self.sleeps.fetch_add(1, Ordering::Relaxed);
            self.runtime.sleep(Duration::from_secs(1)).await;
            self.inner.stage(key, payload).await
        }
        async fn complete(&self, token: &UploadToken) -> rtdb_unit_contract::Result<CreateOutcome> {
            self.inner.complete(token).await
        }
        async fn abort(&self, token: &UploadToken) -> rtdb_unit_contract::Result<AbortOutcome> {
            self.inner.abort(token).await
        }
        async fn completed(&self, token: &UploadToken) -> rtdb_unit_contract::Result<Option<BlobMeta>> {
            self.inner.completed(token).await
        }
        fn certifies_tagged_absence(&self) -> bool { true }
    }

    let units = rtdb_unit_store::memory::MemoryUnits::new();
    let sleeps = Arc::new(AtomicUsize::new(0));
    let sleeps_ref = Arc::clone(&sleeps);
    let runtime = rtdb_effects::system::monotonic();
    let delay_clock = Arc::clone(&runtime);
    let delayed_store = Arc::new(units.reader(move |inner| {
        Arc::new(DelayedBlobStore { inner, sleeps: sleeps_ref, runtime: delay_clock }) as Arc<dyn BlobStore>
    }));

    // Build a minimal real input file in `units` and run `SegmentCompactor::execute` through `delayed_store`.
    let table = TableRef::new("public", "docs");
    let state = Arc::new(rtdb_fold_persisted::PartitionState::empty(
        rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    )?);
    let memory = MemoryBudget::new(16 << 20);
    let mut tx = rtdb_fold_persisted::live::TransactionBuffer::new(
        state.value().snapshot(),
        rtdb_storage_encoding::position::TransactionKey { tx_id: rtdb_storage_encoding::position::TxId(1), system_time: Timestamp(100) },
        Arc::clone(&memory),
    )?;
    tx.put(
        table.clone(),
        StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::I64(42))]),
        Interval::ALL,
    )?;
    state.apply(&tx.stage()?)?;
    let frozen = state.freeze()?;
    let (_, live) = frozen.tables().next().unwrap();
    let events: Vec<_> = live.ordered_events()?.iter().map(|e| e.source.event()).collect::<Result<_>>()?;
    let batch = build_event_batch(&events, Some(live.column_types().clone()), None)?;
    let data_bytes = rtdb_ipc::write_file(batch.schema().as_ref(), std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30))?;
    let mut meta_builder = rtdb_format::metadata::MetadataBuilder::new(false, false, state.snapshot().stats_seed());
    meta_builder.write_leaf(&batch)?;
    let (meta_file, stats) = meta_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS)?;
    let directory = rtdb_format::page_directory::PageDirectory::capture_bytes(&data_bytes, &memory)?;
    let meta_bytes = meta_file.with_page_directory(&directory)?.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30))?;

    let data_name: rtdb_storage_encoding::object::PhysicalObjectName = "~objects/00000000000040008000000000000001/01".parse().unwrap();
    let meta_name: rtdb_storage_encoding::object::PhysicalObjectName = "~objects/00000000000040008000000000000001/02".parse().unwrap();
    let stored_data = rtdb_unit_store::memory::put(units.writer(), &ObjectKey::new(data_name.to_string())?, &rtdb_format::ipc::pages::ARROW_FILE, data_bytes.into()).await?;
    let stored_meta = rtdb_unit_store::memory::put(units.writer(), &ObjectKey::new(meta_name.to_string())?, &rtdb_format::ipc::pages::ARROW_FILE, meta_bytes.into()).await?;

    let trie_key = TrieKey::l0(Version(1))?;
    let file_pb = rtdb_catalog::proto::publication::File {
        data: Some(rtdb_catalog::proto::publication::PhysicalObject {
            name: Some(data_name.history_name().into()),
            length: Some(stored_data.length),
            sha256: Some(stored_data.sha256.to_vec()),
            ..Default::default()
        }),
        metadata: Some(rtdb_catalog::proto::publication::PhysicalObject {
            name: Some(meta_name.history_name().into()),
            length: Some(stored_meta.length),
            sha256: Some(stored_meta.sha256.to_vec()),
            ..Default::default()
        }),
        trie_key: Some(trie_key.to_string()),
        summary: Some(rtdb_catalog::proto::publication::Summary { metadata: Some(stats), ..Default::default() }),
        ..Default::default()
    };
    let trie = rtdb_catalog::CatalogTrie::published(&file_pb)?;
    let mut table_stats = BTreeMap::new();
    table_stats.insert(table.clone(), live.block_metadata(state.snapshot().stats_seed())?.0);
    let schema = state.snapshot().table_catalog().fold(&table_stats)?;
    let catalog = rtdb_fold_persisted::catalog::BoundedCatalog::empty(
        rtdb_storage_encoding::coord::SpaceId([1; 32]),
        schema,
        Arc::clone(units.writer()),
        state.snapshot().lineage_keys().object_names().clone(),
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)),
    );
    let tries = state.snapshot().trie_catalog().clone().with_live_tries(table.clone(), [trie.clone()])?;
    state.install_head(Arc::new(catalog), Arc::new(rtdb_fold_persisted::history::DbHead::genesis([1; 16])), Arc::new(tries));

    let input_meta = rtdb_catalog::file_meta(&file_pb)?;
    let input = crate::job::CompactionInput::from_descriptor(&input_meta, &file_pb, Version(1), None)?;
    let job = CompactionJob {
        table: table.clone(),
        base: Version(1),
        inputs: vec![input],
        part: Vec::new(),
        output: TrieKey::compacted(1, None, Vec::new(), [&trie_key])?,
        recency_mode: RecencyMode::Partition,
        absorbs_erase: None,
        horizon: None,
        certifies_pruning: false,
        retry_floor: None,
        dropped_below: None,
        mask: None,
        purge: None,
    };

    // RTDB #10: `spawn_blocking(|| runtime.block_on(work))` inhibited the paused clock's auto-advance and deadlocked the
    // first timer awaited inside `DelayedBlobStore`. The merge now leaves its caller only through the runtime port, and a
    // port on a paused current-thread runtime runs nothing beside its caller.

    assert!(!runtime.parallel(), "a paused current-thread runtime has no executor beside the caller");
    let compactor = SegmentCompactor::new(OWNER, delayed_store, state, memory, MergeConfig::new(std::env::temp_dir()), Arc::clone(&runtime))?;
    let cancel = CancellationToken::new();
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let watchdog = std::thread::spawn(move || {
        assert!(
            done_rx.recv_timeout(Duration::from_secs(5)).is_ok(),
            "SegmentCompactor::execute deadlocked on paused current_thread runtime",
        );
    });
    let before = runtime.now();
    let _result = compactor.execute(&job, &cancel).await;
    assert!(runtime.now() - before >= Duration::from_secs(1));
    let _ = done_tx.send(());
    watchdog.join().unwrap();
    assert!(sleeps.load(Ordering::Relaxed) > 0, "expected delayed store timer to be awaited");
    Ok(())
}

/// One assertion for each version, and one retraction of the version before it, as an index of row counts derives them.
struct VersionCounts;

impl rtdb_fold_persisted::index::SectionDerivation for VersionCounts {
    fn derive(
        &self, _key: &rtdb_index::section::SectionKey, file: &[StoredEvent], histories: &BTreeMap<Iid, Vec<StoredEvent>>,
    ) -> Result<rtdb_index::section::Section> {
        use rtdb_fold_persisted::index::derive::version_of;
        use rtdb_index::{occupancy::posting, section::{Section, Sign, SignedEntry}};

        let mut entries = Vec::new();
        for event in file {
            let at = event.header().version().transaction_version().0;
            entries.push(posting(b"rows", version_of(event), at, event.valid_time.lower().0, []));
            let history = &histories[&event.iid];
            let own = history.iter().position(|other| version_of(other) == version_of(event)).expect("a row's history holds its event");
            if let Some(older) = history.get(own + 1) {
                entries.push(SignedEntry {
                    sign: Sign::Minus, time: event.system_from.0,
                    ..posting(b"rows", version_of(older), at, older.valid_time.lower().0, [])
                });
            }
        }
        Ok(Section::new(entries))
    }
}

/// `rows` stored as one published file under the names `sequence` and `sequence + 1`.
async fn stored_file(
    store: &Arc<UnitStore>, memory: &Arc<MemoryBudget>, database: uuid::Uuid, sequence: u64, key: &TrieKey, rows: &[StoredEvent],
) -> Result<rtdb_catalog::proto::publication::File> {
    stored_pages(store, memory, database, sequence, key, &[rows]).await
}

/// [`stored_file`] with one page for each of `pages`. Where there are several, the rows of each have one first bucket of their own.
async fn stored_pages(
    store: &Arc<UnitStore>, memory: &Arc<MemoryBudget>, database: uuid::Uuid, sequence: u64, key: &TrieKey, pages: &[&[StoredEvent]],
) -> Result<rtdb_catalog::proto::publication::File> {
    let batches = pages.iter().map(|rows| stored_page(rows, key.recency().is_some().then_some(RunEndWidth::I32))).collect::<Result<Vec<_>>>()?;
    let first: Vec<_> = pages.iter().map(|rows| rows[0].iid).collect();
    stored_batches(store, memory, database, sequence, key, &first, &batches).await
}

/// `batches` stored as [`stored_pages`] stores its rows. `first`: the id of the first row of each page.
async fn stored_batches(
    store: &Arc<UnitStore>, memory: &Arc<MemoryBudget>, database: uuid::Uuid, sequence: u64, key: &TrieKey,
    first: &[Iid], batches: &[arrow_array::RecordBatch],
) -> Result<rtdb_catalog::proto::publication::File> {
    use rtdb_catalog::{proto::publication, sealed_under};
    use rtdb_format::{metadata::MetadataBuilder, page_directory::PageDirectory};
    use rtdb_unit_contract::unit_name::UnitName;
    use rtdb_storage_encoding::object::{PhysicalObjectName, published_object_key};

    let dated = key.recency().is_some();
    let data = rtdb_ipc::write_file(batches[0].schema_ref(), batches, &rtdb_budget::memory::MemoryBudget::new(1 << 30))?;
    let directory = PageDirectory::capture(&mut Cursor::new(&data), memory)?;
    let mut builder = MetadataBuilder::new(dated, true, rtdb_keys::memory::stats_seed());
    let mut children = [None; 4];
    for (iid, batch) in first.iter().zip(batches) {
        children[usize::from(rtdb_format::trie::base4_bucket(&iid.0, 0).unwrap())] = Some(builder.write_leaf(batch)?);
    }
    if batches.len() > 1 { builder.write_iid_branch(children)?; }
    let (metadata, details) = builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS)?;
    let (metadata, run_index) = metadata.write_run_index(&directory, std::io::BufWriter::new(Vec::new()), &rtdb_budget::memory::MemoryBudget::new(1 << 30))?;
    let metadata = metadata.into_inner().expect("a buffer in memory flushes");
    let name = |sequence| PhysicalObjectName { database_id: database, sequence }.history_name();
    let mut objects = Vec::new();
    for (sequence, bytes, paging) in [
        (sequence, data, &rtdb_format::ipc::pages::ARROW_FILE as &dyn rtdb_storage_encoding::page_layout::Paging),
        (sequence + 1, metadata, &rtdb_storage_encoding::page_layout::FIXED),
    ] {
        let unit = UnitName::new(ObjectKey::new(published_object_key(name(sequence))?)?)?;
        let stored = store.put_unit(&unit, paging, bytes.into()).await?;
        objects.push(publication::PhysicalObject {
            sealed: sealed_under(stored.sealed.map(|sealed| (sealed.seal, sealed.pages))),
            name: Some(name(sequence).into()), sha256: Some(stored.sha256.to_vec()), length: Some(stored.length), version: None,
        });
    }
    let metadata = objects.pop();
    Ok(publication::File {
        data: objects.pop(), metadata, trie_key: Some(key.to_string()), run_index: Some(run_index.into()),
        summary: Some(publication::Summary { metadata: Some(details), ..Default::default() }),
        ..Default::default()
    })
}

/// One state, held as the snapshot that a merge reads.
struct Held(Arc<PartitionValue>);

impl SnapshotSource for Held {
    fn snapshot(&self) -> Arc<PartitionValue> { Arc::clone(&self.0) }
}

#[tokio::test]
async fn snapshot_derivation_funds_one_output_at_a_time_and_keeps_all_its_predecessors() -> Result<()> {
    use rtdb_catalog::{CatalogTrie, TableCatalog, TrieCatalog};
    use rtdb_fold_persisted::index::SectionDerivation;
    use rtdb_index::section::{Section, SectionKey};
    use rtdb_storage_encoding::coord::Version;

    struct Observe {
        times: Arc<std::sync::Mutex<Vec<Timestamp>>>,
        history: Vec<StoredEvent>,
    }

    impl SectionDerivation for Observe {
        fn derive(&self, key: &SectionKey, file: &[StoredEvent], histories: &RowHistories) -> Result<Section> {
            let [event] = file else { panic!("each output has one event") };
            assert_eq!(histories[&event.iid], self.history);
            self.times.lock().unwrap().push(event.system_from);
            VersionCounts.derive(key, file, histories)
        }
    }

    let memory = MemoryBudget::new(8 << 20);
    let job = task_job(RecencyMode::Partition)?;
    let (mut compactor, mut run) = task_run(Arc::clone(&memory), &job)?;
    let table = run.job.table.clone();
    let database = uuid::Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0098);
    compactor.store = rtdb_unit_store::memory::publisher(&rtdb_unit_store::memory::units(), rtdb_keys::names::LineageId(*database.as_bytes()));
    let day = 86_400_000_000_i64;
    let times: Vec<_> = (1_i64..=80).rev().map(|n| (n * day, StoredOperation::DELETE)).collect();
    let history = versions(&times);
    let file = stored_file(&compactor.store, &memory, database, 1, &TrieKey::l0(Version(80))?, &history).await?;
    let catalog = TrieCatalog::default().with_live_tries(table.clone(), [CatalogTrie::published(&file)?])?;
    let basis = PartitionValue::loaded(catalog, TableCatalog::default().with_entries_for([table.clone()])?, None,
        rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys()).snapshot();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let key = SectionKey { table: table.clone(), identity: [7; 32], generation: 0 };
    let derivation = Box::new(Observe { times: Arc::clone(&seen), history: history.clone() });
    let pool = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&compactor.store), 4 << 20, rtdb_effects::system::monotonic()));
    let compactor = compactor.with_projections(Maintained { keys: vec![key], derivation, declarations: Vec::new() }, pool);
    let projections = compactor.output_projections(run.job, &basis).unwrap();
    assert!(projections.retained.is_some());
    run.outputs[0].sections = Some(compactor.empty_sections(&projections)?);
    let mut dealt = Dealt::none();
    for (index, mut event) in page(&history).into_iter().enumerate() {
        if index != 0 {
            let until = event.system_from.0 + day;
            event.recency = Some(Timestamp(until));
            let date = Some(CivilDate::from_epoch_day(until / day)?);
            let first = &run.outputs[0];
            let mut output = MergeOutput::pending(first.spill.clone(), date, &[], first.schema.clone().with_recency_layout(date));
            output.sections = first.sections.as_ref().map(crate::key_tables::SectionRuns::sibling);
            run.outputs.push(output);
        }
        dealt = dealt.with(index, event);
    }
    assert!(history.len() * 2 * 65_536 > memory.limit_bytes());
    compactor.write_indexed_pages(&projections, &table, &mut run.outputs, dealt, RowHistories::new(), RowHistories::new(),
        &[], &CancellationToken::new()).await?;
    assert_eq!(*seen.lock().unwrap(), history.iter().map(|event| event.system_from).collect::<Vec<_>>());
    assert!(run.outputs.iter().all(|output| output.leaves.len() == 1));
    drop(run);
    drop(projections);
    drop(basis);
    drop(compactor);
    assert_eq!(memory.used_bytes(), 0);
    Ok(())
}

#[test]
fn index_identity_borrows_the_active_binary_leg_and_keeps_unresolved_postings() -> Result<()> {
    use rtdb_format::event::PutColumn;
    use rtdb_storage_encoding::row_key::row_key;
    use rtdb_typed_index::seek::{Index, changes_key};

    let place = b"a\0b";
    let present = changes_key(place, 7, b"here");
    let absent = changes_key(place, 7, b"gone");
    let field = arrow_schema::Field::new("_id", DataType::Binary, true);
    let plain = arrow_array::BinaryArray::from(vec![Some(present.as_slice()), None]);
    let identity = |row| IndexSurvivors::index_identity(Some(PutColumn::Stored(&field, &plain, row)));
    assert!(std::ptr::eq(identity(0).unwrap(), plain.value(0)));
    assert_eq!(identity(1), None);
    assert_eq!(identity(2), None);
    assert_eq!(IndexSurvivors::index_identity(Some(PutColumn::Absent)), None);
    let values = [
        Value::Binary(present.clone()), Value::Utf8("not a posting".into()), Value::Null,
        Value::FixedSizeBinary(absent.clone()), Value::Binary(vec![1]), Value::Binary(absent.clone()),
    ];
    let rows = values.map(|id| StoredEvent {
        position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([4; 16]), system_from: Timestamp(10),
        valid_time: Interval::ALL, recency: None, operation: StoredOperation::Put(StructFields::from([("_id".into(), id)])),
    });
    let batch = EventBatch::new(stored_page(&rows, Some(RunEndWidth::I32))?)?;
    let events = batch.page_events()?;
    let mut survivors = IndexSurvivors { kind: Index::Changes, kept: BTreeSet::new() };
    for _ in 0..2 { survivors.keep_key_of(&row_key(place, b"here")); }
    assert_eq!(survivors.kept.len(), 1);
    for (row, event) in events.iter().enumerate() {
        let borrowed = batch.borrow_event(row)?;
        let from_put = IndexSurvivors::index_identity(EncodedEvent::put_column(&borrowed, "_id"));
        let from_page = IndexSurvivors::index_identity(event.put_column("_id"));
        assert_eq!(from_page, from_put);
        if let Some(key) = from_page {
            assert!(std::ptr::eq(key, batch.put_binary_cell(row, "_id")?.unwrap()));
        }
        assert_eq!(survivors.keeps(event), row != 5);
    }
    assert_eq!(IndexSurvivors::index_identity(events[0].put_column("_id")), Some(present.as_slice()));
    assert_eq!(IndexSurvivors::index_identity(events[3].put_column("_id")), None);
    assert_eq!(IndexSurvivors::index_identity(events[5].put_column("_id")), Some(absent.as_slice()));
    Ok(())
}

#[tokio::test]
async fn an_index_rewrite_keeps_only_its_surviving_identities_across_hot_and_cold_files() -> Result<()> {
    use rtdb_catalog::{CatalogTrie, ColdArchiveRoot, ColdManifest, ColdRunEntry, TableCatalog, TrieCatalog, put_cold_manifest};
    use rtdb_fold_core::erasure::LineageErasures;
    use rtdb_storage_encoding::{coord::Version, key_id::KeyId, position::TxId, row_key::row_key, time::EventPosition};
    use rtdb_typed_index::seek::{Index, changes_key, expires_key, places_key, posted_key};

    let database = uuid::Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0097);
    let store = rtdb_unit_store::memory::publisher(&rtdb_unit_store::memory::units(), rtdb_keys::names::LineageId(*database.as_bytes()));
    let memory = MemoryBudget::new(32 << 20);
    let table = TableRef::new("public", "rows");
    let row = |id: u8, place: &[u8], version: i64, unit: &[u8]| StoredEvent {
        position: Some(EventPosition { transaction: TxId(version), ordinal: 1 }), origin: None, commit_position: 0,
        entity_key: None, iid: Iid([id; 16]), system_from: Timestamp(version * 10), valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([
            ("_id".into(), Value::Binary(row_key(place, &[id]))),
            (UNITS_COLUMN.into(), Value::list(vec![Value::Binary(unit.to_vec())])),
        ])),
    };
    let hot = [
        row(1, b"a\0b", 2, b"open"), row(2, b"a\0b", 2, b"open"),
        row(3, b"closed", 2, b"gone"), row(4, b"capped", 3, b"open"),
    ];
    let hot = stored_file(&store, &memory, database, 1, &TrieKey::l0(Version(3))?, &hot).await?;
    let cap = ForkCap { at: 3, position: 2, system_time: Timestamp(20), valid_time: None };
    let hot = CatalogTrie::published(&hot)?.with_fork_cap(Some(cap));
    let cold_key = TrieKey::new(1, Some(CivilDate::from_epoch_day(1)?), Vec::new(), Version(1))?;
    let cold = [StoredEvent { recency: Some(Timestamp(20)), ..row(5, b"", 1, b"open") }];
    let cold = stored_file(&store, &memory, database, 3, &cold_key, &cold).await?;
    let entry = ColdRunEntry::from_catalog_trie(&CatalogTrie::published(&cold)?.with_first(Version(1)),
        Timestamp(10), Timestamp(10), Timestamp(20), Timestamp(20), None, Version(0))?;
    let mut archive = ColdArchiveRoot::default();
    archive.push_summary(put_cold_manifest(&store, input_key_of(database, 5), &ColdManifest::new(vec![entry])?).await?)?;
    let catalog = TrieCatalog::default().with_live_tries(table.clone(), [hot])?.with_cold_archive(table.clone(), archive)?;
    let state = Arc::new(PartitionValue::loaded(catalog, TableCatalog::default().with_entries_for([table.clone()])?, None,
        rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys()));
    let compactor = SegmentCompactor::new(OWNER, store, Arc::new(Held(Arc::clone(&state))), memory,
        MergeConfig::new(std::env::temp_dir()), rtdb_effects::system::monotonic())?;
    let mut mask = LineageErasures::default();
    mask.close_units([KeyId::of(b"gone").0], Timestamp(5));
    let basis = state.snapshot();
    for kind in Index::ALL {
        let mut survivors = IndexSurvivors { kind, kept: BTreeSet::new() };
        compactor.index_source_tries(&basis, &table, &mask, &mut survivors, &CancellationToken::new()).await?;
        let expected = match kind {
            Index::Places => BTreeSet::from([places_key(b"a\0b"), places_key(b"")]),
            Index::Changes | Index::Expires | Index::Units => {
                BTreeSet::from([row_key(b"a\0b", &[1]), row_key(b"a\0b", &[2]), row_key(b"", &[5])])
            }
        };
        assert_eq!(survivors.kept, expected);
        let posting = |id: u8| {
            let key = match kind {
                Index::Places => places_key(b"a\0b"),
                Index::Changes => changes_key(b"a\0b", 3, &[id]),
                Index::Expires => expires_key(b"a\0b", -1, &[id]),
                Index::Units => posted_key(&[7; 32], &row_key(b"a\0b", &[id])),
            };
            StoredEvent { operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::Binary(key))])),
                ..row(id, b"a\0b", 2, b"open") }
        };
        let entries = EventBatch::new(stored_page(&[posting(1), posting(9)], None)?)?.page_events()?;
        assert!(survivors.keeps(&entries[0]));
        assert_eq!(survivors.keeps(&entries[1]), kind == Index::Places);
    }
    Ok(())
}

#[tokio::test]
async fn a_merge_of_an_input_unlike_its_record_writes_nothing_and_tells_which_file_it_is() -> Result<()> {
    use rtdb_catalog::{TableCatalog, proto::publication};
    use rtdb_observe::recording::IncidentRecorder;
    use rtdb_storage_encoding::{coord::Version, position::TxId, time::EventPosition};
    use rtdb_value::error::FaultKind;

    let database = uuid::Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0093);
    let units = rtdb_unit_store::memory::publisher(&rtdb_unit_store::memory::units(), rtdb_keys::names::LineageId(*database.as_bytes()));
    let recorder = Arc::new(IncidentRecorder::default());
    let store = Arc::new(units.as_ref().clone().with_damage_told_to(recorder.clone()));
    let memory = MemoryBudget::new(64 << 20);
    let table = TableRef::new("public", "rows");
    let row = StoredEvent {
        position: Some(EventPosition { transaction: TxId(3), ordinal: 1 }), origin: None, commit_position: 0,
        entity_key: None, iid: Iid([1; 16]), system_from: Timestamp(30), valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([("value".into(), Value::I64(3))])),
    };
    let flushed = TrieKey::l0(Version(3))?;
    let whole = stored_file(&store, &memory, database, 1, &flushed, std::slice::from_ref(&row)).await?;
    let state = PartitionValue::loaded(Default::default(), TableCatalog::default().with_entries_for([table.clone()])?, None,
        rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys());
    let compactor = SegmentCompactor::new(
        OWNER, Arc::clone(&store), Arc::new(Held(Arc::new(state))), memory, MergeConfig::new(std::env::temp_dir()), rtdb_effects::system::monotonic(),
    )?;
    let merge = async |file: &publication::File| {
        let input = crate::job::CompactionInput::from_descriptor(&rtdb_catalog::file_meta(file)?, file, Version(4), None)?;
        let job = CompactionJob {
            table: table.clone(), base: Version(4), inputs: vec![input], part: Vec::new(),
            output: TrieKey::compacted(1, None, Vec::new(), [&flushed])?, recency_mode: RecencyMode::Partition,
            absorbs_erase: None, horizon: None, certifies_pruning: false, retry_floor: None, dropped_below: None, mask: None, purge: None,
        };
        compactor.execute(&job, &CancellationToken::new()).await
    };
    let unlike = |object: &Option<publication::PhysicalObject>| {
        object.clone().map(|object| publication::PhysicalObject { sha256: Some(vec![7; 32]), ..object })
    };
    for (file, sequence, kind) in [
        (publication::File { data: unlike(&whole.data), ..whole.clone() }, 1, "data file"),
        (publication::File { metadata: unlike(&whole.metadata), ..whole.clone() }, 2, "metadata file"),
    ] {
        for told in [1, 0] {
            let refused = merge(&file).await.unwrap_err();
            assert!(refused.has_detail(public::CORRUPT_OBJECT));
            assert_eq!(refused.context.get("key"), Some(&input_key_of(database, sequence).to_string().into()));
            let incidents = recorder.take();
            assert_eq!(incidents.len(), told);
            assert!(incidents.iter().all(|incident| incident.detail.contains(kind)));
        }
    }
    assert_eq!(merge(&whole).await?.wire().outputs.len(), 1);
    assert!(recorder.take().is_empty());
    Ok(())
}

#[test]
fn dated_output_uses_the_configured_limit_even_without_a_promotion_time() {
    let config = MergeConfig::new(std::env::temp_dir());
    assert_eq!(config.dated_output_target(), crate::DEFAULT_TARGET_COLD_FILE_BYTES);
    let policy = crate::ColdTierPolicy {
        target_cold_file_bytes: crate::MAX_TARGET_COLD_FILE_BYTES,
        ..Default::default()
    };
    assert_eq!(config.with_cold_tier(Some(policy)).dated_output_target(), crate::MAX_TARGET_COLD_FILE_BYTES);
}

#[tokio::test]
async fn only_a_section_that_can_be_carried_needs_the_event_index() -> Result<()> {
    use rtdb_catalog::proto::publication;
    use rtdb_fold_core::erasure::LineageErasures;
    use rtdb_index::section::SectionKey;
    use rtdb_storage_encoding::{coord::Version, key_id::KeyId};

    let mut job = task_job(RecencyMode::Partition)?;
    let (compactor, _) = task_run(MemoryBudget::new(1 << 20), &job)?;
    let input = |sequence: u64, last: Option<u64>, generations: &[u64]| -> Result<crate::CompactionInput> {
        let object = |n| Some(publication::PhysicalObject {
            name: Some(input_name(n).into()), length: Some(64), sha256: Some(vec![1; 32]), ..Default::default()
        });
        let file = publication::File {
            data: object(sequence), metadata: object(sequence + 1), trie_key: Some(TrieKey::l0(Version(sequence))?.to_string()),
            sections: generations.iter().enumerate().map(|(i, generation)| publication::IndexSection {
                identity: Some(vec![7; 32]), generation: Some(*generation), object: object(sequence + 2 + i as u64),
            }).collect(),
            summary: Some(publication::Summary {
                positions: last.map(|last| publication::PositionRange { first: Some(1), last: Some(last) }),
                ..Default::default()
            }),
            ..Default::default()
        };
        crate::CompactionInput::from_descriptor(&rtdb_catalog::file_meta(&file)?, &file, Version(8), None)
    };
    let current = SectionKey { table: job.table.clone(), identity: [7; 32], generation: 4 };
    let other = SectionKey { table: TableRef::new("other", "docs"), generation: 3, ..current.clone() };
    let storage = compactor.index_pool();
    let compactor = compactor.with_projections(Maintained {
        keys: vec![current, other], derivation: Box::new(VersionCounts), declarations: Vec::new(),
    }, storage);
    job.inputs = vec![input(5, Some(5), &[4, 4])?];
    assert!(compactor.recording_for(&job).is_none());
    for (last, tracks) in [(None, false), (Some(3), false), (Some(2), true)] {
        job.inputs = vec![input(5, Some(5), &[4, 3, 3, 4])?, input(2, last, &[])?];
        assert_eq!(compactor.recording_for(&job).is_some(), tracks);
    }
    job.recency_mode = RecencyMode::Preserve;
    assert!(compactor.recording_for(&job).is_none());
    job.recency_mode = RecencyMode::Partition;
    let mut mask = LineageErasures::default();
    mask.close_units([KeyId::of(b"closed").0], Timestamp(5));
    job.mask = Some(Arc::new(mask));
    assert!(compactor.recording_for(&job).is_none());
    Ok(())
}

#[tokio::test]
async fn a_date_with_more_rows_than_the_target_gets_several_files_and_no_row_is_cut_in_two() -> Result<()> {
    use rtdb_catalog::{TableCatalog, TrieCatalog};
    use rtdb_fold_persisted::index::{derive::version_of, read_section};
    use rtdb_index::{occupancy, section::Section};
    use rtdb_storage_encoding::{coord::Version, position::TxId, time::EventPosition};

    let database = uuid::Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0094);
    let store = rtdb_unit_store::memory::publisher(&rtdb_unit_store::memory::units(), rtdb_keys::names::LineageId(*database.as_bytes()));
    let memory = MemoryBudget::new(64 << 20);
    let table = TableRef::new("public", "rows");
    let row = |id: u8, version: i64| StoredEvent {
        position: Some(EventPosition { transaction: TxId(version), ordinal: 1 }), origin: None, commit_position: 0,
        entity_key: None, iid: Iid([id; 16]), system_from: Timestamp(version * 10), valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([("value".into(), Value::I64(version))])),
    };
    // Each row has two versions that ended, both in one week, and one that is current. The rows lie on three pages.
    let pages: Vec<Vec<_>> = [0x01, 0x41, 0x81].into_iter().map(|id| (1..=3).rev().map(|version| row(id, version)).collect()).collect();
    let pages: Vec<&[StoredEvent]> = pages.iter().map(Vec::as_slice).collect();
    let flushed = TrieKey::l0(Version(3))?;
    let mut file = stored_pages(&store, &memory, database, 1, &flushed, &pages).await?;
    let key = occupancy::key(table.clone());
    let postings = Section::new(pages.iter().flat_map(|page| page.iter()).map(|event| {
        let version = version_of(event);
        occupancy::posting(&version.iid, version, version.version, event.valid_time.lower().0, [])
    }).collect());
    let sparse_key = rtdb_index::section::SectionKey { identity: [7; 32], ..key.clone() };
    let sparse = Section::new(vec![postings.entries()[0].clone()]);
    let names = store.object_allocator()?;
    file.sections.push(crate::key_tables::put_section(&store, &names, &key, postings).await?);
    file.sections.push(crate::key_tables::put_section(&store, &names, &sparse_key, sparse.clone()).await?);
    let state = Arc::new(PartitionValue::loaded(Default::default(), TableCatalog::default().with_entries_for([table.clone()])?, None,
        rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys()));
    for (target, dated) in [(1, vec![(0, 2), (1, 2), (2, 2)]), (u64::MAX, vec![(0, 6)])] {
        let mut policy = crate::compact::cold_tier::ColdTierPolicy::default();
        policy.target_cold_file_bytes = target;
        let compactor = SegmentCompactor::new(
            OWNER, Arc::clone(&store), Arc::new(Held(Arc::clone(&state))), Arc::clone(&memory),
            MergeConfig::new(std::env::temp_dir()).with_cold_tier(Some(policy)), rtdb_effects::system::monotonic(),
        )?;
        let job = CompactionJob {
            table: table.clone(), base: Version(4), part: Vec::new(),
            inputs: vec![crate::job::CompactionInput::from_descriptor(&rtdb_catalog::file_meta(&file)?, &file, Version(4), None)?],
            output: TrieKey::compacted(1, None, Vec::new(), [&flushed])?, recency_mode: RecencyMode::Partition,
            absorbs_erase: None, horizon: None, certifies_pruning: false, retry_floor: None, dropped_below: None, mask: None, purge: None,
        };
        let record = compactor.execute(&job, &CancellationToken::new()).await?;
        let written = record.wire().outputs.iter().map(|output| {
            let key: TrieKey = output.trie_key.as_deref().unwrap().parse()?;
            let rows = output.summary.as_ref().unwrap().metadata.as_ref().unwrap().row_count.unwrap();
            Ok((key.recency().is_some(), (key.ordinal(), rows)))
        }).collect::<Result<Vec<_>>>()?;
        assert_eq!(written.iter().filter(|(dated, _)| *dated).map(|(_, file)| *file).collect::<Vec<_>>(), dated);
        assert_eq!(written.iter().filter(|(dated, _)| !dated).map(|(_, file)| *file).collect::<Vec<_>>(), [(0, 3)], "the current file is one");
        let tries = record.wire().outputs.iter().map(rtdb_catalog::CatalogTrie::published).collect::<Result<Vec<_>>>()?;
        for (index, trie) in tries.iter().enumerate() {
            let mut versions = BTreeSet::new();
            for object in trie.index_sections().runs(&key) {
                let section = read_section(&store, object, &key, None, &memory).await?.unwrap();
                versions.extend(section.entries().iter().map(|entry| entry.version));
            }
            let primary = index == dated.len();
            let expected: BTreeSet<_> = pages.iter().enumerate().filter(|(page, _)| primary || dated.len() == 1 || *page == index)
                .flat_map(|(_, page)| page.iter()).filter(|row| (row.system_from == Timestamp(30)) == primary).map(version_of).collect();
            assert_eq!(versions, expected);
            let mut runs = trie.index_sections().runs(&sparse_key);
            let section = read_section(&store, runs.next().unwrap(), &sparse_key, None, &memory).await?.unwrap();
            assert!(runs.next().is_none());
            if expected.contains(&sparse.entries()[0].version) {
                assert_eq!(section.entries(), sparse.entries());
            } else {
                assert!(section.is_empty());
            }
        }
        TrieCatalog::default().with_live_tries(table.clone(), tries)?;
    }
    Ok(())
}

#[tokio::test]
async fn a_merge_that_closes_a_unit_carries_no_section_that_nothing_maintains() -> Result<()> {
    use std::collections::BTreeSet;
    use rtdb_catalog::{CatalogEvent, TableCatalog, publish::Publication};
    use rtdb_fold_core::erasure::LineageErasures;
    use rtdb_catalog::page_names::database_id;
    use rtdb_fold_persisted::{
        catalog::{BoundedCatalog, PageCache}, head::HeadState, history::DbHead, index::derive::version_of, live::LiveIndex,
    };
    use rtdb_index::{occupancy, section::{Section, SectionKey}};
    use rtdb_storage_encoding::{coord::{Lsn, Version}, object::ObjectRef, position::TxId, time::EventPosition, key_id::KeyId};

    let database = uuid::Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0092);
    let store = rtdb_unit_store::memory::publisher(&rtdb_unit_store::memory::units(), rtdb_keys::names::LineageId(*database.as_bytes()));
    let memory = MemoryBudget::new(64 << 20);
    let table = TableRef::new("public", "rows");
    let row = StoredEvent {
        position: Some(EventPosition { transaction: TxId(3), ordinal: 1 }), origin: None, commit_position: 0,
        entity_key: None, iid: Iid([1; 16]), system_from: Timestamp(30), valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([("value".into(), Value::I64(3))])),
    };
    let flushed = TrieKey::l0(Version(3))?;
    let mut file = stored_file(&store, &memory, database, 1, &flushed, std::slice::from_ref(&row)).await?;
    let unmaintained = SectionKey { table: table.clone(), identity: [7; 32], generation: 0 };
    let intrinsic = occupancy::key(table.clone());
    let section = Section::new(vec![occupancy::posting(b"place", version_of(&row), 3, row.valid_time.lower().0, [])]);
    let names = store.object_allocator()?;
    for key in [&unmaintained, &intrinsic] {
        file.sections.push(crate::key_tables::put_section(&store, &names, key, section.clone()).await?);
    }

    let tables = TableCatalog::default().with_entries_for([table.clone()])?;
    let publication = Publication {
        table_oid: tables.entry(&table).unwrap().oid, base: Lsn(0), inputs: Vec::new(), tail: Some((Version(0), Version(3))),
        outputs: vec![ObjectRef::try_from(&file)?], absorbs_erase: None, horizon: None,
    };
    let catalog = BoundedCatalog::empty(
        database_id(database), tables, Arc::clone(&store), rtdb_keys::memory::object_name_key(), PageCache::new(Arc::clone(&memory)),
    ).step(Version(4), &CatalogEvent::Publish(PublishRecord::fixture(&publication, vec![file.clone()])?)).unwrap();
    let config = rtdb_format::trie::TrieConfig::default();
    let meta = Arc::new(DbHead::genesis(*database.as_bytes()));
    let head = HeadState::from_parts(catalog, meta, LiveIndex::new(None, config.clone()), rtdb_keys::memory::lineage_keys())?
        .make_resident(std::slice::from_ref(&table)).await?;
    let compactor = SegmentCompactor::new(
        OWNER, Arc::clone(&store), Arc::new(Held(Arc::new(PartitionValue::at_head(&head, None, config)))), memory,
        MergeConfig::new(std::env::temp_dir()), rtdb_effects::system::monotonic(),
    )?;

    let mut closing = LineageErasures::default();
    closing.close_units([KeyId::of(b"closed").0], Timestamp(5));
    let input = crate::job::CompactionInput::from_descriptor(&rtdb_catalog::file_meta(&file)?, &file, Version(4), None)?;
    for (mask, carried) in [
        (None, BTreeSet::from([unmaintained.identity, intrinsic.identity])),
        (Some(Arc::new(closing)), BTreeSet::from([intrinsic.identity])),
    ] {
        let job = CompactionJob {
            table: table.clone(), base: Version(4), inputs: vec![input.clone()], part: Vec::new(),
            output: TrieKey::compacted(1, None, Vec::new(), [&flushed])?, recency_mode: RecencyMode::Partition,
            absorbs_erase: None, horizon: None, certifies_pruning: false, retry_floor: None, dropped_below: None, mask, purge: None,
        };
        let merged = compactor.execute(&job, &CancellationToken::new()).await?;
        let [output] = merged.wire().outputs.as_slice() else { panic!("one row that is still current makes one file") };
        let sections = output.sections.iter()
            .map(|section| <[u8; 32]>::try_from(section.identity.as_deref().unwrap()).unwrap()).collect::<BTreeSet<_>>();
        assert_eq!(sections, carried);
        for section in &output.sections {
            let name: rtdb_storage_encoding::object::ObjectName = section.object.as_ref().unwrap().name.clone().unwrap().try_into()?;
            let object = ObjectKey::new(rtdb_storage_encoding::object::published_object_key(name)?)?;
            let bytes = store.read_object(&object, rtdb_store::ObjectRead::Whole).await?;
            assert_eq!(Section::decode(&bytes)?.into_entries().len(), 1, "the row stays, and so does its entry");
        }
    }

    // A second run with the same entry. No plan can merge it, so the refusal says which file it is.
    file.sections.push(crate::key_tables::put_section(&store, &names, &unmaintained, section).await?);
    let input = crate::job::CompactionInput::from_descriptor(&rtdb_catalog::file_meta(&file)?, &file, Version(4), None)?;
    let job = CompactionJob {
        table: table.clone(), base: Version(4), inputs: vec![input], part: Vec::new(),
        output: TrieKey::compacted(1, None, Vec::new(), [&flushed])?, recency_mode: RecencyMode::Partition,
        absorbs_erase: None, horizon: None, certifies_pruning: false, retry_floor: None, dropped_below: None, mask: None, purge: None,
    };
    let refused = compactor.execute(&job, &CancellationToken::new()).await.unwrap_err();
    assert_eq!(refused.code, crate::errors::UNACCOUNTED);
    let named = UnaccountedFile::refused_by(&refused);
    assert_eq!(named.iter().map(|file| file.file.clone()).collect::<Vec<_>>(), [input_key_of(database, 1).to_string()]);
    Ok(())
}

#[tokio::test]
async fn a_pruning_job_over_an_archived_run_counts_every_row_once() -> Result<()> {
    use rtdb_catalog::{CatalogEvent, ColdArchiveRoot, ColdManifest, ColdRunEntry, ColdSource, TableCatalog, publish::Publication, put_cold_manifest};
    use rtdb_catalog::page_names::database_id;
    use rtdb_fold_persisted::{
        catalog::{BoundedCatalog, PageCache, roots::base_inventory}, head::HeadState, history::DbHead, index::SectionDerivation as _,
        live::LiveIndex, sections::HistoryFloorRaised,
    };
    use rtdb_index::section::{Section, SectionKey, Sign};
    use rtdb_storage_encoding::{
        coord::{Lsn, Version}, object::{ObjectName, ObjectRef, published_object_key}, position::TxId, schema::Framed, time::EventPosition,
    };

    let database = uuid::Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0091);
    let store = rtdb_unit_store::memory::publisher(&rtdb_unit_store::memory::units(), rtdb_keys::names::LineageId(*database.as_bytes()));
    let memory = MemoryBudget::new(64 << 20);
    let table = TableRef::new("public", "rows");
    let row = |id: u8, version: i64, closed: Option<i64>| StoredEvent {
        position: Some(EventPosition { transaction: TxId(version), ordinal: 1 }), origin: None, commit_position: 0,
        entity_key: None, iid: Iid([id; 16]), system_from: Timestamp(version * 10), valid_time: Interval::ALL, recency: closed.map(Timestamp),
        operation: StoredOperation::Put(StructFields::from([("value".into(), Value::I64(version))])),
    };
    // Each row has its versions at 10, 20 and 30, and row 4 one more at 40. The archive holds the first of row 1, the second
    // of row 3 and the third of row 4, which starts at the horizon. It holds nothing of row 2.
    let archived = [row(1, 1, Some(20)), row(3, 2, Some(30)), row(4, 3, Some(40))];
    let hot = [
        row(1, 3, None), row(1, 2, None), row(2, 3, None), row(2, 2, None), row(2, 1, None), row(3, 3, None), row(3, 1, None),
        row(4, 4, None), row(4, 2, None), row(4, 1, None),
    ];
    let day = CivilDate::from_epoch_day(1)?;
    let cold_file = stored_file(&store, &memory, database, 1, &TrieKey::new(1, Some(day), Vec::new(), Version(3))?, &archived).await?;
    let hot_file = stored_file(&store, &memory, database, 3, &TrieKey::new(1, None, Vec::new(), Version(4))?, &hot).await?;

    let space = database_id(database);
    let entry = ColdRunEntry {
        source: Some(ColdSource {
            descriptor: cold_file.descriptor_body(), source_catalog: space, producer: space, admitted: Version(2), sections_view: None,
        }),
        ..ColdRunEntry::from_catalog_trie(
            &rtdb_catalog::CatalogTrie::published(&cold_file)?.with_first(Version(1)),
            Timestamp(10), Timestamp(30), Timestamp(20), Timestamp(40), None, Version(0),
        )?
    };
    let summary = put_cold_manifest(&store, ObjectKey::new("~objects/00000000000040008000000000000091/05")?, &ColdManifest::new(vec![entry])?).await?;
    let mut archive = ColdArchiveRoot::default();
    archive.push_summary(summary)?;

    let horizon = Timestamp(30);
    let raise = Framed::encode(&HistoryFloorRaised { position: Version(3), time: horizon.0 })?;
    let meta = DbHead::genesis(*database.as_bytes()).fold_control(&raise, 5)?.with_cold_archive(table.clone(), archive)?;
    let tables = TableCatalog::default().with_entries_for([table.clone()])?;
    let publication = Publication {
        table_oid: tables.entry(&table).unwrap().oid, base: Lsn(0), inputs: Vec::new(), tail: Some((Version(0), Version(4))),
        outputs: vec![ObjectRef::try_from(&hot_file)?], absorbs_erase: None, horizon: None,
    };
    let catalog = BoundedCatalog::empty(space, tables, Arc::clone(&store), rtdb_keys::memory::object_name_key(), PageCache::new(Arc::clone(&memory)))
        .step(Version(5), &CatalogEvent::Publish(PublishRecord::fixture(&publication, vec![hot_file])?)).unwrap()
        .with_floor_raised(horizon)
        .with_head_image_with(&meta, &rtdb_fold_persisted::BaseHead, &base_inventory())?;
    let jobs = crate::available_jobs_erasing(&catalog, None, Some(horizon)).await?;
    let [job] = jobs.as_slice() else { panic!("expected one pruning job") };
    assert_eq!((job.horizon(), job.certifies_pruning), (Some(horizon), true));

    let config = rtdb_format::trie::TrieConfig::default();
    let head = HeadState::from_parts(catalog, Arc::new(meta), LiveIndex::new(None, config.clone()), rtdb_keys::memory::lineage_keys())?
        .make_resident(std::slice::from_ref(&table)).await?;
    assert!(head.snapshot().cold_archive(&table).is_some());
    let key = SectionKey { table: table.clone(), identity: [7; 32], generation: 0 };
    let maintained = Maintained { keys: vec![key.clone()], derivation: Box::new(VersionCounts), declarations: Vec::new() };
    let pool = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
    let compactor = SegmentCompactor::new(
        OWNER,
        Arc::clone(&store), Arc::new(Held(Arc::new(PartitionValue::at_head(&head, None, config)))), Arc::clone(&memory),
        MergeConfig::new(std::env::temp_dir()), rtdb_effects::system::monotonic(),
    )?.with_projections(maintained, pool);
    let pruned = compactor.execute(job, &CancellationToken::new()).await?;

    let (mut kept, mut entries) = (Vec::new(), Vec::new());
    let bytes = async |object: &rtdb_catalog::proto::publication::PhysicalObject| -> Result<Bytes> {
        let name: ObjectName = object.name.clone().expect("a stored object has a name").try_into()?;
        Ok(store.read_object(&ObjectKey::new(published_object_key(name)?)?, rtdb_store::ObjectRead::Whole).await?)
    };
    for file in &pruned.wire().outputs {
        let data = bytes(file.data.as_ref().unwrap()).await?;
        let mut data = EventFile::open(Arc::from(data.as_ref()))?;
        for page in 0..data.page_count() {
            let page = EventBatch::new(data.read_page(page)?)?;
            for row in 0..page.len() {
                let header = page.header(row)?;
                kept.push((header.iid.0[0], header.system_from.0 / 10));
            }
        }
        for section in &file.sections {
            entries.extend(Section::decode(&bytes(section.object.as_ref().unwrap()).await?)?.into_entries());
        }
    }
    kept.sort_unstable();
    assert_eq!(kept, [(1, 2), (1, 3), (2, 2), (2, 3), (3, 1), (3, 3), (4, 2), (4, 4)],
        "a row loses its first version unless the archive holds one of it from before the horizon");

    // The archived run keeps the entries that its own flushes derived for it.
    let mut histories = BTreeMap::<_, Vec<_>>::new();
    for event in archived.iter().chain(&hot) { histories.entry(event.iid).or_default().push(event.clone()); }
    for history in histories.values_mut() { history.sort_by_key(|event| std::cmp::Reverse(event.system_from)); }
    entries.extend(VersionCounts.derive(&key, &archived, &histories)?.into_entries());
    let mut counts = BTreeMap::<(u8, i64), i64>::new();
    for entry in entries {
        *counts.entry((entry.version.iid[0], entry.version.system_from / 10)).or_default() += if entry.sign == Sign::Plus { 1 } else { -1 };
    }
    counts.retain(|_, count| *count != 0);
    assert_eq!(counts, BTreeMap::from([((1, 3), 1), ((2, 3), 1), ((3, 3), 1), ((4, 4), 1)]),
        "over the output and the archive only the newest version of each row counts, and once");
    Ok(())
}

/// Keeps the reports of units that a file's evidence leaves out, and of files with a cell that no reader decodes.
#[derive(Default)]
struct Missed(std::sync::Mutex<Vec<rtdb_file_rewrite::findings::MissedUnits>>, std::sync::Mutex<Vec<crate::RefusedFile>>);

impl crate::CompactionObserver for Missed {
    fn failed(&self, _: &crate::CompactionFailure) {}
    fn refused(&self, _: &crate::Refused) {}
    fn removal_behind(&self, _: &crate::RemovalBehind) {}
    fn outside_bounds(&self, _: &rtdb_file_rewrite::findings::OutsideBounds) {}
    fn units_missed(&self, missed: &rtdb_file_rewrite::findings::MissedUnits) { self.0.lock().unwrap().push(missed.clone()); }
    fn unread_cell(&self, held: &crate::RefusedFile) { self.1.lock().unwrap().push(held.clone()); }
}

/// The erase of the unit is long settled here: the search that its receipt rests on passed the file over.
#[tokio::test]
async fn a_merge_tells_of_a_unit_that_the_file_s_evidence_leaves_out_and_removes_what_an_erase_closed() -> Result<()> {
    use rtdb_catalog::{CatalogTrie, SegmentUnits, TableCatalog, UnitEvidence, proto::publication, put_unit_set};
    use rtdb_fold_core::erasure::LineageErasures;
    use rtdb_storage_encoding::{coord::Version, object::PhysicalObjectName, position::TxId, time::EventPosition, key_id::KeyId};

    let database = uuid::Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0094);
    let store = Arc::new(rtdb_unit_store::memory::publisher(
        &rtdb_unit_store::memory::units(), rtdb_keys::names::LineageId(*database.as_bytes()),
    ).as_ref().clone());
    let memory = MemoryBudget::new(64 << 20);
    let table = TableRef::new("public", "rows");
    let row = |n: u8, unit: &[u8], text: &str| StoredEvent {
        position: Some(EventPosition { transaction: TxId(3), ordinal: u64::from(n) }), origin: None, commit_position: 0,
        entity_key: None, iid: Iid([n; 16]), system_from: Timestamp(30), valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([
            (UNITS_COLUMN.into(), Value::list(vec![Value::Binary(unit.to_vec())])), ("text".into(), Value::Utf8(text.into())),
        ])),
    };
    let (closed, open) = (KeyId::of(b"closed"), KeyId::of(b"open"));
    let evidence = |units: &[KeyId]| -> Result<UnitEvidence> {
        let mut evidence = SegmentUnits::for_table(&table);
        for unit in units { evidence.observe_unit(*unit, &memory)?; }
        evidence.finish()
    };
    let flushed = TrieKey::l0(Version(3))?;
    let rows = [row(1, b"closed", "secret"), row(2, b"open", "kept")];
    let stored = stored_file(&store, &memory, database, 1, &flushed, &rows).await?;
    let state = PartitionValue::loaded(Default::default(), TableCatalog::default().with_entries_for([table.clone()])?, None,
        rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys());
    let missed = Arc::new(Missed::default());
    let compactor = SegmentCompactor::new(
        OWNER, Arc::clone(&store), Arc::new(Held(Arc::new(state))), Arc::clone(&memory), MergeConfig::new(std::env::temp_dir()), rtdb_effects::system::monotonic(),
    )?.with_observer(missed.clone());
    let mut mask = LineageErasures::default();
    mask.close_units([closed.0], Timestamp(1));
    let mask = Arc::new(mask);
    // Each case: the units that the filter names, those that the set names, and those that one of them leaves out.
    let both = [closed, open];
    let cases: [(&[KeyId], &[KeyId], &[KeyId], &[KeyId]); 4] = [
        (&[open], &both, &[closed], &[]), (&both, &[open], &[closed], &[]), (&both, &[closed], &[], &[open]), (&both, &both, &[], &[]),
    ];
    for (sequence, (filter, set, left_closed, left_open)) in (10u64..).zip(cases) {
        let set = evidence(set)?.set;
        let file = publication::File {
            unit_filter: Some(evidence(filter)?.filter), unit_count: Some(set.len() as u64),
            unit_set: put_unit_set(&store, PhysicalObjectName { database_id: database, sequence }, &set).await?, ..stored.clone()
        };
        let searched = rtdb_file_rewrite::unit_search::may_hold_units(&file, &[closed.0], &store, &memory).await?;
        assert_eq!(searched, left_closed.is_empty(), "an erase of the unit passes the file over exactly where its evidence leaves it out");
        let mut patched = rtdb_file_rewrite::HeldUnits::of(rtdb_catalog::RecordedUnits::filter_of(&table, &CatalogTrie::published(&file)?, &memory)?);
        patched.hold_to_page(&table, &stored_page(&rows, None)?, |unit| *unit == closed, &memory);
        let told = patched.missed(database, &table, &input_key_of(database, 1), EvidenceRewrite::Erase);
        assert_eq!(told.map(|told| (told.rows, told.closed, told.open)),
            (!filter.contains(&closed)).then(|| (1, [closed].into(), Default::default())), "a patch compares the filter alone");
        let input = crate::job::CompactionInput::from_descriptor(&rtdb_catalog::file_meta(&file)?, &file, Version(4), None)?;
        let job = CompactionJob {
            table: table.clone(), base: Version(4), inputs: vec![input], part: Vec::new(),
            output: TrieKey::compacted(1, None, Vec::new(), [&flushed])?, recency_mode: RecencyMode::Partition,
            absorbs_erase: None, horizon: None, certifies_pruning: false, retry_floor: None, dropped_below: None,
            mask: Some(Arc::clone(&mask)), purge: None,
        };
        let record = compactor.execute(&job, &CancellationToken::new()).await?;
        let told = std::mem::take(&mut *missed.0.lock().unwrap());
        assert_eq!(told.len(), usize::from(!(left_closed.is_empty() && left_open.is_empty())));
        for told in &told {
            assert_eq!((told.rows, told.file.as_str()), (1, input_key_of(database, 1).to_string().as_str()));
            assert!(told.closed.iter().eq(left_closed) && told.open.iter().eq(left_open));
            let digest = rtdb_storage_encoding::ordered_hex::hex_bytes(&left_closed.iter().chain(left_open).next().unwrap().0);
            assert!(told.to_string().contains(&digest));
        }
        let [output] = record.wire().outputs.as_slice() else { panic!("expected one output") };
        assert!(!output.may_contain_units([closed])? && output.may_contain_units([open])?);
        assert!(!rtdb_file_rewrite::unit_search::may_hold_units(output, &[closed.0], &store, &memory).await?);
        let bytes = store.read_object(&CatalogTrie::published(output)?.data_key(), rtdb_store::ObjectRead::Whole).await.map_err(crate::invalid)?;
        let mut data = ArrowFile::open(bytes.to_vec().into(), None)?;
        let mut operations = Vec::new();
        for page in 0..data.page_count() {
            let events = EventBatch::new(data.read_page(page)?)?;
            for index in 0..events.len() { operations.push(events.read_event(index)?.operation); }
        }
        assert_eq!(operations.len(), 2);
        assert!(operations.contains(&StoredOperation::Redacted) && operations.contains(&row(2, b"open", "kept").operation));
    }
    Ok(())
}

/// One row with a cell of units that lists no binaries, beside one of a closed unit.
#[tokio::test]
async fn a_row_whose_units_cannot_be_read_holds_up_its_own_file_and_no_other_row_of_a_search() -> Result<()> {
    use rtdb_catalog::{CatalogTrie, TableCatalog};
    use rtdb_fold_persisted::persisted::held_versions_of;
    use rtdb_storage_encoding::{coord::Version, position::TxId, time::EventPosition, key_id::KeyId};

    let database = uuid::Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0095);
    let store = Arc::new(rtdb_unit_store::memory::publisher(
        &rtdb_unit_store::memory::units(), rtdb_keys::names::LineageId(*database.as_bytes()),
    ).as_ref().clone());
    let memory = MemoryBudget::new(64 << 20);
    let table = TableRef::new("public", "rows");
    let row = |n: u8, units: Value| StoredEvent {
        position: Some(EventPosition { transaction: TxId(3), ordinal: u64::from(n) }), origin: None, commit_position: 0,
        entity_key: None, iid: Iid([n; 16]), system_from: Timestamp(30), valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([(UNITS_COLUMN.into(), units)])),
    };
    let listed = || Value::list(vec![Value::Binary(b"closed".to_vec())]);
    let rows = [row(1, Value::Binary(b"closed".to_vec())), row(2, listed())];
    let (first, second) = (TrieKey::l0(Version(3))?, TrieKey::l0(Version(4))?);
    let damaged = stored_file(&store, &memory, database, 1, &first, &rows).await?;
    let whole = stored_file(&store, &memory, database, 3, &second, &[row(3, listed())]).await?;

    let tables = TableCatalog::default().with_entries_for([table.clone()])?;
    let slug = tables.entry(&table).unwrap().slug.clone();
    let pool = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
    let closed = [KeyId::of(b"closed").0];
    let found = held_versions_of(&pool, &memory, &slug, &CatalogTrie::published(&damaged)?, &table, &closed, None).await?;
    assert!(found.versions.keys().eq([&Iid([2; 16])]), "the readable row is found although its neighbour is damaged");
    let unread: Vec<_> = found.unread.iter().map(|row| (row.page, row.row, row.iid)).collect();
    assert_eq!(unread, [(0, 0, Iid([1; 16]))], "the damaged row is named and not passed over");

    let erased = rtdb_fold_core::erasure::LineageErasures::default();
    for (file, expected) in [(&damaged, Some((0, Iid([1; 16]), None))), (&whole, None)] {
        let trie = CatalogTrie::published(file)?;
        let found = rtdb_fold_persisted::persisted::first_refused_row(&pool, &memory, &slug, &trie, &table, &erased, false, None).await?;
        assert_eq!(found, expected, "a new process finds the row that the merge below refuses");
    }

    let state = PartitionValue::loaded(Default::default(), tables, None, rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys());
    let compactor = SegmentCompactor::new(
        OWNER, Arc::clone(&store), Arc::new(Held(Arc::new(state))), Arc::clone(&memory), MergeConfig::new(std::env::temp_dir()), rtdb_effects::system::monotonic(),
    )?;
    let input = |file: &rtdb_catalog::proto::publication::File| -> Result<_> {
        crate::job::CompactionInput::from_descriptor(&rtdb_catalog::file_meta(file)?, file, Version(5), None)
    };
    let job = CompactionJob {
        table: table.clone(), base: Version(5), inputs: vec![input(&whole)?, input(&damaged)?], part: Vec::new(),
        output: TrieKey::compacted(1, None, Vec::new(), [&first, &second])?, recency_mode: RecencyMode::Partition,
        absorbs_erase: None, horizon: None, certifies_pruning: false, retry_floor: None, dropped_below: None, mask: None, purge: None,
    };
    let refused = compactor.execute(&job, &CancellationToken::new()).await.unwrap_err();
    let [file] = &crate::UnaccountedFile::refused_by(&refused)[..] else { panic!("the damaged file alone is refused") };
    assert_eq!(file.file, input_key_of(database, 1).to_string());
    assert_eq!(file.unjudged.as_ref().map(|row| (row.page, row.iid.clone())), Some((0, Iid([1; 16]).to_string())));
    Ok(())
}

/// `page` with "%" in the column `name` of its first put, which no reader takes for a URI.
fn with_damaged_uri(page: &arrow_array::RecordBatch, name: &str) -> arrow_array::RecordBatch {
    use arrow_array::{Array, ArrayRef, StringArray, StructArray, UnionArray, cast::AsArray};
    let at = page.schema().index_of("op").unwrap();
    let union = page.column(at).as_union();
    let arrow_schema::DataType::Union(legs, _) = union.data_type() else { panic!("the operation is no union") };
    let children = legs.iter().map(|(id, field)| {
        if field.name() != "put" { return Arc::clone(union.child(id)); }
        let put = union.child(id).as_struct();
        let mut columns = put.columns().to_vec();
        let uri = put.fields().iter().position(|field| field.name() == name).unwrap();
        let whole = columns[uri].as_string::<i32>().clone();
        columns[uri] = Arc::new(StringArray::from_iter(whole.iter().enumerate().map(|(row, cell)| if row == 0 { Some("%") } else { cell })));
        Arc::new(StructArray::try_new(put.fields().clone(), columns, put.nulls().cloned()).unwrap()) as ArrayRef
    }).collect();
    let mut columns = page.columns().to_vec();
    columns[at] = Arc::new(UnionArray::try_new(legs.clone(), union.type_ids().clone(), union.offsets().cloned(), children).unwrap());
    arrow_array::RecordBatch::try_new(page.schema(), columns).unwrap()
}

/// A row with a damaged URI beside one that an erase closed, in a table without index entries.
#[tokio::test]
async fn a_cell_that_no_reader_decodes_is_carried_as_it_is_and_the_erase_beside_it_goes_through() -> Result<()> {
    use rtdb_catalog::{CatalogTrie, TableCatalog};
    use rtdb_fold_core::erasure::LineageErasures;
    use rtdb_storage_encoding::{coord::Version, position::TxId, time::EventPosition, key_id::KeyId};

    let database = uuid::Uuid::from_u128(0x0000_0000_0000_4000_8000_0000_0000_0096);
    let store = Arc::new(rtdb_unit_store::memory::publisher(
        &rtdb_unit_store::memory::units(), rtdb_keys::names::LineageId(*database.as_bytes()),
    ).as_ref().clone());
    let memory = MemoryBudget::new(64 << 20);
    let table = TableRef::new("public", "rows");
    let row = |n: u8, unit: &[u8], uri: Value| StoredEvent {
        position: Some(EventPosition { transaction: TxId(3), ordinal: u64::from(n) }), origin: None, commit_position: 0,
        entity_key: None, iid: Iid([n; 16]), system_from: Timestamp(30), valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([
            (UNITS_COLUMN.into(), Value::list(vec![Value::Binary(unit.to_vec())])), ("uri".into(), uri),
        ])),
    };
    let uri = |text: &str| Value::Uri(text.into());
    let (first, second) = (TrieKey::l0(Version(3))?, TrieKey::l0(Version(4))?);
    let page = with_damaged_uri(&stored_page(&[row(1, b"open", uri("https://a.example")), row(2, b"closed", uri("https://b.example"))], None)?, "uri");
    let damaged = stored_batches(&store, &memory, database, 1, &first, &[Iid([1; 16])], &[page]).await?;
    let texts = stored_file(&store, &memory, database, 3, &second, &[row(3, b"open", Value::Utf8("text".into()))]).await?;

    let state = PartitionValue::loaded(Default::default(), TableCatalog::default().with_entries_for([table.clone()])?, None,
        rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys());
    let missed = Arc::new(Missed::default());
    let compactor = SegmentCompactor::new(
        OWNER, Arc::clone(&store), Arc::new(Held(Arc::new(state))), Arc::clone(&memory), MergeConfig::new(std::env::temp_dir()), rtdb_effects::system::monotonic(),
    )?.with_observer(missed.clone());
    let mut mask = LineageErasures::default();
    mask.close_units([KeyId::of(b"closed").0], Timestamp(1));
    let mut both = mask.clone();
    both.close_units([KeyId::of(b"open").0], Timestamp(1));
    let (mask, both) = (Arc::new(mask), Arc::new(both));
    let job = |files: &[(&rtdb_catalog::proto::publication::File, &TrieKey)]| -> Result<CompactionJob> {
        Ok(CompactionJob {
            table: table.clone(), base: Version(5),
            inputs: files.iter().map(|(file, _)| crate::job::CompactionInput::from_descriptor(&rtdb_catalog::file_meta(file)?, file, Version(5), None))
                .collect::<Result<_>>()?,
            part: Vec::new(), output: TrieKey::compacted(1, None, Vec::new(), files.iter().map(|(_, key)| *key))?,
            recency_mode: RecencyMode::Partition, absorbs_erase: None, horizon: None, certifies_pruning: false, retry_floor: None,
            dropped_below: None, mask: Some(Arc::clone(&mask)), purge: None,
        })
    };

    let record = compactor.execute(&job(&[(&damaged, &first)])?, &CancellationToken::new()).await?;
    let told = std::mem::take(&mut *missed.1.lock().unwrap());
    let [told] = &told[..] else { panic!("the file is told once") };
    assert_eq!(told.file.file, input_key_of(database, 1).to_string());
    assert_eq!(told.file.unjudged.as_ref().map(|row| (row.iid.clone(), row.column.clone())), Some((Iid([1; 16]).to_string(), Some("uri".to_owned()))));
    let [output] = record.wire().outputs.as_slice() else { panic!("expected one output") };
    let bytes = store.read_object(&CatalogTrie::published(output)?.data_key(), rtdb_store::ObjectRead::Whole).await.map_err(crate::invalid)?;
    let batch = EventBatch::new(ArrowFile::open(bytes.to_vec().into(), None)?.read_page(0)?)?;
    let events = batch.page_events()?;
    let read = events.iter().map(|event| Ok((event.iid, event.header().op, event.unread_column(&memory)?))).collect::<Result<Vec<_>>>()?;
    assert_eq!(read.len(), 2);
    assert!(read.contains(&(Iid([1; 16]), EventOp::Put, Some("uri"))), "the damaged row is as unread as before");
    assert!(read.contains(&(Iid([2; 16]), EventOp::Redacted, None)), "the erased row has lost its content");

    // An erase of the damaged row itself takes the cell with it, and nothing is told.
    let record = compactor.execute(&CompactionJob { mask: Some(Arc::clone(&both)), ..job(&[(&damaged, &first)])? }, &CancellationToken::new()).await?;
    assert!(missed.1.lock().unwrap().is_empty());
    let [output] = record.wire().outputs.as_slice() else { panic!("expected one output") };
    let bytes = store.read_object(&CatalogTrie::published(output)?.data_key(), rtdb_store::ObjectRead::Whole).await.map_err(crate::invalid)?;
    let batch = EventBatch::new(ArrowFile::open(bytes.to_vec().into(), None)?.read_page(0)?)?;
    for event in batch.page_events()? {
        assert_eq!((event.header().op, event.unread_column(&memory)?), (EventOp::Redacted, None));
    }

    // A damaged cell of units leaves open which erase covers the row, so the file is refused by name whatever the mask closes.
    let mut unlisted = row(4, b"open", uri("https://a.example"));
    unlisted.operation = StoredOperation::Put(StructFields::from([(UNITS_COLUMN.into(), uri("https://a.example"))]));
    let page = with_damaged_uri(&stored_page(&[unlisted], None)?, UNITS_COLUMN);
    let unlisted = stored_batches(&store, &memory, database, 5, &first, &[Iid([4; 16])], &[page]).await?;
    let refused = compactor.execute(&job(&[(&unlisted, &first)])?, &CancellationToken::new()).await.unwrap_err();
    let [file] = &crate::UnaccountedFile::refused_by(&refused)[..] else { panic!("the file is refused by name: {refused:?}") };
    assert_eq!(file.unjudged.as_ref().map(|row| (row.iid.clone(), row.column.clone())), Some((Iid([4; 16]).to_string(), None)));

    // Beside a file whose column has another type the output has both types, and the damaged cell has a value under neither.
    let refused = compactor.execute(&job(&[(&damaged, &first), (&texts, &second)])?, &CancellationToken::new()).await.unwrap_err();
    let [file] = &crate::UnaccountedFile::refused_by(&refused)[..] else { panic!("the damaged file alone is refused: {refused:?}") };
    assert_eq!(file.file, input_key_of(database, 1).to_string());
    Ok(())
}
