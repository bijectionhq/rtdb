use std::{collections::BTreeMap, io::Cursor, ops::ControlFlow};

use arrow_array::cast::AsArray;
use arrow_buffer::Buffer;
use arrow_schema::{DataType, Field as ArrowField};
use bytes::Bytes;
use futures::future::BoxFuture;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_catalog::CatalogTrie;
use rtdb_columnar::{Column, gather::{GatherCustody, gather_rows}};
use rtdb_fold_core::temporal::{HistoryResolver, ResolvedRow, repr::PointCell as AsOfResolver};
use rtdb_fold_persisted::persisted::{PageReader, read_point_directory};
use rtdb_format::{
    ipc::{PageDecoder, pages::ARROW_FILE},
    metadata::{MetadataFile, MetadataNode, iid_path::path_range},
    page_directory::PageDirectory,
    trie::PageSummary,
};
use rtdb_plan::IidScope;
use rtdb_query_scan::basis::bounds;
use rtdb_query_scan::{Head, MetadataVisit, Page, PageRange, PageSource, PointRead as PointEventRead, ScanObservation, ScanTaskPlan, file_iid_range, visit_buffered_pages};
use rtdb_storage_encoding::time::{EventHeader, EventOp};
use rtdb_value::time::Interval;

use crate::point_read::{PointOutcome, PointRead, gather::PointGatherer, primary_point_events};

mod basis;
mod erased_under_view;
mod expiry;
mod recency;
mod parallel;


async fn visit_trie_iids(
    context: &QueryContext, storage: Arc<BufferPool>, trie: &CatalogTrie,
    limit: usize, visit: impl FnMut(Iid) -> Result<()>,
) -> Result<Option<usize>> {
    crate::visit_trie_iids(&storage, trie, limit, &context.memory, || context.check_cancelled(), visit).await
}

async fn trie_row_count_up_to(
    context: &QueryContext, storage: Arc<BufferPool>, trie: &CatalogTrie, limit: usize,
) -> Result<Option<usize>> {
    crate::trie_row_count_up_to(&storage, trie, limit, &context.memory, || context.check_cancelled()).await
}

#[test]
fn a_point_read_selects_files_by_the_iid_prefixes_their_summaries_record() {
    use rtdb_format::IidPrefixRange;
    use rtdb_format::trie::select_point_pages;
    use rtdb_storage_encoding::coord::Version;

    let iid = |prefix: [u8; 4], rest: u8| {
        let mut bytes = [rest; 16];
        bytes[..4].copy_from_slice(&prefix);
        Iid(bytes)
    };
    let file = |seq: u64, part: Vec<u8>, iids: Option<IidPrefixRange>| {
        let key = if part.is_empty() { TrieKey::l0(Version(seq)).unwrap() } else { TrieKey::new(1, None, part, Version(seq)).unwrap() };
        let mut descriptor = fixture_descriptor(&key, 1, seq * 2);
        descriptor.summary = Some(rtdb_catalog::proto::publication::Summary::default().with_iid_prefixes(iids));
        CatalogTrie::published(&descriptor).unwrap()
    };
    let files = [
        file(1, Vec::new(), Some(IidPrefixRange::covering(iid([0, 0, 0, 1], 0), iid([0, 0, 0, 9], 0)))),
        file(2, Vec::new(), Some(IidPrefixRange::covering(iid([0x80, 0, 0, 0], 7), iid([0x90, 0, 0, 0], 7)))),
        file(3, Vec::new(), None),
        file(4, vec![0], Some(IidPrefixRange::covering(iid([0, 0, 0, 0], 0), iid([0x3f, 0xff, 0xff, 0xff], 0)))),
        file(5, vec![2], None),
    ];
    let pages: Vec<PageSummary> = files.iter().enumerate().map(|(index, trie)| PageSummary {
        page_index: index as u32, temporal: None, recency: None, iid_range: Some(file_iid_range(trie).unwrap()), iid_filter: None,
    }).collect();
    let selected = |probe: Iid| select_point_pages(&pages, probe).into_iter().map(|page| page.page_index).collect::<Vec<_>>();
    assert_eq!(selected(iid([0, 0, 0, 9], 0x42)), [0, 2, 3],
        "a file whose last prefix is the probe's is read whatever the rest of the iid, as is one recording no prefixes");
    assert_eq!(selected(iid([0, 0, 0, 10], 0)), [2, 3]);
    assert_eq!(selected(iid([0x85, 0, 0, 0], 0)), [1, 2, 4], "the partition of a file recording no prefixes still prunes it");
}

struct SemanticPages {
    batches: rtdb_columnar::BoxBatchCursor,
    memory: Arc<MemoryBudget>,
}

impl SemanticPages {
    async fn next_page(&mut self) -> Result<Option<TestPage>> {
        self.batches.next_batch().await?.map(|batch| TestPage::from_batch(&batch, &self.memory)).transpose()
    }
}

async fn semantic_pages(runtime: Arc<crate::operators::EmittedRelation>, execution: Execution) -> Result<SemanticPages> {
    let memory = Arc::clone(&execution.context.memory);
    let batches = crate::open_columns::build_columns(runtime, execution).await?.expect("Expected Arrow semantic pages");
    Ok(SemanticPages { batches, memory })
}

use rtdb_storage_encoding::ordered::StructFields;
use super::*;
use std::ops::Range;

use rtdb_eval::parameters::BoundParameters;
use crate::{CatalogSnapshot, DatabaseSnapshot, QueryContext, QueryOptions};
use crate::operators::expression_execution::OuterRows;
use rtdb_format::{event::{StoredEvent, StoredOperation}, batch::build_event_batch, metadata::MetadataBuilder};
use rtdb_ipc::write_file;
use rtdb_format_keys::table_keys::{TableSlug, TrieKey};
use rtdb_fold_persisted::PartitionState;
use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_plan::{Catalog, ColumnId, Field, QualifiedTable};
use rtdb_store::ObjectRead;
use rtdb_blob::probe::Probe;
use rtdb_unit_store::{memory::MemoryUnits, unit_store::UnitStore};
use rtdb_format::trie::TrieConfig;
use rtdb_storage_encoding::position::{TransactionKey, TxId};
use rtdb_storage_encoding::{id::{EntityId, TableRef}, logical::{LogicalType, ScalarType, TimeUnit}};
use tokio_util::sync::CancellationToken;


#[tokio::test]
async fn live_point_batch_reads_each_requested_winner_once_across_leaves() {
    let (state, table, events) = live_table();
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, execution, _) = descriptor_scan(state.value().snapshot(), table, storage);
    scan.access.restrict([events[0].iid, events[2].iid, Iid::MAX].into());
    scan.valid_time = TemporalFilter::Default;
    for (time, expected) in [(99, vec![]), (100, vec![Value::I64(1), Value::I64(3)])] {
        scan.system_time = TemporalFilter::At(Box::new(Expr::Literal(Value::instant(time, TimeUnit::Microsecond, "UTC"))));
        let mut cursor = ScanCursor::open(scan.clone(), execution.clone(), None).await.unwrap();
        let mut values = Vec::new();
        while let Some(page) = cursor.next_page().await.unwrap() {
            values.extend(page.rows().iter().map(|row| row.values[0].clone()));
        }
        assert_eq!(values, expected);
    }
}

#[tokio::test]
async fn live_put_counts_recheck_the_cut_and_respect_restricted_ids() {
    let (state, table, events) = live_table();
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, execution, _) = descriptor_scan(state.value().snapshot(), table, storage);
    scan.columns.clear();
    scan.valid_time = TemporalFilter::Default;
    for (time, restricted, total, expected) in [
        (100, false, false, 3), (100, false, true, 3), (99, false, true, 0), (100, true, true, 1),
    ] {
        let mut scan = scan.clone();
        if restricted { scan.access.restrict([events[1].iid].into()); }
        scan.system_time = TemporalFilter::At(Box::new(Expr::Literal(Value::instant(time, TimeUnit::Microsecond, "UTC"))));
        let mut cursor = ScanCursor::open(scan, execution.clone(), None).await.unwrap();
        if total { cursor = cursor.counting_rows(); }
        let mut count = 0;
        while let Some(page) = cursor.next_batch().await.unwrap() {
            assert!(page.columns.is_empty());
            if total && !restricted { assert_eq!(page.len, expected); }
            count += page.len;
        }
        assert_eq!(count, expected);
    }
}

#[tokio::test]
async fn count_star_through_an_empty_table_alias_preserves_each_scan_cut() {
    use rtdb_plan::{AggregateExpr, AggregateFunction, Relation, RelationNode, Schema};
    let (state, table, _) = live_table();
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    let field = Field { id: ColumnId(8), name: "count".into(),
        data_type: LogicalType::Scalar(ScalarType::I64), ..scan.columns[0].clone() };
    scan.columns.clear();
    scan.valid_time = TemporalFilter::Default;
    for (time, expected) in [(100, 3), (99, 0)] {
        scan.system_time = TemporalFilter::At(Box::new(Expr::Literal(Value::instant(time, TimeUnit::Microsecond, "UTC"))));
        let input = Arc::new(Relation::scan(scan.clone()).unwrap());
        let input = Arc::new(Relation::new(Schema::new(vec![]).unwrap(), RelationNode::Rename {
            input, prefix: "d".into(), expressions: vec![],
        }).unwrap());
        let relation = Arc::new(Relation::new(Schema::new(vec![field.clone()]).unwrap(), RelationNode::Aggregate {
            input, groups: vec![], aggregates: vec![AggregateExpr {
                field: field.clone(), function: AggregateFunction::CountStar, argument: None, distinct: false,
                filter: None, order_by: vec![],
            }],
        }).unwrap());
        let runtime = crate::operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
        let mut batches = crate::open_columns::build_columns(runtime, execution.clone()).await.unwrap().unwrap();
        let output = batches.next_batch().await.unwrap().unwrap();
        assert_eq!(output.len, 1);
        assert_eq!(output.columns[0].value(0).unwrap(), Value::I64(expected));
        assert!(batches.next_batch().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn a_proven_empty_point_scope_has_no_rows() {
    let (state, table, _) = live_table();
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, execution, _) = descriptor_scan(state.value().snapshot(), table, storage);
    scan.access.restrict([Iid::MAX].into());
    scan.valid_time = TemporalFilter::Default;
    scan.system_time = TemporalFilter::Default;

    let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
    assert!(cursor.next_batch().await.unwrap().is_none());
}

#[test]
fn a_partition_read_binds_its_scan_policy_from_the_capture() {
    let (state, table, _) = live_table();
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let snapshot = state.value().snapshot();
    let (scan, mut execution, _) = descriptor_scan(snapshot.clone(), table, Arc::clone(&storage));
    Arc::make_mut(&mut execution.context).options.bypass_temporal_pruning = true;
    let cut = snapshot.tx_basis().unwrap().system_time;
    let bounds = TemporalBounds { valid_time: Interval::ALL, system_time: Interval::at(cut).unwrap() };

    let read = bind_partition(snapshot, storage, scan, execution, bounds).unwrap();
    assert!(read.policy.bypass_temporal_pruning);
    let basis = read.policy.basis.unwrap();
    assert_eq!(basis.cut(), Some(cut));
    assert_eq!(basis.cap(), cut.next().unwrap());
}

fn fixture_l0(live: &rtdb_fold_persisted::live::LiveIndex) -> TrieKey {
    let committed = live.latest_completed_tx().expect("the fixture has a committed cut");
    TrieKey::l0(rtdb_storage_encoding::coord::Version(u64::try_from(committed.tx_id.0).unwrap())).unwrap()
}

pub(super) fn live_table() -> (PartitionState, TableRef, Vec<StoredEvent>) {
    live_table_with_values((1..=3).map(Value::I64))
}

fn absorbed_fixture_snapshot(state: &PartitionState) -> Snapshot {
    let frozen = state.freeze().unwrap();
    let seed = state.snapshot().stats_seed();
    let metadata = frozen.tables().map(|(table, live)| {
        (table.clone(), live.block_metadata(seed).unwrap().0)
    }).collect();
    state.absorb(frozen.hi()).unwrap();
    let value = state.value();
    let catalog = value.table_catalog().fold(&metadata).unwrap();
    Snapshot::new(Arc::clone(value.trie_catalog()), Arc::new(catalog), Arc::clone(value.live()), value.snapshot().lineage_keys().clone())
}

pub(super) fn live_table_with_values(values: impl IntoIterator<Item = Value>) -> (PartitionState, TableRef, Vec<StoredEvent>) {
    let state = PartitionState::empty(TrieConfig::new(1, 1).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let table = TableRef::new("public", "docs");
    let key = TransactionKey { tx_id: TxId(0), system_time: Timestamp(100) };
    let memory = MemoryBudget::new(1 << 20);
    let mut write = TransactionBuffer::new(state.value().snapshot(), key, memory).unwrap();
    let events = [0x00, 0x40, 0x80].into_iter().zip(values).enumerate().map(|(index, (prefix, value))| {
        StoredEvent { position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([prefix; 16]),
            system_from: key.system_time,
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(index as i64 + 1)), ("v".into(), value)])),
            recency: None,
        }
    }).collect::<Vec<_>>();
    for event in &events {
        write.append(table.clone(), event.clone()).unwrap();
    }
    state.apply(&write.stage().unwrap()).unwrap();
    (state, table, events)
}

pub(super) fn descriptor_scan(snapshot: Snapshot, table: TableRef, storage: Arc<BufferPool>) -> (Scan, Execution, Arc<MemoryBudget>) {
    let database = DatabaseSnapshot::from_read(rtdb_fold_persisted::read::over_bare_snapshot(snapshot), storage, crate::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    let binding = catalog.table(&QualifiedTable { database: "xtdb".into(), table }).unwrap().unwrap();
    let field = Field { id: ColumnId(0), name: "v".into(), qualifier: None, qualified_only: false, unnamed: false, data_type: binding.columns["v"].clone() };
    let scan = Scan {
        table: binding, columns: vec![field], valid_time: TemporalFilter::All, system_time: TemporalFilter::All,
        clamp_valid_time: false, access: rtdb_plan::ScanAccess::default(), predicates: Vec::new(), nullness: Default::default(), includes_expired: false,
    };
    let memory = MemoryBudget::new(1 << 24);
    let context = QueryContext::new(catalog, Arc::clone(&memory), Timestamp(100), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &CancellationToken::new()).unwrap();
    let execution = Execution {
        parameters: Arc::new(BoundParameters::infer(Vec::new(), &memory).unwrap()),
        outer: OuterRows::empty(&memory).unwrap(), context, bindings: None, analysis: None,
    };
    (scan, execution, memory)
}

#[tokio::test]
async fn cancelling_a_dispatched_fragment_consumes_the_local_alternative() {
    use rtdb_query_scan::{FragmentDepth, ScanFragmenter};

    struct Stalled;
    #[async_trait::async_trait]
    impl ScanFragmenter for Stalled {
        fn depth(&self, _: &str, _: &TableRef, _: u64) -> Option<FragmentDepth> {
            FragmentDepth::new(1).ok()
        }

        async fn dispatch(&self, _: &ScanFragment, _: &Arc<MemoryBudget>) -> Result<Option<rtdb_query_scan::FragmentReply>> {
            std::future::pending().await
        }
    }

    let (state, table, _) = live_table();
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (scan, mut execution, _) = descriptor_scan(state.value().snapshot(), table, storage);
    let context = Arc::get_mut(&mut execution.context).unwrap();
    context.catalog = context.catalog.clone().with_fragmenter(Some(Arc::new(Stalled)), None);
    let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
    assert!(matches!(cursor.parts.front(), Some(ScanPart::Fragment(_))));
    assert!(cursor.front_partition().is_some());
    {
        let mut pull = std::pin::pin!(cursor.next_batch());
        assert!(futures::poll!(&mut pull).is_pending());
    }
    assert!(cursor.front_partition().is_none());
    let failure = cursor.next_batch().await.err().unwrap();
    assert_eq!(failure.code.name, rtdb_query_scan::errors::FRAGMENT_STATE.name);
}

#[tokio::test]
async fn membership_and_text_filters_gather_only_the_columns_their_bound_choices_read() {
    let text = |s: &str| Value::Utf8(s.into());
    let (state, table, _) = live_table_with_values([text("café"), text("cake"), Value::Null]);
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    scan.columns.push(Field { id: ColumnId(1), name: "_id".into(), data_type: scan.table.scan_column_type("_id"), ..scan.columns[0].clone() });
    let schema = Arc::new(Schema::new(scan.columns.clone()).unwrap());
    let column = scan.columns[0].expression();
    let parameter = Expr::Parameter { index: 0, data_type: LogicalType::Scalar(ScalarType::Utf8) };
    let listed = |negated| Expr::In {
        expr: Box::new(column.clone()), values: vec![parameter.clone(), Expr::Literal(Value::Null)], negated,
    };
    let like = |case_insensitive, negated, escape| Expr::Like {
        expr: Box::new(column.clone()), pattern: Box::new(parameter.clone()), case_insensitive, negated, escape,
    };
    for (predicate, value, expected) in [
        (listed(false), "café", vec![1]),
        (listed(false), "cake", vec![2]),
        (listed(true), "cake", vec![]),
        (like(false, false, None), "%fé", vec![1]),
        (like(true, false, None), "CA__", vec![1, 2]),
        (like(false, true, None), "c_f%", vec![2]),
    ] {
        execution.parameters = Arc::new(BoundParameters::infer(vec![text(value)], &memory).unwrap());
        let parameters = execution.parameters.as_parameters();
        let filter = ScanFilter::new(&schema, &predicate, true, parameters, &memory).unwrap().unwrap();
        assert_eq!(filter.schema().fields(), &scan.columns[..1]);
        let predicates = Predicates::new(Arc::clone(&schema), vec![predicate].into()).unwrap();
        let open = || ScanCursor::open(scan.clone(), execution.clone(), None);
        let early = open().await.unwrap().filtered(&predicates, execution.clone()).unwrap();
        let late: BoxBatchCursor = Box::new(BatchFilter::admitted(Box::new(open().await.unwrap()), &predicates, execution.expressions()));
        for mut cursor in [early, late] {
            let mut ids = Vec::new();
            while let Some(page) = cursor.next_batch().await.unwrap() {
                for row in 0..page.len {
                    let Value::I64(id) = page.columns[1].value(row).unwrap() else { panic!() };
                    ids.push(id);
                }
            }
            assert_eq!(ids, expected);
        }
    }
    for predicate in [listed(false), like(false, false, None)] {
        for parameters in [Parameters::Values(&[]), Parameters::Values(&[Value::list(vec![])])] {
            assert!(ScanFilter::new(&schema, &predicate, true, parameters, &memory).unwrap().is_none());
        }
    }
    let dangling = [text("ca!")];
    assert!(ScanFilter::new(&schema, &like(false, false, Some('!')), true, Parameters::Values(&dangling), &memory).unwrap().is_none());
}

#[tokio::test]
async fn late_scan_reuses_all_passing_predicate_columns_and_their_charge() {
    let (state, table, _) = live_table();
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    for (id, name) in [(1, "_valid_to"), (2, "_system_from")] {
        scan.columns.push(Field { id: ColumnId(id), name: name.into(), qualifier: None, qualified_only: false,
            unnamed: false, data_type: scan.table.scan_column_type(name) });
    }
    let time = Value::instant(100, TimeUnit::Microsecond, "UTC");
    let predicate = Expr::binary(BinaryOp::And,
        Expr::binary(BinaryOp::Gt, scan.columns[0].expression(), Expr::Literal(Value::I64(0))),
        Expr::binary(BinaryOp::GtEq, scan.columns[2].expression(), Expr::Literal(time.clone())),
    );
    let schema = Schema::new(scan.columns.clone()).unwrap();
    let predicates = Predicates::new(Arc::new(schema), vec![predicate].into()).unwrap();
    let cursor = ScanCursor::open(scan, execution.clone(), None).await.unwrap();
    let mut filtered = cursor.filtered(&predicates, execution).unwrap();
    let mut pages = Vec::new();
    while let Some(page) = filtered.next_batch().await.unwrap() { pages.push(page); }
    drop(filtered);

    let mut values = Vec::new();
    for page in pages {
        let payload = page.column_reservation(0);
        let timestamp = page.column_reservation(2);
        assert!(!payload.backing().is_empty(), "the payload keeps its scanned Arrow backing");
        assert!(!timestamp.backing().is_empty(), "the projected timestamp keeps the predicate column's backing");
        assert!(!Arc::ptr_eq(payload, page.column_reservation(1)));
        for row in 0..page.len {
            let Value::I64(value) = page.columns[0].value(row).unwrap() else { panic!("Expected i64 payload"); };
            values.push(value);
            assert_eq!(page.columns[1].value(row).unwrap(), Value::Null);
            assert_eq!(page.columns[2].value(row).unwrap(), time);
        }
    }
    values.sort_unstable();
    assert_eq!(values, [1, 2, 3]);
    assert_eq!(memory.used_bytes(), 0);
}


#[tokio::test]
async fn a_covered_point_seeks_past_older_rows_in_the_live_merge() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let table = TableRef::new("public", "docs");
    let memory = MemoryBudget::new(1 << 27);
    let first = Iid([0; 16]);
    let second = Iid([1; 16]);
    for (tx_id, (system_time, rows)) in [
        (Timestamp(99), vec![(first, 1); 2048]),
        (Timestamp(100), vec![(first, 2), (second, 3)]),
    ].into_iter().enumerate() {
        let mut write = TransactionBuffer::new(state.value().snapshot(),
            TransactionKey { tx_id: TxId(tx_id as i64), system_time }, Arc::clone(&memory)).unwrap();
        for (iid, value) in rows {
            write.append(table.clone(), StoredEvent { position: None,
                origin: None, commit_position: 0, entity_key: None, iid, system_from: system_time, valid_time: Interval::ALL,
                operation: StoredOperation::Put(StructFields::from([("v".into(), Value::I64(value))])), recency: None,
            }).unwrap();
        }
        state.apply(&write.stage().unwrap()).unwrap();
    }
    let snapshot = state.value().snapshot();
    let store = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, execution, _) = descriptor_scan(snapshot, table, store);
    for (valid, system, expected) in [
        (TemporalFilter::All, TemporalFilter::Default, vec![2, 3]),
        (TemporalFilter::Default, TemporalFilter::Default, vec![2, 3]),
        (TemporalFilter::Default, TemporalFilter::At(Box::new(Expr::Literal(Value::instant(99, TimeUnit::Microsecond, "UTC")))), vec![1]),
    ] {
        (scan.valid_time, scan.system_time) = (valid, system);
        let mut cursor = ScanCursor::open(scan.clone(), execution.clone(), None).await.unwrap();
        let mut values = Vec::new();
        while let Some(page) = cursor.next_page().await.unwrap() {
            for row in page.rows() {
                let Value::I64(value) = row.values[0] else { panic!("expected v") };
                values.push(value);
            }
        }
        values.sort_unstable();
        assert_eq!(values, expected);
        let mut count_scan = scan.clone();
        count_scan.columns.clear();
        let mut cursor = ScanCursor::open(count_scan, execution.clone(), None).await.unwrap();
        let mut count = 0;
        while let Some(page) = cursor.next_batch().await.unwrap() {
            assert!(page.columns.is_empty());
            count += page.len;
        }
        assert_eq!(count, expected.len());
    }
}

#[tokio::test]
async fn whole_live_puts_and_temporal_projection_select_the_same_winners_in_iid_order() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let table = TableRef::new("public", "docs");
    let memory = MemoryBudget::new(1 << 22);
    for (version, updates) in [(0, vec![(3, 30), (1, 10), (2, 20)]), (1, vec![(2, 25), (4, 40)])] {
        let key = TransactionKey { tx_id: TxId(version), system_time: Timestamp(99 + version) };
        let mut write = TransactionBuffer::new(state.value().snapshot(), key, Arc::clone(&memory)).unwrap();
        for (id, value) in updates {
            write.append(table.clone(), StoredEvent {
                position: None, origin: None, commit_position: 0, entity_key: None,
                iid: Iid([id; 16]), system_from: key.system_time, valid_time: Interval::ALL,
                operation: StoredOperation::Put(StructFields::from([("v".into(), Value::I64(value))])), recency: None,
            }).unwrap();
        }
        state.apply(&write.stage().unwrap()).unwrap();
    }
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, execution, _) = descriptor_scan(state.value().snapshot(), table, storage);
    (scan.valid_time, scan.system_time) = (TemporalFilter::Default, TemporalFilter::Default);
    for with_time in [false, true] {
        if with_time {
            let start = rtdb_schema_vocab::SystemColumn::SystemFrom;
            scan.columns.push(Field { id: ColumnId(1), name: start.name().into(), data_type: start.logical_type().unwrap(),
                ..scan.columns[0].clone() });
        }
        let mut cursor = ScanCursor::open(scan.clone(), execution.clone(), None).await.unwrap();
        let mut values = Vec::new();
        while let Some(page) = cursor.next_page().await.unwrap() {
            for row in page.rows() { values.push(row.values[0].clone()); }
        }
        assert_eq!(values, [10, 25, 30, 40].map(Value::I64));
    }
}

#[tokio::test]
async fn one_page_as_of_stops_at_deletes_and_keeps_corrections_local_to_their_iid() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let table = TableRef::new("public", "docs");
    let memory = MemoryBudget::new(1 << 22);
    for (version, time) in [(0, 90), (1, 100)] {
        let key = TransactionKey { tx_id: TxId(version), system_time: Timestamp(time) };
        let mut write = TransactionBuffer::new(state.value().snapshot(), key, Arc::clone(&memory)).unwrap();
        for id in 1..=4 {
            if version == 1 && (id == 1 || id == 4) { continue; }
            let (valid_time, operation) = if version == 0 {
                (Interval::ALL, StoredOperation::Put(StructFields::from([("v".into(), Value::I64(id))])))
            } else {
                let from = if id == 2 { 110 } else { 100 };
                (Interval::from_micros(from, 120).unwrap(), StoredOperation::DELETE)
            };
            write.append(table.clone(), StoredEvent {
                position: None, origin: None, commit_position: 0, entity_key: None,
                iid: Iid([id as u8; 16]), system_from: key.system_time, valid_time, operation, recency: None,
            }).unwrap();
        }
        state.apply(&write.stage().unwrap()).unwrap();
    }
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, execution, _) = descriptor_scan(state.value().snapshot(), table, storage);
    (scan.system_time, scan.valid_time) = (TemporalFilter::Default, TemporalFilter::Default);
    let end = rtdb_schema_vocab::SystemColumn::ValidTo;
    scan.columns.push(Field { id: ColumnId(1), name: end.name().into(), data_type: end.logical_type().unwrap(),
        ..scan.columns[0].clone() });
    let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
    let mut values = Vec::new();
    while let Some(page) = cursor.next_page().await.unwrap() {
        for row in page.rows() {
            let Value::I64(id) = row.values[0] else { panic!("expected v") };
            let to = match &row.values[1] {
                Value::Timestamp { value, .. } => Some(*value),
                Value::Null => None,
                other => panic!("unexpected valid_to {other:?}"),
            };
            values.push((id, to));
        }
    }
    assert_eq!(values, [(1, None), (2, Some(110)), (4, None)]);
}

/// Two commits can share a system time, and then only the version tells which of them the cut shows.
#[tokio::test]
async fn a_point_read_at_an_exact_cut_leaves_out_a_later_commit_of_the_same_time_as_the_scan_does() {
    use rtdb_fold_persisted::read::{over_bare_snapshot, read};
    use rtdb_storage_encoding::coord::{Cut, TimedCut};

    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let table = TableRef::new("public", "docs");
    let iid = state.value().snapshot().id_iids(&table).unwrap().of(&Value::I64(1).entity_id().unwrap());
    let cut = |version| TimedCut { basis: Cut::new([0; 16], version), system_time: Timestamp(100) };
    for version in [1, 2] {
        let key = TransactionKey { tx_id: TxId(version), system_time: Timestamp(100) };
        let mut write = TransactionBuffer::new(state.value().snapshot(), key, MemoryBudget::new(1 << 22)).unwrap();
        write.put(table.clone(), StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::I64(version))]), Interval::ALL).unwrap();
        state.apply(&write.stage().unwrap()).unwrap();
    }
    let head = over_bare_snapshot(state.value().snapshot()).into_head();
    let meta = head.meta.advance(cut(1)).unwrap().advance(cut(2)).unwrap();
    let head = head.with_meta(Arc::new(meta));
    for (version, shown) in [(1, 1), (2, 2)] {
        let snapshot = read(&head, None, cut(version)).unwrap().into_snapshot();
        for point in [true, false] {
            let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
            let (mut scan, execution, _) = descriptor_scan(snapshot.clone(), table.clone(), storage);
            (scan.system_time, scan.valid_time) = (TemporalFilter::Default, TemporalFilter::Default);
            if point { scan.access.restrict([iid].into()); }
            let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
            let mut values = Vec::new();
            while let Some(page) = cursor.next_page().await.unwrap() {
                values.extend(page.rows().iter().map(|row| row.values[0].clone()));
            }
            assert_eq!(values, [Value::I64(shown)], "version {version}, by id: {point}");
        }
    }
}

/// As above, once a flush has written both versions into one file. The point read finds them in the pages of the file or in its
/// entity history.
#[tokio::test]
async fn a_point_read_at_an_exact_cut_leaves_out_a_later_commit_of_the_same_time_from_a_file_as_the_scan_does() {
    use rtdb_catalog::{derived::entity_history::DESCRIPTOR, proto::publication::DerivedFile};
    use rtdb_fold_persisted::read::{over_bare_snapshot, read};
    use rtdb_format::{batch::EventBatch, entity_history::{HistoryWriter, owner}, trie::proto::ArtefactRecord};
    use rtdb_storage_encoding::{coord::{Cut, TimedCut}, time::EventPosition};

    let cut = |version| TimedCut { basis: Cut::new([0; 16], version), system_time: Timestamp(100) };
    let wide = || MemoryBudget::new(1 << 24);
    for with_history in [false, true] {
        let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let table = TableRef::new("public", "docs");
        let iid = state.value().snapshot().id_iids(&table).unwrap().of(&Value::I64(1).entity_id().unwrap());
        let row = |version| StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::I64(version))]);
        for version in [1, 2] {
            let key = TransactionKey { tx_id: TxId(version), system_time: Timestamp(100) };
            let mut write = TransactionBuffer::new(state.value().snapshot(), key, MemoryBudget::new(1 << 22)).unwrap();
            write.put(table.clone(), row(version), Interval::ALL).unwrap();
            state.apply(&write.stage().unwrap()).unwrap();
        }

        let value = state.value();
        let trie = fixture_l0(value.live());
        let fields = value.live().tables()[&table].column_types().clone();
        let events = [2, 1].map(|version| StoredEvent {
            position: Some(EventPosition { transaction: TxId(version), ordinal: 0 }), origin: None, entity_key: None,
            iid, system_from: Timestamp(100), commit_position: 0, valid_time: Interval::ALL,
            operation: StoredOperation::Put(row(version)), recency: None,
        });
        let page = build_event_batch(&events, Some(fields), None).unwrap();
        let data = write_file(page.schema().as_ref(), std::slice::from_ref(&page), &wide()).unwrap();
        let mut builder = MetadataBuilder::new(false, false, rtdb_keys::memory::stats_seed());
        builder.write_leaf(&page).unwrap();
        let (metadata, summary) = builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let mut file = fixture_descriptor(&trie, data.len(), 16);
        let slug = value.table_catalog().entry(&table).unwrap().slug.clone();
        let mut history = HistoryWriter::new(Vec::new(), owner(&slug, &trie), &wide()).unwrap();
        history.append(0, &EventBatch::new(page).unwrap()).unwrap();
        let (headers, root) = history.finish().unwrap();
        if with_history {
            file.artefacts.push(DerivedFile {
                object: fixture_descriptor(&trie, headers.len(), 18).data,
                metadata: Some(ArtefactRecord {
                    kind: Some(DESCRIPTOR.id.to_string()),
                    format_generation: Some(DESCRIPTOR.format.get()),
                    stats: Some(root.encode()),
                    file_size: Some(headers.len() as i64),
                    scope: Some(rtdb_format::trie::proto::ArtefactScope::Trie as i32),
                    ..Default::default()
                }),
                planned: None,
            });
        }
        let mut addition = CatalogTrie::published(&file).unwrap();
        addition.metadata = Some(summary);
        let store = rtdb_unit_store::memory::writer();
        rtdb_unit_store::memory::put(&store, &addition.data_key(), &ARROW_FILE, data.into()).await.unwrap();
        rtdb_unit_store::memory::put(&store, &addition.metadata_key(), &ARROW_FILE, metadata.write(&wide()).unwrap().into()).await.unwrap();
        if let Some((_, object)) = addition.intrinsic_artefact(DESCRIPTOR) {
            rtdb_unit_store::memory::put(&store, &object.key, &rtdb_storage_encoding::page_layout::FIXED, headers.into()).await.unwrap();
        }
        state.replace_live_tries(table.clone(), [addition]).unwrap();
        let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));

        let head = over_bare_snapshot(absorbed_fixture_snapshot(&state)).into_head();
        let meta = head.meta.advance(cut(1)).unwrap().advance(cut(2)).unwrap();
        let head = head.with_meta(Arc::new(meta));
        for (version, shown) in [(1, 1), (2, 2)] {
            let snapshot = read(&head, None, cut(version)).unwrap().into_snapshot();
            assert_eq!(snapshot.iter_segments(&table).map(|segment| segment.iid_sources(iid, &wide()).unwrap().count()).sum::<usize>(), 0,
                "the flush left no live row, so only the file answers");
            for point in [true, false] {
                let (mut scan, execution, _) = descriptor_scan(snapshot.clone(), table.clone(), storage.clone());
                (scan.system_time, scan.valid_time) = (TemporalFilter::Default, TemporalFilter::Default);
                if point { scan.access.restrict([iid].into()); }
                let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
                let mut values = Vec::new();
                while let Some(page) = cursor.next_page().await.unwrap() {
                    values.extend(page.rows().iter().map(|row| row.values[0].clone()));
                }
                assert_eq!(values, [Value::I64(shown)], "version {version}, by id: {point}, entity history: {with_history}");
            }

            let (scan, execution, memory) = descriptor_scan(snapshot.clone(), table.clone(), storage.clone());
            let verifier = PointGatherer { scan: &scan, execution: &execution, pushdowns: None, partition: &snapshot,
                storage: &storage, observation: execution.scan_observation() };
            let now = Interval::at(Timestamp(100)).unwrap();
            let request = crate::point_read::ScanRequest { scan: &scan, snapshot: &snapshot, storage: &storage,
                bounds: TemporalBounds { valid_time: now, system_time: now }, memory: &memory,
                cancellation: &execution.context.cancellation,
                basis: &verifier, read: execution.context.catalog.database("xtdb").unwrap() };
            let rows = crate::point_read::entity_history::table_point_rows(&request, &[iid].into()).await.unwrap().unwrap();
            let written_by: Vec<_> = rows.iter().map(|row| row.version.position.map(|at| at.transaction)).collect();
            assert_eq!(written_by, [Some(TxId(shown))], "version {version}, entity history: {with_history}");
        }
    }
}

#[test]
fn point_and_history_resolution_agree_on_fragment_bounds_and_disclosure() {
    let event = |system, lower, upper, op| EventHeader {
        position: None, iid: Iid([1; 16]), system_from: Timestamp(system), commit_position: 0,
        valid_time: Interval::from_micros(lower, upper).unwrap(), op,
    };
    let histories = [
        vec![event(30, 0, 100, EventOp::Put), event(20, 0, 30, EventOp::Put),
            event(20, 70, 100, EventOp::Delete), event(15, 50, 50, EventOp::Delete),
            event(10, 0, 100, EventOp::Put)],
        vec![event(30, 0, 100, EventOp::Erase), event(10, 0, 100, EventOp::Put)],
        vec![event(20, 0, 100, EventOp::Put), event(20, 0, 100, EventOp::Redacted),
            event(10, 0, 100, EventOp::Put)],
        vec![event(20, 40, 60, EventOp::Redacted), event(10, 0, 100, EventOp::Put)],
    ];
    let memory = MemoryBudget::new(1 << 20);
    for events in histories {
        for system in [9, 10, 19, 20, 29, 30] {
            for valid in [0, 29, 30, 49, 50, 69, 70, 99, 100] {
                let bounds = TemporalBounds {
                    valid_time: Interval::at(Timestamp(valid)).unwrap(),
                    system_time: Interval::at(Timestamp(system)).unwrap(),
                };
                for clamp in [false, true] {
                    let mut history =
                        HistoryResolver::new_in(bounds, clamp, Arc::clone(&memory));
                    let expected: Result<Vec<_>> = events.iter().enumerate().try_fold(
                        Vec::new(),
                        |mut rows, (source, event)| {
                            history.resolve_fragments(event, |valid_time, system_time| {
                                rows.push(ResolvedRow {
                                    source,
                                    valid_time,
                                    system_time,
                                });
                                Ok(())
                            })?;
                            Ok(rows)
                        },
                    );
                    let mut resolver = AsOfResolver::new(bounds, clamp).unwrap();
                    let mut resolve = || -> Result<Vec<ResolvedRow<usize>>> {
                        for (source, &event) in events.iter().enumerate() {
                            if let ControlFlow::Break(fragment) = resolver.resolve(event)? {
                                return Ok(fragment.into_iter().map(|fragment| ResolvedRow {
                                    source, valid_time: fragment.valid_time, system_time: fragment.system_time,
                                }).collect());
                            }
                        }
                        Ok(Vec::new())
                    };
                    assert_eq!(resolve(), expected, "{events:?} at {bounds:?}, clamp={clamp}");
                }
            }
        }
    }
}

#[tokio::test]
async fn a_range_predicate_selects_resolved_rows_before_copying_wide_payloads() {
    use rtdb_plan::Relation;

    let (state, table, events) = live_table_with_values([Value::I64(10), Value::I64(20), Value::Null]);
    let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(101) };
    let mut write = TransactionBuffer::new(state.value().snapshot(), key, MemoryBudget::new(1 << 28)).unwrap();
    write.append(table.clone(), StoredEvent {
        system_from: key.system_time,
        valid_time: Interval::from_micros(50, 150).unwrap(),
        operation: StoredOperation::Put(StructFields::from([
            ("_id".into(), Value::I64(1)), ("v".into(), Value::I64(90)), ("payload".into(), Value::Utf8("x".repeat(2 << 20))),
        ])),
        ..events[0].clone()
    }).unwrap();
    state.apply(&write.stage().unwrap()).unwrap();

    let store = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, store);
    let memory = memory.scope_with_limit(1 << 19);
    execution.context = execution.context.execution_child_with_memory(Arc::clone(&memory));
    scan.valid_time = TemporalFilter::Default;
    let id = Field { id: ColumnId(1), name: "_id".into(), data_type: LogicalType::Scalar(ScalarType::I64), ..scan.columns[0].clone() };
    let payload = Field { id: ColumnId(2), name: "payload".into(), data_type: scan.table.columns["payload"].clone(), ..scan.columns[0].clone() };
    let value = scan.columns[0].expression();
    scan.columns.insert(0, id);
    scan.columns.push(payload);
    scan.predicates = vec![Expr::binary(BinaryOp::And,
        Expr::binary(BinaryOp::GtEq, value.clone(), Expr::Literal(Value::I64(10))),
        Expr::binary(BinaryOp::Lt, value, Expr::Literal(Value::I64(30))),
    )];

    for (system_time, expected) in [
        (TemporalFilter::Default, vec![(2, 20)]),
        (TemporalFilter::At(Box::new(Expr::Literal(Value::instant(100, TimeUnit::Microsecond, "UTC")))), vec![(1, 10), (2, 20)]),
    ] {
        scan.system_time = system_time;
        let relation = Arc::new(Relation::scan(scan.clone()).unwrap());
        let runtime = crate::operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
        let mut cursor = crate::open_columns::build_columns(runtime, execution.clone()).await.unwrap().unwrap();
        let mut actual = Vec::new();
        while let Some(batch) = cursor.next_batch().await.unwrap() {
            for row in 0..batch.len {
                let (Value::I64(id), Value::I64(value)) = (batch.columns[0].value(row).unwrap(), batch.columns[1].value(row).unwrap()) else {
                    panic!("The range scan should return the ID and its selected value");
                };
                assert_eq!(batch.columns[2].value(row).unwrap(), Value::Null);
                actual.push((id, value));
            }
        }
        actual.sort_unstable();
        assert_eq!(actual, expected);
    }
}

#[tokio::test]
async fn resolved_system_end_selects_a_persisted_put_closed_by_a_live_correction() {
    let (state, table, events, store, _) = persisted_pages(false).await;
    let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(101) };
    let mut write = TransactionBuffer::new(state.value().snapshot(), key, MemoryBudget::new(1 << 20)).unwrap();
    write.append(table.clone(), StoredEvent {
        system_from: key.system_time,
        operation: StoredOperation::Put(StructFields::from([
            ("_id".into(), Value::I64(1)), ("v".into(), Value::I64(99)),
        ])),
        ..events[0].clone()
    }).unwrap();
    state.apply(&write.stage().unwrap()).unwrap();

    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    let end = rtdb_schema_vocab::SystemColumn::SystemTo;
    scan.columns.push(Field { id: ColumnId(1), name: end.name().into(), data_type: end.logical_type().unwrap(),
        ..scan.columns[0].clone() });
    scan.predicates.push(Expr::binary(BinaryOp::Eq, scan.columns[1].expression(),
        Expr::Literal(Value::instant(101, TimeUnit::Microsecond, "UTC"))));
    let relation = Arc::new(rtdb_plan::Relation::scan(scan).unwrap());
    let runtime = crate::operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
    let mut cursor = crate::open_columns::build_columns(runtime, execution).await.unwrap().unwrap();
    let page = cursor.next_batch().await.unwrap().unwrap();
    assert_eq!(page.len, 1);
    assert_eq!(page.columns[0].value(0).unwrap(), Value::I64(1));
    assert!(cursor.next_batch().await.unwrap().is_none());
}

#[tokio::test]
async fn late_half_float_comparison_filters_the_visible_version() {
    let one = Value::F16(0x3c00);
    let (state, table, events) = live_table_with_values([one.clone(), one.clone(), Value::Null]);
    let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(101) };
    let mut write = TransactionBuffer::new(state.value().snapshot(), key, MemoryBudget::new(1 << 20)).unwrap();
    write.append(table.clone(), StoredEvent {
        system_from: key.system_time,
        operation: StoredOperation::Put(StructFields::from([
            ("_id".into(), Value::I64(1)), ("v".into(), Value::F16(0x4000)),
        ])),
        ..events[0].clone()
    }).unwrap();
    state.apply(&write.stage().unwrap()).unwrap();

    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, Arc::clone(&storage));
    scan.columns.push(Field { id: ColumnId(1), name: "_id".into(), qualifier: None, qualified_only: false,
        unnamed: false, data_type: scan.table.scan_column_type("_id") });
    let schema = Schema::new(scan.columns.clone()).unwrap();
    let predicate = Expr::binary(BinaryOp::Eq, scan.columns[0].expression(), Expr::Literal(one.clone()));
    assert!(ScanFilter::new(&schema, &predicate, false, execution.parameters.as_parameters(), &memory).unwrap().is_some());
    let schema = Arc::new(schema);
    let predicates = Predicates::new(Arc::clone(&schema), vec![predicate].into()).unwrap();
    let reject = Predicates::new(schema, vec![Expr::Literal(Value::Bool(false))].into()).unwrap();
    for (at, expected) in [(100, vec![1, 2]), (101, vec![2])] {
        scan.system_time = TemporalFilter::At(Box::new(Expr::Literal(Value::instant(at, TimeUnit::Microsecond, "UTC"))));
        let open = || ScanCursor::open(scan.clone(), execution.clone(), None);
        let mut rejected = open().await.unwrap().filtered(&reject, execution.clone()).unwrap();
        assert!(rejected.next_batch().await.unwrap().is_none());

        let early = open().await.unwrap().filtered(&predicates, execution.clone()).unwrap();
        let late: BoxBatchCursor = Box::new(BatchFilter::admitted(
            Box::new(open().await.unwrap()), &predicates, execution.expressions(),
        ));
        let bounds = TemporalBounds { valid_time: Interval::ALL, system_time: Interval::at(Timestamp(at)).unwrap() };
        let read = bind_partition(state.value().snapshot(), storage.clone(), scan.clone(), execution.clone(), bounds).unwrap();
        let offer = rtdb_plan::CandidateIids::from_set(
            [events[0].iid, events[1].iid, events[0].iid].into(), &memory,
        ).unwrap();
        let projected = PartitionScan::projected(read, execution.scan_observation(), Some(offer), None);
        let narrowed: BoxBatchCursor = Box::new(BatchFilter::admitted(
            Box::new(projected), &predicates, execution.expressions(),
        ));
        let mut first = None;
        for mut cursor in [early, late, narrowed] {
            let mut ids = Vec::new();
            while let Some(page) = cursor.next_batch().await.unwrap() {
                for row in 0..page.len {
                    assert_eq!(page.columns[0].value(row).unwrap(), one);
                    let Value::I64(id) = page.columns[1].value(row).unwrap() else { panic!("Expected a visible ID"); };
                    ids.push(id);
                }
            }
            if let Some(previous) = &first { assert_eq!(previous, &ids); }
            first = Some(ids.clone());
            ids.sort_unstable();
            assert_eq!(ids, expected);
        }
    }
}

async fn assert_descriptor_lifetime(snapshot: Snapshot, table: TableRef, store: Arc<UnitStore>, persisted: Option<usize>) {
    let metadata_charge = persisted.unwrap_or_default();
    let files_used = usize::from(persisted.is_some());
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let (scan, execution, memory) = descriptor_scan(snapshot, table, Arc::clone(&storage));
    let before_cursor = memory.used_bytes();
    let mut cursor = ScanCursor::open(scan.clone(), execution.clone(), None).await.unwrap();
    let cursor_open = memory.used_bytes();
    let candidate_extent = if files_used == 0 { 0 } else { std::mem::size_of::<&CatalogTrie>() + 256 };
    let selected_extent = if files_used == 0 { 0 } else { std::mem::size_of::<usize>() + 256 };
    let mutex_bytes = size_of::<futures::lock::Mutex<Box<dyn rtdb_query_scan::RangeFile>>>()
        - size_of::<Box<dyn rtdb_query_scan::RangeFile>>();
    let file_extent = if files_used == 0 { 0 } else { size_of::<PageReader>() + mutex_bytes + 256 };
    let stack_extent = if files_used == 0 { 0 } else { 4 * std::mem::size_of::<MetadataVisit>() + 256 };
    if files_used != 0 {
        let pressure = memory.reserve(memory.limit_bytes() - cursor_open - (candidate_extent - 1)).unwrap();
        let retained = cursor_open + pressure.bytes();
        let error = cursor.next_page().await.err().unwrap();
        assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
        let expected = format!("Cannot reserve {candidate_extent} bytes from budget {} with {retained} retained", memory.limit_bytes());
        assert_eq!(error.message.as_deref(), Some(expected.as_str()));
        let partition = cursor.front_partition().unwrap();
        assert!(!partition.initialized());
        assert!(partition.file_count() == 0);
        assert!(partition.pages().is_empty());
        assert!(!partition.has_task_plan());
        assert!(partition.loaded_pages() == 0);
        assert!(partition.buffered_pages() == 0);
        assert_eq!(storage.retained_bytes(), 0);
        assert_eq!(memory.used_bytes(), retained);
        drop(pressure);
        assert_eq!(memory.used_bytes(), cursor_open);

        let summary_extent = std::mem::size_of::<PageSummary>() + 256;
        let selector_extent = 3 * (std::mem::size_of::<&PageSummary>() + 256);
        for (requested, earlier) in [
            (summary_extent, candidate_extent),
            (selector_extent, candidate_extent + summary_extent),
            (selected_extent, candidate_extent + summary_extent + selector_extent),
        ] {
            let pressure = memory.reserve(memory.limit_bytes() - cursor_open - earlier - requested + 1).unwrap();
            let retained = cursor_open + pressure.bytes() + earlier;
            let error = cursor.next_page().await.err().unwrap();
            let expected = format!("Cannot reserve {requested} bytes from budget {} with {retained} retained", memory.limit_bytes());
            assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
            assert_eq!(error.message.as_deref(), Some(expected.as_str()));
            let partition = cursor.front_partition().unwrap();
            assert!(!partition.initialized());
            assert!(partition.file_count() == 0);
            assert!(partition.pages().is_empty());
            assert!(!partition.has_task_plan());
            assert_eq!(storage.retained_bytes(), 0);
            assert_eq!(memory.used_bytes(), cursor_open + pressure.bytes());
        }
        assert_eq!(memory.used_bytes(), cursor_open);

        let decode_peak = 68128usize;
        if decode_peak > metadata_charge + file_extent {
            // Cold Arrow metadata decoding transiently reserves `full_allocation_bound()` before settling to `metadata_charge`.
            let headroom = candidate_extent + selected_extent + decode_peak - 1;
            let pressure = memory.reserve(memory.limit_bytes() - cursor_open - headroom).unwrap();
            let error = cursor.next_page().await.err().unwrap();
            assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
            let partition = cursor.front_partition().unwrap();
            assert!(partition.file_count() == 0);
            assert!(partition.file_descriptor_bytes().is_none());
            assert!(!partition.has_task_plan());
            assert!(partition.loaded_pages() == 0);
            assert_eq!(storage.retained_bytes(), 0, "a failed plan retains no decoded metadata");
            assert_eq!(memory.used_bytes(), cursor_open + pressure.bytes());
            drop((cursor, pressure));
            assert_eq!(memory.used_bytes(), before_cursor);
            return;
        }
        let headroom = candidate_extent + selected_extent + metadata_charge + file_extent - 1;
        let pressure = memory.reserve(memory.limit_bytes() - cursor_open - headroom).unwrap();
        let retained = cursor_open + pressure.bytes() + candidate_extent + selected_extent + metadata_charge;
        let error = cursor.next_page().await.err().unwrap();
        assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
        let expected = format!("Cannot reserve {file_extent} bytes from budget {} with {retained} retained", memory.limit_bytes());
        assert_eq!(error.message.as_deref(), Some(expected.as_str()));
        let partition = cursor.front_partition().unwrap();
        assert!(partition.file_count() == 0);
        assert!(partition.file_descriptor_bytes().is_none());
        assert!(!partition.has_task_plan());
        assert!(partition.loaded_pages() == 0);
        assert_eq!(storage.retained_bytes(), 0, "a failed plan retains no decoded metadata");
        assert_eq!(memory.used_bytes(), cursor_open + pressure.bytes());
        drop((cursor, pressure));
        assert_eq!(memory.used_bytes(), before_cursor);
        cursor = ScanCursor::open(scan.clone(), execution.clone(), None).await.unwrap();
        assert_eq!(memory.used_bytes(), cursor_open);

        let previous_stack = 2 * std::mem::size_of::<MetadataVisit>() + 256;
        let headroom = candidate_extent + selected_extent + metadata_charge + file_extent + previous_stack + stack_extent - 1;
        let pressure = memory.reserve(memory.limit_bytes() - cursor_open - headroom).unwrap();
        let retained = cursor_open + pressure.bytes() + candidate_extent + selected_extent + metadata_charge + file_extent + previous_stack;
        let error = cursor.next_page().await.err().unwrap();
        assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
        let expected = format!("Cannot reserve {stack_extent} bytes from budget {} with {retained} retained", memory.limit_bytes());
        assert_eq!(error.message.as_deref(), Some(expected.as_str()));
        let partition = cursor.front_partition().unwrap();
        assert!(!partition.initialized());
        assert!(partition.file_count() == 0);
        assert!(partition.pages().is_empty());
        assert!(!partition.has_task_plan());
        assert!(partition.loaded_pages() == 0);
        assert!(partition.buffered_pages() == 0);
        assert_eq!(storage.retained_bytes(), 0);
        assert_eq!(memory.used_bytes(), cursor_open + pressure.bytes());
        drop(pressure);
        assert_eq!(memory.used_bytes(), cursor_open);
    }
    let old_extent = 2 * std::mem::size_of::<Page>() + 256;
    let replacement_extent = 4 * std::mem::size_of::<Page>() + 256;
    let headroom = candidate_extent + selected_extent + metadata_charge + file_extent + stack_extent + old_extent + replacement_extent - 1;
    let pressure = memory.reserve(memory.limit_bytes() - cursor_open - headroom).unwrap();
    let retained_at_growth = cursor_open + pressure.bytes() + candidate_extent + selected_extent + metadata_charge + file_extent + stack_extent + old_extent;
    let error = cursor.next_page().await.err().unwrap();
    assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
    let expected = format!("Cannot reserve {replacement_extent} bytes from budget {} with {retained_at_growth} retained", memory.limit_bytes());
    assert_eq!(error.message.as_deref(), Some(expected.as_str()));
    let partition = cursor.front_partition().unwrap();
    assert!(partition.pages().is_empty());
    assert!(partition.page_descriptor_bytes().is_none());
    assert!(!partition.has_task_plan());
    assert!(partition.loaded_pages() == 0);
    assert!(partition.file_count() == 0);
    assert!(partition.file_descriptor_bytes().is_none());
    assert_eq!(storage.retained_bytes(), 0);
    assert_eq!(memory.used_bytes(), cursor_open + pressure.bytes());
    drop((cursor, pressure));
    assert_eq!(memory.used_bytes(), before_cursor);

    if files_used != 0 {
        let mut cursor = ScanCursor::open(scan.clone(), execution.clone(), None).await.unwrap();
        let partition = cursor.front_partition_mut().unwrap();
        partition.initialize().await.unwrap();
        let plan_memory = MemoryBudget::new(memory.limit_bytes());
        let plan = ScanTaskPlan::new(partition.pages().iter().map(|page| PageRange { lower: page.lower, upper: page.upper }), &plan_memory).unwrap();
        assert_eq!(memory.used_bytes(), cursor_open + file_extent + replacement_extent + plan_memory.used_bytes());
        drop(plan);
        drop(partition.take_task_plan().unwrap());
        assert_eq!(memory.used_bytes(), cursor_open + file_extent + replacement_extent);
        drop(cursor);
        assert_eq!(memory.used_bytes(), before_cursor);
    }

    let analysis = crate::analysis::AnalysisNode::scan_for_test("xtdb", "public.docs", false, &memory);
    let mut observed_execution = execution.clone();
    observed_execution.analysis = Some(Arc::clone(&analysis));
    let mut cursor = ScanCursor::open(scan, observed_execution, None).await.unwrap();
    assert_eq!(memory.used_bytes(), cursor_open);
    let mut rows = Vec::new();
    while let Some(page) = cursor.next_page().await.unwrap() {
        let partition = cursor.front_partition().unwrap();
        assert_eq!(partition.file_count(), files_used);
        assert_eq!(partition.file_descriptor_bytes().unwrap_or(0), file_extent);
        assert_eq!(partition.pages().len(), 3);
        assert_eq!(partition.page_descriptor_bytes(), Some(replacement_extent));
        rows.extend(page.rows().iter().map(|row| row.values[0].clone()));
    }
    assert_eq!(rows, [Value::I64(1), Value::I64(2), Value::I64(3)]);
    let counts = analysis.scan_counts();
    assert_eq!(counts.files_used, files_used as u64);
    assert_eq!((counts.pages_used, counts.rows_read), (3, 3));
    assert!(cursor.parts.is_empty());
    assert_eq!(memory.used_bytes(), cursor_open);
    drop(cursor);
    assert_eq!(memory.used_bytes(), before_cursor);
    drop(execution);
    assert_eq!(memory.used_bytes(), 0);
}

#[tokio::test]
async fn a_live_prefix_stops_after_enough_disjoint_winners() {
    let (state, table, _) = live_table();
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, execution, _) = descriptor_scan(state.value().snapshot(), table, storage);
    scan.valid_time = TemporalFilter::Default;
    scan.system_time = TemporalFilter::Default;
    let mut cursor = ScanCursor::open(scan.clone(), execution.clone(), None).await.unwrap();
    cursor.parts.request_prefix(std::num::NonZeroUsize::new(2).unwrap());
    let first = cursor.next_batch().await.unwrap().unwrap();
    assert_eq!(first.columns[0].value(0).unwrap(), Value::I64(1));
    assert_eq!(cursor.front_partition().unwrap().pages().len(), 2);
    let second = cursor.next_batch().await.unwrap().unwrap();
    assert_eq!(second.columns[0].value(0).unwrap(), Value::I64(2));
    assert!(cursor.next_batch().await.unwrap().is_none());
    let mut whole = ScanCursor::open(scan, execution, None).await.unwrap();
    assert!(whole.next_batch().await.unwrap().is_some());
    assert_eq!(whole.front_partition().unwrap().pages().len(), 3);
}

#[tokio::test]
async fn live_page_descriptors_admit_growth_and_release_on_partition_close() {
    let (state, table, _) = live_table();
    let snapshot = state.value().snapshot();
    let segments = snapshot.segments(&table);
    assert_eq!(segments.len(), 1);
    assert_eq!(segments[0].trie().leaves().len(), 3);
    assert!(snapshot.trie_entries(&table).unwrap().is_empty());
    assert_descriptor_lifetime(snapshot, table, Arc::new(rtdb_unit_store::memory::units()), None).await;
}

fn catalogued<'a>(request: &crate::point_read::ScanRequest<'a>, trie: &TrieKey) -> &'a CatalogTrie {
    request.snapshot.trie_catalog().trie(&request.scan.table.name.table, trie).expect("the fixture catalogues its trie")
}

fn published_fixture_trie(key: &TrieKey, data_size: usize, first_object: u64) -> CatalogTrie {
    CatalogTrie::published(&fixture_descriptor(key, data_size, first_object)).unwrap()
}

fn fixture_descriptor(key: &TrieKey, data_size: usize, first_object: u64) -> rtdb_catalog::proto::publication::File {
    use rtdb_catalog::proto::publication;
    use rtdb_storage_encoding::object::PhysicalObjectName;

    let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
    let object = |sequence, length| Some(publication::PhysicalObject {
        name: Some(PhysicalObjectName { sequence, ..producer }.history_name().into()),
        length,
        ..Default::default()
    });
    publication::File {
        data: object(first_object, Some(data_size as u64)),
        metadata: object(first_object + 1, None),
        trie_key: Some(key.to_string()),
        ..Default::default()
    }
}

fn fixture_data_key(state: &PartitionState, table: &TableRef) -> ObjectKey {
    let captured = state.value();
    let snapshot = captured.snapshot();
    let trie = fixture_l0(captured.live());
    snapshot.trie_catalog().trie(table, &trie).unwrap().data_key()
}

async fn persisted_page_fixture() -> (PartitionState, TableRef, Vec<StoredEvent>, Arc<UnitStore>, usize) {
    persisted_pages(false).await
}

#[tokio::test]
async fn a_published_trie_is_read_under_its_descriptor_object_names() {
    let units = MemoryUnits::new();
    let (state, table, events, store, _) = persisted_pages_on(&units, false, false).await;
    let snapshot = state.value().snapshot();
    let original = snapshot.trie_entries(&table).unwrap()[0].clone();
    let data = store.read_object(&original.data_key(), ObjectRead::Whole).await.unwrap();
    let metadata = store.read_object(&original.metadata_key(), ObjectRead::Whole).await.unwrap();
    let published = published_fixture_trie(&original.key, data.len(), 32);
    let stored = rtdb_unit_store::memory::put(&store, &published.data_key(), &ARROW_FILE, data).await.unwrap();
    assert!(stored.sealed.unwrap().pages >= 3);
    rtdb_unit_store::memory::put(&store, &published.metadata_key(), &ARROW_FILE, metadata).await.unwrap();
    units.retire(&original.data_key()).await.unwrap();
    units.retire(&original.metadata_key()).await.unwrap();
    state.replace_live_tries(table.clone(), [published.clone()]).unwrap();
    let snapshot = state.snapshot();
    let slug = snapshot.table_entry(&table).unwrap().slug.clone();
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let (_, execution, _) = descriptor_scan(snapshot, table, Arc::clone(&storage));
    let context = execution.context.as_ref();
    let expected: Vec<_> = events.iter().map(|event| event.iid).collect();

    let mut iids = Vec::new();
    assert_eq!(visit_trie_iids(context, Arc::clone(&storage), &published, 3, |iid| { iids.push(iid); Ok(()) }).await.unwrap(), Some(3));
    assert_eq!(iids, expected);
    let (lower, upper) = (*expected.iter().min().unwrap(), *expected.iter().max().unwrap());
    use rtdb_fold_persisted::persisted::{trie_events_in, EventSelection};
    let mut routed = Vec::new();
    trie_events_in(&storage, &context.memory, &context.cancellation, &slug, &published, EventSelection::Span(lower, upper), None,
        |event| { routed.push(event.iid); Ok(()) }).await.unwrap();
    routed.sort();
    let mut sorted = expected.clone();
    sorted.sort();
    assert_eq!(routed, sorted, "a point read routes through the metadata file under its published name");

    let identity_column = ["_id".to_owned()];
    let mut identities = Vec::new();
    trie_events_in(&storage, &context.memory, &context.cancellation, &slug, &published, EventSelection::Span(lower, upper), Some(&identity_column),
        |event| {
            let StoredOperation::Put(cells) = event.operation else { panic!("a fixture row"); };
            assert_eq!(cells.len(), 1);
            assert!(cells.get("_id").is_some());
            identities.push(event.iid);
            Ok(())
        }).await.unwrap();
    identities.sort();
    assert_eq!(identities, sorted, "projecting just identity nominates the same stored rows");
    let selected = [sorted[0], sorted[2]];
    let mut matched = Vec::new();
    trie_events_in(&storage, &context.memory, &context.cancellation, &slug, &published, EventSelection::Selected(&selected), None,
        |event| { matched.push(event.iid); Ok(()) }).await.unwrap();
    matched.sort();
    assert_eq!(matched, selected);
}

#[tokio::test]
async fn spatial_arrow_trie_fallback_visits_iids_and_counts_persisted_events() {
    let (state, table, events, store, _) = persisted_page_fixture().await;
    let snapshot = state.value().snapshot();
    let trie = snapshot.trie_entries(&table).unwrap().into_iter().find(|trie| trie.key.level() == 0).unwrap().clone();
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let (_, execution, _) = descriptor_scan(snapshot, table, Arc::clone(&storage));
    let context = execution.context.as_ref();
    let mut iids = Vec::new();
    let rows = visit_trie_iids(context, Arc::clone(&storage), &trie, 3, |iid| {
        iids.push(iid);
        Ok(())
    }).await.unwrap();
    assert_eq!(rows, Some(3));
    assert_eq!(iids, events.iter().map(|event| event.iid).collect::<Vec<_>>());
    assert_eq!(trie_row_count_up_to(context, Arc::clone(&storage), &trie, 3).await.unwrap(), Some(3));
    assert_eq!(trie_row_count_up_to(context, storage, &trie, 2).await.unwrap(), None);
}

#[tokio::test]
async fn spatial_iid_nomination_admits_wide_pages_and_refuses_over_limit_before_reading_body() {
    let (state, table, mut events) = live_table();
    let captured = state.value();
    let snapshot = captured.snapshot();
    let trie = published_fixture_trie(&fixture_l0(captured.live()), 0, 16);
    let key = trie.data_key();
    for (index, event) in events.iter_mut().enumerate() {
        let StoredOperation::Put(document) = &mut event.operation else { panic!("Expected a put") };
        let payload = if index == 0 { "small".into() } else { "payload".repeat(64 << 10) };
        document.insert("v".into(), Value::Utf8(payload));
    }
    let fields = StructFields::from([
        ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
        ("v".into(), LogicalType::Scalar(ScalarType::Utf8)),
    ]);
    let pages = [&events[..1], &events[1..]].map(|events| {
        build_event_batch(events, Some(fields.clone()), Some(rtdb_storage_encoding::logical::RunEndWidth::I32)).unwrap()
    });
    let data = write_file(pages[0].schema_ref(), &pages, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let store = rtdb_unit_store::memory::writer();
    rtdb_unit_store::memory::put(&store, &key, &ARROW_FILE, data.into()).await.unwrap();
    let storage = Arc::new(BufferPool::new(store.clone(), 128 << 20, rtdb_effects::system::monotonic()));
    let (_, execution, _) = descriptor_scan(snapshot, table, Arc::clone(&storage));
    let mut context = execution.context.as_ref().clone();
    context.memory = MemoryBudget::new(256 << 10);
    let mut iids = Vec::new();
    let mut visit = |iid| { iids.push(iid); Ok(()) };

    let small_pool = Arc::new(BufferPool::new(store, 128 << 10, rtdb_effects::system::monotonic()));
    assert_eq!(visit_trie_iids(&context, Arc::clone(&small_pool), &trie, 2, &mut visit).await.unwrap(), None);
    assert_eq!(visit_trie_iids(&context, small_pool, &trie, 3, &mut visit).await.unwrap_err().code.name,
        "rtdb/memory-budget-exceeded");

    assert_eq!(visit_trie_iids(&context, Arc::clone(&storage), &trie, 3, &mut visit).await.unwrap(), Some(3));
    let mut reader = PageReader::new(&storage, key.clone());
    let warmup = MemoryBudget::new(16 << 20);
    let layout = Arc::clone(&reader.open(&warmup).await.unwrap().layout);
    assert!(layout.cached_builder_bound().is_none());
    let builder_bound = layout.add_builder_bound(0).unwrap();
    let projection = rtdb_fold_persisted::persisted::ScanProjection::new(vec!["_id".to_owned(), "v".to_owned()]);
    for page in 0..2 {
        reader.decode_scan_page(page, &warmup, None, &projection).await.unwrap();
        assert_eq!(layout.cached_builder_bound(), Some(Some(builder_bound)));
    }
    assert_eq!(iids, [0, 0, 0, 1, 2].map(|index| events[index].iid));
    assert_eq!(context.memory.used_bytes(), 0);
}

/// Persists one page per event; `misplaced` writes the second event's page in the first one's place too.
async fn persisted_pages(misplaced: bool) -> (PartitionState, TableRef, Vec<StoredEvent>, Arc<UnitStore>, usize) {
    persisted_pages_with_directory(misplaced, false).await
}

async fn persisted_pages_with_directory(misplaced: bool, publish_directory: bool) -> (PartitionState, TableRef, Vec<StoredEvent>, Arc<UnitStore>, usize) {
    persisted_pages_on(&MemoryUnits::new(), misplaced, publish_directory).await
}

/// [`persisted_pages_with_directory`], persisted through `units`' writer, so that a test can open an observed reader
/// of the same units.
async fn persisted_pages_on(units: &MemoryUnits, misplaced: bool, publish_directory: bool) -> (PartitionState, TableRef, Vec<StoredEvent>, Arc<UnitStore>, usize) {
    let (state, table, events) = live_table();
    let captured = state.value();
    let trie = fixture_l0(captured.live());
    let put_fields = captured.live().tables()[&table].column_types().clone();
    let mut builder = MetadataBuilder::new(false, false, rtdb_keys::memory::stats_seed());
    let mut children = [None; 4];
    let mut pages = Vec::new();
    for (slot, event) in children.iter_mut().zip(&events) {
        let page = build_event_batch(std::slice::from_ref(event), Some(put_fields.clone()), None).unwrap();
        *slot = Some(builder.write_leaf(&page).unwrap());
        pages.push(page);
    }
    builder.write_iid_branch(children).unwrap();
    let (metadata, statistics) = builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
    if misplaced { pages[0] = pages[1].clone(); }
    let data = write_file(pages[0].schema().as_ref(), &pages, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let probe = MemoryBudget::new(1 << 24);
    let (meta, run_index) = if publish_directory {
        let directory = PageDirectory::capture(&mut Cursor::new(data.as_slice()), &probe).unwrap();
        let (bytes, index) = metadata.write_run_index(&directory, Vec::new(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        (bytes, Some(index))
    } else { (metadata.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap(), None) };
    let opened = MetadataFile::read_reserved(Cursor::new(meta.clone()), run_index.as_ref().map(|index| (index, meta.len() as u64)), &probe).unwrap();
    let metadata_charge = opened.reservation.bytes();
    drop(opened);
    assert_eq!(probe.used_bytes(), 0);

    let store = Arc::clone(units.writer());
    let mut addition = published_fixture_trie(&trie, data.len(), 16);
    addition.metadata = Some(statistics);
    if publish_directory {
        addition.metadata_file_size = Some(meta.len() as u64);
        addition.run_index = run_index;
    }
    let metadata_paging: &dyn rtdb_storage_encoding::page_layout::Paging = if publish_directory { &rtdb_storage_encoding::page_layout::FIXED } else { &ARROW_FILE };
    let stored_meta = rtdb_unit_store::memory::put(&store, &addition.metadata_key(), metadata_paging, meta.into()).await.unwrap();
    let stored_data = rtdb_unit_store::memory::put(&store, &addition.data_key(), &ARROW_FILE, data.into()).await.unwrap();
    if publish_directory {
        addition.metadata_file.expected = Some(rtdb_blob::ExpectedObject { sha256: stored_meta.sha256, length: Some(stored_meta.length) });
        addition.data.expected = Some(rtdb_blob::ExpectedObject { sha256: stored_data.sha256, length: Some(stored_data.length) });
    }
    state.replace_live_tries(table.clone(), [addition]).unwrap();
    (state, table, events, store, metadata_charge)
}

#[tokio::test]
async fn cold_sparse_projection_skips_uncacheable_put_children_and_keeps_arrow_lists() {
    let values = (1..=3).map(|n| Value::Struct(StructFields::from([
        ("set".into(), Value::Set(vec![Value::I64(n)])),
        ("pair".into(), Value::FixedSizeList(vec![Value::I64(n), Value::I64(-n)].into())),
    ]))).collect::<Vec<_>>();
    let (state, table, mut events) = live_table_with_values(values.clone());
    for event in &mut events {
        let StoredOperation::Put(document) = &mut event.operation else { panic!("Expected a put") };
        document.insert("unselected".into(), Value::Utf8("x".repeat(192 << 10)));
    }
    let captured = state.value();
    let trie = fixture_l0(captured.live());
    let mut put_fields = captured.live().tables()[&table].column_types().clone();
    put_fields.insert("unselected".into(), LogicalType::Scalar(ScalarType::Utf8));
    let page = build_event_batch(&events, Some(put_fields), None).unwrap();
    let mut metadata = MetadataBuilder::new(false, false, rtdb_keys::memory::stats_seed());
    metadata.write_leaf(&page).unwrap();
    let (metadata, statistics) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
    let data = write_file(page.schema().as_ref(), &[page], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let memory = MemoryBudget::new(1 << 20);
    let file = rtdb_ipc::inspect_file(&mut Cursor::new(data.as_slice())).unwrap();
    assert!(file.page_encoded_bytes[0] + file.page_decoding_bounds[0] > memory.limit_bytes());
    let mut addition = published_fixture_trie(&trie, data.len(), 16);
    addition.metadata = Some(statistics);
    let store = rtdb_unit_store::memory::writer();
    rtdb_unit_store::memory::put(&store, &addition.metadata_key(), &ARROW_FILE, metadata.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap().into()).await.unwrap();
    let key = addition.data_key();
    rtdb_unit_store::memory::put(&store, &key, &ARROW_FILE, data.into()).await.unwrap();
    state.replace_live_tries(table.clone(), [addition]).unwrap();
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, mut execution, _) = descriptor_scan(absorbed_fixture_snapshot(&state), table, Arc::clone(&storage));
    Arc::make_mut(&mut execution.context).memory = Arc::clone(&memory);
    let analysis = crate::analysis::AnalysisNode::scan_for_test("xtdb", "public.docs", false, &memory);
    execution.analysis = Some(Arc::clone(&analysis));
    scan.access.restrict([events[0].iid, events[2].iid].into());
    let logical = scan.columns[0].data_type.clone();
    let field = rtdb_columnar::to_field("v", &logical).unwrap();
    let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();

    let batch = cursor.next_batch().await.unwrap().unwrap();
    let selected = &batch.columns[0];
    assert!(matches!(selected, rtdb_columnar::Column::Selected(_)));
    let (result, _scratch) = rtdb_columnar::relayout_output(selected, &logical, &field, &memory).unwrap().unwrap();

    assert_eq!(result.len(), 2);
    let structs = result.as_any().downcast_ref::<arrow_array::StructArray>().unwrap();
    assert!(structs.column(0).as_any().is::<arrow_array::ListArray>());
    assert!(structs.column(1).as_any().is::<arrow_array::FixedSizeListArray>());
    for (row, expected) in [&values[0], &values[2]].into_iter().enumerate() {
        assert_eq!(rtdb_columnar::read_value(&field, result.as_ref(), row).unwrap(), *expected);
    }
    assert!(cursor.next_batch().await.unwrap().is_none());
    let counts = analysis.scan_counts();
    assert_eq!((counts.files_used, counts.pages_used, counts.rows_read), (1, 1, 3));
}

/// The sealed bytes that reading each plaintext range of the unit `key` fetches from the leaf: the chunks covering
/// it, as `UnitStore` reads a range.
async fn sealed_reads(units: &UnitStore, key: &ObjectKey, plaintext: impl IntoIterator<Item = Range<u64>>) -> Vec<Range<u64>> {
    let header = units.header_of(key).await.unwrap();
    plaintext.into_iter().map(|range| header.physical(&header.covering(key, &range).unwrap())).collect()
}

/// The reads of the unit `key`'s sealed pages that `probe` saw reach the leaf, in order: every ranged read past the
/// unit's header. A unit's header reads, which also answer its length, are not page reads.
async fn page_reads(units: &UnitStore, probe: &Probe, key: &ObjectKey) -> Vec<Range<u64>> {
    let header = units.header_of(key).await.unwrap();
    let body = header.physical(&(0..0)).start;
    probe.ranges_of(&rtdb_unit_contract::unit_name::stored_key(key).unwrap()).into_iter()
        .map(|range| range.expect("a scan reads a unit in ranges, never whole"))
        .filter(|range| range.start >= body)
        .collect()
}

/// Replaces the unit `key` with `bytes` laid out in fixed pages: a damaged Arrow file need not parse as one.
async fn replace_damaged(units: &MemoryUnits, key: &ObjectKey, bytes: Vec<u8>) {
    units.retire(key).await.unwrap();
    let name = rtdb_unit_contract::unit_name::UnitName::new(key.clone()).unwrap();
    units.writer().put_unit(&name, &rtdb_storage_encoding::page_layout::FIXED, bytes.into()).await.unwrap();
}

#[tokio::test]
async fn side_candidates_intersect_points_before_persisted_page_selection() {
    let (state, table, events, store, _) = persisted_pages(false).await;
    let snapshot = state.value().snapshot();
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, execution, memory) = descriptor_scan(snapshot.clone(), table, Arc::clone(&storage));
    let [a, b, c] = [0usize, 1, 2].map(|i| events[i].iid);
    let cut = snapshot.tx_basis().unwrap().system_time;
    let bounds = TemporalBounds { valid_time: Interval::ALL, system_time: Interval::at(cut).unwrap() };
    for (points, expected) in [(vec![a, b], Some(2i64)), (vec![a], None), (vec![], None)] {
        scan.access.restrict(points.into_iter().collect());
        let offered = rtdb_plan::CandidateIids::from_set([b, c, b].into(), &memory).unwrap();
        let read = bind_partition(snapshot.clone(), storage.clone(), scan.clone(), execution.clone(), bounds).unwrap();
        let mut part = PartitionScan::projected(read, execution.scan_observation(), Some(offered), None);
        if let Some(value) = expected {
            let batch = part.next_batch().await.unwrap().unwrap();
            let [Column::Arrow { array, .. }] = batch.columns.as_slice() else { panic!("expected Arrow") };
            assert_eq!(array.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap().values().as_ref(), &[value]);
        }
        assert!(part.next_batch().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn a_cold_point_scan_returns_arrow_after_reading_the_selected_page() {
    let units = MemoryUnits::new();
    let (state, table, events, store, _) = persisted_pages_on(&units, false, false).await;
    let data = fixture_data_key(&state, &table);
    let bytes = store.read_object(&data, ObjectRead::Whole).await.unwrap();
    let tail = bytes.len() - 10;
    let footer = tail - rtdb_arrow_ipc::reader::read_footer_length(bytes[tail..].try_into().unwrap()).unwrap();
    let decoder = PageDecoder::from_footer(&bytes[footer..tail], footer as u64, None).unwrap();
    let probe = Probe::new();
    let observed = Arc::new(units.reader(|blob| probe.decorate(blob)));
    let storage = Arc::new(BufferPool::new(observed, 1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, execution, _) = descriptor_scan(state.value().snapshot(), table.clone(), storage);
    scan.access.restrict([events[1].iid].into());
    let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
    let page = cursor.next_batch().await.unwrap().unwrap();
    let [rtdb_columnar::Column::Arrow { array, .. }] = page.columns.as_slice() else {
        panic!("Expected a projected Arrow column");
    };
    let values = array.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
    assert_eq!(values.values().as_ref(), &[2]);
    assert_eq!(page.len, 1);
    assert!(cursor.next_batch().await.unwrap().is_none());
    let expected = sealed_reads(&store, &data, [tail as u64..bytes.len() as u64, footer as u64..tail as u64, decoder.page_range(1).unwrap()]).await;
    assert_eq!(page_reads(&store, &probe, &data).await, expected);
}

#[tokio::test]
async fn published_page_directory_opens_cold_point_and_dense_scans_directly() {
    let units = MemoryUnits::new();
    let (state, table, events, inner, _) = persisted_pages_on(&units, false, true).await;
    let data = fixture_data_key(&state, &table);
    let bytes = inner.read_object(&data, ObjectRead::Whole).await.unwrap();
    let tail = bytes.len() - 10;
    let footer = rtdb_ipc::arrow_tail::footer_in(&bytes).unwrap().start;
    let decoder = PageDecoder::from_footer(&bytes[footer..tail], footer as u64, None).unwrap();
    let [sealed_footer] = sealed_reads(&inner, &data, [footer as u64..tail as u64]).await.try_into().unwrap();

    for point in [true, false] {
        let probe = Probe::new();
        let observed = Arc::new(units.reader(|blob| probe.decorate(blob)));
        let storage = Arc::new(BufferPool::new(observed, 1 << 20, rtdb_effects::system::monotonic()));
        let (mut scan, execution, _) = descriptor_scan(state.value().snapshot(), table.clone(), storage);
        if point { scan.access.restrict([events[1].iid].into()); }
        let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
        let mut rows = 0;
        while let Some(page) = cursor.next_batch().await.unwrap() { rows += page.len; }
        assert_eq!(rows, if point { 1 } else { events.len() });
        let reads = page_reads(&inner, &probe, &data).await;
        if point { assert_eq!(reads, sealed_reads(&inner, &data, [decoder.page_range(1).unwrap()]).await); }
        else {
            assert_eq!(reads.len(), events.len());
            assert!(reads.iter().all(|range| range.end <= sealed_footer.start));
        }
    }
}

#[tokio::test]
async fn decision_misses_read_only_sealed_membership_then_reuse_the_complete_route() {
    use rtdb_catalog::{Limits, UnpublishedBudget};
    use rtdb_fold_persisted::persisted::{ReadKey, prefetch};

    let units = MemoryUnits::new();
    let (state, table, events, inner, _) = persisted_pages_on(&units, false, true).await;
    let read = rtdb_fold_persisted::read::over_bare_snapshot(state.value().snapshot());
    let head = read.head();
    let trie = head.snapshot().trie_catalog().iter_tries(&table).next().unwrap();
    let probe = Probe::new();
    let storage = Arc::new(BufferPool::new(Arc::new(units.reader(|blob| probe.decorate(blob))), 8 << 20, rtdb_effects::system::monotonic()));
    let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: u32::MAX }).unwrap().admit(0, 0).unwrap();
    for iid in [Iid([0x41; 16]), Iid([0x42; 16])] {
        let keys = [ReadKey::Point { table: table.clone(), iid }].into();
        let set = prefetch(head, &storage, &keys, head.cut(), &mut admission).await.unwrap();
        assert!(set.point(&table, iid).unwrap().is_empty());
        assert_eq!(page_reads(&inner, &probe, &trie.metadata_key()).await.len(), 2);
        assert!(page_reads(&inner, &probe, &trie.data_key()).await.is_empty());
    }
    let mut collision = events[1].iid;
    collision.0[7] ^= 1;
    let keys = [ReadKey::Point { table: table.clone(), iid: collision }].into();
    let set = prefetch(head, &storage, &keys, head.cut(), &mut admission).await.unwrap();
    assert!(set.point(&table, collision).unwrap().is_empty());
    assert_eq!(page_reads(&inner, &probe, &trie.metadata_key()).await.len(), 2, "the decoded prefix and verified membership block are kept");
    assert!(page_reads(&inner, &probe, &trie.data_key()).await.is_empty());
    let keys = (0x41..=0x49).map(|byte| ReadKey::Point { table: table.clone(), iid: Iid([byte; 16]) }).collect();
    let set = prefetch(head, &storage, &keys, head.cut(), &mut admission).await.unwrap();
    for byte in 0x41..=0x49 { assert!(set.point(&table, Iid([byte; 16])).unwrap().is_empty()); }
    assert!(page_reads(&inner, &probe, &trie.data_key()).await.is_empty());
    let keys = [ReadKey::Point { table: table.clone(), iid: events[1].iid }].into();
    prefetch(head, &storage, &keys, head.cut(), &mut admission).await.unwrap();
    assert_eq!(page_reads(&inner, &probe, &trie.data_key()).await.len(), 1);
}

#[tokio::test]
async fn run_index_scan_rechecks_the_published_total_on_a_directory_hit() {
    use rtdb_fold_persisted::persisted::read_scan_directory;
    let units = MemoryUnits::new();
    let (state, table, events, inner, _) = persisted_pages_on(&units, false, true).await;
    let snapshot = state.value().snapshot();
    let mut record = snapshot.trie_catalog().iter_tries(&table).next().unwrap().clone();
    let prefix = 0..u64::from(record.run_index.unwrap().prefix_length);
    let key = record.metadata_key();
    let probe = Probe::new();
    let observed = Arc::new(units.reader(|blob| probe.decorate(blob)));
    let storage = Arc::new(BufferPool::new(observed, 8 << 20, rtdb_effects::system::monotonic()));
    let memory = MemoryBudget::new(1 << 24);
    for _ in 0..2 {
        let opened = read_scan_directory(&storage, &record, &memory).await.unwrap().unwrap();
        assert!(memory.used_bytes() > 0);
        drop(opened);
        assert_eq!(memory.used_bytes(), 0);
    }
    assert_eq!(page_reads(&inner, &probe, &key).await, sealed_reads(&inner, &key, [prefix]).await);
    record.metadata.as_mut().unwrap().row_count = None;
    assert!(read_scan_directory(&storage, &record, &memory).await.unwrap().is_none());
    record.metadata.as_mut().unwrap().row_count = Some(events.len() as i64 + 1);
    assert!(read_scan_directory(&storage, &record, &memory).await.is_err());
    assert_eq!(memory.used_bytes(), 0);
}

#[tokio::test]
async fn unrestricted_scan_beside_live_updates_reads_only_the_run_prefix() {
    let units = MemoryUnits::new();
    let (state, table, events, inner, _) = persisted_pages_on(&units, false, true).await;
    let memory = MemoryBudget::new(1 << 24);
    let mut update = TransactionBuffer::new(
        state.value().snapshot(),
        TransactionKey { tx_id: TxId(10), system_time: Timestamp(200) },
        Arc::clone(&memory),
    ).unwrap();
    update.append(
        table.clone(),
        StoredEvent {
            position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: events[0].iid,
            system_from: Timestamp(200),
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::I64(999))])),
            recency: None,
        },
    ).unwrap();
    state.apply(&update.stage().unwrap()).unwrap();

    let snapshot = state.value().snapshot();
    let record = snapshot.trie_catalog().iter_tries(&table).next().unwrap();
    let prefix = 0..u64::from(record.run_index.unwrap().prefix_length);
    let meta_key = record.metadata_key();
    let probe = Probe::new();
    let observed = Arc::new(units.reader(|blob| probe.decorate(blob)));
    let storage = Arc::new(BufferPool::new(observed, 8 << 20, rtdb_effects::system::monotonic()));
    let (scan, execution, _) = descriptor_scan(snapshot, table.clone(), storage);
    let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
    let mut rows = 0usize;
    while let Some(page) = cursor.next_batch().await.unwrap() { rows += page.len; }
    // `descriptor_scan` uses `FOR ALL SYSTEM_TIME`, returning all 3 persisted versions plus the 1 live update.
    assert_eq!(rows, events.len() + 1);
    assert_eq!(page_reads(&inner, &probe, &meta_key).await, sealed_reads(&inner, &meta_key, [prefix]).await);
}

#[tokio::test]
async fn run_index_point_reads_and_reuses_only_the_prefix_and_routed_block() {
    let units = MemoryUnits::new();
    let (state, table, events, inner, _) = persisted_pages_on(&units, false, true).await;
    let snapshot = state.value().snapshot();
    let record = snapshot.trie_catalog().iter_tries(&table).next().unwrap();
    let index = record.run_index.unwrap();
    let key = record.metadata_key();
    let probe = Probe::new();
    let observed = Arc::new(units.reader(|blob| probe.decorate(blob)));
    let storage = Arc::new(BufferPool::new(Arc::clone(&observed), 8 << 20, rtdb_effects::system::monotonic()));
    let (scan, execution, memory) = descriptor_scan(snapshot.clone(), table, storage.clone());
    let verifier = PointGatherer { scan: &scan, execution: &execution, pushdowns: None,
        partition: &snapshot, storage: &storage, observation: execution.scan_observation() };
    let window = TemporalBounds {
        valid_time: Interval::at(Timestamp(150)).unwrap(),
        system_time: Interval::at(snapshot.tx_basis().unwrap().system_time).unwrap(),
    };
    let keys = [events[1].iid].into();
    let slug = &snapshot.table_entry(&scan.table.name.table).unwrap().slug;
    let request = crate::point_read::ScanRequest { scan: &scan, snapshot: &snapshot,
        storage: &storage, bounds: window, memory: &memory,
        cancellation: &execution.context.cancellation,
        basis: &verifier, read: execution.context.catalog.database("xtdb").unwrap() };
    assert_eq!(primary_point_events(&request, slug, record, Some(IidScope::Set(&keys)), 0, false, None, None,
        |_, _| panic!("An over-budget page must not be opened")).await.unwrap(), None);
    let prefix = 0..u64::from(index.prefix_length);
    let block = prefix.end + 16..prefix.end + 32;
    assert_eq!(page_reads(&inner, &probe, &key).await, sealed_reads(&inner, &key, [prefix.clone(), block.clone()]).await);
    let rows = crate::point_read::entity_history::table_point_rows(&request, &keys).await.unwrap().unwrap();
    let visibility = rtdb_query_scan::RowVisibility::for_scan(&snapshot, &scan, window, execution.context.visibility());
    let columns = verifier.gather_point_rows(&scan, &rows, &visibility, None).await.unwrap();
    assert_eq!(columns.columns[0].value(0).unwrap(), Value::I64(2));
    assert_eq!(page_reads(&inner, &probe, &key).await, sealed_reads(&inner, &key, [prefix, block]).await,
        "the decoded prefix and verified block are kept");

    let mut closed = rtdb_fold_core::erasure::LineageErasures::default();
    closed.close_units([rtdb_storage_encoding::key_id::KeyId::of(b"closed").0], Timestamp(100));
    let masked = snapshot.clone().with_lineage_erasures(Arc::new(closed));
    let masked = crate::point_read::ScanRequest { snapshot: &masked, ..request };
    assert!(crate::point_read::entity_history::table_point_rows(&masked, &keys).await.unwrap().is_none());

    let original = inner.read_object(&key, ObjectRead::Whole).await.unwrap();
    let mut damaged = original.to_vec();
    damaged[0] ^= 1;
    replace_damaged(&units, &key, damaged).await;
    let storage = Arc::new(BufferPool::new(observed, 8 << 20, rtdb_effects::system::monotonic()));
    assert!(read_point_directory(&storage, &key, Some(record), &memory).await.is_err(), "a prefix without its magic is refused");
}

#[tokio::test]
async fn point_sets_reuse_their_projected_pages_with_and_without_a_pool_cache() {
    point_page_reads(&[1], 0, [1, 2]).await;
    point_page_reads(&[1], 2 << 20, [1, 1]).await;
    point_page_reads(&[0, 2], 0, [2, 4]).await;
    point_page_reads(&[0, 2], 2 << 20, [2, 2]).await;
}

async fn point_page_reads(indices: &[usize], decoded_bytes: usize, expected: [usize; 2]) {
    let units = MemoryUnits::new();
    let (state, table, events, inner, _) = persisted_pages_on(&units, false, true).await;
    let snapshot = state.value().snapshot();
    let data = fixture_data_key(&state, &table);
    let metadata = snapshot.trie_catalog().trie(&table, &fixture_l0(state.value().live())).unwrap().metadata_key();
    let probe = Probe::new();
    let observed = Arc::new(units.reader(|blob| probe.decorate(blob)));
    let budget = rtdb_unit_store::cache_budget::CacheBudget::with_decoded_cache_limit(
        MemoryBudget::new(8 << 20), decoded_bytes, rtdb_effects::system::monotonic(),
    );
    let storage = Arc::new(BufferPool::with_budget(observed, budget));
    let (scan, execution, _) = descriptor_scan(snapshot.clone(), table, storage.clone());
    let verifier = PointGatherer { scan: &scan, execution: &execution, pushdowns: None,
        partition: &snapshot, storage: &storage, observation: execution.scan_observation() };
    let window = TemporalBounds {
        valid_time: Interval::at(Timestamp(150)).unwrap(),
        system_time: Interval::at(snapshot.tx_basis().unwrap().system_time).unwrap(),
    };
    let keys = indices.iter().map(|&index| events[index].iid).collect();
    let read = PointRead { gatherer: &verifier, database: execution.context.catalog.database("xtdb").unwrap() };
    let mut previous = None;
    for reads in expected {
        let PointOutcome::Batch(batch) = read.read(window, &keys).await.unwrap()
            else { panic!("Expected an admitted point batch"); };
        assert_eq!(batch.len, indices.len());
        for (row, &index) in indices.iter().enumerate() {
            assert_eq!(batch.columns[0].value(row).unwrap(), Value::I64(index as i64 + 1));
        }
        assert_eq!(page_reads(&inner, &probe, &data).await.len(), reads);
        let fetched = page_reads(&inner, &probe, &metadata).await.len();
        assert!(fetched > 0);
        if let Some(first) = previous {
            assert_eq!(fetched == first, decoded_bytes > 0, "the directory and membership block share the page's cache policy");
        }
        previous = Some(fetched);
    }
}

#[tokio::test]
async fn scan_read_ahead_coalesces_adjacent_tasks_and_delivers_verified_pages() {
    let units = MemoryUnits::new();
    let (state, table, _, inner, _) = persisted_pages_on(&units, false, true).await;
    let key = fixture_data_key(&state, &table);
    let base = absorbed_fixture_snapshot(&state);
    let mut overlay = TransactionBuffer::new(base,
        TransactionKey { tx_id: TxId(1), system_time: Timestamp(200) }, MemoryBudget::new(1 << 20)).unwrap();
    overlay.declare_table(table.clone(), ["v".to_owned()]).unwrap();
    let snapshot = overlay.snapshot().unwrap();
    assert!(snapshot.iter_segments(&table).any(|segment| segment.row_count() == 0));
    let bytes = inner.read_object(&key, ObjectRead::Whole).await.unwrap();
    let tail = bytes.len() - 10;
    let footer = rtdb_ipc::arrow_tail::footer_in(&bytes).unwrap().start;
    let decoder = PageDecoder::from_footer(&bytes[footer..tail], footer as u64, None).unwrap();
    let first = decoder.page_range(0).unwrap();
    let second = decoder.page_range(1).unwrap();
    let last = decoder.page_range(2).unwrap();

    for (stop_after_first, corrupt) in [(true, false), (false, false), (false, true)] {
        if corrupt {
            let mut damaged = bytes.to_vec();
            damaged[last.start as usize] ^= 1;
            replace_damaged(&units, &key, damaged).await;
        }
        let probe = Probe::new();
        let directory = tempfile::tempdir().unwrap();
        let cache = rtdb_read_tiers::DiskCache::open(directory.path(), 8 << 20, MemoryBudget::new(64 << 20), rtdb_effects::system::monotonic()).unwrap();
        let scoped = units.reader(|blob| probe.decorate(blob)).with_disk_cache(Arc::clone(&cache), ObjectKey::new("db").unwrap());
        let storage = Arc::new(BufferPool::new(Arc::new(scoped), 8 << 20, rtdb_effects::system::monotonic()));
        let (scan, execution, _) = descriptor_scan(snapshot.clone(), table.clone(), Arc::clone(&storage));
        let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
        let page = cursor.next_batch().await.unwrap().unwrap();
        assert_eq!(page.len, 1);
        assert_eq!(page.columns[0].value(0).unwrap(), Value::I64(1));
        assert_eq!(page_reads(&inner, &probe, &key).await, sealed_reads(&inner, &key, [first.clone()]).await);
        if !stop_after_first {
            let page = cursor.next_batch().await.unwrap().unwrap();
            assert_eq!(page.len, 1);
            assert_eq!(page.columns[0].value(0).unwrap(), Value::I64(2));
            if corrupt {
                assert!(cursor.next_batch().await.err().unwrap().to_string().contains("published digest"));
            } else {
                let page = cursor.next_batch().await.unwrap().unwrap();
                assert_eq!(page.len, 1);
                assert_eq!(page.columns[0].value(0).unwrap(), Value::I64(3));
                assert!(cursor.next_batch().await.unwrap().is_none());
            }
            assert_eq!(page_reads(&inner, &probe, &key).await, sealed_reads(&inner, &key, [first.clone(), second.start..last.end]).await);
        }
        drop(cursor);
        if !stop_after_first && !corrupt {
            let reads = page_reads(&inner, &probe, &key).await;
            let decodes = PageReader::page_decodes(&storage);
            let (scan, execution, _) = descriptor_scan(snapshot.clone(), table.clone(), Arc::clone(&storage));
            let mut warm = ScanCursor::open(scan, execution, None).await.unwrap();
            for value in 1..=3 {
                let page = warm.next_batch().await.unwrap().unwrap();
                assert_eq!(page.columns[0].value(0).unwrap(), Value::I64(value));
            }
            assert!(warm.next_batch().await.unwrap().is_none());
            assert_eq!(page_reads(&inner, &probe, &key).await, reads);
            assert_eq!(PageReader::page_decodes(&storage), decodes);
        }
        cache.close_and_wait().await;
    }
}

#[tokio::test]
async fn a_point_read_resolves_a_trie_without_table_history_from_its_selected_page() {
    let (state, table, events, store, _) = persisted_page_fixture().await;
    let snapshot = absorbed_fixture_snapshot(&state);
    assert!(snapshot.trie_catalog().iter_tries(&table).all(|trie| trie.intrinsic_artefact(rtdb_catalog::derived::entity_history::DESCRIPTOR).is_none()));
    let (mut scan, mut execution, memory) = descriptor_scan(snapshot, table, Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic())));
    let analysis = crate::analysis::AnalysisNode::scan_for_test("xtdb", "public.docs", false, &memory);
    execution.analysis = Some(Arc::clone(&analysis));
    let at = |micros| TemporalFilter::At(Box::new(Expr::Literal(Value::instant(micros, rtdb_storage_encoding::logical::TimeUnit::Microsecond, "UTC"))));
    (scan.valid_time, scan.system_time) = (at(150), at(150));
    scan.access.restrict([events[1].iid].into());
    let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
    let page = cursor.next_batch().await.unwrap().unwrap();
    let [rtdb_columnar::Column::Arrow { array, .. }] = page.columns.as_slice() else { panic!("Expected a projected Arrow column"); };
    assert_eq!(array.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap().values().as_ref(), &[2]);
    assert!(cursor.next_batch().await.unwrap().is_none());
    let counts = analysis.scan_counts();
    assert_eq!((counts.files_used, counts.pages_used, counts.rows_read), (0, 1, 1), "the point path reads one page and opens no scan");
}

#[tokio::test]
async fn buffered_primary_points_surface_a_page_fault_only_when_the_visitor_reaches_it() {
    use rtdb_format::{batch::build_event_batch_with_recency, metadata::MetadataBuilder};

    let units = MemoryUnits::new();
    let (state, table, events) = live_table();
    let store = Arc::clone(units.writer());
    let value = state.value();
    let entry = value.table_catalog().entry(&table).unwrap();
    let trie = fixture_l0(value.live());
    let put_fields = value.live().tables()[&table].column_types().clone();
    let mut first = events[..2].to_vec();
    for event in &mut first { event.recency = Some(Timestamp(100)); }
    let mut second = events[0].clone();
    second.system_from = Timestamp(75);
    second.recency = Some(Timestamp::MAX);
    let pages = [
        build_event_batch_with_recency(&first, Some(put_fields.clone()), None, true).unwrap(),
        build_event_batch_with_recency(&[second], Some(put_fields), None, true).unwrap(),
    ];
    let mut metadata = MetadataBuilder::new(true, false, rtdb_keys::memory::stats_seed());
    let first_leaf = metadata.write_leaf(&pages[0]).unwrap();
    let second_leaf = metadata.write_leaf(&pages[1]).unwrap();
    metadata.write_recency_branch(vec![(Timestamp(100), first_leaf), (Timestamp::MAX, second_leaf)]).unwrap();
    let (metadata, statistics) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
    let data = write_file(pages[0].schema().as_ref(), &pages, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let mut stored = published_fixture_trie(&trie, data.len(), 16);
    stored.metadata = Some(statistics);
    let key = stored.data_key();
    let metadata_key = stored.metadata_key();
    rtdb_unit_store::memory::put(&store, &metadata_key, &ARROW_FILE, metadata.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap().into()).await.unwrap();
    rtdb_unit_store::memory::put(&store, &key, &ARROW_FILE, data.into()).await.unwrap();
    state.replace_live_tries(table.clone(), [stored]).unwrap();

    let storage = Arc::new(BufferPool::new(store.clone(), 8 << 20, rtdb_effects::system::monotonic()));
    let snapshot = state.value().snapshot();
    let (scan, execution, memory) = descriptor_scan(snapshot.clone(), table, storage.clone());
    let verifier = PointGatherer { scan: &scan, execution: &execution, pushdowns: None, partition: &snapshot,
        storage: &storage, observation: execution.scan_observation() };
    let point = Interval::at(Timestamp(150)).unwrap();
    let system_point = Interval::at(snapshot.tx_basis().unwrap().system_time).unwrap();
    let request = crate::point_read::ScanRequest { scan: &scan, snapshot: &snapshot, storage: &storage,
        bounds: TemporalBounds { valid_time: point, system_time: system_point }, memory: &memory,
        cancellation: &execution.context.cancellation,
        basis: &verifier, read: execution.context.catalog.database("xtdb").unwrap() };
    let mut reader = PageReader::new(&storage, key.clone());
    let bad = reader.open(&memory).await.unwrap().layout.decoder.page_range(1).unwrap().start as usize;
    assert!(reader.opened().is_some());
    drop(reader);
    let mut bytes = store.read_object(&key, ObjectRead::Whole).await.unwrap().to_vec();
    bytes[bad..bad + 8].fill(0);
    replace_damaged(&units, &key, bytes).await;

    let keys = [events[0].iid].into();
    let scope = Some(IidScope::Set(&keys));
    {
        for (continue_after_first, read_ahead) in [(false, true), (true, true), (true, false)] {
            let mut visited = Vec::new();
            let result = primary_point_events(&request, &entry.slug, catalogued(&request, &trie), scope, usize::MAX, read_ahead, None, None,
                |event, _| { visited.push(event.header.iid); Ok(continue_after_first) }).await;
            assert_eq!(visited, [events[0].iid], "point visitation returned {result:?}");
            if continue_after_first { assert!(result.is_err()); } else { assert_eq!(result.unwrap(), None); }
        }
    }
}

#[tokio::test]
async fn buffered_primary_points_drain_pending_page_reservations_on_exhaustion() {
    let memory = &MemoryBudget::new(1024);
    let both_reads = &tokio::sync::Barrier::new(2);
    let finished = &std::sync::atomic::AtomicBool::new(false);
    let read = |page| -> BoxFuture<'_, Result<Arc<MemoryReservation>>> {
        Box::pin(async move {
            if page == 0 {
                both_reads.wait().await;
                return memory.reserve(2048);
            }
            let lease = memory.reserve(1024)?;
            both_reads.wait().await;
            tokio::task::yield_now().await;
            finished.store(true, std::sync::atomic::Ordering::Relaxed);
            Ok(lease)
        })
    };
    let result = tokio::time::timeout(std::time::Duration::from_secs(5),
        visit_buffered_pages([0, 1].into_iter(), read, |_, _| panic!("The first page failed")),
    ).await.unwrap();
    assert!(result.unwrap_err().is_memory_exhausted());
    assert!(finished.load(std::sync::atomic::Ordering::Relaxed));
    assert_eq!(memory.used_bytes(), 0);
}

#[tokio::test]
async fn primary_point_reads_keep_the_origins_locations_and_exact_keys_of_colliding_rows() {
    let (state, table, events) = live_table();
    let value = state.value();
    let entry = value.table_catalog().entry(&table).unwrap();
    let trie = fixture_l0(value.live());
    let origins = [0, 1, 2].map(|row| rtdb_storage_encoding::time::EventOrigin::at([1; 16], row, trie.through()));
    let mut first = events[0].clone();
    first.entity_key = Some(vec![1].into());
    first.origin = Some(origins[0]);
    let mut second = first.clone();
    second.entity_key = Some(vec![2].into());
    second.origin = Some(origins[1]);
    second.system_from = Timestamp(75);
    let mut other = first.clone();
    other.iid = Iid([0x20; 16]);
    other.entity_key = Some(vec![3].into());
    other.origin = Some(origins[2]);
    let puts = value.live().tables()[&table].column_types().clone();
    let page = build_event_batch(&[first, second, other], Some(puts), None).unwrap();
    let data = write_file(page.schema().as_ref(), std::slice::from_ref(&page), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let mut builder = MetadataBuilder::new(false, false, rtdb_keys::memory::stats_seed());
    builder.write_leaf(&page).unwrap();
    let (metadata, summary) = builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
    let mut addition = published_fixture_trie(&trie, data.len(), 16);
    addition.metadata = Some(summary);
    let store = rtdb_unit_store::memory::writer();
    let key = addition.data_key();
    rtdb_unit_store::memory::put(&store, &key, &ARROW_FILE, data.into()).await.unwrap();
    let metadata_key = addition.metadata_key();
    rtdb_unit_store::memory::put(&store, &metadata_key, &ARROW_FILE, metadata.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap().into()).await.unwrap();
    state.replace_live_tries(table.clone(), [addition]).unwrap();
    let storage = Arc::new(BufferPool::new(store, 16 << 20, rtdb_effects::system::monotonic()));
    // `TransactionBuffer::append_to` and `StagedWrite::new` refuse entity keys, so no live row stands beside these.
    let snapshot = absorbed_fixture_snapshot(&state);
    let (scan, execution, memory) = descriptor_scan(snapshot.clone(), table, storage.clone());
    let verifier = PointGatherer { scan: &scan, execution: &execution, pushdowns: None, partition: &snapshot,
        storage: &storage, observation: execution.scan_observation() };
    let point = Interval::at(Timestamp(150)).unwrap();
    let system_point = Interval::at(snapshot.tx_basis().unwrap().system_time).unwrap();
    let request = crate::point_read::ScanRequest { scan: &scan, snapshot: &snapshot, storage: &storage,
        bounds: TemporalBounds { valid_time: point, system_time: system_point }, memory: &memory,
        cancellation: &execution.context.cancellation,
        basis: &verifier, read: execution.context.catalog.database("xtdb").unwrap() };
    let keys = [events[0].iid].into();
    let scope = Some(IidScope::Set(&keys));
    {
        assert_eq!(primary_point_events(&request, &entry.slug, catalogued(&request, &trie), scope, 2, false, None, None, |_, _| {
            panic!("The entire page must fit before it visits any rows")
        }).await.unwrap(), None);
        let mut recorded = Vec::new();
        assert_eq!(primary_point_events(&request, &entry.slug, catalogued(&request, &trie), scope, usize::MAX, false, None, None, |event, key| {
            let crate::point_read::PointRowLocation::Persisted { trie: actual, page, row } = event.location else {
                panic!("Expected a persisted point location");
            };
            assert_eq!(actual, trie);
            recorded.push((page, row, event.origin, key.unwrap().to_vec()));
            Ok(true)
        }).await.unwrap(), Some(3));
        assert_eq!(recorded, [(0, 0, Some(origins[0]), vec![1]), (0, 1, Some(origins[1]), vec![2])]);
        let rows = crate::point_read::entity_history::table_point_rows(&request, &keys).await.unwrap().unwrap();
        assert_eq!(rows.iter().map(|row| row.version.system_from).collect::<Vec<_>>(), [Timestamp(100)], "the newest version stands");
    }
}

/// A file with a run index, whose leaves `metadata` holds in the order of `pages`.
async fn indexed_file(
    store: &Arc<UnitStore>, key: &TrieKey, first_object: u64, pages: &[arrow_array::RecordBatch], metadata: MetadataBuilder,
) -> CatalogTrie {
    let (metadata, statistics) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
    let data = write_file(pages[0].schema().as_ref(), pages, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let directory = PageDirectory::capture(&mut Cursor::new(data.as_slice()), &MemoryBudget::new(1 << 24)).unwrap();
    let (meta, run_index) = metadata.write_run_index(&directory, Vec::new(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let mut file = published_fixture_trie(key, data.len(), first_object);
    file.metadata = Some(statistics);
    file.metadata_file_size = Some(meta.len() as u64);
    file.run_index = Some(run_index);
    let meta = rtdb_unit_store::memory::put(store, &file.metadata_key(), &rtdb_storage_encoding::page_layout::FIXED, meta.into()).await.unwrap();
    let data = rtdb_unit_store::memory::put(store, &file.data_key(), &ARROW_FILE, data.into()).await.unwrap();
    file.metadata_file.expected = Some(rtdb_blob::ExpectedObject { sha256: meta.sha256, length: Some(meta.length) });
    file.data.expected = Some(rtdb_blob::ExpectedObject { sha256: data.sha256, length: Some(data.length) });
    file
}

#[tokio::test]
async fn a_point_read_of_128_rows_opens_one_page_of_the_row_with_ten_thousand_versions_and_answers_as_the_scan() {
    use rtdb_format::batch::build_event_batch_with_recency;
    use rtdb_storage_encoding::coord::Version;

    let units = MemoryUnits::new();
    let (state, table, events) = live_table();
    let fields = state.value().live().tables()[&table].column_types().clone();
    let version = |iid: Iid, at: i64, value: i64| StoredEvent {
        iid, system_from: Timestamp(at), valid_time: Interval::from_micros(at, i64::MAX).unwrap(),
        operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::I64(value))])),
        ..events[0].clone()
    };
    let hot = Iid([0x80; 16]);
    let mut metadata = MetadataBuilder::new(true, false, rtdb_keys::memory::stats_seed());
    let (mut pages, mut leaves) = (Vec::new(), Vec::new());
    for page in 0..10_i64 {
        let rows: Vec<_> = (0..1000).rev().map(|n| page * 1000 + n).map(|n| StoredEvent {
            recency: Some(if n == 9_999 { Timestamp::MAX } else { Timestamp(n - 9_999) }), ..version(hot, n - 10_000, n)
        }).collect();
        let batch = build_event_batch_with_recency(&rows, Some(fields.clone()), None, true).unwrap();
        leaves.push((rows[0].recency.unwrap(), metadata.write_leaf(&batch).unwrap()));
        pages.push(batch);
    }
    metadata.write_recency_branch(leaves).unwrap();
    let store = Arc::clone(units.writer());
    let hot_file = indexed_file(&store, &TrieKey::l0(Version(5)).unwrap(), 16, &pages, metadata).await;
    let mut keys = std::collections::BTreeSet::from([hot]);
    let cold: Vec<_> = (0..127_u8).map(|n| version(Iid([n; 16]), -20_000, -1 - i64::from(n))).collect();
    keys.extend(cold.iter().map(|event| event.iid));
    let mut metadata = MetadataBuilder::new(false, false, rtdb_keys::memory::stats_seed());
    let batch = build_event_batch(&cold, Some(fields), None).unwrap();
    metadata.write_leaf(&batch).unwrap();
    let cold_file = indexed_file(&store, &TrieKey::l0(Version(4)).unwrap(), 32, &[batch], metadata).await;
    let data = [hot_file.data_key(), cold_file.data_key()];
    state.replace_live_tries(table.clone(), [hot_file, cold_file]).unwrap();
    let snapshot = absorbed_fixture_snapshot(&state);

    let probe = Probe::new();
    let storage = Arc::new(BufferPool::new(Arc::new(units.reader(|blob| probe.decorate(blob))), 8 << 20, rtdb_effects::system::monotonic()));
    let (scan, execution, memory) = descriptor_scan(snapshot.clone(), table.clone(), storage.clone());
    let gatherer = PointGatherer { scan: &scan, execution: &execution, pushdowns: None, partition: &snapshot,
        storage: &storage, observation: execution.scan_observation() };
    let now = Interval::at(Timestamp(100)).unwrap();
    let small = MemoryBudget::new(64 << 10);
    let read = |memory| crate::point_read::ScanRequest { scan: &scan, snapshot: &snapshot, storage: &storage,
        bounds: TemporalBounds { valid_time: now, system_time: now }, memory,
        cancellation: &execution.context.cancellation,
        basis: &gatherer, read: execution.context.catalog.database("xtdb").unwrap() };
    let rows = crate::point_read::entity_history::table_point_rows(&read(&memory), &keys).await.unwrap().unwrap();
    assert_eq!(rows.len(), 128);
    assert_eq!(rows.iter().find(|row| row.version.iid == hot).unwrap().version.system_from, Timestamp(-1));
    for key in &data { assert_eq!(page_reads(&store, &probe, key).await.len(), 1, "one page of {key:?}"); }

    assert!(crate::point_read::entity_history::table_point_rows(&read(&small), &keys).await.unwrap().is_none(), "the scan answers where memory runs out");

    let visibility = rtdb_query_scan::RowVisibility::for_scan(&snapshot, &scan, read(&memory).bounds, execution.context.visibility());
    let values = |batch: &rtdb_columnar::ColumnBatch| (0..batch.len).map(|row| batch.columns[0].value(row).unwrap()).collect::<Vec<_>>();
    let mut points = values(&gatherer.gather_point_rows(&scan, &rows, &visibility, None).await.unwrap());
    let (mut whole, execution, _) = descriptor_scan(snapshot.clone(), table, storage.clone());
    let at = Expr::Literal(Value::instant(100, rtdb_storage_encoding::logical::TimeUnit::Microsecond, "UTC"));
    (whole.valid_time, whole.system_time) = (TemporalFilter::At(Box::new(at.clone())), TemporalFilter::At(Box::new(at)));
    let mut cursor = ScanCursor::open(whole, execution, None).await.unwrap();
    let mut scanned = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() { scanned.extend(values(&batch)); }
    let integer = |value: &Value| match value { Value::I64(value) => *value, other => panic!("Expected an integer, got {other:?}") };
    points.sort_by_key(integer);
    scanned.sort_by_key(integer);
    assert_eq!(points, scanned);
}

#[tokio::test]
async fn a_fork_point_read_clips_entity_history_after_the_inclusive_valid_cut() {
    use rtdb_catalog::{derived::entity_history::DESCRIPTOR, proto::publication::DerivedFile};
    use rtdb_format::{batch::EventBatch, entity_history::{HistoryWriter, owner}, trie::proto::ArtefactRecord};

    let (state, table, events) = live_table();
    let value = state.value();
    let trie = fixture_l0(value.live());
    let entry = value.table_catalog().entry(&table).unwrap();
    let fields = value.live().tables()[&table].column_types().clone();
    let page = build_event_batch(&events[..1], Some(fields), None).unwrap();
    let mut history = HistoryWriter::new(Vec::new(), owner(&entry.slug, &trie), &MemoryBudget::new(1 << 24)).unwrap();
    history.append(0, &EventBatch::new(page).unwrap()).unwrap();
    let (bytes, root) = history.finish().unwrap();
    let mut file = fixture_descriptor(&trie, 1, 16);
    file.artefacts.push(DerivedFile {
        object: fixture_descriptor(&trie, bytes.len(), 18).data,
        metadata: Some(ArtefactRecord {
            kind: Some(DESCRIPTOR.id.to_string()),
            format_generation: Some(DESCRIPTOR.format.get()),
            stats: Some(root.encode()),
            file_size: Some(bytes.len() as i64),
            scope: Some(rtdb_format::trie::proto::ArtefactScope::Trie as i32),
            ..Default::default()
        }),
        planned: None,
    });
    let addition = CatalogTrie::published(&file).unwrap().with_fork_cap(Some(rtdb_catalog::ForkCap {
        at: 2, position: 1, system_time: Timestamp(100), valid_time: Some(Timestamp(125)),
    }));
    let store = rtdb_unit_store::memory::writer();
    let (_, object) = addition.intrinsic_artefact(DESCRIPTOR).unwrap();
    rtdb_unit_store::memory::put(&store, &object.key, &rtdb_storage_encoding::page_layout::FIXED, bytes.into()).await.unwrap();
    state.replace_live_tries(table.clone(), [addition]).unwrap();
    let snapshot = absorbed_fixture_snapshot(&state);
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let (scan, execution, memory) = descriptor_scan(snapshot.clone(), table, storage.clone());
    let verifier = PointGatherer { scan: &scan, execution: &execution, pushdowns: None, partition: &snapshot,
        storage: &storage, observation: execution.scan_observation() };
    let keys = [events[0].iid].into();
    for (instant, expected) in [(124, 1), (125, 1), (126, 0)] {
        let request = crate::point_read::ScanRequest { scan: &scan, snapshot: &snapshot, storage: &storage,
            bounds: TemporalBounds {
                valid_time: Interval::at(Timestamp(instant)).unwrap(),
                system_time: Interval::at(snapshot.tx_basis().unwrap().system_time).unwrap(),
            },
            memory: &memory, cancellation: &execution.context.cancellation,
            basis: &verifier, read: execution.context.catalog.database("xtdb").unwrap() };
        let rows = crate::point_read::entity_history::table_point_rows(&request, &keys).await.unwrap().unwrap();
        assert_eq!(rows.len(), expected, "valid time {instant}");
    }
}

#[tokio::test]
async fn a_point_read_of_a_fork_ancestors_file_skips_its_assertions_above_the_cap_and_reaches_the_older_version() {
    let (state, table, events) = live_table();
    let value = state.value();
    let entry = value.table_catalog().entry(&table).unwrap();
    let trie = fixture_l0(value.live());
    let older = events[0].clone();
    let newer = StoredEvent { system_from: Timestamp(175), ..older.clone() };
    let erase = StoredEvent { system_from: Timestamp(180), operation: StoredOperation::Erase, ..older.clone() };
    let puts = value.live().tables()[&table].column_types().clone();
    let page = build_event_batch(&[erase, newer, older], Some(puts), None).unwrap();
    let data = write_file(page.schema().as_ref(), std::slice::from_ref(&page), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let mut builder = MetadataBuilder::new(false, false, rtdb_keys::memory::stats_seed());
    builder.write_leaf(&page).unwrap();
    let (metadata, summary) = builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
    let mut addition = published_fixture_trie(&trie, data.len(), 16);
    addition.metadata = Some(summary);
    let store = rtdb_unit_store::memory::writer();
    rtdb_unit_store::memory::put(&store, &addition.data_key(), &ARROW_FILE, data.into()).await.unwrap();
    rtdb_unit_store::memory::put(&store, &addition.metadata_key(), &ARROW_FILE, metadata.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap().into()).await.unwrap();
    state.replace_live_tries(table.clone(), [addition]).unwrap();
    let storage = Arc::new(BufferPool::new(store, 16 << 20, rtdb_effects::system::monotonic()));
    let snapshot = state.snapshot();
    let (scan, execution, memory) = descriptor_scan(snapshot.clone(), table, storage.clone());
    let verifier = PointGatherer { scan: &scan, execution: &execution, pushdowns: None, partition: &snapshot,
        storage: &storage, observation: execution.scan_observation() };
    let point = Interval::at(Timestamp(190)).unwrap();
    let request = crate::point_read::ScanRequest { scan: &scan, snapshot: &snapshot, storage: &storage,
        bounds: TemporalBounds { valid_time: point, system_time: point }, memory: &memory,
        cancellation: &execution.context.cancellation,
        basis: &verifier, read: execution.context.catalog.database("xtdb").unwrap() };
    let keys = [events[0].iid].into();
    let capped = catalogued(&request, &trie).clone().with_fork_cap(Some(rtdb_catalog::ForkCap { at: 2, position: 1, system_time: Timestamp(150), valid_time: None }));
    let mut visited = Vec::new();
    primary_point_events(&request, &entry.slug, &capped, Some(IidScope::Set(&keys)), usize::MAX, false, None, None, |event, _| {
        visited.push((event.header.system_from, event.header.op));
        Ok(true)
    }).await.unwrap();
    assert_eq!(visited, [(Timestamp(180), EventOp::Erase), (Timestamp(100), EventOp::Put)],
        "the put at 175 is the parent's after the cut; its erase at 180 still reaches the fork");

    let cut = Timestamp(125);
    let bitemporal = capped.with_fork_cap(Some(rtdb_catalog::ForkCap {
        at: 2, position: 1, system_time: Timestamp(150), valid_time: Some(cut),
    }));
    let mut intervals = Vec::new();
    primary_point_events(&request, &entry.slug, &bitemporal, Some(IidScope::Set(&keys)), usize::MAX, false, None, None, |event, _| {
        intervals.push((event.header.op, event.header.valid_time));
        Ok(true)
    }).await.unwrap();
    assert_eq!(intervals, [
        (EventOp::Erase, Interval::ALL),
        (EventOp::Put, Interval::between(Timestamp::MIN, cut).unwrap()),
    ]);
}

#[tokio::test]
async fn point_and_gap_reads_surface_a_missing_data_file_instead_of_declining() {
    let units = MemoryUnits::new();
    let (state, table, events, store, _) = persisted_pages_on(&units, false, false).await;
    let value = state.value();
    let trie = fixture_l0(value.live());
    let fixture = value.snapshot();
    let stored = fixture.trie_catalog().trie(&table, &trie).unwrap();
    units.retire(&stored.data_key()).await.unwrap();
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let snapshot = value.snapshot();
    let (scan, execution, memory) = descriptor_scan(snapshot.clone(), table, storage.clone());
    let candidates = rtdb_plan::CandidateIids::from_set([events[0].iid].into(), &memory).unwrap();
    let cut = snapshot.tx_basis().unwrap().system_time;
    let bounds = TemporalBounds { valid_time: Interval::ALL, system_time: Interval::at(cut).unwrap() };
    let read = bind_partition(snapshot.clone(), storage.clone(), scan.clone(), execution.clone(), bounds).unwrap();
    let mut part = PartitionScan::projected(read, execution.scan_observation(), Some(candidates), None);
    assert!(part.next_batch().await.is_err());
    drop(part);
    let verifier = PointGatherer { scan: &scan, execution: &execution, pushdowns: None, partition: &snapshot,
        storage: &storage, observation: execution.scan_observation() };
    let point = Interval::at(Timestamp(150)).unwrap();
    let system_point = Interval::at(snapshot.tx_basis().unwrap().system_time).unwrap();
    let request = crate::point_read::ScanRequest { scan: &scan, snapshot: &snapshot, storage: &storage,
        bounds: TemporalBounds { valid_time: point, system_time: system_point }, memory: &memory,
        cancellation: &execution.context.cancellation,
        basis: &verifier, read: execution.context.catalog.database("xtdb").unwrap() };
    let keys = [events[0].iid].into();
    assert!(crate::point_read::entity_history::table_point_rows(&request, &keys).await.is_err(), "a missing data file must not read as an inapplicable fast path");
}

#[tokio::test]
async fn a_gap_read_charges_the_page_and_counts_filtered_primary_rows() {
    let (state, table, events, store, _) = persisted_page_fixture().await;
    let value = state.value();
    let entry = value.table_catalog().entry(&table).unwrap();
    let trie = fixture_l0(value.live());
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let snapshot = value.snapshot();
    let (scan, execution, memory) = descriptor_scan(snapshot.clone(), table, storage.clone());
    let verifier = PointGatherer { scan: &scan, execution: &execution, pushdowns: None, partition: &snapshot,
        storage: &storage, observation: execution.scan_observation() };
    let request = crate::point_read::ScanRequest { scan: &scan, snapshot: &snapshot, storage: &storage,
        bounds: TemporalBounds { valid_time: Interval::ALL, system_time: Interval::ALL }, memory: &memory,
        cancellation: &execution.context.cancellation,
        basis: &verifier, read: execution.context.catalog.database("xtdb").unwrap() };
    let before = memory.used_bytes();
    let mut visited = Vec::new();
    assert_eq!(primary_point_events(&request, &entry.slug, catalogued(&request, &trie), None, 2, false, None, None, |event, _| {
        assert!(memory.used_bytes() > before);
        if event.header.iid == events[0].iid { visited.push(event.header.iid); }
        Ok(true)
    }).await.unwrap(), None);
    assert_eq!(visited, [events[0].iid]);
    assert_eq!(memory.used_bytes(), before);
}

#[tokio::test]
async fn gap_nomination_without_entity_history_declines_a_wide_first_page_by_the_count_in_its_leaf() {
    let (state, table, events) = live_table_with_values([Value::Utf8("wide".into())]);
    let value = state.value();
    let entry = value.table_catalog().entry(&table).unwrap();
    let trie = fixture_l0(value.live());
    let put_fields = value.live().tables()[&table].column_types().clone();
    let mut event = events[0].clone();
    event.operation = StoredOperation::Put(StructFields::from([
        ("_id".into(), Value::I64(1)), ("v".into(), Value::Utf8("wide".repeat(16_384))),
    ]));
    let rows: Vec<_> = (0..33).rev().map(|row| StoredEvent { system_from: Timestamp(100 + row), ..event.clone() }).collect();
    let page = build_event_batch(&rows, Some(put_fields), None).unwrap();
    let mut metadata = MetadataBuilder::new(false, false, rtdb_keys::memory::stats_seed());
    metadata.write_leaf(&page).unwrap();
    let (metadata, statistics) = metadata.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
    let bytes = write_file(page.schema().as_ref(), &[page], &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    let units = MemoryUnits::new();
    let inner = Arc::clone(units.writer());
    let mut addition = published_fixture_trie(&trie, bytes.len(), 16);
    addition.metadata = Some(statistics);
    let data = addition.data_key();
    rtdb_unit_store::memory::put(&inner, &data, &ARROW_FILE, bytes.into()).await.unwrap();
    rtdb_unit_store::memory::put(&inner, &addition.metadata_key(), &ARROW_FILE, metadata.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap().into()).await.unwrap();
    state.replace_live_tries(table.clone(), [addition]).unwrap();

    let probe = Probe::new();
    let storage = Arc::new(BufferPool::new(Arc::new(units.reader(|blob| probe.decorate(blob))), 1 << 20, rtdb_effects::system::monotonic()));
    let snapshot = state.value().snapshot();
    let live_trie = snapshot.trie_catalog().trie(&table, &trie).unwrap();
    let (scan, execution, memory) = descriptor_scan(snapshot.clone(), table, storage.clone());
    let verifier = PointGatherer { scan: &scan, execution: &execution, pushdowns: None, partition: &snapshot,
        storage: &storage, observation: execution.scan_observation() };
    let request = crate::point_read::ScanRequest { scan: &scan, snapshot: &snapshot, storage: &storage,
        bounds: TemporalBounds { valid_time: Interval::ALL, system_time: Interval::ALL }, memory: &memory,
        cancellation: &execution.context.cancellation,
        basis: &verifier, read: execution.context.catalog.database("xtdb").unwrap() };

    let inspected = primary_point_events(&request, &entry.slug, live_trie, None, 32, false, None, None, |_, _| {
        panic!("An over-limit page must never reach the visitor");
    }).await.unwrap();
    assert_eq!(inspected, None);
    assert!(page_reads(&inner, &probe, &data).await.is_empty());
}

#[tokio::test]
async fn extension_aliases_keep_cold_columns_across_an_offset_and_a_computed_suffix() {
    use rtdb_plan::{BinaryOp, NamedExpr, Relation};

    let (state, table, _, store, _) = persisted_page_fixture().await;
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let (scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    let source = scan.columns[0].clone();
    let named = |id, expr: Expr| NamedExpr {
        field: Field { id: ColumnId(id), name: format!("extra_{id}"), data_type: expr.data_type(), ..source.clone() },
        expr,
    };
    let scan = Arc::new(Relation::scan(scan).unwrap());
    let copies = Arc::new(scan.extend(vec![named(1, source.expression()), named(2, source.expression())]).unwrap());
    let one = || Expr::Literal(Value::I64(1));
    let limited = Arc::new(copies.limit(Some(one()), Some(one())).unwrap());
    let plus = Expr::binary(BinaryOp::Add, source.expression(), one());
    let relation = Arc::new(limited.extend(vec![named(3, plus)]).unwrap());
    let runtime = crate::operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
    let mut cursor = crate::open_columns::build_columns(runtime, execution).await.unwrap().unwrap();
    let page = cursor.next_batch().await.unwrap().unwrap();
    assert_eq!(page.len, 1);
    assert_eq!(page.columns.iter().map(|column| column.value(0).unwrap()).collect::<Vec<_>>(), [2, 2, 2, 3].map(Value::I64));
    for alias in &page.columns[1..3] {
        match (&page.columns[0], alias) {
            (Column::Arrow { array: a, .. }, Column::Arrow { array: b, .. }) => {
                let values = |array: &arrow_array::ArrayRef| array.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap().values().as_ptr();
                assert_eq!(values(a), values(b));
            }
            (Column::Selected(a), Column::Selected(b)) => assert!(Arc::ptr_eq(&a.sources, &b.sources)),
            _ => panic!(),
        }
    }
    assert!(cursor.next_batch().await.unwrap().is_none());
}

#[tokio::test]
async fn stacked_filters_and_limit_keep_cold_scan_vectors() {
    use rtdb_plan::{BinaryOp, NamedExpr, Relation};

    let (state, table, _, store, _) = persisted_page_fixture().await;
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let (scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    let mut output = scan.columns[0].clone();
    let expression = output.expression();
    output.id = ColumnId(10);
    output.name = "payload".into();
    let relation = Arc::new(Relation::scan(scan).unwrap());
    let relation = Arc::new(relation.project(vec![NamedExpr { field: output.clone(), expr: expression }]).unwrap());
    let integer = |n| Expr::Literal(Value::I64(n));
    let relation = Arc::new(relation.filter(Expr::binary(BinaryOp::Gt, output.expression(), integer(0))).unwrap());
    let relation = Arc::new(relation.filter(Expr::binary(BinaryOp::Lt, output.expression(), integer(4))).unwrap());
    let relation = Arc::new(relation.limit(Some(integer(1)), Some(integer(1))).unwrap());
    let runtime = crate::operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
    let mut cursor = crate::open_columns::build_columns(runtime, execution).await.unwrap().expect("Expected a batch cursor");
    let page = cursor.next_batch().await.unwrap().unwrap();
    let [rtdb_columnar::Column::Arrow { array, .. }] = page.columns.as_slice() else {
        panic!("Expected the cold scan payload to stay in Arrow");
    };
    let values = array.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
    assert_eq!(values.values().as_ref(), &[2]);
    assert!(cursor.next_batch().await.unwrap().is_none());
}

#[tokio::test]
async fn computed_sort_key_keeps_payload_columns_through_arrow_spill() {
    use rtdb_plan::{BinaryOp, Relation, SortExpr};

    let (state, table, _, store, _) = persisted_page_fixture().await;
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let (scan, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    let context = Arc::get_mut(&mut execution.context).unwrap();
    context.options.sort_memory_bytes = 1;
    context.options.batch_rows = 1;
    let value = scan.columns[0].expression();
    let sort_key = |expr| SortExpr { expr, descending: false, nulls_first: false };
    let key = sort_key(Expr::binary(BinaryOp::Subtract, Expr::Literal(Value::I64(0)), value.clone()));
    let first = sort_key(Expr::binary(BinaryOp::Subtract, value.clone(), value.clone()));
    let relation = Arc::new(Relation::scan(scan).unwrap());
    for order in [vec![key.clone()], vec![first, key, sort_key(value)]] {
        let relation = Arc::new(Arc::clone(&relation).sort(order).unwrap());
        let runtime = crate::operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
        let mut cursor = crate::open_columns::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected a batch sort");
        let mut values = Vec::new();
        while let Some(page) = cursor.next_batch().await.unwrap() {
            let [rtdb_columnar::Column::Arrow { array, .. }] = page.columns.as_slice() else {
                panic!("Expected only the selected Arrow payload");
            };
            let array = array.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
            values.extend(array.values().iter().copied());
        }
        assert_eq!(values, [3, 2, 1]);
    }
    assert!(execution.context.spill_peak_bytes() > 0);
}

#[tokio::test]
async fn columnar_sort_limit_opens_aggregate_input_before_evaluating_fetch() {
    use rtdb_plan::{AggregateExpr, AggregateFunction, Relation, RelationNode, Schema, SortExpr};

    let (state, table, _, store, _) = persisted_page_fixture().await;
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    scan.valid_time = TemporalFilter::At(Box::new(Expr::Literal(Value::Utf8("invalid instant".into()))));
    execution.parameters = Arc::new(BoundParameters::infer(vec![Value::Utf8("invalid fetch".into())], &memory).unwrap());
    let field = Field { id: ColumnId(10), name: "n".into(), qualifier: None, qualified_only: false, unnamed: false,
        data_type: LogicalType::Scalar(ScalarType::I64) };
    let key = field.expression();
    let schema = Schema::new(vec![field.clone()]).unwrap();
    let input = Arc::new(Relation::scan(scan).unwrap());
    let input = Arc::new(Relation::new(schema.clone(), RelationNode::Aggregate {
        input, groups: vec![], aggregates: vec![AggregateExpr {
            field, function: AggregateFunction::CountStar, argument: None, distinct: false, filter: None, order_by: vec![],
        }],
    }).unwrap());
    let aggregate = crate::operators::EmittedRelation::derive(Arc::clone(&input), execution.parameters.types(), &memory).unwrap();
    let opening = semantic_pages(aggregate, execution.clone()).await.err().unwrap();
    assert_ne!(opening.code.name, "rtdb.query/expected-number");
    let invalid = Expr::Parameter { index: 0, data_type: LogicalType::Scalar(ScalarType::I64) };
    for (offset, fetch) in [(None, Some(invalid.clone())), (Some(invalid), None)] {
        let relation = Arc::new(Relation::new(schema.clone(), RelationNode::SortLimit {
            input: Arc::clone(&input), order_by: vec![SortExpr { expr: key.clone(), descending: false, nulls_first: false }],
            offset, fetch,
        }).unwrap());
        let runtime = crate::operators::EmittedRelation::derive(relation, execution.parameters.types(), &memory).unwrap();
        let failure = crate::open_columns::build_columns(runtime, execution.clone()).await.err().unwrap();
        assert_eq!(failure.code, opening.code);
    }
}

#[tokio::test]
async fn columnar_zero_fetch_with_offset_still_evaluates_the_order_key() {
    use rtdb_plan::{BinaryOp, Relation, RelationNode, SortExpr};

    let (state, table, _, store, _) = persisted_page_fixture().await;
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let (scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    let column = scan.columns[0].expression();
    let zero = Expr::binary(BinaryOp::Subtract, column.clone(), column);
    let key = Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(1)), zero);
    let input = Arc::new(Relation::scan(scan).unwrap());
    let root = Arc::new(Relation::new(input.schema().clone(), RelationNode::SortLimit {
        input, order_by: vec![SortExpr { expr: key, descending: false, nulls_first: false }],
        offset: Some(Expr::Literal(Value::I64(1))), fetch: Some(Expr::Literal(Value::I64(0))),
    }).unwrap());
    let runtime = crate::operators::EmittedRelation::derive(root, &[], &memory).unwrap();
    let mut row = semantic_pages(Arc::clone(&runtime), execution.clone()).await.unwrap();
    let mut columnar = crate::open_columns::build_columns(runtime, execution).await.unwrap().unwrap();
    let error = row.next_page().await.err().unwrap();
    assert_eq!(error.code.name, "rtdb.lang/division-by-zero");
    assert_eq!(columnar.next_batch().await.err().unwrap().code, error.code);
}

#[tokio::test]
async fn multi_column_distinct_and_set_operations_select_arrow_rows() {
    use rtdb_plan::{BinaryOp, NamedExpr, Relation, RelationNode, SetOperator};

    let (state, table, _, store, _) = persisted_page_fixture().await;
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let (scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    let first = scan.columns[0].clone();
    let mut second = first.clone();
    second.id = ColumnId(10);
    second.name = "again".into();
    let project = Arc::new(Arc::new(Relation::scan(scan).unwrap()).project(vec![
        NamedExpr { field: first.clone(), expr: first.expression() },
        NamedExpr { field: second, expr: first.expression() },
    ]).unwrap());
    let set = |left: Arc<Relation>, right, operator, all| {
        Arc::new(Relation::new(left.schema().clone(), RelationNode::Set { left, right, operator, all }).unwrap())
    };
    let repeated = set(Arc::clone(&project), Arc::clone(&project), SetOperator::Union, true);
    let right = Arc::new(Arc::clone(&project).filter(Expr::binary(BinaryOp::Eq, first.expression(), Expr::Literal(Value::I64(2)))).unwrap());
    let distinct = Arc::new(Relation::new(repeated.schema().clone(), RelationNode::Distinct { input: Arc::clone(&repeated) }).unwrap());
    for (relation, expected) in [
        (distinct, vec![1, 2, 3]),
        (set(Arc::clone(&repeated), Arc::clone(&right), SetOperator::Union, false), vec![1, 2, 3]),
        (set(Arc::clone(&repeated), Arc::clone(&right), SetOperator::Intersect, true), vec![2]),
        (set(Arc::clone(&repeated), Arc::clone(&right), SetOperator::Except, true), vec![1, 3, 1, 2, 3]),
        (set(Arc::clone(&repeated), Arc::clone(&right), SetOperator::Except, false), vec![1, 3]),
    ] {
        let runtime = crate::operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
        let mut cursor = crate::open_columns::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected a set batch cursor");
        let mut actual = Vec::new();
        while let Some(page) = cursor.next_batch().await.unwrap() {
            let [rtdb_columnar::Column::Arrow { array: first, .. }, rtdb_columnar::Column::Arrow { array: second, .. }] = page.columns.as_slice() else {
                panic!("Expected the set output to retain Arrow columns");
            };
            let first = first.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
            let second = second.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
            assert_eq!(first.values(), second.values());
            actual.extend(first.values().iter().copied());
        }
        assert_eq!(actual, expected);
    }
}

#[tokio::test]
async fn inner_equi_join_of_cold_pages_keeps_multiple_key_columns_in_arrow() {
    use rtdb_plan::{BinaryOp, JoinKind, Relation};

    let (state, table, _, store, _) = persisted_page_fixture().await;
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let (mut left, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    let id = Field { id: ColumnId(1), name: "_id".into(), qualifier: None, qualified_only: false, unnamed: false,
        data_type: LogicalType::Scalar(ScalarType::I64) };
    left.columns.push(id);
    let mut right = left.clone();
    for field in &mut right.columns { field.id.0 += 10; }
    let key = |index: usize| Expr::binary(BinaryOp::Eq, left.columns[index].expression(), right.columns[index].expression());
    let condition = Expr::binary(BinaryOp::And, key(0), key(1));
    let relation = Arc::new(Relation::join(Arc::new(Relation::scan(left).unwrap()), Arc::new(Relation::scan(right).unwrap()),
        JoinKind::Inner, Some(condition)).unwrap());
    let runtime = crate::operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
    let mut cursor = crate::open_columns::build_columns(runtime, execution).await.unwrap().expect("Expected Arrow equijoin execution");
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        for row in 0..batch.len {
            rows.push(batch.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>());
        }
    }
    assert_eq!(rows, (1..=3).map(|value| vec![Value::I64(value); 4]).collect::<Vec<_>>());
}

#[tokio::test]
async fn equijoin_spill_replays_arrow_partitions_in_the_original_order() {
    use rtdb_plan::{BinaryOp, JoinKind, Relation};

    let (state, table, _, store, _) = persisted_page_fixture().await;
    for spill_limit in [8192, 1] {
        let storage = Arc::new(BufferPool::new(store.clone(), 1 << 20, rtdb_effects::system::monotonic()));
        let (left, mut execution, memory) = descriptor_scan(state.value().snapshot(), table.clone(), storage);
        let context = Arc::get_mut(&mut execution.context).unwrap();
        context.options.join_build_rows = 1;
        context.spill = Arc::new(crate::operators::spill::SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), spill_limit).unwrap());
        let mut right = left.clone();
        right.columns[0].id = ColumnId(10);
        let condition = Expr::binary(BinaryOp::Eq, left.columns[0].expression(), right.columns[0].expression());
        let relation = Arc::new(Relation::join(
            Arc::new(Relation::scan(left).unwrap()), Arc::new(Relation::scan(right).unwrap()),
            JoinKind::Inner, Some(condition),
        ).unwrap());
        let runtime = crate::operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
        if spill_limit == 1 {
            let mut cursor = crate::open_columns::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected Arrow join");
            assert_eq!(cursor.next_batch().await.err().unwrap().code.name, "rtdb.query/spill-limit");
            crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
            continue;
        }
        let mut baseline = semantic_pages(Arc::clone(&runtime), execution.clone()).await.unwrap();
        let mut expected = Vec::new();
        while let Some(page) = baseline.next_page().await.unwrap() {
            expected.extend(page.rows().iter().map(|row| row.values.clone()));
        }
        drop(baseline);
        crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
        let mut cursor = crate::open_columns::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected columnar join");
        let mut actual = Vec::new();
        while let Some(batch) = cursor.next_batch().await.unwrap() {
            actual.extend((0..batch.len).map(|row| batch.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>()));
        }
        assert_eq!(actual, expected);
        assert_eq!(actual.len(), 3);
        for value in 1..=3 {
            assert!(actual.contains(&vec![Value::I64(value); 2]));
        }
        assert!(execution.context.spill_peak_bytes() > 0);
        crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
    }
}

#[tokio::test]
async fn vector_payloads_keep_their_arrow_children_through_join_and_sort_spills() {
    use arrow_array::{Float32Array, Float64Array};
    use rtdb_plan::{BinaryOp, JoinKind, Relation, RelationNode, SortExpr};
    use rtdb_storage_encoding::logical::ListKind;

    let nan32 = f32::from_bits(0x7fc0_2357);
    let nan64 = f64::from_bits(0x7ff8_0000_0000_4321);
    let (state, table, _) = live_table_with_values([
        Value::FixedSizeList(vec![Value::F32(nan32), Value::F32(-0.0), Value::Null].into()),
        Value::Null,
        Value::list(vec![Value::F32(-0.0), Value::F64(nan64), Value::Null]),
    ]);
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    let options = &mut Arc::get_mut(&mut execution.context).unwrap().options;
    options.join_build_rows = 0;
    options.sort_memory_bytes = 1;
    let id = Field { id: ColumnId(1), name: "_id".into(), qualifier: None, qualified_only: false, unnamed: false,
        data_type: LogicalType::Scalar(ScalarType::I64) };
    scan.columns.push(id.clone());
    let right_id = Field { id: ColumnId(2), ..id.clone() };
    let right = Arc::new(Relation::new(Schema::new(vec![right_id.clone()]).unwrap(), RelationNode::Values {
        rows: (1..=3).rev().map(|value| vec![Expr::Literal(Value::I64(value))]).collect(),
    }).unwrap());
    let condition = Expr::binary(BinaryOp::Eq, id.expression(), right_id.expression());
    let join = Arc::new(Relation::join(Arc::new(Relation::scan(scan).unwrap()), right, JoinKind::Inner, Some(condition)).unwrap());
    let plan = Arc::new(join.sort(vec![SortExpr { expr: id.expression(), descending: false, nulls_first: false }]).unwrap());
    let runtime = crate::operators::EmittedRelation::derive(plan, &[], &memory).unwrap();
    let baseline = memory.used_bytes();
    let mut output = crate::open_columns::build_columns(runtime.clone(), execution.clone()).await.unwrap().unwrap();
    let mut seen = 0;
    while let Some(batch) = output.next_batch().await.unwrap() {
        for row in 0..batch.len {
            seen += 1;
            assert_eq!(batch.columns[1].value(row).unwrap(), Value::I64(seen));
            let cell = batch.columns[0].expression_cell(row).expect("Expected a vector or a null at an Arrow position");
            if seen == 2 {
                assert!(cell.is_null().unwrap());
                continue;
            }
            assert_eq!(cell.sequence_kind(), Some(if seen == 1 { ListKind::FixedSizeList(3) } else { ListKind::List }));
            let [first, second, last] = cell.sequence().unwrap().map(|cell| cell.physical().unwrap())
                .collect::<Vec<_>>().try_into().unwrap_or_else(|_| panic!("Expected three vector components"));
            let first_bits = first.array.as_any().downcast_ref::<Float32Array>().unwrap().value(first.row).to_bits();
            if seen == 1 {
                assert_eq!(first_bits, nan32.to_bits());
                let second = second.array.as_any().downcast_ref::<Float32Array>().unwrap().value(second.row);
                assert_eq!(second.to_bits(), (-0.0f32).to_bits());
            } else {
                assert_eq!(first_bits, (-0.0f32).to_bits());
                let second = second.array.as_any().downcast_ref::<Float64Array>().unwrap().value(second.row);
                assert_eq!(second.to_bits(), nan64.to_bits());
            }
            assert!(last.is_null().unwrap());
        }
    }
    assert_eq!(seen, 3);
    assert!(execution.context.spill_peak_bytes() > 0);
    crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
    drop(output);
    assert_eq!(memory.used_bytes(), baseline);
}

#[tokio::test]
async fn spilled_full_and_right_joins_keep_unmatched_arrow_positions() {
    use rtdb_plan::{BinaryOp, JoinKind, Relation};
    let (state, table, _, store, _) = persisted_page_fixture().await;
    for kind in [JoinKind::Full, JoinKind::Right] {
        let storage = Arc::new(BufferPool::new(store.clone(), 1 << 20, rtdb_effects::system::monotonic()));
        let (left, mut execution, memory) = descriptor_scan(state.value().snapshot(), table.clone(), storage);
        let context = Arc::get_mut(&mut execution.context).unwrap();
        context.options.join_build_rows = 1;
        let mut right = left.clone();
        right.columns[0].id = ColumnId(10);
        let key = Expr::binary(BinaryOp::Add, left.columns[0].expression(), Expr::Literal(Value::I64(1)));
        let condition = Expr::binary(BinaryOp::Eq, key, right.columns[0].expression());
        let relation = Arc::new(Relation::join(
            Arc::new(Relation::scan(left).unwrap()), Arc::new(Relation::scan(right).unwrap()), kind, Some(condition),
        ).unwrap());
        let runtime = crate::operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
        let mut baseline = semantic_pages(Arc::clone(&runtime), execution.clone()).await.unwrap();
        let mut expected = Vec::new();
        while let Some(page) = baseline.next_page().await.unwrap() { expected.extend(page.rows().iter().map(|row| row.values.clone())); }
        drop(baseline);
        let mut columns = crate::open_columns::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected Arrow spill");
        let mut actual = Vec::new();
        while let Some(batch) = columns.next_batch().await.unwrap() {
            assert!(execution.context.spill_bytes() > 0);
            actual.extend((0..batch.len).map(|row| batch.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>()));
        }
        assert_eq!(actual, expected);
        assert_eq!(actual.len(), if kind == JoinKind::Full { 4 } else { 3 });
        for row in [[Value::I64(1), Value::I64(2)], [Value::I64(2), Value::I64(3)], [Value::Null, Value::I64(1)]] {
            assert!(actual.contains(&row.to_vec()));
        }
        if kind == JoinKind::Full {
            assert!(actual.contains(&vec![Value::I64(3), Value::Null]));
        }
        crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
    }
}

#[tokio::test]
async fn computed_projection_keeps_cold_scan_payloads_and_list_children_in_arrow() {
    use rtdb_plan::{NamedExpr, Relation};

    let (state, table, _, store, _) = persisted_page_fixture().await;
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let (scan, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    Arc::get_mut(&mut execution.context).unwrap().options.batch_rows = 1;
    let value = scan.columns[0].clone();
    let pair = Expr::List(vec![value.expression(), value.expression()]);
    let remainder = Expr::call(rtdb_plan::ScalarId::Mod, vec![value.expression(), Expr::Literal(Value::I64(2))]).unwrap();
    assert!(rtdb_eval::is_compute_expr(&remainder));
    let named = |id, name: &str, expr: Expr| NamedExpr {
        field: Field { id: ColumnId(id), name: name.into(), data_type: expr.data_type(), ..value.clone() },
        expr,
    };
    let scan = Arc::new(Relation::scan(scan).unwrap());
    let relation = Arc::new(scan.project(vec![
        named(1, "source", value.expression()), named(2, "pair", pair), named(3, "remainder", remainder),
    ]).unwrap());
    let prepared = crate::PreparedQuery::new(Arc::clone(&relation)).unwrap();
    let mut output = prepared.execute_columns(Arc::clone(&execution.context), vec![]).await.unwrap();
    let runtime = crate::operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
    let mut baseline = semantic_pages(Arc::clone(&runtime), execution.clone()).await.unwrap();
    let mut cursor = crate::open_columns::build_columns(runtime, execution).await.unwrap().expect("Expected columnar projection");
    let mut observed = 0;
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        assert!(matches!(batch.columns[0], rtdb_columnar::Column::Arrow { .. }));
        let rtdb_columnar::Column::Arrow { array, .. } = &batch.columns[1] else { panic!("Expected an Arrow list"); };
        assert!(array.as_any().is::<arrow_array::ListArray>());
        let rtdb_columnar::Column::Arrow { array, .. } = &batch.columns[2] else { panic!("Expected an Arrow remainder"); };
        assert!(array.as_any().is::<arrow_array::Int64Array>());
        let page = baseline.next_page().await.unwrap().unwrap();
        assert_eq!(page.rows().len(), batch.len);
        for (row, expected) in page.rows().iter().enumerate() {
            let actual = batch.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>();
            assert_eq!(actual, expected.values);
            observed += 1;
        }
    }
    assert_eq!(observed, 3);
    assert!(baseline.next_page().await.unwrap().is_none());
    for _ in 0..observed {
        assert_eq!(output.next_batch().await.unwrap().unwrap().as_record_batch().num_rows(), 1);
    }
    assert!(output.next_batch().await.unwrap().is_none());
}

#[tokio::test]
async fn semi_and_anti_joins_pick_probe_vectors_once_per_row() {
    use rtdb_plan::{BinaryOp, JoinKind, Relation};

    let (state, table, _) = live_table_with_values(vec![
        Value::I64(1), Value::I64(1), Value::Null,
    ]);
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (left, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    let mut right = left.clone();
    right.columns[0].id = ColumnId(10);
    let left_value = left.columns[0].expression();
    let right_value = right.columns[0].expression();
    right.predicates.push(Expr::binary(BinaryOp::Eq, right_value.clone(), Expr::Literal(Value::I64(1))));
    let condition = Expr::binary(BinaryOp::Eq, left_value, right_value);
    let left = Arc::new(Relation::scan(left).unwrap());
    let right = Arc::new(Relation::scan(right).unwrap());
    for kind in [JoinKind::Semi, JoinKind::Anti] {
        let relation = Arc::new(Relation::join(Arc::clone(&left), Arc::clone(&right), kind, Some(condition.clone())).unwrap());
        let runtime = crate::operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
        let mut expected = semantic_pages(Arc::clone(&runtime), execution.clone()).await.unwrap();
        let mut cursor = crate::open_columns::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected columnar join");
        let mut actual = Vec::new();
        let mut baseline = Vec::new();
        while let Some(batch) = cursor.next_batch().await.unwrap() {
            assert!(matches!(batch.columns.as_slice(), [rtdb_columnar::Column::Arrow { .. } | rtdb_columnar::Column::Selected(_)]));
            actual.extend((0..batch.len).map(|row| batch.columns[0].value(row).unwrap()));
        }
        while let Some(page) = expected.next_page().await.unwrap() {
            baseline.extend(page.rows().iter().map(|row| row.values[0].clone()));
        }
        assert_eq!(actual, baseline);
        let values = match kind { JoinKind::Semi => vec![Value::I64(1); 2], _ => vec![Value::Null] };
        assert_eq!(actual, values);
    }
}

#[tokio::test]
async fn computed_join_with_a_residual_expression_keeps_arrow_payloads() {
    use rtdb_plan::{BinaryOp, JoinKind, Relation};

    let (state, table, _) = live_table_with_values([Value::I64(1), Value::I64(2), Value::I64(3), Value::Null]);
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (left, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    let mut right = left.clone();
    right.columns[0].id = ColumnId(10);
    let left_value = left.columns[0].expression();
    let right_value = right.columns[0].expression();
    let key = Expr::binary(BinaryOp::Add, left_value.clone(), Expr::Literal(Value::I64(1)));
    let equality = Expr::binary(BinaryOp::Eq, key, right_value.clone());
    let residual = Expr::binary(BinaryOp::Lt,
        Expr::binary(BinaryOp::Add, left_value, Expr::Literal(Value::I64(0))), right_value);
    let relation = Arc::new(Relation::join(
        Arc::new(Relation::scan(left).unwrap()), Arc::new(Relation::scan(right).unwrap()),
        JoinKind::Inner, Some(Expr::binary(BinaryOp::And, equality, residual)),
    ).unwrap());
    let runtime = crate::operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
    let mut rows = semantic_pages(Arc::clone(&runtime), execution.clone()).await.unwrap();
    let mut columns = crate::open_columns::build_columns(runtime, execution).await.unwrap().expect("Expected Arrow join");
    let mut expected = Vec::new();
    let mut actual = Vec::new();
    while let Some(page) = rows.next_page().await.unwrap() {
        expected.extend(page.rows().iter().map(|row| row.values.clone()));
    }
    while let Some(page) = columns.next_batch().await.unwrap() {
        assert_eq!(page.columns.len(), 2);
        actual.extend((0..page.len).map(|row| page.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>()));
    }
    assert_eq!(actual, expected);
    assert_eq!(actual.len(), 2);
    for value in 1..=2 {
        assert!(actual.contains(&vec![Value::I64(value), Value::I64(value + 1)]));
    }
}

#[tokio::test]
async fn ordered_list_and_percentile_aggregates_select_arrow_positions() {
    use rtdb_plan::{AggregateExpr, AggregateFunction, BinaryOp, NamedExpr, PercentileFraction, PercentileKind, Relation, RelationNode, Schema, SetOperator, SortExpr};
    let (state, table, _) = live_table_with_values([Value::I64(1), Value::I64(3), Value::I64(2)]);
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    let expression = scan.columns[0].expression();
    let value_field = scan.columns[0].clone();
    let mut order = value_field.clone();
    order.id = ColumnId(8);
    order.name = "order_key".into();
    order.data_type = LogicalType::Scalar(ScalarType::I64).maybe();
    let scan = Arc::new(Relation::scan(scan).unwrap());
    let schema = scan.schema().clone();
    let tail = Arc::new(Relation::new(schema.clone(), RelationNode::Values {
        rows: vec![vec![Expr::Literal(Value::I64(2))], vec![Expr::Literal(Value::Null)]],
    }).unwrap());
    let joined = Arc::new(Relation::new(schema, RelationNode::Set { left: scan, right: tail, operator: SetOperator::Union, all: true }).unwrap());
    let input = Arc::new(joined.project(vec![
        NamedExpr { field: value_field.clone(), expr: expression.clone() },
        NamedExpr { field: order.clone(), expr: Expr::binary(BinaryOp::Subtract, Expr::Literal(Value::I64(0)), expression.clone()) },
    ]).unwrap());
    let mut field = value_field;
    field.id = ColumnId(9);
    field.name = "collected".into();
    field.data_type = LogicalType::list(expression.data_type()).maybe();
    let mut discrete = field.clone();
    discrete.id = ColumnId(10);
    discrete.name = "discrete".into();
    discrete.data_type = expression.data_type().maybe();
    let mut continuous = discrete.clone();
    continuous.id = ColumnId(11);
    continuous.name = "continuous".into();
    continuous.data_type = LogicalType::Scalar(ScalarType::F64).maybe();
    let percentile = |field: rtdb_plan::Field, kind| AggregateExpr { field, function: AggregateFunction::Percentile {
        kind, fraction: PercentileFraction::Literal(0.75), descending: false,
    }, argument: Some(expression.clone()), distinct: false, filter: None, order_by: vec![] };
    let relation = Arc::new(Relation::new(Schema::new(vec![field.clone(), discrete.clone(), continuous.clone()]).unwrap(), RelationNode::Aggregate {
        input, groups: vec![],
        aggregates: vec![AggregateExpr {
            field, function: AggregateFunction::ArrayAgg, argument: Some(expression.clone()),
            distinct: true, filter: Some(Expr::binary(BinaryOp::Gt, expression.clone(), Expr::Literal(Value::I64(1)))),
            order_by: vec![SortExpr { expr: order.expression(), descending: false, nulls_first: false }],
        }, percentile(discrete, PercentileKind::Discrete), percentile(continuous, PercentileKind::Continuous)],
    }).unwrap());
    let runtime = crate::operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
    let mut rows = semantic_pages(Arc::clone(&runtime), execution.clone()).await.unwrap();
    let mut columns = crate::open_columns::build_columns(runtime, execution).await.unwrap().expect("Expected Arrow aggregate");
    let page = columns.next_batch().await.unwrap().unwrap();
    let actual = page.columns.iter().map(|column| column.value(0).unwrap()).collect::<Vec<_>>();
    assert_eq!(actual, [Value::list(vec![Value::I64(3), Value::I64(2)]), Value::I64(2), Value::F64(2.25)]);
    assert_eq!(actual, rows.next_page().await.unwrap().unwrap().rows()[0].values);
    assert!(columns.next_batch().await.unwrap().is_none());
}

#[tokio::test]
async fn limit_zero_leaves_the_arrow_membership_build_unopened() {
    use rtdb_plan::{BinaryOp, Relation, RelationNode, Schema, TemporalFilter};
    let (state, table, _) = live_table_with_values([Value::I64(1)]);
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (probe, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    let mut build = probe.clone();
    build.columns[0].id = ColumnId(10);
    build.valid_time = TemporalFilter::At(Box::new(Expr::Literal(Value::Bool(true))));
    let comparison = Expr::binary(BinaryOp::Eq, probe.columns[0].expression(), build.columns[0].expression());
    let input = Arc::new(Relation::scan(probe).unwrap());
    let dependent = Arc::new(Relation::scan(build).unwrap());
    let output = rtdb_plan::Field { id: ColumnId(11), name: "member".into(), qualifier: None,
        qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::Bool).maybe() };
    let schema = input.schema().concat(&Schema::new(vec![output.clone()]).unwrap()).unwrap();
    let mark = Arc::new(Relation::new(schema, RelationNode::Mark { input, dependent, arguments: vec![],
        condition: None, comparison, output }).unwrap());
    let relation = Arc::new(mark.limit(None, Some(Expr::Literal(Value::I64(0)))).unwrap());
    let runtime = crate::operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
    let mut rows = semantic_pages(Arc::clone(&runtime), execution.clone()).await.unwrap();
    let mut columns = crate::open_columns::build_columns(runtime, execution).await.unwrap().expect("Expected Arrow membership");
    assert!(rows.next_page().await.unwrap().is_none());
    assert!(columns.next_batch().await.unwrap().is_none());
}

#[tokio::test]
async fn uuid_groups_keep_their_first_arrow_key_positions() {
    use rtdb_plan::{AggregateExpr, AggregateFunction, NamedExpr, Relation, RelationNode, Schema};
    let one = Value::Uuid([1; 16]);
    let two = Value::Uuid([2; 16]);
    let (state, table, _) = live_table_with_values([two.clone(), one.clone(), two.clone()]);
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    let key = scan.columns[0].clone();
    let count = rtdb_plan::Field { id: ColumnId(8), name: "count".into(), qualifier: None,
        qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::I64) };
    let relation = Arc::new(Relation::new(Schema::new(vec![key.clone(), count.clone()]).unwrap(), RelationNode::Aggregate {
        input: Arc::new(Relation::scan(scan).unwrap()), groups: vec![NamedExpr { field: key.clone(), expr: key.expression() }],
        aggregates: vec![AggregateExpr { field: count, function: AggregateFunction::CountStar, argument: None, distinct: false, filter: None, order_by: vec![] }],
    }).unwrap());
    let runtime = crate::operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
    let mut pages = semantic_pages(Arc::clone(&runtime), execution.clone()).await.unwrap();
    let mut columns = crate::open_columns::build_columns(runtime, execution).await.unwrap().expect("Expected Arrow grouping");
    let batch = columns.next_batch().await.unwrap().unwrap();
    let actual = (0..batch.len).map(|row| batch.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>()).collect::<Vec<_>>();
    assert_eq!(actual, [vec![two, Value::I64(2)], vec![one, Value::I64(1)]]);
    assert_eq!(actual, pages.next_page().await.unwrap().unwrap().rows().iter().map(|row| row.values.clone()).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_projected_arrow_join_fills_flight_transport_batches() {
    use rtdb_plan::{BinaryOp, JoinKind, NamedExpr, Relation};

    let (state, table, _) = live_table_with_values([Value::I64(1), Value::I64(1), Value::I64(1)]);
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (left, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    Arc::get_mut(&mut execution.context).unwrap().options.batch_rows = 2;
    let mut right = left.clone();
    right.columns[0].id = ColumnId(10);
    let field = left.columns[0].clone();
    let equality = Expr::binary(BinaryOp::Eq, field.expression(), right.columns[0].expression());
    let join = Arc::new(Relation::join(Arc::new(Relation::scan(left).unwrap()), Arc::new(Relation::scan(right).unwrap()),
        JoinKind::Inner, Some(equality)).unwrap());
    let relation = Arc::new(join.project(vec![NamedExpr { expr: field.expression(), field }]).unwrap());
    let runtime = crate::operators::EmittedRelation::derive(Arc::clone(&relation), &[], &memory).unwrap();
    assert!(crate::open_columns::build_columns(runtime, execution.clone()).await.unwrap().is_some());
    let prepared = crate::PreparedQuery::new(relation).unwrap();
    let mut cursor = prepared.execute_columns(execution.context, vec![]).await.unwrap();
    let mut batches = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() { batches.push(batch.as_record_batch().num_rows()); }
    assert_eq!(batches, [2, 2, 2, 2, 1]);
}

#[tokio::test]
async fn columnar_literal_unions_fill_the_transport_batch_before_publishing_rows() {
    use rtdb_plan::{NamedExpr, Relation, RelationNode, Schema, SetOperator};

    let (state, table, _) = live_table_with_values([Value::I64(1)]);
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (scan, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    Arc::get_mut(&mut execution.context).unwrap().options.batch_rows = 2;
    let field = scan.columns[0].clone();
    let schema = Schema::new(vec![field.clone()]).unwrap();
    let values = |value| Arc::new(Relation::new(schema.clone(), RelationNode::Values {
        rows: vec![vec![Expr::Literal(Value::I64(value))]],
    }).unwrap());
    let union = |right| Arc::new(Relation::new(schema.clone(), RelationNode::Set {
        left: values(7), right, operator: SetOperator::Union, all: true,
    }).unwrap());
    let success = crate::PreparedQuery::new(union(values(8))).unwrap();
    let mut batches = success.execute_columns(Arc::clone(&execution.context), vec![]).await.unwrap();
    let batch = batches.next_batch().await.unwrap().unwrap();
    let values_out = batch.as_record_batch().column(0).as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
    assert_eq!(values_out.values().as_ref(), &[7, 8]);
    assert!(batches.next_batch().await.unwrap().is_none());

    let projection = Arc::new(values(0).project(vec![NamedExpr {
        field: field.clone(), expr: Expr::call(rtdb_plan::ScalarId::Mod, vec![Expr::Literal(Value::I64(5)), field.expression()]).unwrap(),
    }]).unwrap());
    let relation = union(projection);
    let runtime = crate::operators::EmittedRelation::derive(Arc::clone(&relation), &[], &memory).unwrap();
    assert!(crate::open_columns::build_columns(runtime, execution.clone()).await.unwrap().is_some());
    let prepared = crate::PreparedQuery::new(relation).unwrap();
    let mut rows = prepared.execute(Arc::clone(&execution.context), vec![]).await.unwrap();
    let mut batches = prepared.execute_columns(execution.context, vec![]).await.unwrap();
    let expected = rows.next_batch().await.err().expect("The second row fails before the first batch is published");
    let actual = batches.next_batch().await.err().expect("The second row fails before the first batch is published");
    assert_eq!(actual.code, expected.code);
    assert_eq!(batches.next_batch().await.err().unwrap().code, expected.code, "a failed cursor never reads as a finished one");
}

#[tokio::test]
async fn computed_scan_and_literal_rows_feed_a_struct_mutation_projection_as_vectors() {
    use rtdb_plan::{NamedExpr, Relation, RelationNode, Schema};

    let (state, table, _, store, _) = persisted_page_fixture().await;
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let (scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    let source = scan.columns[0].clone();
    let named = |id, name: &str, expr: Expr| NamedExpr {
        field: Field { id: ColumnId(id), name: name.into(), data_type: expr.data_type(), ..source.clone() },
        expr,
    };
    let remainder = Expr::call(rtdb_plan::ScalarId::Mod, vec![source.expression(), Expr::Literal(Value::I64(2))]).unwrap();
    let literal = Relation::new(Schema::new(vec![source.clone()]).unwrap(), RelationNode::Values {
        rows: (1..=3).map(|value| vec![Expr::Literal(Value::I64(value))]).collect(),
    }).unwrap();
    for input in [Relation::scan(scan).unwrap(), literal] {
        let projected = Arc::new(Arc::new(input).project(vec![
            named(1, "source", source.expression()), named(2, "remainder", remainder.clone()),
        ]).unwrap());
        let key = Expr::call(rtdb_plan::ScalarId::Mod, vec![projected.schema().fields()[0].expression(), Expr::Literal(Value::I64(3))]).unwrap();
        let document = Expr::RowCopy(projected.schema().fields().to_vec());
        let relation = Arc::new(projected.project(vec![named(3, "key", key), named(4, "doc", document)]).unwrap());
        let runtime = crate::operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
        let mut baseline = semantic_pages(Arc::clone(&runtime), execution.clone()).await.unwrap();
        let mut cursor = crate::open_columns::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected a columnar document projection");
        let mut seen = 0;
        while let Some(batch) = cursor.next_batch().await.unwrap() {
            assert!(matches!(batch.columns[0], rtdb_columnar::Column::Arrow { .. }));
            let rtdb_columnar::Column::Arrow { array, .. } = &batch.columns[1] else { panic!("Expected an Arrow document"); };
            let document = array.as_any().downcast_ref::<arrow_array::StructArray>().unwrap();
            assert_eq!(document.num_columns(), 2);
            assert!(document.columns().iter().all(|column| column.as_any().is::<arrow_array::Int64Array>()));
            let page = baseline.next_page().await.unwrap().unwrap();
            assert_eq!(page.rows().len(), batch.len);
            for (row, expected) in page.rows().iter().enumerate() {
                let actual = batch.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>();
                assert_eq!(actual, expected.values);
                seen += 1;
            }
        }
        assert_eq!(seen, 3);
        assert!(baseline.next_page().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn columnar_outer_joins_preserve_null_keys_unmatched_positions_and_empty_inputs() {
    use rtdb_plan::{BinaryOp, JoinKind, Relation};

    let (state, table, _) = live_table_with_values([Value::I64(1), Value::I64(2), Value::Null]);
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (mut left, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    left.columns.push(Field { id: ColumnId(1), name: "_id".into(), qualifier: None, qualified_only: false,
        unnamed: false, data_type: LogicalType::Scalar(ScalarType::I64) });
    let mut right = left.clone();
    for field in &mut right.columns { field.id.0 += 10; }
    let condition = Expr::binary(BinaryOp::Eq, left.columns[0].expression(), right.columns[0].expression());
    left.predicates.push(Expr::binary(BinaryOp::NotEq, left.columns[1].expression(), Expr::Literal(Value::I64(2))));
    right.predicates.push(Expr::binary(BinaryOp::NotEq, right.columns[1].expression(), Expr::Literal(Value::I64(1))));
    for (kind, empty_side) in [
        (JoinKind::Full, None), (JoinKind::Left, None), (JoinKind::Right, None), (JoinKind::Single, None),
        (JoinKind::Full, Some(0)), (JoinKind::Full, Some(1)),
    ] {
        let (mut left, mut right) = (left.clone(), right.clone());
        if let Some(side) = empty_side {
            let input = if side == 0 { &mut left } else { &mut right };
            input.predicates.push(Expr::Literal(Value::Bool(false)));
        }
        let plan = Arc::new(Relation::join(
            Arc::new(Relation::scan(left).unwrap()), Arc::new(Relation::scan(right).unwrap()), kind, Some(condition.clone()),
        ).unwrap());
        let runtime = crate::operators::EmittedRelation::derive(plan, &[], &memory).unwrap();
        let mut expected = semantic_pages(Arc::clone(&runtime), execution.clone()).await.unwrap();
        let mut cursor = crate::open_columns::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected columnar join");
        let mut actual = Vec::new();
        let mut baseline = Vec::new();
        while let Some(batch) = cursor.next_batch().await.unwrap() {
            actual.extend((0..batch.len).map(|row| batch.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>()));
        }
        while let Some(page) = expected.next_page().await.unwrap() {
            baseline.extend(page.rows().iter().map(|row| row.values.clone()));
        }
        assert_eq!(actual, baseline, "{kind:?} with empty side {empty_side:?}");
        assert!(!actual.is_empty());
    }
}

#[tokio::test]
async fn columnar_single_join_detects_duplicate_matches_before_emitting_a_page() {
    use rtdb_plan::{BinaryOp, JoinKind, Relation};

    let (state, table, _) = live_table_with_values([Value::I64(1), Value::I64(1)]);
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (left, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    let mut right = left.clone();
    right.columns[0].id = ColumnId(10);
    let condition = Expr::binary(BinaryOp::Eq, left.columns[0].expression(), right.columns[0].expression());
    let plan = Arc::new(Relation::join(
        Arc::new(Relation::scan(left).unwrap()), Arc::new(Relation::scan(right).unwrap()), JoinKind::Single, Some(condition),
    ).unwrap());
    let runtime = crate::operators::EmittedRelation::derive(plan, &[], &memory).unwrap();
    let mut cursor = crate::open_columns::build_columns(runtime, execution).await.unwrap().expect("Expected columnar join");
    assert_eq!(cursor.next_batch().await.err().unwrap().code, crate::operators::cardinality_violation().code);
    assert!(cursor.next_batch().await.unwrap().is_none());
}

#[tokio::test]
async fn outer_unnest_expands_list_positions_and_keeps_arrow_payloads() {
    use rtdb_plan::{Relation, RelationNode, Schema};

    let (state, table, _) = live_table_with_values(vec![
        Value::list(vec![Value::I64(10), Value::I64(20)]),
        Value::Null,
        Value::list(vec![Value::I64(30)]),
    ]);
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    let expr = scan.columns[0].expression();
    let mut element = scan.columns[0].clone();
    element.id = ColumnId(10);
    element.name = "element".into();
    element.data_type = LogicalType::Scalar(ScalarType::I64).maybe();
    let mut ordinal = element.clone();
    ordinal.id = ColumnId(11);
    ordinal.name = "ordinal".into();
    ordinal.data_type = LogicalType::Scalar(ScalarType::I32).maybe();
    let scan = Arc::new(Relation::scan(scan).unwrap());
    let schema = scan.schema().concat(&Schema::new(vec![element.clone(), ordinal.clone()]).unwrap()).unwrap();
    let relation = Arc::new(Relation::new(schema, RelationNode::Unnest {
        input: scan, expr, element, ordinality: Some(ordinal), outer: true,
    }).unwrap());
    let runtime = crate::operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
    let mut cursor = crate::open_columns::build_columns(runtime, execution).await.unwrap().expect("Expected a batch unnest");
    let mut elements = Vec::new();
    let mut ordinals = Vec::new();
    while let Some(page) = cursor.next_batch().await.unwrap() {
        assert!(matches!(page.columns[1], rtdb_columnar::Column::Selected(_)));
        assert!(matches!(page.columns[2], rtdb_columnar::Column::Arrow { .. }));
        for row in 0..page.len {
            elements.push(page.columns[1].value(row).unwrap());
            ordinals.push(page.columns[2].value(row).unwrap());
        }
    }
    assert_eq!(elements, [Value::I64(10), Value::I64(20), Value::Null, Value::I64(30)]);
    assert_eq!(ordinals, [Value::I32(1), Value::I32(2), Value::Null, Value::I32(1)]);
}

#[tokio::test]
async fn row_number_and_relation_ordinality_append_vectors_to_scan_batches() {
    use rtdb_plan::{OrdinalityScope, Relation, RelationNode, Schema, SortExpr, WindowExpr, WindowFunction};

    let (state, table, _, store, _) = persisted_page_fixture().await;
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let (scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    let key = scan.columns[0].expression();
    let mut field = scan.columns[0].clone();
    field.id = ColumnId(10);
    field.name = "row_no".into();
    field.data_type = LogicalType::Scalar(ScalarType::I64);
    let scan = Arc::new(Relation::scan(scan).unwrap());
    let ordinal = Arc::new(Arc::clone(&scan).with_ordinality(field.clone(), OrdinalityScope::Relation).unwrap());
    let schema = scan.schema().concat(&Schema::new(vec![field.clone()]).unwrap()).unwrap();
    let window = Arc::new(Relation::new(schema, RelationNode::Window {
        input: scan, partition_by: vec![], order_by: vec![SortExpr { expr: key, descending: true, nulls_first: false }],
        expressions: vec![WindowExpr { field, function: WindowFunction::RowNumber }],
    }).unwrap());
    for (relation, expected) in [(ordinal, [1, 2, 3]), (window, [3, 2, 1])] {
        let runtime = crate::operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
        let mut cursor = crate::open_columns::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected a batch cursor");
        let mut values = Vec::new();
        let mut ordinals = Vec::new();
        while let Some(page) = cursor.next_batch().await.unwrap() {
            let [rtdb_columnar::Column::Arrow { array: value, .. }, rtdb_columnar::Column::Arrow { array: ordinal, .. }] = page.columns.as_slice() else {
                panic!("Expected an Arrow payload and ordinality");
            };
            let get = |array: &dyn arrow_array::Array| array.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap().values().to_vec();
            values.extend(get(value.as_ref()));
            ordinals.extend(get(ordinal.as_ref()));
        }
        assert_eq!(values, expected);
        assert_eq!(ordinals, [1, 2, 3]);
    }
}

#[tokio::test]
async fn zero_prefix_references_admit_the_binding_without_evaluating_its_rows() {
    use rtdb_plan::{MaterializedBinding, NamedExpr, Relation, RelationNode, SetOperator};

    let (state, table, _) = live_table();
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, Arc::clone(&storage));
    let value = scan.columns[0].expression();
    let zero = Expr::binary(BinaryOp::Subtract, value.clone(), value.clone());
    let expr = Expr::binary(BinaryOp::Divide, value, zero);
    let field = Field { id: ColumnId(1), data_type: expr.data_type(), ..scan.columns[0].clone() };
    let relation = Arc::new(Arc::new(Relation::scan(scan).unwrap()).project(vec![NamedExpr { field, expr }]).unwrap());
    let schema = relation.schema().clone();
    let binding = Arc::new(MaterializedBinding { name: "cte".into(), relation });
    let reference = Arc::new(Relation::new(schema.clone(), RelationNode::Reference { binding: Arc::clone(&binding) }).unwrap());
    let empty = Arc::new(Arc::clone(&reference).limit(None, Some(Expr::Literal(Value::I64(0)))).unwrap());
    let union = |right| {
        let body = Arc::new(Relation::new(schema.clone(), RelationNode::Set {
            left: Arc::clone(&empty), right, operator: SetOperator::Union, all: true,
        }).unwrap());
        let root = Relation::new(schema.clone(), RelationNode::Let { binding: Arc::clone(&binding), body }).unwrap();
        crate::operators::EmittedRelation::derive(Arc::new(root), &[], &memory).unwrap()
    };
    let both_empty = union(Arc::clone(&empty));
    let mut cursor = crate::open_columns::build_columns(Arc::clone(&both_empty), execution.clone()).await.unwrap().unwrap();
    assert!(cursor.next_batch().await.unwrap().is_none());
    let error = crate::open_columns::build_columns(union(reference), execution.clone()).await.err().unwrap();
    assert_eq!(error.code.name, "rtdb.lang/division-by-zero");

    let mut missing = execution;
    let database = DatabaseSnapshot::without_partitions(storage, crate::open_source);
    Arc::make_mut(&mut missing.context).catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    let error = crate::open_columns::build_columns(both_empty, missing).await.err().unwrap();
    assert_eq!(error.code, crate::errors::NO_PARTITION);
}

#[tokio::test]
async fn shadowed_reference_does_not_defer_an_unreferenced_outer_scan() {
    use rtdb_plan::{MaterializedBinding, Relation, RelationNode};

    let (state, table, _) = live_table();
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (scan, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, Arc::clone(&storage));
    let outer = Arc::new(MaterializedBinding { name: "cte".into(), relation: Arc::new(Relation::scan(scan).unwrap()) });
    let schema = outer.relation.schema().clone();
    let inner = Arc::new(MaterializedBinding { name: outer.name.clone(), relation: Arc::new(Relation::empty(schema.clone())) });
    let reference = Arc::new(Relation::new(schema.clone(), RelationNode::Reference { binding: inner.clone() }).unwrap());
    let body = Arc::new(Relation::new(schema.clone(), RelationNode::Let { binding: inner, body: reference }).unwrap());
    let root = Arc::new(Relation::new(schema, RelationNode::Let { binding: outer, body }).unwrap());
    let runtime = crate::operators::EmittedRelation::derive(root, &[], &memory).unwrap();
    let database = DatabaseSnapshot::without_partitions(storage, crate::open_source);
    Arc::make_mut(&mut execution.context).catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    let error = crate::open_columns::build_columns(runtime, execution).await.err().unwrap();
    assert_eq!(error.code, crate::errors::NO_PARTITION);
}

#[tokio::test]
async fn materialized_cold_scan_replays_arrow_batches_for_both_references() {
    use rtdb_plan::{BinaryOp, MaterializedBinding, NamedExpr, Relation, RelationNode, SetOperator};

    let (state, table, _, store, _) = persisted_page_fixture().await;
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let (scan, execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    let scan = Arc::new(Relation::scan(scan).unwrap());
    let schema = scan.schema().clone();
    let binding = Arc::new(MaterializedBinding { name: "cte".into(), relation: scan });
    let reference = Arc::new(Relation::new(schema.clone(), RelationNode::Reference { binding: Arc::clone(&binding) }).unwrap());
    let body = Arc::new(Relation::new(schema.clone(), RelationNode::Set {
        left: Arc::clone(&reference), right: reference, operator: SetOperator::Union, all: true,
    }).unwrap());
    let relation = Arc::new(Relation::new(schema, RelationNode::Let { binding, body }).unwrap());
    let runtime = crate::operators::EmittedRelation::derive(Arc::clone(&relation), &[], &memory).unwrap();
    for (row_threshold, expect_spill) in [(100, false), (2, true)] {
        let mut execution = execution.clone();
        Arc::make_mut(&mut execution.context).options.materialized_spill_rows = row_threshold;
        let mut cursor = crate::open_columns::build_columns(Arc::clone(&runtime), execution.clone()).await.unwrap().expect("Expected Arrow CTE execution");
        assert_eq!(execution.context.spill_bytes() > 0, expect_spill);
        let mut values = Vec::new();
        while let Some(batch) = cursor.next_batch().await.unwrap() {
            let [rtdb_columnar::Column::Arrow { array, .. }] = batch.columns.as_slice() else { panic!("Expected Arrow output"); };
            let array = array.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
            values.extend(array.values().iter().copied());
        }
        assert_eq!(values, [1, 2, 3, 1, 2, 3]);
        drop(cursor);
        crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
    }

    let mut field = relation.schema().fields()[0].clone();
    let expr = Expr::binary(BinaryOp::Add, field.expression(), Expr::Literal(Value::I64(1)));
    field.id = ColumnId(10);
    let projected = Arc::new(relation.project(vec![NamedExpr { field, expr }]).unwrap());
    let runtime = crate::operators::EmittedRelation::derive(Arc::clone(&projected), &[], &memory).unwrap();
    let mut cursor = crate::open_columns::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected a nested Arrow CTE");
    let mut values = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        assert!(matches!(batch.columns[0], rtdb_columnar::Column::Arrow { .. }));
        values.extend((0..batch.len).map(|row| batch.columns[0].value(row).unwrap()));
    }
    assert_eq!(values, [2, 3, 4, 2, 3, 4].map(Value::I64));
    drop(cursor);
    crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
    let prepared = crate::PreparedQuery::new(projected).unwrap();
    let mut cursor = prepared.execute_columns(execution.context, vec![]).await.unwrap();
    assert_eq!(cursor.next_batch().await.unwrap().unwrap().as_record_batch().num_rows(), 6);
    assert!(cursor.next_batch().await.unwrap().is_none());
}

#[tokio::test]
async fn window_shifts_gather_arrow_cells_across_sorted_batches() {
    use rtdb_plan::{Relation, RelationNode, Schema, SortExpr, WindowExpr, WindowFunction};

    let (state, table, _, store, _) = persisted_page_fixture().await;
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let (scan, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    Arc::get_mut(&mut execution.context).unwrap().options.batch_rows = 1;
    let key = scan.columns[0].expression();
    let column = scan.columns[0].id;
    let scan = Arc::new(Relation::scan(scan).unwrap());
    for offset in [1, i64::MAX as u64] {
        let expressions: Vec<_> = [
            ("next", WindowFunction::Lead { column, offset }),
            ("previous", WindowFunction::Lag { column, offset: 1 }),
        ].into_iter().enumerate().map(|(index, (name, function))| {
            let mut field = scan.schema().get(column).unwrap().clone();
            field.id = ColumnId(10 + index as u32);
            field.name = name.into();
            field.data_type = field.data_type.maybe();
            WindowExpr { field, function }
        }).collect();
        let suffix = Schema::new(expressions.iter().map(|expr| expr.field.clone()).collect()).unwrap();
        let schema = scan.schema().concat(&suffix).unwrap();
        let relation = Arc::new(Relation::new(schema, RelationNode::Window {
            input: Arc::clone(&scan), partition_by: vec![], order_by: vec![SortExpr { expr: key.clone(), descending: true, nulls_first: false }], expressions,
        }).unwrap());
        let runtime = crate::operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
        let mut cursor = crate::open_columns::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected a batch cursor");
        if offset > 1 {
            let error = cursor.next_batch().await.err().expect("Expected an offset overflow");
            assert!(error.code.name.ends_with("window-offset"));
            assert!(cursor.next_batch().await.unwrap().is_none());
            continue;
        }
        let mut rows = Vec::new();
        while let Some(page) = cursor.next_batch().await.unwrap() {
            assert_eq!(page.len, 1);
            assert!(matches!(page.columns[0], rtdb_columnar::Column::Arrow { .. }));
            assert!(page.columns[1..].iter().all(|column| matches!(column, rtdb_columnar::Column::Selected(_))));
            rows.push(page.columns.iter().map(|column| column.value(0).unwrap()).collect::<Vec<_>>());
        }
        assert_eq!(rows, [
            vec![Value::I64(3), Value::I64(2), Value::Null],
            vec![Value::I64(2), Value::I64(1), Value::I64(3)],
            vec![Value::I64(1), Value::Null, Value::I64(2)],
        ]);
    }
}

#[tokio::test]
async fn partitioned_window_keeps_arrow_values_and_shifts_inside_each_group() {
    use rtdb_plan::{Relation, RelationNode, Schema, SortExpr, WindowExpr, WindowFunction};

    let (state, table, _) = live_table_with_values([Value::I64(1), Value::I64(2), Value::I64(1)]);
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    Arc::get_mut(&mut execution.context).unwrap().options.batch_rows = 1;
    let group = scan.columns[0].id;
    let mut id = scan.columns[0].clone();
    id.id = ColumnId(1);
    id.name = "_id".into();
    let sort = id.expression();
    scan.columns.push(id.clone());
    let scan = Arc::new(Relation::scan(scan).unwrap());
    let mut ordinal = id.clone();
    ordinal.id = ColumnId(2);
    ordinal.name = "ordinal".into();
    let mut next = id.clone();
    next.id = ColumnId(3);
    next.name = "next_id".into();
    next.data_type = next.data_type.maybe();
    let schema = scan.schema().concat(&Schema::new(vec![ordinal.clone(), next.clone()]).unwrap()).unwrap();
    let relation = Arc::new(Relation::new(schema, RelationNode::Window {
        input: scan,
        partition_by: vec![group],
        order_by: vec![SortExpr { expr: sort, descending: true, nulls_first: false }],
        expressions: vec![
            WindowExpr { field: ordinal, function: WindowFunction::RowNumber },
            WindowExpr { field: next, function: WindowFunction::Lead { column: id.id, offset: 1 } },
        ],
    }).unwrap());
    let runtime = crate::operators::EmittedRelation::derive(relation, &[], &memory).unwrap();
    let mut cursor = crate::open_columns::build_columns(Arc::clone(&runtime), execution.clone()).await.unwrap().expect("Expected Arrow window");
    let mut rows = Vec::new();
    while let Some(page) = cursor.next_batch().await.unwrap() {
        assert_eq!(page.len, 1);
        assert!(page.columns[..3].iter().all(|column| matches!(column, rtdb_columnar::Column::Arrow { .. })));
        assert!(matches!(page.columns[3], rtdb_columnar::Column::Selected(_)));
        rows.push(page.columns.iter().map(|column| column.value(0).unwrap()).collect::<Vec<_>>());
    }
    assert_eq!(rows, [
        vec![Value::I64(1), Value::I64(3), Value::I64(1), Value::I64(1)],
        vec![Value::I64(1), Value::I64(1), Value::I64(2), Value::Null],
        vec![Value::I64(2), Value::I64(2), Value::I64(1), Value::Null],
    ]);
    let mut pages = semantic_pages(runtime, execution).await.unwrap();
    let mut reference = Vec::new();
    while let Some(page) = pages.next_page().await.unwrap() {
        reference.extend(page.rows().iter().map(|row| row.values.clone()));
    }
    assert_eq!(rows, reference);
}

#[tokio::test]
async fn grouped_reductions_keep_first_seen_keys_and_emit_counts_as_arrow() {
    use rtdb_plan::{AggregateExpr, AggregateFunction, NamedExpr, Relation, RelationNode, Schema};

    let (state, table, _) = live_table_with_values([Value::I64(2), Value::I64(1), Value::I64(2)]);
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (scan, mut execution, memory) = descriptor_scan(state.value().snapshot(), table, storage);
    Arc::get_mut(&mut execution.context).unwrap().options.batch_rows = 1;
    let group = NamedExpr { field: scan.columns[0].clone(), expr: scan.columns[0].expression() };
    let mut count = group.field.clone();
    count.id = ColumnId(3);
    count.name = "n".into();
    let schema = Schema::new(vec![group.field.clone(), count.clone()]).unwrap();
    let scan = Arc::new(Relation::scan(scan).unwrap());
    let plan = Arc::new(Relation::new(schema, RelationNode::Aggregate {
        input: scan, groups: vec![group], aggregates: vec![AggregateExpr {
            field: count, function: AggregateFunction::CountStar, argument: None, distinct: false, filter: None, order_by: vec![],
        }],
    }).unwrap());
    let prepared = crate::PreparedQuery::new(Arc::clone(&plan)).unwrap();
    let mut output = prepared.execute_columns(Arc::clone(&execution.context), vec![]).await.unwrap();
    let runtime = crate::operators::EmittedRelation::derive(plan, &[], &memory).unwrap();
    let mut arrow = crate::open_columns::build_columns(Arc::clone(&runtime), execution.clone()).await.unwrap().expect("Expected Arrow aggregate");
    let batch = arrow.next_batch().await.unwrap().unwrap();
    assert_eq!(batch.len, 2);
    assert!(matches!(batch.columns[0], rtdb_columnar::Column::Arrow { .. }));
    assert!(matches!(batch.columns[1], rtdb_columnar::Column::Arrow { .. }));
    let rows: Vec<_> = (0..batch.len).map(|row| batch.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>()).collect();
    assert_eq!(rows, [vec![Value::I64(2), Value::I64(2)], vec![Value::I64(1), Value::I64(1)]]);
    assert!(arrow.next_batch().await.unwrap().is_none());
    let mut pages = semantic_pages(runtime, execution).await.unwrap();
    let data = pages.next_page().await.unwrap().unwrap();
    assert_eq!(rows, data.rows().iter().map(|row| row.values.clone()).collect::<Vec<_>>());
    for _ in &rows {
        assert_eq!(output.next_batch().await.unwrap().unwrap().as_record_batch().num_rows(), 1);
    }
    assert!(output.next_batch().await.unwrap().is_none());
}

#[tokio::test]
async fn a_data_page_outside_its_metadata_path_fails_every_scan_that_reads_it() {
    let (state, table, _, store, _) = persisted_pages(true).await;
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    for scan_number in 0..2 {
        let (scan, execution, _) = descriptor_scan(state.value().snapshot(), table.clone(), Arc::clone(&storage));
        let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
        let error = loop {
            match cursor.next_page().await {
                Ok(Some(_)) => continue,
                Ok(None) => panic!("scan {scan_number} served the misplaced page"),
                Err(error) => break error,
            }
        };
        assert!(error.code.name.ends_with("page-path"), "scan {scan_number}: {error:?}");
    }
}

async fn scanned_values(snapshot: Snapshot, table: TableRef, storage: &Arc<BufferPool>) -> Vec<Value> {
    let (scan, execution, _) = descriptor_scan(snapshot, table, Arc::clone(storage));
    let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
    let mut values = Vec::new();
    while let Some(page) = cursor.next_page().await.unwrap() { values.extend(page.rows().iter().map(|row| row.values[0].clone())); }
    values
}

#[tokio::test]
async fn scans_succeed_on_pools_sharing_a_cache_smaller_than_their_files() {
    let budget = rtdb_unit_store::cache_budget::CacheBudget::new(64, rtdb_effects::system::monotonic());
    let mut fixtures = Vec::new();
    for _ in 0..2 {
        let (state, table, _, store, _) = persisted_page_fixture().await;
        fixtures.push((state, table, Arc::new(BufferPool::with_budget(store, Arc::clone(&budget)))));
    }
    for _ in 0..2 {
        for (state, table, storage) in &fixtures {
            assert_eq!(scanned_values(state.value().snapshot(), table.clone(), storage).await, [Value::I64(1), Value::I64(2), Value::I64(3)]);
            assert!(budget.retained_bytes() <= budget.limit_bytes());
        }
    }
}

#[tokio::test]
async fn persisted_page_descriptors_admit_growth_before_opening_the_data_file() {
    let (state, table, _, store, metadata) = persisted_page_fixture().await;
    let snapshot = absorbed_fixture_snapshot(&state);
    assert_eq!(snapshot.trie_entries(&table).unwrap().len(), 1);
    assert!(snapshot.segments(&table).is_empty());
    assert_descriptor_lifetime(snapshot.clone(), table.clone(), Arc::clone(&store), Some(metadata)).await;
    assert_combined_summary_replacement(snapshot, table, store).await;
}

#[tokio::test]
async fn a_newer_point_skips_older_files_for_the_same_iid() {
    let (state, table, events, store, _) = persisted_page_fixture().await;
    let memory = MemoryBudget::new(1 << 20);
    let system_time = Timestamp(150);
    let mut write = TransactionBuffer::new(state.value().snapshot(),
        TransactionKey { tx_id: TxId(1), system_time }, memory).unwrap();
    let mut newer = events[0].clone();
    newer.system_from = system_time;
    newer.operation = StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::I64(7))]));
    write.append(table.clone(), newer).unwrap();
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, mut execution, memory) = descriptor_scan(write.snapshot().unwrap(), table, storage);
    let analysis = crate::analysis::AnalysisNode::scan_for_test("xtdb", "public.docs", false, &memory);
    execution.analysis = Some(Arc::clone(&analysis));
    scan.access.restrict([events[0].iid].into());
    scan.system_time = TemporalFilter::Default;
    let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
    assert_eq!(cursor.next_page().await.unwrap().unwrap().rows()[0].values, [Value::I64(7)]);
    assert!(cursor.next_page().await.unwrap().is_none());
    let counts = analysis.scan_counts();
    assert_eq!((counts.pages_used, counts.rows_read), (1, 1));
    assert!(counts.pages_pruned > 0);
}

#[tokio::test]
async fn live_segment_priority_counts_pruned_segments_before_persisted_pages() {
    let (state, table, events, store, _) = persisted_page_fixture().await;
    let basis = state.freeze().unwrap().hi();
    state.absorb(basis).unwrap();

    let memory = MemoryBudget::new(1 << 20);
    let key = TransactionKey { tx_id: TxId(1), system_time: basis.system_time };
    let mut applied = TransactionBuffer::new(state.value().snapshot(), key, Arc::clone(&memory)).unwrap();
    for event in [&events[0], &events[2]] { applied.append(table.clone(), event.clone()).unwrap(); }
    state.apply(&applied.stage().unwrap()).unwrap();

    let put_overlay = |snapshot, tx_id, value| {
        let key = TransactionKey { tx_id: TxId(tx_id), system_time: basis.system_time };
        let mut write = TransactionBuffer::new(snapshot, key, Arc::clone(&memory)).unwrap();
        let mut event = events[1].clone();
        event.operation = StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(2)), ("v".into(), Value::I64(value))]));
        write.append(table.clone(), event).unwrap();
        write.snapshot().unwrap()
    };
    let older = put_overlay(state.value().snapshot(), 2, 4);
    let mixed = put_overlay(older, 3, 5);
    let segments = mixed.segments(&table);
    assert_eq!(segments.len(), 3);
    let paths: Vec<_> = segments[2].trie().leaves().into_iter().map(|leaf| leaf.path()).collect();
    assert_eq!(paths.as_slice(), &[&[0u8][..], &[2u8][..]]);

    let (mut scan, execution, _) = descriptor_scan(mixed, table, Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic())));
    scan.access.restrict([events[1].iid].into_iter().collect());
    let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
    let partition = cursor.front_partition_mut().unwrap();
    partition.initialize().await.unwrap();
    let pages = &partition.pages();
    assert_eq!(pages.iter().map(|page| page.priority).collect::<Vec<_>>(), [0, 1, 3]);
    assert!(matches!(&pages[0].source, PageSource::Live { .. }));
    assert!(matches!(&pages[1].source, PageSource::Live { .. }));
    assert!(matches!(&pages[2].source, PageSource::File { file: 0, page: 1, .. }));

    let mut rows = Vec::new();
    while let Some(page) = cursor.next_page().await.unwrap() {
        rows.extend(page.rows().iter().map(|row| row.values[0].clone()));
    }
    assert_eq!(rows, [Value::I64(5)]);
}

async fn assert_combined_summary_replacement(snapshot: Snapshot, table: TableRef, store: Arc<UnitStore>) {
    let key = TransactionKey { tx_id: TxId(1), system_time: Timestamp(110) };
    let mut write = TransactionBuffer::new(snapshot, key, MemoryBudget::new(1 << 20)).unwrap();
    write.append(table.clone(), StoredEvent { position: None,
        origin: None,
        commit_position: 0,
        entity_key: None,
        iid: Iid([0xc0; 16]),
        system_from: key.system_time,
        valid_time: Interval::ALL,
        operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(4)), ("v".into(), Value::I64(4))])),
        recency: None,
    }).unwrap();
    let mixed = write.snapshot().unwrap();
    assert_eq!(mixed.trie_entries(&table).unwrap().len(), 1);
    assert_eq!(mixed.segments(&table).len(), 1);
    assert_eq!(mixed.segments(&table)[0].trie().leaves().len(), 1);
    let storage = Arc::new(BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
    let (scan, mut execution, memory) = descriptor_scan(mixed, table, Arc::clone(&storage));
    let analysis = crate::analysis::AnalysisNode::scan_for_test("xtdb", "public.docs", false, &memory);
    execution.analysis = Some(Arc::clone(&analysis));
    let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
    let baseline = memory.used_bytes();
    let candidate = std::mem::size_of::<&CatalogTrie>() + 256;
    let old_summary = std::mem::size_of::<PageSummary>() + 256;
    let new_summary = 2 * std::mem::size_of::<PageSummary>() + 256;
    let live_page = std::mem::size_of::<Page>() + 256;
    let headroom = candidate + old_summary + live_page + new_summary - 1;
    let pressure = memory.reserve(memory.limit_bytes() - baseline - headroom).unwrap();
    let retained = baseline + pressure.bytes() + candidate + old_summary + live_page;
    let error = cursor.next_page().await.err().unwrap();
    let expected = format!("Cannot reserve {new_summary} bytes from budget {} with {retained} retained", memory.limit_bytes());
    assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
    assert_eq!(error.message.as_deref(), Some(expected.as_str()));
    let partition = cursor.front_partition().unwrap();
    assert!(!partition.initialized());
    assert!(partition.pages().is_empty());
    assert!(!partition.has_task_plan());
    assert_eq!(storage.retained_bytes(), 0);
    assert_eq!(memory.used_bytes(), baseline + pressure.bytes());
    drop(pressure);
    assert_eq!(memory.used_bytes(), baseline);

    let mut rows = Vec::new();
    while let Some(page) = cursor.next_page().await.unwrap() {
        rows.extend(page.rows().iter().map(|row| row.values[0].clone()));
    }
    assert_eq!(rows, [Value::I64(1), Value::I64(2), Value::I64(3), Value::I64(4)]);
    assert_eq!(analysis.scan_counts().files_used, 1);
    drop(cursor);
    assert_eq!(memory.used_bytes(), 0);
}

#[tokio::test]
async fn table_binding_exposes_no_archive_position_columns() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let table = TableRef::new("public", "archive_fixture");
    let memory = MemoryBudget::new(1 << 20);
    let key = TransactionKey { tx_id: TxId(0), system_time: Timestamp(100) };
    let mut write = TransactionBuffer::new(state.value().snapshot(), key, memory).unwrap();
    write.put(table.clone(), StructFields::from([
        ("_id".into(), Value::I64(1)), ("v".into(), Value::I64(9)),
    ]), Interval::ALL).unwrap();
    state.apply(&write.stage().unwrap()).unwrap();

    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let database = DatabaseSnapshot::from_read(rtdb_fold_persisted::read::over_bare_snapshot(state.value().snapshot()), storage, crate::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    let binding = catalog.table(&QualifiedTable { database: "xtdb".into(), table }).unwrap().unwrap();
    assert!(!binding.columns.contains_key("_rtdb_archive_tx_from"));
    assert!(!binding.columns.contains_key("_rtdb_archive_tx_to"));
}

#[tokio::test]
async fn live_scan_admits_resolved_history_before_projecting_fragments() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let table = TableRef::new("public", "docs");
    let write_memory = MemoryBudget::new(1 << 20);
    let put = TransactionKey { tx_id: TxId(0), system_time: Timestamp(100) };
    let mut write = TransactionBuffer::new(state.value().snapshot(), put, Arc::clone(&write_memory)).unwrap();
    write.put(table.clone(), StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::I64(9))]), Interval::from_micros(0, 30).unwrap()).unwrap();
    state.apply(&write.stage().unwrap()).unwrap();
    let delete = TransactionKey { tx_id: TxId(1), system_time: Timestamp(200) };
    let mut write = TransactionBuffer::new(state.value().snapshot(), delete, write_memory).unwrap();
    write.delete(table.clone(), &EntityId::Integer(1), Interval::from_micros(10, 20).unwrap()).unwrap();
    state.apply(&write.stage().unwrap()).unwrap();

    let snapshot = state.value().snapshot();
    assert_eq!(snapshot.system_time_cap(), Some(delete.system_time));
    let segments = snapshot.segments(&table);
    assert_eq!(segments.len(), 1);
    let leaves = segments[0].trie().leaves();
    assert_eq!(leaves.len(), 1);
    assert!(leaves[0].path().is_empty());
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let database = DatabaseSnapshot::from_read(rtdb_fold_persisted::read::over_bare_snapshot(snapshot), storage, crate::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    let binding = catalog.table(&QualifiedTable { database: "xtdb".into(), table }).unwrap().unwrap();
    let time = LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) });
    let columns = [
        ("v", binding.columns["v"].clone()), ("_valid_from", time.clone()), ("_valid_to", time.clone()),
        ("_system_from", time.clone()), ("_system_to", time.maybe()),
    ].into_iter().enumerate().map(|(index, (name, data_type))| Field {
        id: ColumnId(index as u32), name: name.into(), qualifier: None, qualified_only: false, unnamed: false, data_type,
    }).collect();
    let scan = Scan {
        table: binding, columns, valid_time: TemporalFilter::All, system_time: TemporalFilter::All,
        clamp_valid_time: false, access: rtdb_plan::ScanAccess::default(), predicates: Vec::new(), nullness: Default::default(), includes_expired: false,
    };
    let root = MemoryBudget::new(1 << 24);
    let memory = root.scope();
    let context = QueryContext::new(catalog, Arc::clone(&memory), Timestamp(200), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &CancellationToken::new()).unwrap();
    let execution = Execution {
        parameters: Arc::new(BoundParameters::infer(Vec::new(), &memory).unwrap()),
        outer: OuterRows::empty(&memory).unwrap(), context, bindings: None, analysis: None,
    };
    let baseline = root.used_bytes();
    let scratch = std::mem::size_of::<PageSummary>() + std::mem::size_of::<Head>()
        + std::mem::size_of::<ColumnBatch>() + 256 + 4096 + 256
        + std::mem::size_of::<usize>() + 256;
    let timestamp_bytes = std::mem::size_of::<Timestamp>();
    let previous_ceiling = (2 * 3 + 1) * timestamp_bytes + 256;
    let replacement_ceiling = (2 * 6 + 1) * timestamp_bytes + 256;
    let history = 64 * std::mem::size_of::<ResolvedRow<(u32, u32)>>();
    for (requested, charged) in [
        (replacement_ceiling, scratch + previous_ceiling),
        (history, scratch + previous_ceiling + replacement_ceiling),
    ] {
        let mut cursor = ScanCursor::open(scan.clone(), execution.clone(), None).await.unwrap();
        let partition = cursor.front_partition_mut().unwrap();
        partition.initialize().await.unwrap();
        assert_eq!(partition.pages().len(), 1);
        partition.load(0, None).await.unwrap();
        let limit = root.limit_bytes();
        let pressure = root.reserve(limit - root.used_bytes() - charged - requested + 1).unwrap();
        let retained = root.used_bytes() + charged;
        let error = cursor.next_page().await.err().unwrap();
        assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
        let expected = format!("Cannot reserve {requested} bytes from budget {limit} with {retained} retained");
        assert_eq!(error.message.as_deref(), Some(expected.as_str()));
        assert!(cursor.front_partition().unwrap().buffered_pages() == 0);
        drop((cursor, pressure));
        assert_eq!(root.used_bytes(), baseline);
        assert_eq!(memory.used_bytes(), baseline);
    }

    let mut cursor = ScanCursor::open(scan, execution.clone(), None).await.unwrap();
    let cursor_open = root.used_bytes();
    let mut rows = Vec::new();
    while let Some(page) = cursor.next_page().await.unwrap() {
        rows.extend(page.rows().iter().map(|row| row.values.clone()));
    }
    let timestamp = |value| Value::instant(value, TimeUnit::Microsecond, "UTC");
    assert_eq!(rows, [
        vec![Value::I64(9), timestamp(0), timestamp(10), timestamp(100), Value::Null],
        vec![Value::I64(9), timestamp(10), timestamp(20), timestamp(100), timestamp(200)],
        vec![Value::I64(9), timestamp(20), timestamp(30), timestamp(100), Value::Null],
    ]);
    assert!(cursor.parts.is_empty());
    assert_eq!(root.used_bytes(), cursor_open);
    drop((cursor, execution));
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(root.used_bytes(), 0);
}

#[tokio::test]
async fn scan_iid_range_confines_partition_read_disjointly_across_slices() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let table = TableRef::new("public", "slice_events");
    let write_memory = MemoryBudget::new(1 << 20);
    let tx = TransactionKey { tx_id: TxId(1), system_time: Timestamp(100) };
    let mut write = TransactionBuffer::new(state.value().snapshot(), tx, write_memory).unwrap();
    let expected: Vec<i64> = (1..=24).collect();
    for &id in &expected {
        write
            .put(
                table.clone(),
                StructFields::from([("_id".into(), Value::I64(id)), ("v".into(), Value::I64(id * 10))]),
                Interval::ALL,
            )
            .unwrap();
    }
    state.apply(&write.stage().unwrap()).unwrap();

    let snapshot = state.value().snapshot();
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let database = DatabaseSnapshot::from_read(
        rtdb_fold_persisted::read::over_bare_snapshot(snapshot),
        storage,
        crate::open_source,
    );
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    let binding = catalog.table(&QualifiedTable { database: "xtdb".into(), table }).unwrap().unwrap();
    let columns = vec![
        Field {
            id: ColumnId(0),
            name: "_id".into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: binding.columns["_id"].clone(),
        },
        Field {
            id: ColumnId(1),
            name: "v".into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: binding.columns["v"].clone(),
        },
    ];
    let scan = Scan {
        table: binding,
        columns,
        valid_time: TemporalFilter::Default,
        system_time: TemporalFilter::Default,
        clamp_valid_time: false,
        access: rtdb_plan::ScanAccess::default(),
        predicates: Vec::new(),
        nullness: Default::default(),
        includes_expired: false,
    };
    let cancel = CancellationToken::new();
    let memory = MemoryBudget::new(1 << 24);

    // Inverted IID range is rejected on QueryAdmission construction.
    let bad = crate::ReadSettings {
        scan_iid_range: Some((Iid([0x10; 16]), Iid([0x0f; 16]))),
        ..crate::ReadSettings::at(Timestamp(100), "UTC", crate::Asker::nobody(), rtdb_domain::scope::ScopeFilter::Database, crate::DeliveryGuard::Unguarded(crate::Unguarded::Internal))
    };
    assert!(crate::QueryAdmission::new(
        catalog.clone(),
        crate::QueryHost::detached(),
        crate::Observation::unobserved(),
        bad,
        Arc::clone(&memory),
        QueryOptions::default(),
        &cancel,
        &cancel,
    ).is_err());

    // Partition [Iid::MIN, Iid::MAX] into 4 disjoint contiguous slices and verify exact disjoint union.
    let slices: [(Iid, Iid); 4] = [
        (Iid([0x00; 16]), Iid([0x3f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff])),
        (Iid([0x40, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]), Iid([0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff])),
        (Iid([0x80, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]), Iid([0xbf, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff])),
        (Iid([0xc0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]), Iid([0xff; 16])),
    ];
    let mut observed = Vec::new();
    for range in slices {
        let admission = crate::QueryAdmission::new(
            catalog.clone(),
            crate::QueryHost::detached(),
            crate::Observation::unobserved(),
            crate::ReadSettings::at(Timestamp(100), "UTC", crate::Asker::nobody(), rtdb_domain::scope::ScopeFilter::Database, crate::DeliveryGuard::Unguarded(crate::Unguarded::Internal)),
            Arc::clone(&memory),
            QueryOptions::default(),
            &cancel,
            &cancel,
        )
        .unwrap()
        .with_scan_iid_range(Some(range))
        .unwrap();
        let context = admission.open(Default::default()).unwrap();
        assert_eq!(context.scan_iid_range, Some(range));
        let execution = Execution {
            parameters: Arc::new(BoundParameters::infer(Vec::new(), &memory).unwrap()),
            outer: OuterRows::empty(&memory).unwrap(),
            context,
            bindings: None,
            analysis: None,
        };
        let mut cursor = ScanCursor::open(scan.clone(), execution, None).await.unwrap();
        while let Some(page) = cursor.next_page().await.unwrap() {
            for row in page.rows() {
                let Value::I64(id) = row.values[0] else { panic!("expected integer _id") };
                let Value::I64(v) = row.values[1] else { panic!("expected integer v") };
                assert_eq!(v, id * 10);
                observed.push(id);
            }
        }
    }
    observed.sort_unstable();
    assert_eq!(observed, expected);
}

#[tokio::test]
async fn default_valid_time_pins_default_valid_filter_without_overriding_explicit_valid_time() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let table = TableRef::new("public", "series");
    let write_memory = MemoryBudget::new(1 << 20);
    let tx = TransactionKey { tx_id: TxId(1), system_time: Timestamp(100) };
    let mut write = TransactionBuffer::new(state.value().snapshot(), tx, write_memory).unwrap();
    write
        .put(
            table.clone(),
            StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::Utf8("early".into()))]),
            Interval::from_micros(10, 20).unwrap(),
        )
        .unwrap();
    write
        .put(
            table.clone(),
            StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::Utf8("late".into()))]),
            Interval::from_micros(20, 30).unwrap(),
        )
        .unwrap();
    state.apply(&write.stage().unwrap()).unwrap();

    let snapshot = state.value().snapshot();
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let database = DatabaseSnapshot::from_read(
        rtdb_fold_persisted::read::over_bare_snapshot(snapshot),
        storage,
        crate::open_source,
    );
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    let binding = catalog.table(&QualifiedTable { database: "xtdb".into(), table }).unwrap().unwrap();
    let columns = vec![Field {
        id: ColumnId(0),
        name: "v".into(),
        qualifier: None,
        qualified_only: false,
        unnamed: false,
        data_type: binding.columns["v"].clone(),
    }];
    let cancel = CancellationToken::new();
    let memory = MemoryBudget::new(1 << 24);

    // Current time is 25 ("late"), but default_valid_time pins TemporalFilter::Default to 15 ("early").
    let context = crate::QueryAdmission::new(
        catalog,
        crate::QueryHost::detached(),
        crate::Observation::unobserved(),
        crate::ReadSettings::at(Timestamp(25), "UTC", crate::Asker::nobody(), rtdb_domain::scope::ScopeFilter::Database, crate::DeliveryGuard::Unguarded(crate::Unguarded::Internal)),
        Arc::clone(&memory),
        QueryOptions::default(),
        &cancel,
        &cancel,
    )
    .unwrap()
    .with_default_valid_time(Some(Timestamp(15)))
    .unwrap()
    .open(Default::default())
    .unwrap();
    let execution = Execution {
        parameters: Arc::new(BoundParameters::infer(Vec::new(), &memory).unwrap()),
        outer: OuterRows::empty(&memory).unwrap(),
        context,
        bindings: None,
        analysis: None,
    };

    let default_scan = Scan {
        table: binding.clone(),
        columns: columns.clone(),
        valid_time: TemporalFilter::Default,
        system_time: TemporalFilter::Default,
        clamp_valid_time: false,
        access: rtdb_plan::ScanAccess::default(),
        predicates: Vec::new(),
        nullness: Default::default(),
        includes_expired: false,
    };
    let mut cursor = ScanCursor::open(default_scan, execution.clone(), None).await.unwrap();
    let mut rows = Vec::new();
    while let Some(page) = cursor.next_page().await.unwrap() {
        rows.extend(page.rows().iter().map(|row| row.values.clone()));
    }
    assert_eq!(rows, vec![vec![Value::Utf8("early".into())]]);

    // Explicit FOR ALL VALID_TIME still sees both slices.
    let all_scan = Scan {
        table: binding,
        columns,
        valid_time: TemporalFilter::All,
        system_time: TemporalFilter::Default,
        clamp_valid_time: false,
        access: rtdb_plan::ScanAccess::default(),
        predicates: Vec::new(),
        nullness: Default::default(),
        includes_expired: false,
    };
    let mut cursor = ScanCursor::open(all_scan, execution, None).await.unwrap();
    let mut all_rows = Vec::new();
    while let Some(page) = cursor.next_page().await.unwrap() {
        all_rows.extend(page.rows().iter().map(|row| row.values.clone()));
    }
    let mut all_values: Vec<String> = all_rows
        .into_iter()
        .map(|row| match row.into_iter().next() {
            Some(Value::Utf8(value)) => value,
            other => panic!("expected utf8 value, got {other:?}"),
        })
        .collect();
    all_values.sort();
    assert_eq!(all_values, vec!["early".to_owned(), "late".to_owned()]);
}

#[tokio::test]
async fn default_valid_time_range_windows_default_valid_filter_and_enforces_mutual_exclusion() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let table = TableRef::new("public", "timeline");
    let write_memory = MemoryBudget::new(1 << 20);
    let tx = TransactionKey { tx_id: TxId(1), system_time: Timestamp(100) };
    let mut write = TransactionBuffer::new(state.value().snapshot(), tx, write_memory).unwrap();
    for (from, to, label) in [(10, 20, "v1"), (20, 30, "v2"), (30, 40, "v3")] {
        write
            .put(
                table.clone(),
                StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::Utf8(label.into()))]),
                Interval::from_micros(from, to).unwrap(),
            )
            .unwrap();
    }
    state.apply(&write.stage().unwrap()).unwrap();

    let snapshot = state.value().snapshot();
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let database = DatabaseSnapshot::from_read(
        rtdb_fold_persisted::read::over_bare_snapshot(snapshot),
        storage,
        crate::open_source,
    );
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    let binding = catalog.table(&QualifiedTable { database: "xtdb".into(), table }).unwrap().unwrap();
    let columns = vec![Field {
        id: ColumnId(0),
        name: "v".into(),
        qualifier: None,
        qualified_only: false,
        unnamed: false,
        data_type: binding.columns["v"].clone(),
    }];
    let cancel = CancellationToken::new();
    let memory = MemoryBudget::new(1 << 24);

    // Combining default_valid_time and default_valid_time_range is refused.
    let mut conflict = crate::ReadSettings::at(Timestamp(35), "UTC", crate::Asker::nobody(), rtdb_domain::scope::ScopeFilter::Database, crate::DeliveryGuard::Unguarded(crate::Unguarded::Internal));
    conflict.default_valid_time = Some(Timestamp(15));
    conflict.default_valid_time_range = Some(Interval::from_micros(10, 30).unwrap());
    assert!(crate::QueryAdmission::new(
        catalog.clone(),
        crate::QueryHost::detached(),
        crate::Observation::unobserved(),
        conflict,
        Arc::clone(&memory),
        QueryOptions::default(),
        &cancel,
        &cancel,
    )
    .is_err());

    // Current time is 35 ("v3"), but default_valid_time_range pins TemporalFilter::Default to [10, 30) ("v1", "v2").
    let context = crate::QueryAdmission::new(
        catalog,
        crate::QueryHost::detached(),
        crate::Observation::unobserved(),
        crate::ReadSettings::at(Timestamp(35), "UTC", crate::Asker::nobody(), rtdb_domain::scope::ScopeFilter::Database, crate::DeliveryGuard::Unguarded(crate::Unguarded::Internal)),
        Arc::clone(&memory),
        QueryOptions::default(),
        &cancel,
        &cancel,
    )
    .unwrap()
    .with_default_valid_time_range(Some(Interval::from_micros(10, 30).unwrap()))
    .unwrap()
    .open(Default::default())
    .unwrap();
    let execution = Execution {
        parameters: Arc::new(BoundParameters::infer(Vec::new(), &memory).unwrap()),
        outer: OuterRows::empty(&memory).unwrap(),
        context,
        bindings: None,
        analysis: None,
    };

    let default_scan = Scan {
        table: binding,
        columns,
        valid_time: TemporalFilter::Default,
        system_time: TemporalFilter::Default,
        clamp_valid_time: false,
        access: rtdb_plan::ScanAccess::default(),
        predicates: Vec::new(),
        nullness: Default::default(),
        includes_expired: false,
    };
    let mut cursor = ScanCursor::open(default_scan, execution, None).await.unwrap();
    let mut values = Vec::new();
    while let Some(page) = cursor.next_page().await.unwrap() {
        for row in page.rows() {
            match row.values.first() {
                Some(Value::Utf8(value)) => values.push(value.clone()),
                other => panic!("expected utf8 value, got {other:?}"),
            }
        }
    }
    values.sort();
    assert_eq!(values, vec!["v1".to_owned(), "v2".to_owned()]);
}
