#![recursion_limit = "256"]

mod support;

use rtdb_format::ipc::pages::ARROW_FILE;
use rtdb_store::ObjectRead;
use rtdb_storage_encoding::ordered::StructFields;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_format::{batch::build_event_batch, metadata::MetadataBuilder};
use rtdb_query::test_storage::{self, Pages, fixture_metadata, publish_fixture_trie};
use rtdb_format_keys::table_keys::TrieKey;
use rtdb_catalog::{CatalogTrie, TrieCatalog};
use rtdb_fold_persisted::{PartitionState, PartitionValue};
use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_plan::{BinaryOp, Catalog, ColumnId, Expr, Field, QualifiedTable, Relation, Scan, TemporalFilter};
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_unit_store::cache::BufferPool;
use rtdb_format::trie::TrieConfig;
use rtdb_storage_encoding::{coord::Version, position::{TransactionKey, TxId}, id::Iid};
use {rtdb_storage_encoding::{id::{EntityId, TableRef}, logical::{LogicalType, ScalarType, TimeUnit}, value::Value}, rtdb_value::{time::Interval, error::Result, timestamp::Timestamp}};
use tokio_util::sync::CancellationToken;

/// `context`'s statement rebuilt over the same catalog, memory, clock and options, traced by `tracer`.
fn traced(context: &QueryContext, tracer: Arc<dyn rtdb_observe::Tracer>) -> Arc<QueryContext> {
    observed(context, rtdb_query::Observation { tracer: Some(tracer), ..rtdb_query::Observation::unobserved() })
}

/// `context`'s statement rebuilt over the same catalog, memory, clock and options, observed through `observation`.
fn observed(context: &QueryContext, observation: rtdb_query::Observation) -> Arc<QueryContext> {
    QueryContext::observed(context.catalog.clone(), observation, Arc::clone(&context.memory), context.current_time, context.timezone.clone(), rtdb_domain::scope::ScopeFilter::Database, context.options.clone(), &context.cancellation).unwrap()
}

fn table() -> TableRef { TableRef::new("public", "docs") }
fn iid(id: &EntityId) -> Iid { rtdb_keys::memory::lineage_keys().table(&table()).of(id) }
fn document(id: i64, value: Value) -> StructFields<Value> { StructFields::from([("_id".into(), Value::I64(id)), ("v".into(), value)]) }
fn tx(state: &PartitionState, budget: &Arc<MemoryBudget>, id: i64, system: i64) -> TransactionBuffer<Snapshot> {
    TransactionBuffer::new(state.value().snapshot(), TransactionKey { tx_id: TxId(id), system_time: Timestamp(system) }, Arc::clone(budget)).unwrap()
}
fn timestamp(value: i64) -> Value { Value::instant(value, TimeUnit::Microsecond, "UTC") }

fn record_fixture_batch(write: &mut TransactionBuffer<Snapshot>, at: u64, micros: i64) {
    use rtdb_fold_core::temporal::time_map::{BATCH_T, batch_iid, batches_table};
    use rtdb_format::event::{StoredEvent, StoredOperation};

    write.append(batches_table(), StoredEvent {
        position: None, origin: None, entity_key: None, iid: batch_iid(at),
        system_from: Timestamp(micros), commit_position: 0, valid_time: Interval::ALL,
        operation: StoredOperation::Put(StructFields::from([(BATCH_T.into(), timestamp(micros))])),
        recency: None,
    }).unwrap();
}


/// Two commits can share a system time, and then only the version tells which of them the cut shows, in one file and in two.
#[tokio::test]
async fn a_flushed_commit_of_the_same_time_above_the_cut_is_left_out_by_id_as_by_the_scan() {
    use rtdb_fold_persisted::read::{over_bare_snapshot, read};
    use rtdb_storage_encoding::coord::{Cut, TimedCut};

    let cut = |version| TimedCut { basis: Cut::new([0; 16], version), system_time: Timestamp(100) };
    for files in [1, 2] {
        let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let memory = MemoryBudget::new(1 << 27);
        let store = rtdb_unit_store::memory::writer();
        for version in [1, 2] {
            let mut write = tx(&state, &memory, version, 100);
            write.put(table(), document(1, Value::I64(version)), Interval::ALL).unwrap();
            state.apply(&write.stage().unwrap()).unwrap();
            if files == 2 || version == 2 { persist(&state, &store).await; }
        }
        let head = over_bare_snapshot(state.snapshot()).into_head();
        let meta = head.meta.advance(cut(1)).unwrap().advance(cut(2)).unwrap();
        let head = head.with_meta(Arc::new(meta));
        for (version, shown) in [(1, 1), (2, 2)] {
            for by_id in [true, false] {
                let context = query_context(read(&head, None, cut(version)).unwrap().into_snapshot(), Arc::clone(&store) as Arc<UnitStore>, false);
                let ids = by_id.then(|| BTreeSet::from([iid(&EntityId::Integer(1))]));
                let relation = scan(&context, &["v"], TemporalFilter::Default, TemporalFilter::Default, ids);
                assert_eq!(collect(relation, context).await.unwrap(), [[Value::I64(shown)]], "{files} files, version {version}, by id: {by_id}");
            }
        }
    }
}

#[tokio::test]
async fn delegated_scan_refuses_a_later_erase_horizon_and_falls_back() {
    use rtdb_query_scan::{FragmentDepth, ScanFragment, ScanFragmenter};
    use rtdb_query::evaluate_fragment;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Replica {
        context: Arc<QueryContext>,
        refusals: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl ScanFragmenter for Replica {
        fn depth(&self, _: &str, _: &TableRef, _: u64) -> Option<FragmentDepth> { FragmentDepth::new(1).ok() }

        async fn dispatch(&self, fragment: &ScanFragment, _: &Arc<MemoryBudget>) -> Result<Option<rtdb_query_scan::FragmentReply>> {
            match evaluate_fragment(Arc::clone(&self.context), fragment).await {
                Ok(bytes) => Ok(Some(Box::pin(std::future::ready(Ok(bytes))))),
                Err(error) => {
                    if error.code.name == "rtdb.query/fragment-basis" { self.refusals.fetch_add(1, Ordering::Relaxed); }
                    Err(error)
                }
            }
        }
    }

    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let memory = MemoryBudget::new(1 << 27);
    let store = rtdb_unit_store::memory::writer();
    let mut put = tx(&state, &memory, 0, 10);
    put.put(table(), document(1, Value::Utf8("captured".into())), Interval::ALL).unwrap();
    state.apply(&put.stage().unwrap()).unwrap();
    persist(&state, &store).await;
    let captured = state.snapshot();

    let mut erase = tx(&state, &memory, 1, 20);
    erase.erase(table(), &EntityId::Integer(1)).unwrap();
    state.apply(&erase.stage().unwrap()).unwrap();
    let later = query_context(state.snapshot(), Arc::clone(&store), false);
    let later_scan = scan(&later, &["v"], TemporalFilter::All, at(10), None);
    assert!(collect(later_scan, Arc::clone(&later)).await.unwrap().is_empty());
    let replica = Arc::new(Replica { context: later, refusals: AtomicUsize::new(0) });

    let database = DatabaseSnapshot::new(vec![rtdb_fold_persisted::read::over_bare_snapshot(captured)], Arc::new(BufferPool::new(store, 1 << 26, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap()
        .with_fragmenter(Some(replica.clone()), None);
    let coordinator = QueryContext::new(catalog, memory, Timestamp(50), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &CancellationToken::new()).unwrap();
    let relation = scan(&coordinator, &["v"], TemporalFilter::All, at(10), None);
    assert_eq!(collect(relation, coordinator).await.unwrap(), vec![vec![Value::Utf8("captured".into())]],
        "local fallback must preserve the coordinator's captured row");
    assert_eq!(replica.refusals.load(Ordering::Relaxed), 4);
}

#[tokio::test]
async fn a_delegated_scan_preserves_definite_refusals() {
    use rtdb_query_scan::{FragmentDepth, ScanFragment, ScanFragmenter};
    use rtdb_value::error::Anomaly;

    enum Answer { Declined, Unavailable, Refused(&'static str), Faulted, Corrupt, Empty, Late(rtdb_value::error::Code) }
    struct Peer(Answer);

    #[async_trait::async_trait]
    impl ScanFragmenter for Peer {
        fn depth(&self, _: &str, _: &TableRef, _: u64) -> Option<FragmentDepth> { FragmentDepth::new(1).ok() }

        async fn dispatch(&self, _: &ScanFragment, memory: &Arc<MemoryBudget>) -> Result<Option<rtdb_query_scan::FragmentReply>> {
            let answered = |bytes: &[u8]| -> Result<Option<rtdb_query_scan::FragmentReply>> {
                let mut reply = rtdb_ipc::fragment::FragmentBytes::new(memory);
                std::io::Write::write_all(&mut reply, bytes).unwrap();
                Ok(Some(Box::pin(std::future::ready(Ok(reply)))))
            };
            match self.0 {
                Answer::Declined => Ok(None),
                Answer::Unavailable => Err(Anomaly::from_code(rtdb_value::error::Code::new("test/peer-down", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable)), "The fragment's reader is down")),
                Answer::Refused(code) => Err(Anomaly::from_code(rtdb_value::error::Code::new(code, rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable)), "The captured cut refused the read")),
                Answer::Faulted => Err(Anomaly::from_code(rtdb_value::error::Code::new("test/peer-fault", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "The fragment's reader failed")),
                Answer::Empty => answered(&[]),
                Answer::Late(_) => unreachable!(),
                Answer::Corrupt => answered(&[0, 0, 0, 0, 0, 0, 0, 4, 0xff, 0xff, 0xff, 0xff]),
            }
        }

        fn start(&self, work: rtdb_query_scan::FragmentDispatch) -> rtdb_query_scan::FragmentDispatch {
            let Answer::Late(code) = &self.0 else { return work };
            let code = code.clone();
            Box::pin(async move {
                let reply: rtdb_query_scan::FragmentReply = Box::pin(async move {
                    Err(Anomaly::from_code(code, "Fragment reply failed"))
                });
                Ok(Some(reply))
            })
        }
    }

    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let memory = MemoryBudget::new(1 << 27);
    let store = rtdb_unit_store::memory::writer();
    let mut put = tx(&state, &memory, 0, 10);
    put.put(table(), document(1, Value::Utf8("persisted".into())), Interval::ALL).unwrap();
    state.apply(&put.stage().unwrap()).unwrap();
    persist(&state, &store).await;
    let snapshot = state.snapshot();
    let run = async |answer| {
        let database = DatabaseSnapshot::new(vec![rtdb_fold_persisted::read::over_bare_snapshot(snapshot.clone())], Arc::new(BufferPool::new(Arc::clone(&store) as Arc<UnitStore>, 1 << 26, rtdb_effects::system::monotonic())), rtdb_query::open_source);
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap()
            .with_fragmenter(Some(Arc::new(Peer(answer))), None);
        let context = QueryContext::new(catalog, Arc::clone(&memory), Timestamp(50), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &CancellationToken::new()).unwrap();
        let relation = scan(&context, &["v"], TemporalFilter::All, at(10), None);
        collect(relation, context).await
    };
    let local = vec![vec![Value::Utf8("persisted".into())]];
    assert_eq!(run(Answer::Declined).await.unwrap(), local);
    assert_eq!(run(Answer::Unavailable).await.unwrap(), local);
    assert_eq!(run(Answer::Late(rtdb_query_scan::errors::FRAGMENT_BASIS)).await.unwrap(), local);
    assert!(run(Answer::Empty).await.unwrap().is_empty());
    for code in [rtdb_unit_contract::error::ERASED_UNDER_VIEW, rtdb_fold_persisted::errors::BASIS_RETIRED] {
        assert_eq!(run(Answer::Late(code.clone())).await.unwrap_err().code.name, code.name);
    }
    for code in ["rtdb/erased-under-view", "rtdb/basis-retired"] {
        assert_eq!(run(Answer::Refused(code)).await.unwrap_err().code.name, code);
    }
    assert_eq!(run(Answer::Faulted).await.unwrap_err().code.name, "test/peer-fault");
    assert!(run(Answer::Corrupt).await.is_err(), "a corrupt reply must not be replaced by a local read");
}

#[tokio::test]
async fn a_cold_fragment_sends_selected_fixed_lists_as_arrow() {
    use arrow_array::{Array, cast::AsArray};
    use arrow_schema::DataType;
    use rtdb_query_scan::{ScanFragment, TriePrefix};
    use rtdb_query::evaluate_fragment;

    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 27);
    let store = rtdb_unit_store::memory::writer();
    let width = 1 << 16;
    let selected = Value::FixedSizeList(vec![Value::I64(7)].into());
    let skipped = Value::FixedSizeList(vec![Value::FixedSizeBinary(vec![13; width])].into());
    let mut write = tx(&state, &budget, 0, 10);
    write.put(table(), document(1, selected.clone()), Interval::ALL).unwrap();
    write.put(table(), document(2, skipped), Interval::ALL).unwrap();
    record_fixture_batch(&mut write, 0, 10);
    state.apply(&write.stage().unwrap()).unwrap();
    persist(&state, &store).await;
    let snapshot = state.snapshot();
    let basis = snapshot.tx_basis().unwrap();
    let context = query_context(snapshot, store, true);
    let relation = scan(&context, &["_id", "v"], TemporalFilter::All, at(10), None);
    let rtdb_plan::RelationNode::Scan(scan) = relation.node() else { unreachable!() };
    let mut scan = scan.clone();
    scan.predicates.push(Expr::binary(BinaryOp::NotEq, scan.columns[0].expression(), Expr::Literal(Value::I64(2))));
    let fragment = ScanFragment {
        scan,
        prefix: TriePrefix::new(Vec::new()).unwrap(),
        basis,
        origin: None,
        bounds: rtdb_value::time::TemporalBounds { valid_time: Interval::ALL, system_time: Interval::from_micros(10, 11).unwrap() },
        timezone: "UTC".into(),
    };

    let wire = evaluate_fragment(context, &fragment).await.unwrap();

    let (length, bytes) = wire.as_slice().split_first_chunk::<8>().unwrap();
    assert_eq!(u64::from_be_bytes(*length) as usize, bytes.len());
    assert!(bytes.len() < width);
    let mut reader = rtdb_arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None).unwrap();
    let batch = reader.next().unwrap().unwrap();
    assert_eq!(batch.num_rows(), 1);
    assert!(reader.next().is_none());
    let schema = batch.schema();
    let field = schema.field(1);
    assert_eq!(field.metadata()["rtdb.fragment.column"], "arrow");
    assert!(matches!(field.data_type(), DataType::FixedSizeList(_, 1)));
    let list = batch.column(1).as_fixed_size_list();
    let storage_union = list.values().as_union();
    let DataType::Union(legs, _) = storage_union.data_type() else { unreachable!() };
    let wide = legs.iter().find(|(_, field)| field.data_type() == &DataType::FixedSizeBinary(width as i32)).unwrap().0;
    assert!(storage_union.child(wide).is_empty());
    assert_eq!(read_value(field, list, 0).unwrap(), selected);
}

#[tokio::test]
async fn a_fragment_filters_visible_versions_before_copying_wide_payloads() {
    use rtdb_query_scan::{ScanFragment, TriePrefix};
    use rtdb_query::evaluate_fragment;

    let state = PartitionState::empty(TrieConfig::new(32, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let writes = MemoryBudget::new(1 << 27);
    let row = |id, value, payload: String| {
        let mut row = document(id, value);
        row.insert("payload".into(), Value::Utf8(payload));
        row
    };
    let bounded = Interval::from_micros(0, 100).unwrap();
    let mut first = tx(&state, &writes, 0, 100);
    first.put(table(), row(1, Value::Utf8("keep".into()), "original".into()), bounded).unwrap();
    first.put(table(), row(2, Value::Utf8("reject".into()), "x".repeat(2 << 20)), Interval::ALL).unwrap();
    first.put(table(), row(3, Value::Null, "x".repeat(2 << 20)), Interval::ALL).unwrap();
    state.apply(&first.stage().unwrap()).unwrap();
    let mut second = tx(&state, &writes, 1, 200);
    second.put(table(), row(1, Value::Utf8("reject".into()), "x".repeat(2 << 20)), Interval::ALL).unwrap();
    second.put(table(), row(2, Value::Utf8("keep".into()), "replacement".into()), bounded).unwrap();
    state.apply(&second.stage().unwrap()).unwrap();

    let snapshot = state.snapshot();
    let basis = snapshot.tx_basis().unwrap();
    let database = DatabaseSnapshot::new(vec![rtdb_fold_persisted::read::over_bare_snapshot(snapshot)], Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    let context = QueryContext::new(catalog, MemoryBudget::new(1 << 19), Timestamp(50), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &CancellationToken::new()).unwrap();
    let relation = scan(&context, &["v", "_id", "payload", "_system_from", "_valid_to"], at(50), at(200), None);
    let rtdb_plan::RelationNode::Scan(source) = relation.node() else { unreachable!() };
    let predicates = [
        Expr::binary(BinaryOp::Eq, source.columns[0].expression(), Expr::Literal(Value::Utf8("keep".into()))),
        Expr::binary(BinaryOp::Eq, source.columns[4].expression(), Expr::Literal(timestamp(100))),
    ];

    for predicate in predicates {
        let mut source = source.clone();
        source.predicates = vec![predicate];
        for (system, id, payload) in [(100, 1, "original"), (200, 2, "replacement")] {
            let fragment = ScanFragment {
                scan: source.clone(), prefix: TriePrefix::new(Vec::new()).unwrap(), basis, origin: None,
                bounds: rtdb_value::time::TemporalBounds {
                    valid_time: Interval::from_micros(50, 51).unwrap(), system_time: Interval::from_micros(system, system + 1).unwrap(),
                },
                timezone: "UTC".into(),
            };
            let wire = evaluate_fragment(Arc::clone(&context), &fragment).await.unwrap();
            let (length, bytes) = wire.as_slice().split_first_chunk::<8>().unwrap();
            assert_eq!(u64::from_be_bytes(*length) as usize, bytes.len());
            let mut reader = rtdb_arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None).unwrap();
            let batch = reader.next().unwrap().unwrap();
            assert_eq!(batch.num_rows(), 1);
            assert!(reader.next().is_none());
            let values = batch.schema_ref().fields().iter().zip(batch.columns())
                .map(|(field, column)| read_value(field, column.as_ref(), 0)).collect::<Result<Vec<_>>>().unwrap();
            assert_eq!(values, [Value::Utf8("keep".into()), Value::I64(id), Value::Utf8(payload.into()), timestamp(system), timestamp(100)]);
        }
    }
}

#[tokio::test]
async fn a_delegated_predicate_preserves_short_circuit_and_reached_errors() {
    use rtdb_query_scan::{ScanFragment, TriePrefix};
    use rtdb_query::evaluate_fragment;

    let state = PartitionState::empty(TrieConfig::new(32, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let writes = MemoryBudget::new(1 << 24);
    let mut write = tx(&state, &writes, 0, 10);
    write.put(table(), document(1, Value::I64(0)), Interval::ALL).unwrap();
    write.put(table(), document(2, Value::I64(5)), Interval::ALL).unwrap();
    state.apply(&write.stage().unwrap()).unwrap();
    let snapshot = state.snapshot();
    let basis = snapshot.tx_basis().unwrap();
    let context = query_context(snapshot, rtdb_unit_store::memory::writer(), false);
    let relation = scan(&context, &["v", "_id"], at(50), at(10), None);
    let rtdb_plan::RelationNode::Scan(source) = relation.node() else { unreachable!() };
    let value = source.columns[0].expression();
    let zero = Expr::Literal(Value::I64(0));
    let quotient = Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(10)), value.clone());
    let check = Expr::binary(BinaryOp::Gt, quotient, zero.clone());
    let predicate = |op| Expr::binary(BinaryOp::And, Expr::binary(op, value.clone(), zero.clone()), check.clone());
    let mut fragment = ScanFragment {
        scan: source.clone(), prefix: TriePrefix::new(Vec::new()).unwrap(), basis, origin: None,
        bounds: rtdb_value::time::TemporalBounds { valid_time: Interval::ALL, system_time: Interval::from_micros(10, 11).unwrap() },
        timezone: "UTC".into(),
    };
    fragment.scan.predicates = vec![predicate(BinaryOp::NotEq)];
    let wire = evaluate_fragment(Arc::clone(&context), &fragment).await.unwrap();
    let (length, bytes) = wire.as_slice().split_first_chunk::<8>().unwrap();
    assert_eq!(u64::from_be_bytes(*length) as usize, bytes.len());
    let mut reader = rtdb_arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None).unwrap();
    let batch = reader.next().unwrap().unwrap();
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(read_value(batch.schema_ref().field(0), batch.column(0).as_ref(), 0).unwrap(), Value::I64(5));
    assert!(reader.next().is_none());

    fragment.scan.predicates = vec![predicate(BinaryOp::GtEq)];
    assert_eq!(evaluate_fragment(context, &fragment).await.unwrap_err().code.name, "rtdb.lang/division-by-zero");
}

#[tokio::test]
async fn scan_trace_distinguishes_decoded_pages_from_surviving_payload() {
    let state = PartitionState::empty(TrieConfig::new(32, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let writes = MemoryBudget::new(1 << 27);
    let store = rtdb_unit_store::memory::writer();
    let width = 1 << 16;
    let mut ids = [1, 2, 3];
    ids.sort_by_key(|id| iid(&EntityId::Integer(*id)));
    let row = |id, value, payload| {
        let mut doc = document(id, Value::I64(value));
        doc.insert("payload".into(), Value::Utf8(payload));
        doc
    };
    let mut write = tx(&state, &writes, 0, 10);
    write.put(table(), row(ids[0], 5, "first".into()), Interval::ALL).unwrap();
    state.apply(&write.stage().unwrap()).unwrap();
    let mut write = tx(&state, &writes, 1, 20);
    for (id, value, payload) in [(ids[1], 0, "x".repeat(width)), (ids[2], 6, "last".into())] {
        write.put(table(), row(id, value, payload), Interval::ALL).unwrap();
    }
    state.apply(&write.stage().unwrap()).unwrap();
    persist(&state, &store).await;

    let context = query_context(state.snapshot(), store, false);
    let (tracer, mut receiver) = rtdb_observe::recording::trace_recording(32, true, true).unwrap();
    let context = traced(&context, tracer.clone());
    let relation = scan(&context, &["v", "payload", "_system_from"], TemporalFilter::All, TemporalFilter::All, None);
    let rtdb_plan::RelationNode::Scan(source) = relation.node() else { unreachable!() };
    let relation = |position: usize, op, value| {
        let mut source = source.clone();
        source.predicates = vec![Expr::binary(op, source.columns[position].expression(), Expr::Literal(value))];
        Arc::new(Relation::scan(source).unwrap())
    };
    let first = vec![Value::I64(5), Value::Utf8("first".into()), timestamp(10)];
    let last = vec![Value::I64(6), Value::Utf8("last".into()), timestamp(20)];
    for _ in 0..2 {
        let query = relation(2, BinaryOp::Eq, timestamp(10));
        assert_eq!(collect(query, Arc::clone(&context)).await.unwrap(), [first.clone()]);
    }
    let sparse = relation(0, BinaryOp::GtEq, Value::I64(5));
    assert_eq!(collect(sparse, context).await.unwrap(), [first, last]);
    tracer.close();
    let mut counts = Vec::new();
    while let Some(span) = receiver.next().await {
        if span.name == "query.cursor.scan.public.docs" {
            let attributes: BTreeMap<_, _> = span.attributes().collect();
            counts.push((attributes["cursor.scan.decoded_bytes"].parse::<usize>().unwrap(),
                attributes["cursor.scan.gathered_bytes"].parse::<usize>().unwrap()));
        }
    }
    let [(cold, gathered), (warm, gathered_again), (sparse_decoded, sparse_gathered)] = counts.as_slice() else {
        panic!("Expected cold, warm and sparse scan spans: {counts:?}");
    };
    assert!(*cold >= width);
    assert_eq!(warm, cold, "independent scans decode their own pages");
    assert_eq!(*gathered, size_of::<i64>());
    assert_eq!(gathered_again, gathered);
    assert!(*sparse_decoded >= width);
    assert!((2 * size_of::<i64>() + 1..width).contains(sparse_gathered));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delegated_scan_keeps_its_snapshot_until_cancelled_provider_reads_drain() {
    use rtdb_query_scan::{ScanFragment, TriePrefix};
    use rtdb_query::evaluate_fragment;
    use rtdb_blob::BlobStore;
    use rtdb_blob::{IoRegion, ReadContext};
    use rtdb_unit_store::memory::MemoryUnits;
    use std::{sync::{Mutex, mpsc}, time::Duration};
    use tokio::sync::oneshot;

    struct ReadGate { started: oneshot::Sender<()>, finish: mpsc::Receiver<()> }
    /// Holds the first ranged read that reaches the leaf on `io` until the test lets it finish, under the context the
    /// reader passed it.
    struct Paused {
        inner: Arc<dyn BlobStore>,
        io: Arc<IoRegion>,
        gate: Arc<Mutex<Option<ReadGate>>>,
    }

    #[async_trait::async_trait]
    impl BlobStore for Paused {
        fn namespace(&self) -> &rtdb_blob::NamespaceId { self.inner.namespace() }
        async fn create(&self, key: &ObjectKey, bytes: bytes::Bytes) -> rtdb_unit_contract::Result<rtdb_blob::CreateOutcome> { self.inner.create(key, bytes).await }
        async fn replace(&self, key: &ObjectKey, tag: &rtdb_blob::Tag, bytes: bytes::Bytes) -> rtdb_unit_contract::Result<rtdb_blob::ReplaceOutcome> { self.inner.replace(key, tag, bytes).await }
        async fn delete_tagged(&self, key: &ObjectKey, tag: &rtdb_blob::Tag) -> rtdb_unit_contract::Result<rtdb_blob::DeleteOutcome> { self.inner.delete_tagged(key, tag).await }
        async fn read(&self, key: &ObjectKey, range: Option<std::ops::Range<u64>>, ctx: &ReadContext) -> rtdb_unit_contract::Result<bytes::Bytes> {
            let ranged = range.is_some();
            let bytes = self.inner.read(key, range, ctx).await?;
            let gate = if ranged { self.gate.lock().unwrap().take() } else { None };
            let Some(gate) = gate else { return Ok(bytes) };
            self.io.run(ctx, move || {
                let _ = gate.started.send(());
                let _ = gate.finish.recv();
                Ok(bytes)
            }).await
        }
        async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> rtdb_unit_contract::Result<rtdb_blob::BlobMeta> { self.inner.head(key, ctx).await }
        async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> rtdb_unit_contract::Result<Option<(bytes::Bytes, rtdb_blob::Tag)>> { self.inner.get_tagged(key, ctx).await }
        async fn list_page(&self, prefix: Option<&ObjectKey>, continuation: Option<&rtdb_blob::ListContinuation>, limit: usize, ctx: &ReadContext) -> rtdb_unit_contract::Result<rtdb_blob::ListPage> {
            self.inner.list_page(prefix, continuation, limit, ctx).await
        }
        async fn stage(&self, key: &ObjectKey, payload: rtdb_blob::StagePayload) -> rtdb_unit_contract::Result<rtdb_blob::UploadToken> { self.inner.stage(key, payload).await }
        async fn complete(&self, token: &rtdb_blob::UploadToken) -> rtdb_unit_contract::Result<rtdb_blob::CreateOutcome> { self.inner.complete(token).await }
        async fn abort(&self, token: &rtdb_blob::UploadToken) -> rtdb_unit_contract::Result<rtdb_blob::AbortOutcome> { self.inner.abort(token).await }
        async fn completed(&self, token: &rtdb_blob::UploadToken) -> rtdb_unit_contract::Result<Option<rtdb_blob::BlobMeta>> { self.inner.completed(token).await }
        fn certifies_tagged_absence(&self) -> bool { true }
    }

    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let memory = MemoryBudget::new(1 << 27);
    let units = MemoryUnits::new();
    let mut put = tx(&state, &memory, 0, 10);
    put.put(table(), document(1, Value::Utf8("captured".into())), Interval::ALL).unwrap();
    record_fixture_batch(&mut put, 0, 10);
    state.apply(&put.stage().unwrap()).unwrap();
    persist(&state, units.writer()).await;
    let snapshot = state.snapshot();
    let basis = snapshot.tx_basis().unwrap();
    let io = IoRegion::new(rtdb_effects::system::monotonic());
    let (started, reading) = oneshot::channel();
    let (resume, finish) = mpsc::channel();
    let gate = Arc::new(Mutex::new(Some(ReadGate { started, finish })));
    let store = Arc::new(units.reader(|inner| Arc::new(Paused { inner, io: Arc::clone(&io), gate }) as Arc<dyn BlobStore>));
    let database = DatabaseSnapshot::new(vec![rtdb_fold_persisted::read::over_bare_snapshot(snapshot)], Arc::new(BufferPool::new(store, 1 << 26, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    let cancellation = CancellationToken::new();
    let context = QueryContext::new(catalog, memory, Timestamp(50), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &cancellation).unwrap();
    let relation = scan(&context, &["v", "_id"], TemporalFilter::All, at(10), None);
    let rtdb_plan::RelationNode::Scan(scan) = relation.node() else { unreachable!() };
    let mut scan = scan.clone();
    scan.predicates = vec![Expr::binary(BinaryOp::Eq, scan.columns[0].expression(), Expr::Literal(Value::Utf8("captured".into())))];
    let fragment = ScanFragment {
        scan,
        prefix: TriePrefix::new(Vec::new()).unwrap(),
        basis,
        origin: None,
        bounds: rtdb_value::time::TemporalBounds { valid_time: Interval::ALL, system_time: Interval::from_micros(10, 11).unwrap() },
        timezone: "UTC".into(),
    };
    let lifetime = Arc::downgrade(&context);
    let request = tokio::spawn(async move { evaluate_fragment(context, &fragment).await });
    tokio::time::timeout(Duration::from_secs(5), reading).await.unwrap().unwrap();
    cancellation.cancel();
    let error = tokio::time::timeout(Duration::from_secs(5), request).await.unwrap().unwrap().unwrap_err();
    assert_eq!(error.code.name, "rtdb.query-operators/query-cancelled");
    assert!(lifetime.upgrade().is_some(), "the admitted provider read must retain the fragment snapshot");
    resume.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), io.close_and_wait()).await.unwrap();
    assert!(lifetime.upgrade().is_none());
}

#[tokio::test]
async fn live_unsigned_cells_open_signed_while_native_metadata_rejects_unsigned_storage() {
    let budget = MemoryBudget::new(1 << 27);
    let state = PartitionState::empty(TrieConfig::new(32, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let mut transaction = tx(&state, &budget, 0, 0);
    transaction.put(table(), document(1, Value::Struct(StructFields::from([("scalar".into(), Value::U64(u64::MAX)), ("list".into(), Value::list(vec![Value::U8(255)]))]))), Interval::from_micros(0, i64::MAX).unwrap()).unwrap();
    state.apply(&transaction.stage().unwrap()).unwrap();
    let physical = state.value().snapshot().column_types(&table())["v"].clone();
    let store = rtdb_unit_store::memory::writer();
    let live = state.value().snapshot();
    let error = rtdb_format::columns::type_to_proto(&physical).unwrap_err();
    assert_eq!(error.category(), rtdb_value::error::AnomalyCategory::Unsupported);
    assert_eq!(error.code.name, "rtdb.format/col-meta-unsigned-int");
    assert_eq!(error.message.as_deref(), Some("unsigned ints"));
    {
        let context = query_context(live, Arc::clone(&store), false);
        let relation = scan(&context, &["v"], TemporalFilter::Default, TemporalFilter::Default, None);
        let mut cursor = PreparedQuery::new(relation).unwrap().execute(context, vec![]).await.unwrap();
        assert_eq!(cursor.schema().fields()[0].data_type, physical);
        assert_eq!(cursor.runtime_schema().fields()[0].data_type, rtdb_columnar::execution_type(&physical));
        let page = cursor.next_batch().await.unwrap().unwrap();
        assert_eq!(read_value(page.as_record_batch().schema().field(0), page.as_record_batch().column(0).as_ref(), 0).unwrap(), Value::Struct(StructFields::from([("scalar".into(), Value::I64(-1)), ("list".into(), Value::list(vec![Value::I8(-1)]))])));
    }
    assert_eq!(state.value().snapshot().column_types(&table())["v"], physical);
}

#[tokio::test]
async fn compressed_trie_metadata_and_pages_preserve_history_and_release_decode_charges() {
    use rtdb_format::ipc::ArrowFile;
    use rtdb_arrow_ipc::writer::{FileWriter, IpcWriteOptions};
    let state = PartitionState::empty(TrieConfig::new(32, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let memory = MemoryBudget::new(1 << 27);
    for (id, time, value) in [(0, 10, "old"), (1, 20, "new")] {
        let mut transaction = tx(&state, &memory, id, time);
        transaction.put(table(), document(1, Value::Utf8(value.into())), Interval::ALL).unwrap();
        state.apply(&transaction.stage().unwrap()).unwrap();
    }
    let original = rtdb_unit_store::memory::writer();
    let key = persist(&state, &original).await;
    let snapshot = state.snapshot();
    let trie = snapshot.trie_catalog().trie(&table(), &key).unwrap();
    let data = original.read_object(&trie.data_key(), ObjectRead::Whole).await.unwrap();
    let metadata = original.read_object(&trie.metadata_key(), ObjectRead::Whole).await.unwrap();
    for codec in [rtdb_arrow_ipc::CompressionType::LZ4_FRAME, rtdb_arrow_ipc::CompressionType::ZSTD] {
        let store = rtdb_unit_store::memory::writer();
        let compress = |bytes: &bytes::Bytes| {
            let mut reader = ArrowFile::open(Arc::from(bytes.as_ref()), None).unwrap();
            let options = IpcWriteOptions::default().try_with_compression(Some(codec)).unwrap();
            let mut writer = FileWriter::try_new_with_options(Vec::new(), &reader.schema(), options).unwrap();
            for page in 0..reader.page_count() { writer.write(&reader.read_page(page).unwrap()).unwrap(); }
            writer.finish().unwrap();
            bytes::Bytes::from(writer.into_inner().unwrap())
        };
        let compressed_data = compress(&data);
        let metadata_file = rtdb_format::metadata::MetadataFile::read_reader(std::io::Cursor::new(metadata.clone())).unwrap();
        let metadata = fixture_metadata(&compressed_data, metadata_file);
        let compressed = publish_fixture_trie(&store, &key, compressed_data, compress(&metadata), trie.metadata.clone(), None).await;
        let catalog = snapshot.trie_catalog().with_live_tries(table(), [compressed]).unwrap();
        let snapshot = snapshot.clone().with_trie_catalog(Arc::new(catalog)).with_system_time_cap(None).unwrap();
        for (time, expected) in [(15, "old"), (25, "new")] {
            let context = query_context(snapshot.clone(), Arc::clone(&store), false);
            let relation = scan(&context, &["v"], TemporalFilter::All, at(time), None);
            assert_eq!(collect(relation, Arc::clone(&context)).await.unwrap(), vec![vec![Value::Utf8(expected.into())]]);
            assert_eq!(context.memory.used_bytes(), 0);
        }
        if codec == rtdb_arrow_ipc::CompressionType::LZ4_FRAME {
            let database = DatabaseSnapshot::new(vec![rtdb_fold_persisted::read::over_bare_snapshot(snapshot.clone())], Arc::new(BufferPool::new(store, 1 << 26, rtdb_effects::system::monotonic())), rtdb_query::open_source);
            let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
            let budget = MemoryBudget::new(64 << 20);
            let context = QueryContext::new(catalog, Arc::clone(&budget), Timestamp(50), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &CancellationToken::new()).unwrap();
            let relation = scan(&context, &["v"], TemporalFilter::All, at(25), None);
            assert_eq!(collect(relation, context).await.unwrap_err().code.name, "rtdb/memory-budget-exceeded");
            assert_eq!(budget.used_bytes(), 0);
        }
    }
}

#[tokio::test]
async fn historical_trie_recency_beyond_chrono_range_remains_queryable() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let memory = MemoryBudget::new(1 << 27);
    let store = rtdb_unit_store::memory::writer();
    let mut transaction = tx(&state, &memory, 0, 10);
    transaction.put(table(), document(1, Value::Utf8("wide recency".into())), Interval::ALL).unwrap();
    state.apply(&transaction.stage().unwrap()).unwrap();
    persist(&state, &store).await;
    let value = state.value();
    let original = value.trie_catalog().current_tries(&table())[0].clone();
    let key: TrieKey = "l02-r2800000103-b00".parse().unwrap();
    let data = store.read_object(&original.data_key(), ObjectRead::Whole).await.unwrap();
    let metadata = store.read_object(&original.metadata_key(), ObjectRead::Whole).await.unwrap();
    let trie = publish_fixture_trie(&store, &key, data, metadata, original.metadata, None).await;
    let catalog = TrieCatalog::default().with_live_tries(table(), [trie]).unwrap();
    let snapshot = Snapshot::new(Arc::new(catalog), Arc::clone(value.table_catalog()), Arc::clone(value.live()), rtdb_keys::memory::lineage_keys());
    for bypass in [false, true] {
        let context = query_context(snapshot.clone(), Arc::clone(&store), bypass);
        assert_eq!(collect(scan(&context, &["v"], TemporalFilter::All, TemporalFilter::All, None), context).await.unwrap(), vec![vec![Value::Utf8("wide recency".into())]]);
    }
}

#[tokio::test]
async fn trie_stats_admits_java_maximum_recency_with_date32_narrowing() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let memory = MemoryBudget::new(1 << 27);
    let mut transaction = tx(&state, &memory, 0, 10);
    transaction.put(table(), document(1, Value::I64(1)), Interval::ALL).unwrap();
    state.apply(&transaction.stage().unwrap()).unwrap();
    use rtdb_catalog::proto::publication;
    use rtdb_storage_encoding::object::PhysicalObjectName;

    let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
    let object = |sequence| Some(publication::PhysicalObject {
        name: Some(PhysicalObjectName { sequence, ..producer }.history_name().into()),
        length: Some(0),
        ..Default::default()
    });
    let trie = CatalogTrie::published(&publication::File {
        trie_key: Some("l02-r9999999991231-b00".into()),
        data: object(1),
        metadata: object(2),
        ..Default::default()
    }).unwrap();
    state.replace_live_tries(table(), [trie]).unwrap();
    let context = query_context(state.value().snapshot(), rtdb_unit_store::memory::writer(), false);
    let relation = system_scan(&context, "trie_stats", &["recency"]);
    assert_eq!(collect(relation, context).await.unwrap(), vec![vec![Value::DateDay(169_560_311)]]);
}

#[tokio::test]
async fn live_catalog_shows_staged_columns_before_applied_columns_and_respects_l0_coverage() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let memory = MemoryBudget::new(1 << 27);
    let mut applied = tx(&state, &memory, 0, 10);
    applied.put(table(), StructFields::from([("_id".into(), Value::I64(1)), ("applied".into(), Value::I64(10))]), Interval::ALL).unwrap();
    state.apply(&applied.stage().unwrap()).unwrap();
    let mut pending = tx(&state, &memory, 1, 20);
    pending.put(table(), StructFields::from([("_id".into(), Value::I64(2)), ("staged".into(), Value::I64(20))]), Interval::ALL).unwrap();
    let staged = [Arc::new(pending.stage().unwrap())];
    let uncovered = state.value().snapshot().with_staged(&staged).unwrap();
    let store = rtdb_unit_store::memory::writer();
    persist(&state, &store).await;
    let covered = state.value().snapshot().with_staged(&staged).unwrap();

    for (snapshot, row_count, columns) in [
        (uncovered, 2, &["_id", "staged", "_id", "applied"][..]),
        (covered, 1, &["_id", "staged"][..]),
    ] {
        let context = query_context(snapshot, Arc::clone(&store), false);
        let docs = Value::Utf8("docs".into());
        let counts = collect(system_scan(&context, "live_tables", &["table_name", "row_count"]), Arc::clone(&context)).await.unwrap();
        let live_rows: Vec<_> = counts.into_iter().filter(|row| row[0] == docs).collect();
        assert_eq!(live_rows, [vec![docs.clone(), Value::I64(row_count)]]);

        let names = collect(system_scan(&context, "live_columns", &["table_name", "col_name"]), context).await.unwrap();
        let live_columns: Vec<_> = names.into_iter().filter(|row| row[0] == docs).map(|mut row| row.remove(1)).collect();
        assert_eq!(live_columns, columns.iter().map(|name| Value::Utf8((*name).into())).collect::<Vec<_>>());
    }
}

#[tokio::test]
async fn live_catalog_omits_tables_whose_live_rows_are_all_flushed() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let memory = MemoryBudget::new(1 << 27);
    let mut applied = tx(&state, &memory, 0, 10);
    applied.put(table(), StructFields::from([("_id".into(), Value::I64(1)), ("applied".into(), Value::I64(10))]), Interval::ALL).unwrap();
    state.apply(&applied.stage().unwrap()).unwrap();
    let store = rtdb_unit_store::memory::writer();
    persist(&state, &store).await;
    let context = query_context(state.value().snapshot(), store, false);
    let docs = Value::Utf8("docs".into());
    let tables = collect(system_scan(&context, "live_tables", &["table_name"]), Arc::clone(&context)).await.unwrap();
    assert!(!tables.iter().any(|row| row[0] == docs), "{tables:?}");
    let columns = collect(system_scan(&context, "live_columns", &["table_name"]), context).await.unwrap();
    assert!(!columns.iter().any(|row| row[0] == docs), "{columns:?}");
}

fn with_predicate(relation: Arc<Relation>, predicate: impl FnOnce(&Scan) -> Expr) -> Arc<Relation> {
    let rtdb_plan::RelationNode::Scan(scan) = relation.node() else { unreachable!() };
    let mut scan = scan.clone();
    scan.predicates = vec![predicate(&scan)];
    Arc::new(Relation::scan(scan).unwrap())
}

#[tokio::test]
async fn an_id_written_into_a_partition_is_point_read_through_a_later_snapshot_of_the_database() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let memory = MemoryBudget::new(1 << 27);
    let store = rtdb_unit_store::memory::writer();
    let mut write = tx(&state, &memory, 0, 10);
    write.put(table(), document(7, Value::I64(70)), Interval::ALL).unwrap();
    state.apply(&write.stage().unwrap()).unwrap();
    let mut write = tx(&state, &memory, 1, 20);
    write.put(table(), document(8, Value::I64(80)), Interval::ALL).unwrap();
    state.apply(&write.stage().unwrap()).unwrap();

    let context = query_context(state.value().snapshot(), store, false);
    let relation = with_predicate(scan(&context, &["_id", "v"], TemporalFilter::Default, TemporalFilter::Default, None),
        |scan| Expr::binary(BinaryOp::Eq, scan.columns[0].expression(), Expr::Literal(Value::I64(7))));
    assert_eq!(collect(relation, context).await.unwrap(), [vec![Value::I64(7), Value::I64(70)]]);
}

fn system_scan(context: &QueryContext, table: &str, columns: &[&str]) -> Arc<Relation> {
    let binding = context.catalog.table(&QualifiedTable { database: "xtdb".into(), table: TableRef::new("xt", table) }).unwrap().unwrap();
    let columns = columns.iter().enumerate().map(|(id, column)| Field {
        id: ColumnId(id as u32), name: (*column).into(), qualifier: None, qualified_only: false, unnamed: false,
        data_type: binding.columns[*column].clone(),
    }).collect();
    Arc::new(Relation::scan(Scan { table: binding, columns, valid_time: TemporalFilter::All, system_time: TemporalFilter::All,
        clamp_valid_time: false, access: rtdb_plan::ScanAccess::default(), predicates: Vec::new(), nullness: Default::default(), includes_expired: false, }).unwrap())
}

fn at(value: i64) -> TemporalFilter { TemporalFilter::At(Box::new(Expr::Literal(timestamp(value)))) }
fn query_context(snapshot: Snapshot, store: Arc<UnitStore>, bypass: bool) -> Arc<QueryContext> {
    let database = DatabaseSnapshot::new(vec![rtdb_fold_persisted::read::over_bare_snapshot(snapshot)], Arc::new(BufferPool::new(store, 1 << 26, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    QueryContext::new(catalog, MemoryBudget::new(1 << 28), Timestamp(50), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions { batch_rows: 2, bypass_temporal_pruning: bypass, ..QueryOptions::default() }, &CancellationToken::new()).unwrap()
}
fn scan(context: &QueryContext, columns: &[&str], valid_time: TemporalFilter, system_time: TemporalFilter, iids: Option<BTreeSet<Iid>>) -> Arc<Relation> {
    let binding = context.catalog.table(&QualifiedTable { database: "xtdb".into(), table: table() }).unwrap().unwrap();
    let fields = columns.iter().enumerate().map(|(id, name)| {
        let data_type = match *name {
            "_iid" => LogicalType::Scalar(ScalarType::FixedSizeBinary(16)),
            "_valid_from" | "_system_from" => LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) }),
            "_valid_to" | "_system_to" => LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) }).maybe(),
            name => binding.columns.get(name).cloned().unwrap_or(LogicalType::Null),
        };
        Field { id: ColumnId(id as u32), name: (*name).into(), qualifier: None, qualified_only: false, unnamed: false, data_type }
    }).collect();
    Arc::new(Relation::scan(Scan { table: binding, columns: fields, valid_time, system_time, clamp_valid_time: false, access: rtdb_plan::ScanAccess::from_points(iids), predicates: Vec::new(), nullness: Default::default(), includes_expired: false, }).unwrap())
}
async fn collect(relation: Arc<Relation>, context: Arc<QueryContext>) -> Result<Vec<Vec<Value>>> {
    collect_rows(PreparedQuery::new(relation)?.execute(context, vec![]).await?).await
}
async fn collect_rows(mut cursor: rtdb_query::QueryCursor) -> Result<Vec<Vec<Value>>> {
    let mut result = Vec::new();
    while let Some(batch) = cursor.next_batch().await? {
        for row in 0..batch.as_record_batch().num_rows() {
            result.push(batch.as_record_batch().schema().fields().iter().enumerate().map(|(column, field)| read_value(field, batch.as_record_batch().column(column).as_ref(), row)).collect::<Result<_>>()?);
        }
    }
    Ok(result)
}
/// Flushes the live rows as one L0 trie per table, named through the frozen cut, and returns that trie's key.
async fn persist(state: &PartitionState, store: &Arc<UnitStore>) -> TrieKey {
    test_storage::persist(state, store, Pages::Single, false).await
}

fn string_join(context: &QueryContext, value: &str) -> Arc<Relation> {
    use rtdb_plan::{JoinKind, RelationNode, Schema};
    let field = Field { id: ColumnId(100), name: "key".into(), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::Utf8) };
    let left = Arc::new(Relation::new(Schema::new(vec![field.clone()]).unwrap(), RelationNode::Values { rows: vec![vec![Expr::Literal(Value::Utf8(value.into()))]] }).unwrap());
    let right = scan(context, &["v"], TemporalFilter::Default, TemporalFilter::Default, None);
    let condition = Expr::binary(BinaryOp::Eq, field.expression(), right.schema().fields()[0].expression());
    Arc::new(Relation::new(left.schema().concat(right.schema()).unwrap(), RelationNode::Join { left, right, kind: JoinKind::Inner, condition: Some(condition) }).unwrap())
}

#[tokio::test]
async fn computed_projection_reusing_a_column_id_stops_an_inherited_iid_filter() {
    use rtdb_plan::{JoinKind, NamedExpr, RelationNode, Schema};
    let state = PartitionState::empty(TrieConfig::new(32, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let memory = MemoryBudget::new(1 << 27);
    let mut transaction = tx(&state, &memory, 0, 1_000);
    transaction.put(table(), document(1, Value::Utf8("original".into())), Interval::ALL).unwrap();
    state.apply(&transaction.stage().unwrap()).unwrap();
    let context = query_context(state.value().snapshot(), rtdb_unit_store::memory::writer(), false);
    let source = scan(&context, &["_id"], TemporalFilter::Default, TemporalFilter::Default, None);
    let field = source.schema().fields()[0].clone();
    let right = Arc::new(source.project(vec![NamedExpr { field: field.clone(), expr: Expr::Literal(Value::I64(2)) }]).unwrap());
    let build = Field { id: ColumnId(100), name: "key".into(), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::I64) };
    let left = Arc::new(Relation::new(Schema::new(vec![build.clone()]).unwrap(), RelationNode::Values { rows: vec![vec![Expr::Literal(Value::I64(2))]] }).unwrap());
    let condition = Expr::binary(BinaryOp::Eq, build.expression(), field.expression());
    let join = Arc::new(Relation::new(left.schema().concat(right.schema()).unwrap(), RelationNode::Join { left, right, kind: JoinKind::Inner, condition: Some(condition) }).unwrap());
    assert_eq!(collect(join, Arc::clone(&context)).await.unwrap(), [vec![Value::I64(2), Value::I64(2)]]);
    assert_eq!(context.memory.used_bytes(), 0); support::assert_spill_released(|| context.spill_bytes()).await;
}

#[tokio::test]
async fn join_bloom_prunes_a_nonmatching_older_page_and_preserves_a_newer_superseder() {
    for newer_superseder in [false, true] {
        let state = PartitionState::empty(TrieConfig::new(32, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
        let memory = MemoryBudget::new(1 << 27); let store = rtdb_unit_store::memory::writer();
        let mut first = tx(&state, &memory, 0, 1_000);
        first.put(table(), document(1, Value::Utf8(if newer_superseder { "match" } else { "absent" }.into())), Interval::ALL).unwrap();
        state.apply(&first.stage().unwrap()).unwrap(); test_storage::persist(&state, &store, Pages::Single, true).await;
        let mut second = tx(&state, &memory, 1, 2_000);
        second.put(table(), document(if newer_superseder { 1 } else { 2 }, Value::Utf8(if newer_superseder { "absent" } else { "match" }.into())), Interval::ALL).unwrap();
        state.apply(&second.stage().unwrap()).unwrap(); test_storage::persist(&state, &store, Pages::Single, true).await;
        let context = query_context(state.value().snapshot(), store, false);
        let (tracer, mut receiver) = rtdb_observe::recording::trace_recording(16, true, true).unwrap();
        let context = traced(&context, tracer.clone());
        let result = collect(string_join(&context, "match"), Arc::clone(&context)).await.unwrap();
        if newer_superseder { assert!(result.is_empty()); }
        else { assert_eq!(result, [vec![Value::Utf8("match".into()), Value::Utf8("match".into())]]); }
        tracer.close();
        let mut scan = None;
        while let Some(span) = receiver.next().await { if span.name == "query.cursor.scan.public.docs" { scan = Some(span); } }
        let scan = scan.unwrap(); let attributes: BTreeMap<_, _> = scan.attributes().collect();
        assert_eq!(attributes["scan_pages_used"], if newer_superseder { "2" } else { "1" });
        assert_eq!(attributes["scan_pages_pruned"], if newer_superseder { "0" } else { "1" });
        support::assert_spill_released(|| context.spill_bytes()).await;
    }
}

#[tokio::test]
async fn join_iid_admission_uses_distinct_keys_and_reports_header_pruning() {
    use rtdb_plan::{JoinKind, RelationNode, Schema};

    let state = PartitionState::empty(TrieConfig::new(32, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let memory = MemoryBudget::new(1 << 27);
    let mut write = tx(&state, &memory, 0, 100);
    for id in 1..=4 {
        write.put(table(), document(id, Value::I64(id)), Interval::ALL).unwrap();
    }
    state.apply(&write.stage().unwrap()).unwrap();

    for (keys, expected, admitted) in [
        (vec![3, 1, 3, 1, 1], vec![1, 3], true),
        (vec![3, 1, 2, 4, 1], vec![1, 2, 3, 4], false),
    ] {
        let context = query_context(state.value().snapshot(), rtdb_unit_store::memory::writer(), false);
        let (tracer, mut receiver) = rtdb_observe::recording::trace_recording(16, true, true).unwrap();
        let context = traced(&context, tracer.clone());
        let probe = scan(&context, &["_id"], TemporalFilter::Default, TemporalFilter::Default, None);
        let field = Field { id: ColumnId(100), name: "key".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64) };
        let condition = Expr::binary(BinaryOp::Eq, probe.schema().fields()[0].expression(), field.expression());
        let build = Arc::new(Relation::new(Schema::new(vec![field]).unwrap(), RelationNode::Values {
            rows: keys.into_iter().map(|key| vec![Expr::Literal(Value::I64(key))]).collect(),
        }).unwrap());
        let join = Arc::new(Relation::join(probe, build, JoinKind::Semi, Some(condition)).unwrap());
        let mut rows = collect(join, context).await.unwrap();
        rows.sort_by_key(|row| match row.as_slice() {
            [Value::I64(id)] => *id,
            _ => panic!("Expected one integer ID per probe row"),
        });
        assert_eq!(rows, expected.into_iter().map(|id| vec![Value::I64(id)]).collect::<Vec<_>>());

        tracer.close();
        let mut scan_span = None;
        while let Some(span) = receiver.next().await {
            if span.name == "query.cursor.scan.public.docs" { scan_span = Some(span); }
        }
        let scan_span = scan_span.unwrap();
        let attributes: BTreeMap<_, _> = scan_span.attributes().collect();
        assert_eq!(attributes["cursor.join_filter.build_distinct_keys"], if admitted { "2" } else { "4" });
        assert_eq!(attributes["cursor.join_filter.build_distinct_keys_complete"], if admitted { "1" } else { "0" });
        assert_eq!(attributes["cursor.join_filter.admitted_iids"], if admitted { "2" } else { "0" });
        if admitted {
            assert_eq!(attributes["cursor.join_filter.checked_headers"], "4");
            assert_eq!(attributes["cursor.join_filter.rejected_headers"], "2");
        } else {
            assert!(!attributes.contains_key("cursor.join_filter.checked_headers"));
            assert!(!attributes.contains_key("cursor.join_filter.rejected_headers"));
        }
    }
}

#[tokio::test]
async fn persisted_join_iid_pushdown_uses_point_read_over_home_tries() {
    use rtdb_plan::{JoinKind, RelationNode, Schema};

    let state = PartitionState::empty(TrieConfig::new(4, 4).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let memory = MemoryBudget::new(1 << 27);
    let store = rtdb_unit_store::memory::writer();
    let mut write = tx(&state, &memory, 0, 100);
    for id in 1..=64 {
        write.put(table(), document(id, Value::I64(id * 10)), Interval::ALL).unwrap();
    }
    state.apply(&write.stage().unwrap()).unwrap();
    test_storage::persist(&state, &store, Pages::Indexed, false).await;

    let context = query_context(state.value().snapshot(), store, false);
    let (tracer, mut receiver) = rtdb_observe::recording::trace_recording(32, true, true).unwrap();
    let context = traced(&context, tracer.clone());
    let probe = scan(&context, &["_id", "v"], TemporalFilter::Default, TemporalFilter::Default, None);
    let field = Field {
        id: ColumnId(100),
        name: "key".into(),
        qualifier: None,
        qualified_only: false,
        unnamed: false,
        data_type: LogicalType::Scalar(ScalarType::I64),
    };
    let condition = Expr::binary(BinaryOp::Eq, probe.schema().fields()[0].expression(), field.expression());
    let build = Arc::new(Relation::new(Schema::new(vec![field]).unwrap(), RelationNode::Values {
        rows: [3i64, 1, 999].into_iter().map(|key| vec![Expr::Literal(Value::I64(key))]).collect(),
    }).unwrap());
    let join = Arc::new(Relation::join(probe, build, JoinKind::Semi, Some(condition)).unwrap());
    let mut rows = collect(join, Arc::clone(&context)).await.unwrap();
    rows.sort_by_key(|row| match row.as_slice() {
        [Value::I64(id), Value::I64(_)] => *id,
        _ => panic!("Expected (_id, v) row"),
    });
    assert_eq!(rows, vec![vec![Value::I64(1), Value::I64(10)], vec![Value::I64(3), Value::I64(30)]]);

    tracer.close();
    let mut scan_span = None;
    while let Some(span) = receiver.next().await {
        if span.name == "query.cursor.scan.public.docs" { scan_span = Some(span); }
    }
    let scan_span = scan_span.unwrap();
    let attributes: BTreeMap<_, _> = scan_span.attributes().collect();
    assert_eq!(attributes["cursor.join_filter.admitted_iids"], "3");
    let pages_used: u64 = attributes["scan_pages_used"].parse().unwrap();
    assert!(pages_used <= 2, "expected point read to visit at most 2 pages, got {pages_used}");
    support::assert_spill_released(|| context.spill_bytes()).await;
}

#[tokio::test]
async fn tracing_scan_reports_only_consulted_files_pages_and_loaded_rows() {
    let state = PartitionState::empty(TrieConfig::new(32, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let memory = MemoryBudget::new(1 << 27);
    let store = rtdb_unit_store::memory::writer();
    let mut first = tx(&state, &memory, 0, 100);
    first.put(table(), document(1, Value::I64(1)), Interval::ALL).unwrap();
    state.apply(&first.stage().unwrap()).unwrap(); persist(&state, &store).await;
    let context = query_context(state.value().snapshot(), store, false);
    let (tracer, mut receiver) = rtdb_observe::recording::trace_recording(16, true, true).unwrap();
    let context = traced(&context, tracer.clone());
    let relation = scan(&context, &["v"], TemporalFilter::All, TemporalFilter::All, None);
    assert_eq!(collect(relation, context).await.unwrap(), vec![vec![Value::I64(1)]]);
    tracer.close();
    let mut scan = None; while let Some(span) = receiver.next().await { if span.name == "query.cursor.scan.public.docs" { scan = Some(span); } }
    let scan = scan.unwrap(); let attributes: BTreeMap<_, _> = scan.attributes().collect();
    assert_eq!(attributes["scan_db"], "xtdb"); assert_eq!(attributes["scan_source"], "public.docs");
    assert_eq!(attributes["scan_files_used"], "1"); assert_eq!(attributes["scan_files_pruned"], "0");
    assert_eq!(attributes["scan_pages_used"], "1"); assert_eq!(attributes["scan_pages_pruned"], "0");
    assert_eq!(attributes["scan_rows_read"], "1");
}

#[tokio::test]
async fn persisted_and_live_history_resolves_before_value_filtering() {
    let state = PartitionState::empty(TrieConfig::new(2, 2).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 27);
    let store = rtdb_unit_store::memory::writer();
    let mut first = tx(&state, &budget, 0, 100);
    first.put(table(), document(1, Value::I64(1)), Interval::from_micros(0, 100).unwrap()).unwrap();
    state.apply(&first.stage().unwrap()).unwrap();
    let pinned = state.value().snapshot();
    persist(&state, &store).await;
    let mut second = tx(&state, &budget, 1, 200);
    second.put(table(), document(1, Value::I64(2)), Interval::from_micros(20, 80).unwrap()).unwrap();
    state.apply(&second.stage().unwrap()).unwrap();
    let current = state.value().snapshot();
    for bypass in [false, true] {
        let context = query_context(current.clone(), Arc::clone(&store), bypass);
        let scan = scan(&context, &["v"], TemporalFilter::Default, TemporalFilter::Default, None);
        assert_eq!(collect(Arc::clone(&scan), Arc::clone(&context)).await.unwrap(), vec![vec![Value::I64(2)]]);
        let predicate = Expr::binary(BinaryOp::Eq, scan.schema().fields()[0].expression(), Expr::Literal(Value::I64(1)));
        assert!(collect(Arc::new(scan.filter(predicate).unwrap()), context).await.unwrap().is_empty());
    }
    let context = query_context(pinned, Arc::clone(&store), false);
    assert_eq!(collect(scan(&context, &["v"], TemporalFilter::Default, TemporalFilter::Default, None), context).await.unwrap(), vec![vec![Value::I64(1)]]);
    let context = query_context(current, store, false);
    let history = scan(&context, &["v", "_valid_from", "_valid_to", "_system_from", "_system_to"], TemporalFilter::All, TemporalFilter::All, None);
    assert_eq!(collect(history, context).await.unwrap(), vec![
        vec![Value::I64(1), timestamp(0), timestamp(20), timestamp(100), Value::Null],
        vec![Value::I64(1), timestamp(20), timestamp(80), timestamp(100), timestamp(200)],
        vec![Value::I64(1), timestamp(80), timestamp(100), timestamp(100), Value::Null],
        vec![Value::I64(2), timestamp(20), timestamp(80), timestamp(200), Value::Null],
    ]);
}

#[tokio::test]
async fn scan_project_and_sort_pages_preserve_patch_history_across_output_batch_sizes() {
    use rtdb_plan::{NamedExpr,RelationNode,Schema,SortExpr};
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let memory = MemoryBudget::new(1 << 27);
    let store = rtdb_unit_store::memory::writer();
    let mut first = tx(&state,&memory,0,100);
    first.put(table(),document(1,Value::I64(1)),Interval::from_micros(10,20).unwrap()).unwrap();
    state.apply(&first.stage().unwrap()).unwrap();persist(&state,&store).await;
    let mut second = tx(&state,&memory,1,200);
    second.put(table(),document(1,Value::I64(2)),Interval::from_micros(30,40).unwrap()).unwrap();
    state.apply(&second.stage().unwrap()).unwrap();
    for batch_rows in [1,2,1024] {
        let database = DatabaseSnapshot::new(vec![rtdb_fold_persisted::read::over_bare_snapshot(state.value().snapshot())], Arc::new(BufferPool::new(Arc::clone(&store) as Arc<UnitStore>,1 << 26, rtdb_effects::system::monotonic())), rtdb_query::open_source);
        let catalog = CatalogSnapshot::new("xtdb",BTreeMap::from([("xtdb".into(),database)])).unwrap();
        let context = QueryContext::new(catalog,MemoryBudget::new(1 << 28),Timestamp(0),"UTC", rtdb_domain::scope::ScopeFilter::Database,QueryOptions { batch_rows,sort_memory_bytes: 4096,..Default::default() },&CancellationToken::new()).unwrap();
        let source = scan(&context,&["_iid","_valid_from","_valid_to","v"],TemporalFilter::All,TemporalFilter::Default,None);
        let source = Arc::new(source.clone().sort(vec![SortExpr { expr: source.schema().fields()[0].expression(),descending: false,nulls_first: false },SortExpr { expr: source.schema().fields()[1].expression(),descending: false,nulls_first: false }]).unwrap());
        let expressions = source.schema().fields().iter().map(|field|NamedExpr { field: field.clone(),expr: field.expression() }).collect();
        let source = Arc::new(source.project(expressions).unwrap());
        let mut fields = source.schema().fields().to_vec();fields[3].data_type = fields[3].data_type.clone().maybe();
        let patch = Arc::new(Relation::new(Schema::new(fields).unwrap(),RelationNode::PatchGaps { input: source,iid: ColumnId(0),valid_from: ColumnId(1),valid_to: ColumnId(2),document: ColumnId(3),from: rtdb_plan::PatchEndpoint::at_timestamp(Timestamp(0)),to: rtdb_plan::PatchEndpoint::at_timestamp(Timestamp(50)) }).unwrap());
        let rows = collect(patch,Arc::clone(&context)).await.unwrap();
        assert_eq!(rows.iter().map(|row|(row[1].clone(),row[2].clone(),row[3].clone())).collect::<Vec<_>>(),[(timestamp(0),timestamp(10),Value::Null),(timestamp(10),timestamp(20),Value::I64(1)),(timestamp(20),timestamp(30),Value::Null),(timestamp(30),timestamp(40),Value::I64(2)),(timestamp(40),timestamp(50),Value::Null)]);
        assert_eq!(context.memory.used_bytes(),0);support::assert_spill_released(|| context.spill_bytes()).await;
    }
}

#[tokio::test]
async fn erase_suppresses_history_before_its_system_time_and_reinsert_starts_new_history() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 27);
    let store = rtdb_unit_store::memory::writer();
    let mut first = tx(&state, &budget, 0, 100);
    first.put(table(), document(1, Value::I64(1)), Interval::ALL).unwrap();
    state.apply(&first.stage().unwrap()).unwrap();
    persist(&state, &store).await;
    let mut erased = tx(&state, &budget, 1, 200);
    erased.erase(table(), &EntityId::Integer(1)).unwrap();
    state.apply(&erased.stage().unwrap()).unwrap();
    for bypass in [false, true] {
        let context = query_context(state.value().snapshot(), Arc::clone(&store), bypass);
        assert!(collect(scan(&context, &["v"], TemporalFilter::All, at(150), None), context).await.unwrap().is_empty());
    }
    persist(&state, &store).await;
    let mut reinsert = tx(&state, &budget, 2, 300);
    reinsert.put(table(), document(1, Value::I64(3)), Interval::ALL).unwrap();
    state.apply(&reinsert.stage().unwrap()).unwrap();
    let context = query_context(state.value().snapshot(), store, false);
    assert_eq!(collect(scan(&context, &["v"], TemporalFilter::All, TemporalFilter::All, None), context).await.unwrap(), vec![vec![Value::I64(3)]]);
}

#[tokio::test]
async fn iid_lookup_and_pruned_scans_match_general_history_across_live_leaves() {
    let state = PartitionState::empty(TrieConfig::new(1, 2).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 27);
    let store = rtdb_unit_store::memory::writer();
    let mut write = tx(&state, &budget, 0, 100);
    for id in 0..20 { write.put(table(), document(id, Value::I64(id)), Interval::ALL).unwrap(); }
    state.apply(&write.stage().unwrap()).unwrap();
    let snapshot = state.value().snapshot();
    let wanted = BTreeSet::from([iid(&EntityId::Integer(7)), iid(&EntityId::Integer(11))]);
    let context = query_context(snapshot.clone(), Arc::clone(&store), false);
    let fast = collect(scan(&context, &["_iid", "v"], TemporalFilter::All, TemporalFilter::All, Some(wanted.clone())), context).await.unwrap();
    let context = query_context(snapshot, Arc::clone(&store), true);
    let all = collect(scan(&context, &["_iid", "v"], TemporalFilter::All, TemporalFilter::All, None), context).await.unwrap();
    let expected: Vec<_> = all.into_iter().filter(|row| match &row[0] { Value::FixedSizeBinary(bytes) => wanted.contains(&Iid::from_slice(bytes).unwrap()), _ => false }).collect();
    assert_eq!(fast, expected);
    persist(&state, &store).await;
    for bypass in [false, true] {
        let context = query_context(state.value().snapshot(), Arc::clone(&store), bypass);
        assert_eq!(collect(scan(&context, &["_iid", "v"], TemporalFilter::All, TemporalFilter::All, Some(wanted.clone())), context).await.unwrap(), expected);
    }
}

#[tokio::test]
async fn put_history_shares_the_valid_span_but_keeps_each_system_interval() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let memory = MemoryBudget::new(1 << 27);
    let store = rtdb_unit_store::memory::writer();
    for (id, time, key) in [(0, 100, 1), (1, 200, 2), (2, 300, 1)] {
        let mut write = tx(&state, &memory, id, time);
        write.put(table(), document(key, Value::I64(id)), Interval::ALL).unwrap();
        state.apply(&write.stage().unwrap()).unwrap();
        if id == 0 { continue; }
        let context = query_context(state.value().snapshot(), Arc::clone(&store), false);
        for (system, expected) in [
            (TemporalFilter::All, if id == 1 { vec![0, 1] } else { vec![0, 1, 2] }),
            (at(100), vec![0]),
            (at(time), if id == 1 { vec![0, 1] } else { vec![1, 2] }),
        ] {
            let source = scan(&context, &["v", "_system_from", "_system_to"], TemporalFilter::All, system.clone(), None);
            let mut rows = collect(source, Arc::clone(&context)).await.unwrap();
            rows.sort_by_key(|row| match row[0] { Value::I64(v) => v, _ => panic!("expected integer") });
            let values: Vec<_> = expected.iter().map(|&v| {
                let until = if id == 2 && v == 0 && matches!(system, TemporalFilter::All) { timestamp(300) } else { Value::Null };
                vec![Value::I64(v), timestamp(100 * (v + 1)), until]
            }).collect();
            assert_eq!(rows, values);
            let count = scan(&context, &[], TemporalFilter::All, system, None);
            assert_eq!(collect(count, Arc::clone(&context)).await.unwrap().len(), values.len());
        }
    }
}

#[tokio::test]
async fn full_put_histories_preserve_successor_times_and_omit_empty_intervals() {
    for tied in [false, true] {
        let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let memory = MemoryBudget::new(1 << 27);
        let store = rtdb_unit_store::memory::writer();
        for (id, time) in [(0, 100), (1, 200), (2, if tied { 200 } else { 300 })] {
            let mut write = tx(&state, &memory, id, time);
            write.put(table(), document(7, Value::I64(id)), Interval::from_micros(20, 80).unwrap()).unwrap();
            state.apply(&write.stage().unwrap()).unwrap();
        }
        let mut expected = vec![vec![Value::I64(2), timestamp(if tied { 200 } else { 300 }), Value::Null]];
        if !tied { expected.push(vec![Value::I64(1), timestamp(200), timestamp(300)]); }
        expected.push(vec![Value::I64(0), timestamp(100), timestamp(200)]);
        for stored in [false, true] {
            if stored { persist(&state, &store).await; }
            let context = query_context(state.value().snapshot(), Arc::clone(&store), false);
            let partial = TemporalFilter::FromTo {
                from: Box::new(Expr::Literal(timestamp(200))), to: Box::new(Expr::Literal(timestamp(400))),
            };
            for (window, rows) in [(TemporalFilter::All, expected.as_slice()), (partial, &expected[..expected.len() - 1])] {
                let scan_for = |columns: &[&str]| scan(&context, columns, at(40), window.clone(), None);
                let history = collect(scan_for(&["v", "_system_from", "_system_to"]), Arc::clone(&context)).await.unwrap();
                assert_eq!(history, rows);
                let just_values = collect(scan_for(&["v"]), Arc::clone(&context)).await.unwrap();
                assert_eq!(just_values, rows.iter().map(|row| vec![row[0].clone()]).collect::<Vec<_>>());
                assert_eq!(collect(scan_for(&[]), Arc::clone(&context)).await.unwrap().len(), rows.len());
            }
        }
    }
}

#[tokio::test]
async fn overlapping_stored_and_live_puts_preserve_ties_boundaries_and_first_versions() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let memory = MemoryBudget::new(1 << 27);
    let store = rtdb_unit_store::memory::writer();
    for (id, time, keys) in [(0, 100, &[1, 2, 4, 5][..]), (1, 100, &[1, 3]), (2, 200, &[1, 4])] {
        let mut write = tx(&state, &memory, id, time);
        let valid = if id == 0 { Interval::from_micros(0, 100) } else { Interval::from_micros(20, 80) }.unwrap();
        for &key in keys {
            write.put(table(), document(key, Value::I64(id * 10 + key)), valid).unwrap();
        }
        state.apply(&write.stage().unwrap()).unwrap();
        if id == 0 { persist(&state, &store).await; }
    }
    let context = query_context(state.value().snapshot(), store, false);
    for (valid, system, expected) in [
        (50, 200, vec![21, 2, 13, 24, 5]),
        (50, 100, vec![11, 2, 13, 4, 5]),
        (80, 200, vec![1, 2, 4, 5]),
    ] {
        let source = scan(&context, &["_id", "v", "_valid_from", "_valid_to", "_system_from"], at(valid), at(system), None);
        let mut rows = collect(source, Arc::clone(&context)).await.unwrap();
        rows.sort_by_key(|row| match row[0] { Value::I64(id) => id, _ => panic!("expected integer id") });
        assert_eq!(rows.len(), expected.len());
        for (row, value) in rows.iter().zip(&expected) {
            let (lo, hi) = match *value {
                1 | 4 if valid == 80 => (80, 100),
                1..=5 => (0, 100),
                _ => (20, 80),
            };
            let from = if *value < 20 { 100 } else { 200 };
            assert_eq!(row, &vec![Value::I64(value % 10), Value::I64(*value), timestamp(lo), timestamp(hi), timestamp(from)]);
        }
        let count = scan(&context, &[], at(valid), at(system), None);
        assert_eq!(collect(count, Arc::clone(&context)).await.unwrap().len(), expected.len());
    }
}

#[tokio::test]
async fn reopened_catalog_reads_persisted_data_and_reads_a_later_system_time_as_of_its_basis() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 27);
    let store = rtdb_unit_store::memory::writer();
    let mut write = tx(&state, &budget, 0, 100);
    write.put(table(), document(1, Value::I64(9)), Interval::ALL).unwrap();
    state.apply(&write.stage().unwrap()).unwrap();
    persist(&state, &store).await;
    let value = state.value();
    let flushed = value.live().flushed();
    let reopened = PartitionState::new(PartitionValue::loaded(
        value.trie_catalog().as_ref().clone(), value.table_catalog().as_ref().clone(), flushed, TrieConfig::default(), rtdb_keys::memory::lineage_keys()));
    let context = query_context(reopened.value().snapshot(), Arc::clone(&store), false);
    assert_eq!(collect(scan(&context, &["v"], TemporalFilter::Default, TemporalFilter::Default, None), context).await.unwrap(), vec![vec![Value::I64(9)]]);
    let context = query_context(reopened.value().snapshot(), store, false);
    assert_eq!(collect(scan(&context, &["v"], TemporalFilter::All, at(200), None), context).await.unwrap(), vec![vec![Value::I64(9)]]);
}

#[tokio::test]
async fn changing_union_schema_requires_repreparation_and_old_snapshot_remains_valid() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 27);
    let store = rtdb_unit_store::memory::writer();
    let mut first = tx(&state, &budget, 0, 100);
    first.put(table(), document(1, Value::I64(1)), Interval::ALL).unwrap();
    state.apply(&first.stage().unwrap()).unwrap();
    let old = query_context(state.value().snapshot(), Arc::clone(&store), false);
    let prepared = PreparedQuery::new(scan(&old, &["v"], TemporalFilter::Default, TemporalFilter::Default, None)).unwrap();
    for _ in 0..2 {
        let cursor = prepared.execute(Arc::clone(&old), vec![]).await.unwrap();
        assert_eq!(collect_rows(cursor).await.unwrap(), vec![vec![Value::I64(1)]]);
    }
    let mut second = tx(&state, &budget, 1, 200);
    second.put(table(), document(2, Value::Utf8("x".into())), Interval::ALL).unwrap();
    state.apply(&second.stage().unwrap()).unwrap();
    let new = query_context(state.value().snapshot(), store, false);
    let error = match prepared.execute(new, vec![]).await { Ok(_) => panic!("changed schema reused a stale plan"), Err(error) => error };
    assert_eq!(error.code.name, "rtdb.query/stale-plan");
    let mut old_cursor = prepared.execute(old, vec![]).await.unwrap();
    assert!(old_cursor.next_batch().await.unwrap().is_some());
}

#[tokio::test]
async fn independent_query_cap_keeps_the_captured_live_generation_and_durable_identity() {
    let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 27);
    let store = rtdb_unit_store::memory::writer();
    let mut first = tx(&state, &budget, 0, 100);
    first.put(table(), document(1, Value::I64(1)), Interval::ALL).unwrap();
    state.apply(&first.stage().unwrap()).unwrap();
    let mut second = tx(&state, &budget, 1, 200);
    second.put(table(), document(1, Value::I64(2)), Interval::ALL).unwrap();
    state.apply(&second.stage().unwrap()).unwrap();
    let current = state.value().snapshot();
    let capped = current.clone().with_system_time_cap(Some(Timestamp(100))).unwrap();
    assert_eq!(capped.tx_basis(), current.tx_basis());
    persist(&state, &store).await;
    let context = query_context(capped, Arc::clone(&store), false);
    assert_eq!(collect(scan(&context, &["v"], TemporalFilter::Default, TemporalFilter::Default, None), context).await.unwrap(), vec![vec![Value::I64(1)]]);
    let uncapped = query_context(current.clone().with_system_time_cap(None).unwrap(), Arc::clone(&store), false);
    let at_head = scan(&uncapped, &["v"], TemporalFilter::All, TemporalFilter::Default, None);
    assert_eq!(collect(at_head, Arc::clone(&uncapped)).await.unwrap(), vec![vec![Value::I64(2)]]);
    let history = scan(&uncapped, &["v"], TemporalFilter::All, TemporalFilter::All, None);
    let result = collect(history, uncapped).await.unwrap();
    assert_eq!(result.len(), 2);
    assert!(result.contains(&vec![Value::I64(1)]));
    assert!(result.contains(&vec![Value::I64(2)]));
    let context = query_context(current.clone().with_system_time_cap(None).unwrap(), Arc::clone(&store), false);
    assert_eq!(collect(scan(&context, &["v"], TemporalFilter::All, at(150), None), context).await.unwrap(), vec![vec![Value::I64(1)]]);
    assert!(current.with_system_time_cap(Some(Timestamp(201))).is_err());
}

#[tokio::test]
async fn each_partition_uses_its_own_read_basis() {
    let budget = MemoryBudget::new(1 << 27);
    let store = rtdb_unit_store::memory::writer();
    let mut partitions = Vec::new();
    // The first read fixes the database's admitted cut. The other read has its own narrower cap.
    for id in [2, 1] {
        let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        for (tx_id, system, value) in [(0, 100, 1), (1, 200, 2)] {
            let mut write = tx(&state, &budget, tx_id, system);
            write.put(table(), document(id, Value::I64(value)), Interval::ALL).unwrap();
            state.apply(&write.stage().unwrap()).unwrap();
        }
        partitions.push(state.value().snapshot().with_system_time_cap(Some(Timestamp(if id == 1 { 100 } else { 200 }))).unwrap());
    }
    let database = DatabaseSnapshot::new(partitions.into_iter().map(rtdb_fold_persisted::read::over_bare_snapshot).collect(), Arc::new(BufferPool::new(store, 1 << 26, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    let context = QueryContext::new(catalog, Arc::clone(&budget), Timestamp(50), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &CancellationToken::new()).unwrap();
    let mut rows = collect(scan(&context, &["_id", "v"], TemporalFilter::Default, TemporalFilter::Default, None), context).await.unwrap();
    rows.sort_by_key(|row| match row[0] { Value::I64(id) => id, _ => panic!("Fixture row needs an integer id") });
    assert_eq!(rows, vec![vec![Value::I64(1), Value::I64(1)], vec![Value::I64(2), Value::I64(2)]]);
}

async fn persisted_root_count(snapshot: &Snapshot, store: &UnitStore, trie_key: &TrieKey, name: &str) -> Option<i64> {
    use rtdb_format::metadata::{MetadataFile, MetadataNode};

    let trie = snapshot.trie_catalog().trie(&table(), trie_key).unwrap();
    let key = trie.metadata_key();
    let bytes = store.read_object(&key, ObjectRead::Whole).await.unwrap();
    let metadata = MetadataFile::read_reader(std::io::Cursor::new(bytes)).unwrap();
    let [MetadataNode::Leaf { columns, .. }] = metadata.nodes() else {
        panic!("Expected one metadata leaf for the persisted block");
    };
    let columns = columns.values().unwrap();
    let column = columns.iter().find(|column| {
        matches!(column.field("col-name"), Some(Value::Utf8(column_name)) if column_name.as_str() == name)
            && column.field("root-col?") == Some(&Value::Bool(true))
    })?;
    let Some(Value::I64(count)) = column.field("count") else {
        panic!("Expected a non-null count for the persisted column");
    };
    Some(*count)
}

async fn collect_with_scan_counts(relation: Arc<Relation>, context: Arc<QueryContext>) -> (Vec<Vec<Value>>, (u64, u64, u64)) {
    use rtdb_plan::{PreparedStatement, Statement};

    let (tracer, mut receiver) = rtdb_observe::recording::trace_recording(16, true, true).unwrap();
    let context = traced(&context, tracer.clone());
    let prepared = PreparedQuery::from_prepared(PreparedStatement {
        statement: Statement::Query(relation),
        parameter_types: BTreeMap::new(),
        source: String::new(),
        notices: Vec::new(),
        settings: Default::default(),
    }, &context.memory).unwrap();
    let rows = collect_rows(prepared.execute(context, vec![]).await.unwrap()).await.unwrap();
    tracer.close();
    let mut scan_span = None;
    while let Some(span) = receiver.next().await {
        if span.name == "query.cursor.scan.public.docs" {
            scan_span = Some(span);
        }
    }
    let scan_span = scan_span.unwrap();
    let attributes: BTreeMap<_, _> = scan_span.attributes().collect();
    let pages_used = attributes["scan_pages_used"].parse().unwrap();
    let pages_pruned = attributes["scan_pages_pruned"].parse().unwrap();
    let rows_read = attributes["scan_rows_read"].parse().unwrap();
    (rows, (pages_used, pages_pruned, rows_read))
}

#[tokio::test]
async fn is_not_null_prunes_a_known_zero_root_through_direct_columns_and_identity_aliases() {
    use rtdb_plan::{NamedExpr, UnaryOp};

    let state = PartitionState::empty(TrieConfig::new(32, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 27);
    let store = rtdb_unit_store::memory::writer();
    let valid = Interval::from_micros(0, 100).unwrap();

    let mut first = tx(&state, &budget, 0, 100);
    first.put(table(), document(1, Value::Null), valid).unwrap();
    state.apply(&first.stage().unwrap()).unwrap();
    let all_null = persist(&state, &store).await;

    let mut second = tx(&state, &budget, 1, 200);
    for id in [2, 6] {
        second.put(table(), StructFields::from([("_id".into(), Value::I64(id))]), valid).unwrap();
    }
    state.apply(&second.stage().unwrap()).unwrap();
    let missing = persist(&state, &store).await;

    let mut third = tx(&state, &budget, 2, 300);
    third.put(table(), document(3, Value::Null), valid).unwrap();
    third.put(table(), document(4, Value::I64(7)), valid).unwrap();
    third.put(table(), document(5, Value::Utf8("mixed".into())), valid).unwrap();
    state.apply(&third.stage().unwrap()).unwrap();
    let mixed = persist(&state, &store).await;

    let snapshot = state.value().snapshot();
    assert_eq!(persisted_root_count(&snapshot, &store, &all_null, "v").await, Some(0));
    assert_eq!(persisted_root_count(&snapshot, &store, &missing, "v").await, None);
    assert_eq!(persisted_root_count(&snapshot, &store, &mixed, "v").await, Some(2));

    for bypass in [false, true] {
        let context = query_context(snapshot.clone(), Arc::clone(&store), bypass);
        let source = scan(&context, &["v"], at(50), at(300), None);
        let field = source.schema().fields()[0].clone();
        let alias = Field { id: ColumnId(100), name: "alias".into(), ..field.clone() };
        let identity = Arc::new(Arc::clone(&source).project(vec![NamedExpr {
            field: alias.clone(),
            expr: field.expression(),
        }]).unwrap());
        for (input, column) in [(Arc::clone(&source), field.expression()), (identity, alias.expression())] {
            let filter = Arc::new(input.filter(Expr::unary(UnaryOp::IsNotNull, column)).unwrap());
            let (rows, counts) = collect_with_scan_counts(filter, Arc::clone(&context)).await;
            assert_eq!(rows.len(), 2);
            assert!(rows.contains(&vec![Value::I64(7)]));
            assert!(rows.contains(&vec![Value::Utf8("mixed".into())]));
            assert_eq!(counts, if bypass { (3, 0, 6) } else { (2, 1, 5) });
        }

        let computed = Field { data_type: LogicalType::Scalar(ScalarType::Bool), ..field.clone() };
        let project = Arc::new(source.project(vec![NamedExpr {
            field: computed.clone(),
            expr: Expr::unary(UnaryOp::IsNull, field.expression()),
        }]).unwrap());
        let filter = Arc::new(project.filter(Expr::unary(UnaryOp::IsNotNull, computed.expression())).unwrap());
        let (rows, counts) = collect_with_scan_counts(filter, context).await;
        assert_eq!(rows.len(), 6);
        assert_eq!(rows.iter().filter(|row| row[0] == Value::Bool(true)).count(), 4);
        assert_eq!(rows.iter().filter(|row| row[0] == Value::Bool(false)).count(), 2);
        assert_eq!(counts, (3, 0, 6));
    }
}

#[tokio::test]
async fn is_not_null_keeps_zero_count_pages_that_correct_delete_or_erase_matching_history() {
    use rtdb_plan::UnaryOp;
    use rtdb_storage_encoding::time::EventOp;

    for operation in [EventOp::Put, EventOp::Delete, EventOp::Erase] {
        let state = PartitionState::empty(TrieConfig::new(32, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
        let budget = MemoryBudget::new(1 << 27);
        let store = rtdb_unit_store::memory::writer();
        let original = Interval::from_micros(0, 100).unwrap();
        let corrected = Interval::from_micros(20, 80).unwrap();
        let target = EntityId::Integer(1);

        let mut first = tx(&state, &budget, 0, 100);
        first.put(table(), document(1, Value::I64(1)), original).unwrap();
        first.put(table(), document(2, Value::I64(2)), original).unwrap();
        state.apply(&first.stage().unwrap()).unwrap();
        persist(&state, &store).await;

        let mut second = tx(&state, &budget, 1, 200);
        match operation {
            EventOp::Put => second.put(table(), document(1, Value::Null), corrected),
            EventOp::Delete => second.delete(table(), &target, corrected),
            EventOp::Erase => second.erase(table(), &target),
            EventOp::Redacted => unreachable!(),
        }.unwrap();
        second.put(table(), document(3, Value::Null), corrected).unwrap();
        state.apply(&second.stage().unwrap()).unwrap();
        let superseder = persist(&state, &store).await;
        let snapshot = state.value().snapshot();
        assert_eq!(persisted_root_count(&snapshot, &store, &superseder, "v").await, Some(0));

        for bypass in [false, true] {
            let context = query_context(snapshot.clone(), Arc::clone(&store), bypass);
            let points = match operation {
                EventOp::Erase => vec![(50, TemporalFilter::FromTo {
                    from: Box::new(Expr::Literal(timestamp(120))),
                    to: Box::new(Expr::Literal(timestamp(150))),
                })],
                EventOp::Put | EventOp::Delete => vec![(50, at(200)), (10, at(200))],
                EventOp::Redacted => unreachable!(),
            };
            for (valid, system) in points {
                let source = scan(&context, &["v", "_valid_from", "_valid_to", "_system_from", "_system_to"], at(valid), system, None);
                let predicate = Expr::unary(UnaryOp::IsNotNull, source.schema().fields()[0].expression());
                let filter = Arc::new(source.filter(predicate).unwrap());
                let (rows, counts) = collect_with_scan_counts(filter, Arc::clone(&context)).await;
                let unaffected = vec![Value::I64(2), timestamp(0), timestamp(100), timestamp(100), Value::Null];
                if valid == 10 {
                    let shortened = vec![Value::I64(1), timestamp(0), timestamp(20), timestamp(100), Value::Null];
                    assert_eq!(rows.len(), 2);
                    assert!(rows.contains(&unaffected));
                    assert!(rows.contains(&shortened));
                } else {
                    assert_eq!(rows, [unaffected]);
                }
                assert_eq!(counts, (2, 0, 4));
            }
        }
    }
}

#[tokio::test]
async fn an_inverted_temporal_range_matches_nothing() {
    let state = PartitionState::empty(TrieConfig::new(32, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 27);
    let mut transaction = tx(&state, &budget, 0, 10);
    transaction.put(table(), document(1, Value::I64(1)), Interval::ALL).unwrap();
    state.apply(&transaction.stage().unwrap()).unwrap();
    let context = query_context(state.value().snapshot(), rtdb_unit_store::memory::writer(), false);
    for valid_time in [
        TemporalFilter::FromTo { from: Box::new(Expr::Literal(timestamp(500))), to: Box::new(Expr::Literal(timestamp(100))) },
        TemporalFilter::Between { from: Box::new(Expr::Literal(timestamp(500))), to: Box::new(Expr::Literal(timestamp(100))) },
    ] {
        assert_eq!(collect(scan(&context, &["v"], valid_time, TemporalFilter::All, None), Arc::clone(&context)).await.unwrap(), Vec::<Vec<Value>>::new());
    }
}

#[tokio::test]
async fn a_nonmatching_page_older_than_every_match_is_pruned() {
    let state = PartitionState::empty(TrieConfig::new(32, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 27); let store = rtdb_unit_store::memory::writer();
    for (index, (system, v, from, to)) in [(50, 2, 10, 20), (100, 1, 100, 200), (200, 2, 300, 400), (300, 1, 500, 700), (400, 3, 600, 800)].into_iter().enumerate() {
        let mut transaction = tx(&state, &budget, index as i64, system);
        transaction.put(table(), document(1, Value::I64(v)), Interval::from_micros(from, to).unwrap()).unwrap();
        state.apply(&transaction.stage().unwrap()).unwrap();
        test_storage::persist(&state, &store, Pages::Single, true).await;
    }
    let context = query_context(state.value().snapshot(), store, false);
    let source = scan(&context, &["v", "_valid_from", "_valid_to"], TemporalFilter::All, at(1_000), None);
    let v = source.schema().fields()[0].clone();
    let filter = Arc::new(source.filter(Expr::binary(BinaryOp::Eq, v.expression(), Expr::Literal(Value::I64(1)))).unwrap());
    let (mut rows, (_, pruned, _)) = collect_with_scan_counts(filter, context).await;
    rows.sort_by_key(|row| match row[1] { Value::Timestamp { value, .. } => value, _ => 0 });
    assert_eq!(rows, [vec![Value::I64(1), timestamp(100), timestamp(200)], vec![Value::I64(1), timestamp(500), timestamp(600)]]);
    assert_eq!(pruned, 1);
}

#[tokio::test]
async fn future_system_time_ranges_see_versions_live_at_the_basis() {
    let state = PartitionState::empty(TrieConfig::new(32, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 27);
    let store = rtdb_unit_store::memory::writer();

    let mut first = tx(&state, &budget, 0, 100);
    first.put(table(), document(1, Value::I64(1)), Interval::ALL).unwrap();
    first.put(table(), document(2, Value::I64(10)), Interval::ALL).unwrap();
    state.apply(&first.stage().unwrap()).unwrap();
    persist(&state, &store).await;

    let mut second = tx(&state, &budget, 1, 200);
    second.put(table(), document(1, Value::I64(2)), Interval::ALL).unwrap();
    second.delete(table(), &EntityId::Integer(2), Interval::ALL).unwrap();
    state.apply(&second.stage().unwrap()).unwrap();

    let snapshot = state.value().snapshot();
    for bypass in [false, true] {
        let context = query_context(snapshot.clone(), Arc::clone(&store), bypass);
        for system_time in [
            at(300),
            TemporalFilter::FromTo { from: Box::new(Expr::Literal(timestamp(300))), to: Box::new(Expr::Literal(timestamp(400))) },
            TemporalFilter::FromTo { from: Box::new(Expr::Literal(timestamp(300))), to: Box::new(Expr::Literal(Value::Null)) },
            TemporalFilter::Between { from: Box::new(Expr::Literal(timestamp(300))), to: Box::new(Expr::Literal(timestamp(400))) },
            TemporalFilter::Between { from: Box::new(Expr::Literal(timestamp(300))), to: Box::new(Expr::Literal(timestamp(300))) },
        ] {
            let rows = collect(scan(&context, &["_id", "v", "_system_from", "_system_to"], TemporalFilter::All, system_time, None), Arc::clone(&context)).await.unwrap();
            assert_eq!(rows, vec![vec![Value::I64(1), Value::I64(2), timestamp(200), Value::Null]]);
        }
        let end = scan(&context, &["v"], TemporalFilter::All, at(Timestamp::MAX.0), None);
        let error = collect(end, Arc::clone(&context)).await.unwrap_err();
        assert_eq!(error.code.name, "rtdb.value/time-overflow");
        for empty in [
            TemporalFilter::FromTo { from: Box::new(Expr::Literal(timestamp(300))), to: Box::new(Expr::Literal(timestamp(300))) },
            TemporalFilter::FromTo { from: Box::new(Expr::Literal(timestamp(400))), to: Box::new(Expr::Literal(timestamp(300))) },
            TemporalFilter::Between { from: Box::new(Expr::Literal(timestamp(400))), to: Box::new(Expr::Literal(timestamp(300))) },
        ] {
            let rows = collect(scan(&context, &["v"], TemporalFilter::All, empty, None), Arc::clone(&context)).await.unwrap();
            assert!(rows.is_empty());
        }
    }
}

#[tokio::test]
async fn sql_scans_and_point_reads_serve_offloaded_cold_parquet_manifests_and_prune_at_head() {
    use rtdb_catalog::{ColdArchiveRoot, ColdManifest, ColdRunEntry, put_cold_manifest};
    use rtdb_format::PARQUET_FILE;
    use rtdb_format::parquet::{ParquetWriteOptions, write_parquet_pages};
    use rtdb_storage_encoding::calendar::CivilDate;

    let state = PartitionState::empty(TrieConfig::new(32, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let budget = MemoryBudget::new(1 << 27);
    let store = rtdb_unit_store::memory::writer();

    // 1) Open hot row for id=3 with ancient valid_from=0 (later partially overridden on [0, 1_000_000) in the cold manifest).
    let mut t0 = tx(&state, &budget, 0, 50);
    t0.put(table(), document(3, Value::I64(300)), Interval::from_micros(0, Timestamp::MAX.0).unwrap()).unwrap();
    state.apply(&t0.stage().unwrap()).unwrap();
    persist(&state, &store).await;

    // 2) Historical bounded-valid-time rows (ids 1, 2, plus trimming override for id 3 on [0, 1_000_000)) written as a
    //    real cold Parquet run (PAR1, no Arrow IPC PageDirectory) and offloaded into a ColdManifest!
    let mut t1 = tx(&state, &budget, 1, 100);
    let bounded = Interval::from_micros(0, 1_000_000).unwrap();
    t1.put(table(), document(1, Value::I64(10)), bounded).unwrap();
    t1.put(table(), document(2, Value::I64(20)), bounded).unwrap();
    t1.put(table(), document(3, Value::I64(301)), bounded).unwrap();
    state.apply(&t1.stage().unwrap()).unwrap();

    let frozen = state.freeze().unwrap();
    let hi = frozen.hi();
    let seed = state.snapshot().stats_seed();
    let (_, live) = frozen.tables().find(|(name, _)| **name == table()).unwrap();
    let events = live.ordered_events().unwrap().iter().map(|event| event.source.event()).collect::<Result<Vec<_>>>().unwrap();
    let batch = build_event_batch(&events, Some(live.column_types().clone()), None).unwrap();
    let mut metadata_builder = MetadataBuilder::new(false, false, seed);
    metadata_builder.write_leaf(&batch).unwrap();
    let (metadata_file, _statistics) = metadata_builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
    let parquet_bytes = write_parquet_pages(batch.schema().as_ref(), &[batch], ParquetWriteOptions::indexed_cold(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
    // Cold Parquet metadata intentionally carries NO Arrow IPC PageDirectory.
    let metadata_bytes: bytes::Bytes = metadata_file.write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap().into();

    let data_key = ObjectKey::new("~objects/00000000000040008000000000000001/100").unwrap();
    let meta_key = ObjectKey::new("~objects/00000000000040008000000000000001/101").unwrap();
    let stored_data = rtdb_unit_store::memory::put(&store, &data_key, &PARQUET_FILE, parquet_bytes.into()).await.unwrap();
    let stored_meta = rtdb_unit_store::memory::put(&store, &meta_key, &ARROW_FILE, metadata_bytes).await.unwrap();

    let cold_key = TrieKey::new(1, Some(CivilDate::from_epoch_day(4).unwrap()), Vec::new(), Version(2)).unwrap();
    let ceiling = Timestamp(4 * 86_400_000_000);
    let cold_entry = ColdRunEntry {
        source: None,
        trie_key: cold_key,
        data_key,
        meta_key,
        min_system_from: Timestamp(100),
        max_system_from: Timestamp(100),
        min_recency: Timestamp(100),
        max_recency: ceiling,
        byte_len: stored_data.length,
        meta_byte_len: Some(stored_meta.length),
        data_sha256: Some(stored_data.sha256),
        meta_sha256: Some(stored_meta.sha256),
        first: Some(Version(1)),
        compartment_unit: None,
        erase_settled_through: Version(0),
        iids: None,
    };
    let manifest_key = ObjectKey::new("~objects/00000000000040008000000000000001/102").unwrap();
    let manifest = ColdManifest::new(vec![cold_entry]).unwrap();
    let manifest_summary = put_cold_manifest(&store, manifest_key.clone(), &manifest).await.unwrap();

    // Also install an UNWRITTEN older manifest (max_recency = 100_000): any BufferPool load of it would fail!
    let unwritten_key = TrieKey::new(1, Some(CivilDate::from_epoch_day(0).unwrap()), Vec::new(), Version(1)).unwrap();
    let unwritten_entry = ColdRunEntry {
        source: None,
        trie_key: unwritten_key,
        data_key: ObjectKey::new("~objects/00000000000040008000000000000001/200").unwrap(),
        meta_key: ObjectKey::new("~objects/00000000000040008000000000000001/201").unwrap(),
        min_system_from: Timestamp(10),
        max_system_from: Timestamp(10),
        min_recency: Timestamp(10),
        max_recency: Timestamp(100_000),
        byte_len: 1024,
        meta_byte_len: Some(512),
        data_sha256: Some([7; 32]),
        meta_sha256: Some([8; 32]),
        first: Some(Version(0)),
        compartment_unit: None,
        erase_settled_through: Version(0),
        iids: None,
    };
    let unwritten_summary = ColdManifest::new(vec![unwritten_entry])
        .unwrap()
        .summary(ObjectKey::new("~objects/00000000000040008000000000000001/202").unwrap())
        .unwrap();

    let mut archive = ColdArchiveRoot::default();
    archive.push_summary(unwritten_summary).unwrap();
    archive.push_summary(manifest_summary).unwrap();

    let meta = rtdb_fold_persisted::history::DbHead::genesis([1; 16])
        .with_cold_archive(table(), archive.clone())
        .unwrap();
    // Retire the frozen live batch without adding it to hot `TrieCatalog`, installing ONLY `ColdArchiveRoot`!
    let mut trie_catalog = state.snapshot().trie_catalog().clone();
    trie_catalog = trie_catalog.with_cold_archive(table(), archive).unwrap();
    let mut table_stats = BTreeMap::new();
    table_stats.insert(table(), live.block_metadata(seed).unwrap().0);
    let schema = state.snapshot().table_catalog().fold(&table_stats).unwrap();
    let catalog = rtdb_fold_persisted::catalog::BoundedCatalog::empty(
        rtdb_storage_encoding::coord::SpaceId([1; 32]),
        schema,
        Arc::clone(&store),
        state.snapshot().lineage_keys().object_names().clone(),
        rtdb_fold_persisted::catalog::PageCache::new(MemoryBudget::new(1 << 20)),
    );
    state.install_head(
        Arc::new(catalog),
        Arc::new(meta),
        Arc::new(trie_catalog),
    );
    state.absorb(hi).unwrap();

    // 3) Present-time OLTP write at day 10 (after all cold manifests' max_recency).
    let day10 = 10 * 86_400_000_000i64;
    let mut t2 = tx(&state, &budget, 2, day10);
    t2.put(table(), document(4, Value::I64(40)), Interval::from_micros(day10, Timestamp::MAX.0).unwrap()).unwrap();
    state.apply(&t2.stage().unwrap()).unwrap();

    let snapshot = state.value().snapshot();
    let context = query_context(snapshot, Arc::clone(&store), false);

    // (a) Present-time OLTP scan & point read prune ALL cold manifests in memory with ZERO BufferPool I/O!
    let mut head_rows = collect(scan(&context, &["_id", "v"], at(day10), at(day10), None), Arc::clone(&context)).await.unwrap();
    head_rows.sort_by_key(|row| match row[0] { Value::I64(id) => id, _ => 0 });
    assert_eq!(head_rows, vec![
        vec![Value::I64(3), Value::I64(300)],
        vec![Value::I64(4), Value::I64(40)],
    ]);
    let head_point = collect(
        scan(&context, &["_id", "v"], at(day10), at(day10), Some(BTreeSet::from([iid(&EntityId::Integer(4))]))),
        Arc::clone(&context),
    ).await.unwrap();
    assert_eq!(head_point, vec![vec![Value::I64(4), Value::I64(40)]]);

    // (b) Historical SQL full scan over offloaded cold Parquet manifest (still skipping the unwritten 100_000 manifest!).
    let mut hist_rows = collect(scan(&context, &["_id", "v"], at(500_000), at(day10), None), Arc::clone(&context)).await.unwrap();
    hist_rows.sort_by_key(|row| match row[0] { Value::I64(id) => id, _ => 0 });
    assert_eq!(hist_rows, vec![
        vec![Value::I64(1), Value::I64(10)],
        vec![Value::I64(2), Value::I64(20)],
        vec![Value::I64(3), Value::I64(301)],
    ]);

    // (c) Historical SQL point read over offloaded cold Parquet manifest (falls back cleanly from hot entity_history!).
    let hist_point = collect(
        scan(&context, &["_id", "v"], at(500_000), at(day10), Some(BTreeSet::from([iid(&EntityId::Integer(1))]))),
        Arc::clone(&context),
    ).await.unwrap();
    assert_eq!(hist_point, vec![vec![Value::I64(1), Value::I64(10)]]);

    // (d) Unclamped temporal-column projection at head loads the dependent cold manifest whose [0, 1_000_000) override
    //     trims open hot row id=3's `_valid_from` from 0 to 1_000_000!
    let mut trimmed_archive = ColdArchiveRoot::default();
    trimmed_archive.push_summary(manifest.summary(manifest_key).unwrap()).unwrap();
    let trimmed_tries = state.snapshot().trie_catalog().clone().with_cold_archive(table(), trimmed_archive).unwrap();
    let base_snapshot = state.value().snapshot();
    let trimmed_snapshot = rtdb_fold_persisted::snapshot::Snapshot::new(
        Arc::new(trimmed_tries),
        Arc::new(base_snapshot.table_catalog().clone()),
        Arc::new(base_snapshot.live().clone()),
        base_snapshot.lineage_keys().clone(),
    );
    let trimmed_context = query_context(trimmed_snapshot, Arc::clone(&store), false);
    let trimmed_row3 = collect(
        scan(&trimmed_context, &["_id", "_valid_from", "v"], at(day10), at(day10), Some(BTreeSet::from([iid(&EntityId::Integer(3))]))),
        Arc::clone(&trimmed_context),
    ).await.unwrap();
    assert_eq!(trimmed_row3, vec![vec![Value::I64(3), timestamp(1_000_000), Value::I64(300)]]);
}
