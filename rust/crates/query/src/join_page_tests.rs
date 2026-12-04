use rtdb_query_operators::EmittedRelation;
use rtdb_types::StructFields;
use super::*;
use rtdb_query_columnar::{BoxBatchCursor, ColumnBatch};
use rtdb_columnar::MemoryBudget;
use rtdb_plan::{BinaryOp,ColumnId,Field,JoinKind,RegexForm,RegexReplacement};
use rtdb_testkit::memory_store::MemoryStore;
use rtdb_keys::storage::cache::BufferPool;
use rtdb_types::{LogicalType,ScalarType,Timestamp};
use tokio_util::sync::CancellationToken;
use rtdb_query_functions::parameters::BoundParameters;
use crate::{CatalogSnapshot,DatabaseSnapshot,QueryContext,QueryOptions};
use rtdb_query_operators::expression_execution::OuterRows;

fn execution(batch_rows: usize,threshold: i64) -> Execution {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::new(Arc::new(MemoryStore::default()),1 << 20, &rtdb_testkit::TestHostClock)), crate::open_source);
    let catalog = CatalogSnapshot::new("xtdb",BTreeMap::from([("xtdb".into(),database)]),false).unwrap();
    let context = QueryContext::new(catalog,MemoryBudget::new(1 << 27),Timestamp(0),"UTC",QueryOptions { batch_rows,join_build_rows: threshold,..Default::default() },&CancellationToken::new()).unwrap();
    Execution { parameters: Arc::new(BoundParameters::infer(vec![],&context.memory).unwrap()),outer: OuterRows::empty(&context.memory).unwrap(),context,bindings: None,analysis: None }
}
fn field(id: u32,ty: LogicalType) -> Field { Field { id: ColumnId(id),name: format!("c{id}"),qualifier: None,qualified_only: false,unnamed: false,data_type: ty } }
fn table(id: u32,values: &[Value]) -> Arc<Relation> {
    let ty = values.iter().map(Value::logical_type).fold(LogicalType::Nothing,|left,right|left.join(&right));
    Arc::new(Relation::new(Schema::new(vec![field(id,ty)]).unwrap(),RelationNode::Values { rows: values.iter().cloned().map(|value|vec![Expr::Literal(value)]).collect() }).unwrap())
}
fn numbers(id: u32,values: &[i64]) -> Arc<Relation> { table(id,&values.iter().copied().map(Value::I64).collect::<Vec<_>>()) }
fn union(left: Arc<Relation>,right: Arc<Relation>) -> Arc<Relation> {
    Arc::new(Relation::new(left.schema().clone(),RelationNode::Set { left,right,operator: SetOperator::Union,all: true }).unwrap())
}
fn join(left: Arc<Relation>,right: Arc<Relation>,kind: JoinKind,condition: Option<Expr>) -> Arc<Relation> {
    let schema = match kind {
        JoinKind::Left => left.schema().concat(&right.schema().nullable().unwrap()).unwrap(),
        JoinKind::Right => left.schema().nullable().unwrap().concat(right.schema()).unwrap(),
        JoinKind::Full => left.schema().nullable().unwrap().concat(&right.schema().nullable().unwrap()).unwrap(),
        JoinKind::Semi | JoinKind::Anti => left.schema().clone(),
        _ => left.schema().concat(right.schema()).unwrap(),
    };
    Arc::new(Relation::new(schema,RelationNode::Join { left,right,kind,condition }).unwrap())
}
fn equal(left: &Relation,right: &Relation) -> Expr { Expr::binary(BinaryOp::Eq,left.schema().fields()[0].expression(),right.schema().fields()[0].expression()) }
async fn open(relation: Arc<Relation>,execution: &Execution) -> BoxBatchCursor {
    let runtime = EmittedRelation::derive(Arc::clone(&relation),execution.parameters.types(),&execution.context.memory).unwrap();
    build_column_pages(runtime,execution.clone()).await.unwrap().unwrap()
}
fn rows(page: ColumnBatch) -> Vec<Vec<Value>> {
    (0..page.len).map(|row| page.columns.iter().map(|column| column.value(row).unwrap()).collect()).collect()
}
async fn collect(mut cursor: BoxBatchCursor) -> Vec<Vec<Vec<Value>>> {
    let mut pages = Vec::new();while let Some(page) = cursor.next_batch().await.unwrap() { pages.push(rows(page)); }pages
}
fn inverse(column: Expr) -> Expr { Expr::binary(BinaryOp::Divide,Expr::Literal(Value::I64(1)),column) }
fn invalid_pattern() -> Expr {
    Expr::regex_replace(Expr::Literal(Value::Utf8("a".into())),RegexReplacement { pattern: raw_literal(Value::Utf8("[".into())),replacement: raw_literal(Value::Utf8("b".into())),..Default::default() })
}

#[tokio::test]
async fn memory_hash_join_finishes_each_probe_page_before_client_batching() {
    for batch_rows in [1,1024] {
        let execution = execution(batch_rows,100);let baseline = execution.context.memory.used_bytes();
        let relation = join(numbers(0,&[10,11]),union(numbers(1,&[20,21]),numbers(1,&[22])),JoinKind::Inner,None);
        let actual = collect(open(relation,&execution).await).await;
        assert_eq!(actual,[vec![vec![Value::I64(10),Value::I64(20)],vec![Value::I64(11),Value::I64(20)],vec![Value::I64(10),Value::I64(21)],vec![Value::I64(11),Value::I64(21)]],vec![vec![Value::I64(10),Value::I64(22)],vec![Value::I64(11),Value::I64(22)]]]);
        assert_eq!(execution.context.memory.used_bytes(),baseline);assert_eq!(execution.context.spill_bytes(),0);assert_eq!(execution.context.spill_peak_bytes(),0);
    }
}

#[tokio::test]
async fn hash_fanout_retains_the_probe_payload_in_probe_order() {
    for kind in [JoinKind::Inner, JoinKind::Full] {
        for residual in [false, true] {
            let execution = execution(32, 100);
            let baseline = execution.context.memory.used_bytes();
            let build = numbers(0, &[10, 11]);
            let probe = table(1, &[Value::Utf8("first".into()), Value::Utf8("second".into())]);
            let condition = residual.then(|| Expr::binary(BinaryOp::NotEq,
                probe.schema().fields()[0].expression(), Expr::Literal(Value::Utf8("skip".into()))));
            let mut cursor = open(join(build, probe, kind, condition), &execution).await;
            let page = cursor.next_batch().await.unwrap().unwrap();
            assert!(cursor.next_batch().await.unwrap().is_none());
            drop(cursor);
            let probe = &page.columns[1];
            let (source, _, _, _) = probe.arrow_cell(0).unwrap().unwrap();
            assert_eq!(source.len(), 2);
            for (output, expected) in [0, 0, 1, 1].into_iter().enumerate() {
                let (array, _, _, offset) = probe.arrow_cell(output).unwrap().unwrap();
                assert!(std::ptr::eq(source, array));
                assert_eq!(offset, expected);
            }
            assert_eq!((0..page.len).map(|row| page.columns[0].value(row).unwrap()).collect::<Vec<_>>(),
                [Value::I64(10), Value::I64(11), Value::I64(10), Value::I64(11)]);
            drop(page);
            assert_eq!(execution.context.memory.used_bytes(), baseline);
        }
    }
}

#[tokio::test]
async fn hash_membership_preserves_complete_consecutive_and_gapped_probe_selections() {
    use Value::{I64, Null};

    for (kind, build, probe, expected) in [
        (JoinKind::Semi, vec![I64(1), I64(2), I64(3)], vec![I64(3), I64(2), I64(1)], vec![I64(3), I64(2), I64(1)]),
        (JoinKind::Semi, vec![I64(2), I64(3)], vec![I64(1), I64(3), I64(2), I64(4)], vec![I64(3), I64(2)]),
        (JoinKind::Semi, vec![I64(1), I64(3), Null], vec![I64(1), Null, I64(3)], vec![I64(1), I64(3)]),
        (JoinKind::Anti, vec![I64(9)], vec![I64(3), I64(2), I64(1)], vec![I64(3), I64(2), I64(1)]),
        (JoinKind::Anti, vec![I64(1), I64(4)], vec![I64(1), I64(3), I64(2), I64(4)], vec![I64(3), I64(2)]),
        (JoinKind::Anti, vec![I64(2)], vec![I64(1), I64(2), Null, I64(3)], vec![I64(1), Null, I64(3)]),
    ] {
        let execution = execution(32, 100);
        let probe = table(0, &probe);
        let build = table(1, &build);
        let condition = equal(&probe, &build);
        let batches = collect(open(join(probe, build, kind, Some(condition)), &execution).await).await;
        assert_eq!(batches, [expected.into_iter().map(|value| vec![value]).collect::<Vec<_>>()]);
    }
}

#[tokio::test]
async fn spill_shuffle_replays_probe_partitions_within_each_build_partition() {
    for batch_rows in [1,1024] {
        let execution = execution(batch_rows,0);let baseline = execution.context.memory.used_bytes();
        let left = union(numbers(0,&[0,1,2,3]),numbers(0,&[4,5,6,7]));
        let right = union(union(numbers(1,&[0,1]),numbers(1,&[2,3])),union(numbers(1,&[4,5]),numbers(1,&[6,7])));
        let relation = join(Arc::clone(&left),Arc::clone(&right),JoinKind::Inner,Some(equal(&left,&right)));
        let actual = collect(open(relation,&execution).await).await;
        let mut expected = Vec::new();
        for build_part in 0..4 {
            for probe_group in 0..2 {
                let selected = (0i64..8).filter(|value|rtdb_query_aggregate::keys::hash_values([&Value::I64(*value)]).unwrap() as usize & 7 == probe_group * 4 + build_part).map(|value|vec![Value::I64(value),Value::I64(value)]).collect::<Vec<_>>();
                if !selected.is_empty() { expected.push(selected); }
            }
        }
        assert_eq!(actual,expected);assert!(execution.context.spill_peak_bytes() > 0);
        assert_eq!(execution.context.memory.used_bytes(),baseline);assert_eq!(execution.context.spill_bytes(),0);
    }
}

#[tokio::test]
async fn hash_join_traces_completed_spill_bytes_and_decoded_replay_frames() {
    use rtdb_observe::Tracer;

    for threshold in [1, 100] {
        let mut execution = execution(32, threshold);
        let (tracer, mut receiver) = rtdb_metrics::TraceRecorder::new(MemoryBudget::new(1 << 20), 16, true, false).unwrap();
        let parent = tracer.start(None, "xtdb.query", &[]).unwrap();
        execution.context = Arc::clone(&execution.context).with_tracer(Some(tracer.clone()), Some(parent.context()));
        let build = numbers(0, &[1, 1]);
        let probe = numbers(1, &[1]);
        let condition = equal(&build, &probe);
        let output = collect(open(join(build, probe, JoinKind::Inner, Some(condition)), &execution).await).await;
        assert_eq!(output.iter().map(Vec::len).sum::<usize>(), 2);
        assert_eq!(execution.context.spill_bytes(), 0);
        drop(parent);
        tracer.close();

        let mut spill_attributes = BTreeMap::new();
        while let Some(span) = receiver.next().await {
            for (name, value) in span.attributes().filter(|(name, _)| {
                *name == "cursor.spill.bytes_written" || name.starts_with("cursor.join_spill.")
            }) {
                assert_eq!(span.name, "query.cursor.inner-join");
                assert!(spill_attributes.insert(name.to_owned(), value.parse::<u64>().unwrap()).is_none());
            }
        }
        let bytes = spill_attributes["cursor.spill.bytes_written"];
        let replay = [
            spill_attributes["cursor.join_spill.build_replay_frames"],
            spill_attributes["cursor.join_spill.probe_replay_frames"],
            spill_attributes["cursor.join_spill.peak_build_partition_rows"],
        ];
        if threshold == 1 {
            let peak = execution.context.spill_peak_bytes();
            assert!(peak > 0);
            assert!(bytes > peak);
            assert_eq!(replay, [1, 1, 2]);
        } else {
            assert_eq!(bytes, 0);
            assert_eq!(replay, [0, 0, 0]);
        }
    }
}

#[tokio::test]
async fn complete_probe_page_errors_before_limit_can_publish_its_first_match() {
    for threshold in [0,100] {
        let execution = execution(1,threshold);let baseline = execution.context.memory.used_bytes();
        let left = numbers(0,&[1]);let right = numbers(1,&[1,0]);
        let condition = Expr::binary(BinaryOp::Eq,inverse(right.schema().fields()[0].expression()),Expr::Literal(Value::I64(1)));
        let input = join(left,right,JoinKind::Inner,Some(condition));
        let relation = Arc::new(Relation::new(input.schema().clone(),RelationNode::Limit { input,offset: None,fetch: Some(Expr::Literal(Value::I64(1))) }).unwrap());
        let mut cursor = open(relation,&execution).await;
        assert_eq!(cursor.next_batch().await.err().unwrap().code,"xtdb.expression/division-by-zero");
        drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);assert_eq!(execution.context.spill_bytes(),0);
    }
}

#[tokio::test]
async fn computed_join_keys_finish_first_column_before_preparing_second_column() {
    let execution = execution(1,0);let baseline = execution.context.memory.used_bytes();
    let left = numbers(0,&[1,0]);let right = numbers(1,&[]);
    let first = Expr::binary(BinaryOp::Eq,inverse(left.schema().fields()[0].expression()),right.schema().fields()[0].expression());
    let second_key = Expr::Coalesce(vec![invalid_pattern(),Expr::Call { name: "str".into(),args: vec![left.schema().fields()[0].expression()],return_type: LogicalType::Scalar(ScalarType::Utf8) }]);
    let second = Expr::binary(BinaryOp::Eq,second_key,right.schema().fields()[0].expression());
    let mut cursor = open(join(left,right,JoinKind::Inner,Some(Expr::binary(BinaryOp::And,first,second))),&execution).await;
    assert_eq!(cursor.next_batch().await.err().unwrap().code,"xtdb.expression/division-by-zero");
    drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);assert_eq!(execution.context.spill_bytes(),0);
}

#[tokio::test]
async fn an_empty_probe_batch_prepares_residual_metadata() {
    let execution = execution(1, 100);
    let right = numbers(1, &[]);
    let empty = Arc::new(Relation::new(right.schema().clone(), RelationNode::LiteralPages { pages: vec![vec![]] }).unwrap());
    let theta = Expr::binary(BinaryOp::Eq, invalid_pattern(), Expr::Literal(Value::Utf8("x".into())));
    let mut absent = open(join(numbers(0, &[1]), right, JoinKind::Inner, Some(theta.clone())), &execution).await;
    assert!(absent.next_batch().await.unwrap().is_none());
    let mut present = open(join(numbers(0, &[1]), empty, JoinKind::Inner, Some(theta)), &execution).await;
    assert_eq!(present.next_batch().await.err().unwrap().code, "xtdb.expression/illegal-argument-exception");
}

#[tokio::test]
async fn left_outer_build_statistics_change_null_key_comparison_like_reference() {
    let execution = execution(1,100);
    let left = table(0,&[Value::Null]);let right = table(1,&[Value::Null]);
    let tied = join(Arc::clone(&left),Arc::clone(&right),JoinKind::Left,Some(equal(&left,&right)));
    assert_eq!(collect(open(tied,&execution).await).await,[vec![vec![Value::Null,Value::Null]]]);
    let left = table(0,&[Value::Null]);let right = table(1,&[Value::Null,Value::Null]);
    let flipped = join(Arc::clone(&left),Arc::clone(&right),JoinKind::Left,Some(equal(&left,&right)));
    assert_eq!(collect(open(flipped,&execution).await).await,[vec![vec![Value::Null,Value::Null]]]);
    let left = table(0,&[Value::Null,Value::Null]);let right = table(1,&[Value::Null,Value::Null]);
    let tied = join(Arc::clone(&left),Arc::clone(&right),JoinKind::Left,Some(equal(&left,&right)));
    assert_eq!(collect(open(tied,&execution).await).await,[vec![vec![Value::Null,Value::Null];4]]);
}

#[tokio::test]
async fn full_join_emits_unmatched_build_rows_as_a_separate_complete_page() {
    for threshold in [0,100] {
        let execution = execution(1,threshold);
        let left = numbers(0,&[1,2]);let right = numbers(1,&[1]);
        let mut cursor = open(join(Arc::clone(&left),Arc::clone(&right),JoinKind::Full,Some(equal(&left,&right))),&execution).await;
        let mut all = Vec::new();while let Some(page) = cursor.next_batch().await.unwrap() { all.extend(rows(page)); }
        assert_eq!(all.len(),2);assert!(all.contains(&vec![Value::I64(1),Value::I64(1)]));assert!(all.contains(&vec![Value::I64(2),Value::Null]));
        drop(cursor);assert_eq!(execution.context.spill_bytes(),0);
    }
}

#[tokio::test]
async fn returned_join_page_survives_cursor_drop_and_cancelled_next_pull() {
    for threshold in [0,100] {
        let execution = execution(1,threshold);let baseline = execution.context.memory.used_bytes();
        let mut cursor = open(join(numbers(0,&[1,2]),numbers(1,&[3,4]),JoinKind::Inner,None),&execution).await;
        let page = cursor.next_batch().await.unwrap().unwrap();assert_eq!(page.len,4);
        execution.context.cancellation.cancel();assert_eq!(cursor.next_batch().await.err().unwrap().code,"xtdb/query-cancelled");
        drop(cursor);assert_eq!(execution.context.spill_bytes(),0);assert!(execution.context.memory.used_bytes() > baseline);
        drop(page);assert_eq!(execution.context.memory.used_bytes(),baseline);
    }
}

#[test]
fn outer_build_estimates_use_catalog_rows_and_preserve_unknown_live_only_counts() {
    use rtdb_index::snapshot::Snapshot;
    use rtdb_fold::inventory::TrieCatalog;
    use rtdb_fold::live::LiveIndex;
    use rtdb_fold::table_catalog::{TableCatalog, TableMeta};
    use rtdb_plan::{QualifiedTable,Scan,TableBinding,TemporalFilter};
    use rtdb_types::TableRef;
    let table_name = TableRef::new("public","docs");
    let scan = Arc::new(Relation::scan(Scan {
        table: TableBinding { name: QualifiedTable { database: "xtdb".into(),table: table_name.clone() },oid: None,columns: StructFields::from([("c0".into(),LogicalType::Scalar(ScalarType::I64))]) },
        columns: vec![field(0,LogicalType::Scalar(ScalarType::I64))],valid_time: TemporalFilter::All,system_time: TemporalFilter::All,clamp_valid_time: false,iids: None,predicates: vec![],top_k: None, ordered_top_k: None, nullness: Default::default(), matches: Vec::new(),
    }).unwrap());
    for (catalog_rows,expected_left) in [(None,false),(Some(1),true),(Some(2),false),(Some(10),false)] {
        let catalog = match catalog_rows {
            None => TableCatalog::default(),
            Some(rows) => TableCatalog::default().fold(&BTreeMap::from([(table_name.clone(),TableMeta { row_count: rows,..Default::default() })])).unwrap(),
        };
        let snapshot = Snapshot::new(Arc::new(TrieCatalog::new(1 << 20).unwrap()),Arc::new(catalog),Arc::new(LiveIndex::new(None, rtdb_format::trie::TrieConfig::default())), rtdb_testkit::keys::lineage_keys());
        let database = DatabaseSnapshot::from_read(rtdb_testkit::snapshot::over_bare_snapshot(snapshot), Arc::new(BufferPool::new(Arc::new(MemoryStore::default()),1 << 20, &rtdb_testkit::TestHostClock)), crate::open_source);
        let catalog = CatalogSnapshot::new("xtdb",BTreeMap::from([("xtdb".into(),database)]),false).unwrap();
        let context = QueryContext::new(catalog,MemoryBudget::new(1 << 24),Timestamp(0),"UTC",QueryOptions::default(),&CancellationToken::new()).unwrap();
        let execution = Execution { parameters: Arc::new(BoundParameters::infer(vec![],&context.memory).unwrap()),outer: OuterRows::empty(&context.memory).unwrap(),context,bindings: None,analysis: None };
        let filtered = Arc::new(Relation::new(scan.schema().clone(),RelationNode::Filter { input: Arc::clone(&scan),predicate: Expr::Literal(Value::Bool(false)) }).unwrap());
        assert_eq!(crate::join::build_left(&filtered,&numbers(1,&[1,2]),JoinKind::Left,&execution).unwrap(),expected_left);
    }
}

#[tokio::test]
async fn absent_values_build_does_not_open_negative_threshold_spill() {
    let execution = execution(1,-1);let baseline = execution.context.memory.used_bytes();
    let mut cursor = open(join(numbers(0,&[]),numbers(1,&[1]),JoinKind::Inner,None),&execution).await;
    assert!(cursor.next_batch().await.unwrap().is_none());assert_eq!(execution.context.spill_peak_bytes(),0);
    drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);assert_eq!(execution.context.spill_bytes(),0);
}

fn raw_build(emit: impl FnOnce(&mut rtdb_plan::RegexFormBuilder<'_>) -> rtdb_types::Result<()>) -> RegexForm {
    let mut builder = rtdb_plan::RegexFormBuilder::new_untracked();
    emit(&mut builder).unwrap();
    builder.finish().unwrap()
}
fn raw_literal(value: rtdb_types::Value) -> RegexForm { raw_build(|builder| builder.literal(&value)) }

#[tokio::test]
async fn arrow_equijoin_matches_float_widths_and_rejects_unknown_vector_keys_across_spill() {
    let vector = |value| Value::list(vec![value]);
    let build = [vector(Value::F32(17.0)), vector(Value::Null), Value::Null];
    let probe = [vector(Value::F64(17.0)), vector(Value::F64(18.0)), vector(Value::Null), Value::Null];
    for threshold in [0, 100] {
        let execution = execution(32, threshold);
        let left = table(0, &build);
        let right = table(1, &probe);
        let condition = equal(&left, &right);
        let relation = join(left, right, JoinKind::Inner, Some(condition));
        let runtime = EmittedRelation::derive(relation, &[], &execution.context.memory).unwrap();
        let mut cursor = crate::operators::build_columns(runtime, execution).await.unwrap().unwrap();
        let mut count = 0;
        while let Some(batch) = cursor.next_batch().await.unwrap() {
            for row in 0..batch.len {
                assert_eq!(batch.columns[0].value(row).unwrap(), build[0]);
                assert_eq!(batch.columns[1].value(row).unwrap(), probe[0]);
                count += 1;
            }
        }
        assert_eq!(count, 1);
    }
}

#[tokio::test]
async fn borrowed_join_list_keys_keep_typed_matches_and_null_semantics_across_spill() {
    for fixed in [false, true] {
        let list = |values: Vec<Value>| if fixed { Value::FixedSizeList(values.into()) } else { Value::list(values) };
        let key = |value: &str| list(vec![Value::Utf8(value.into()), Value::Utf8("tail".into())]);
        let a = key("a");
        let b = key("b");
        let unknown = list(vec![Value::Null, Value::Utf8("tail".into())]);
        let build = [a.clone(), b.clone(), a.clone(), unknown.clone(), Value::Null];
        let probe = [a.clone(), b.clone(), unknown, Value::Null, key("absent")];
        for threshold in [1, 100] {
            let execution = execution(32, threshold);
            let baseline = execution.context.memory.used_bytes();
            let left = table(0, &build);
            let right = table(1, &probe);
            let condition = equal(&left, &right);
            let actual = collect(open(join(left, right, JoinKind::Inner, Some(condition)), &execution).await).await;
            let mut expected_keys = [a.clone(), a.clone(), b.clone()];
            if threshold == 1 {
                expected_keys.sort_by_key(|value| rtdb_query_aggregate::keys::hash_values([value]).unwrap() & 1);
            }
            assert_eq!(actual.into_iter().flatten().collect::<Vec<_>>(),
                expected_keys.map(|value| vec![value.clone(), value]));
            assert_eq!(execution.context.spill_peak_bytes() > 0, threshold == 1);
            assert_eq!(execution.context.spill_bytes(), 0);
            assert_eq!(execution.context.memory.used_bytes(), baseline);
        }
    }
}

#[test]
fn mixed_join_hash_borrows_list_and_timestamp_under_the_decode_budget() {
    use {rtdb_query_columnar::Column, crate::join_key::hash_join_row, rtdb_query_aggregate::keys::{JoinHash, Key}};
    use rtdb_query_aggregate::keys::hash_values;
    use rtdb_types::TimeUnit;

    let execution = execution(32, 0);
    let context = &execution.context;
    let memory = &context.memory;
    let list = Value::list(vec![Value::Utf8("key".repeat(32 * 1024)), Value::Null]);
    let timestamp = Value::Timestamp { value: -3400, unit: TimeUnit::Millisecond, timezone: Some("America/New_York".into()) };
    let fallback = Value::IntervalYearMonth(3);
    let zero = Value::F64(-0.0);
    let columns = [&list, &zero, &timestamp, &fallback].map(|value| {
        let logical = value.logical_type();
        let field = Arc::new(rtdb_columnar::to_field("key", &logical).unwrap());
        let array = rtdb_columnar::build_array_refs(&logical, &[value]).unwrap();
        Column::Arrow { array, field, logical: Some(logical) }
    });
    let batch = ColumnBatch::settled(Vec::from(columns), 1, memory.reserve(1 << 20).unwrap()).unwrap();
    let _held = memory.reserve(memory.available_bytes() - (4 << 10)).unwrap();
    let before = memory.used_bytes();
    assert!(batch.columns[0].bound(0).unwrap() > memory.available_bytes());

    let raw = hash_values([&timestamp, &zero, &fallback, &list]).unwrap();
    let canonical = hash_values([&timestamp, &Value::F64(0.0), &fallback, &list]).unwrap();
    assert_ne!(raw, canonical);
    let positions = [2, 1, 3, 0];
    assert_eq!(hash_join_row(&batch, 0, &positions, false, JoinHash::Vector, context).unwrap(), raw);
    assert_eq!(hash_join_row(&batch, 0, &positions, false, JoinHash::CanonicalZero, context).unwrap(), canonical);

    let key = Key::for_columns(&batch, 0, false, &positions, context).unwrap();
    assert!(key.cached(0).is_none());
    assert_eq!(key.cached(2), Some(&fallback));
    assert!(key.cached(3).is_none());
    assert_eq!(key.equal_at(&key, 0, false, context, None).unwrap(), Some(true));
    assert_eq!(key.equal_at(&key, 3, false, context, None).unwrap(), None);
    let seed = rtdb_testkit::keys::stats_seed();
    let bloom = rtdb_query_aggregate::keys::direct_bloom_hashes(&batch.columns[2], 0, seed).unwrap();
    assert_eq!(bloom.hashes, (rtdb_columnar::hash_value(&timestamp, seed.bloom.0).unwrap(), rtdb_columnar::hash_value_murmur3(&timestamp, seed.bloom.1).unwrap()));
    drop(key);
    assert_eq!(memory.used_bytes(), before);
}

#[test]
fn mixed_join_hash_reports_a_later_read_error_before_an_earlier_hash_error() {
    use {rtdb_query_columnar::Column, crate::join_key::hash_join_row, rtdb_query_aggregate::keys::JoinHash};

    let execution = execution(32, 0);
    let context = &execution.context;
    let batch = ColumnBatch::settled(
        vec![Column::Values(vec![Value::F16(0)]), Column::Values(Vec::new())],
        1, context.memory.reserve(4096).unwrap(),
    ).unwrap();
    let hash = |positions: &[usize]| hash_join_row(&batch, 0, positions, false, JoinHash::Vector, context);
    assert_eq!(hash(&[0]).unwrap_err().code, "rtdb/jvm-half-float");
    assert_eq!(hash(&[0, 1]).unwrap_err().code, "rtdb.query/column-row");
}

#[test]
fn mixed_list_hash_collision_compares_children_without_decoding_either_list() {
    use {rtdb_query_columnar::Column, rtdb_query_aggregate::keys::Key};

    let execution = execution(32, 0);
    let context = &execution.context;
    let memory = &context.memory;
    let floats = Value::list(vec![Value::F64(1.0); 4096]);
    let bytes = Value::list(vec![Value::Binary(1.0f64.to_bits().to_be_bytes().to_vec()); 4096]);
    let page = |value: &Value| {
        let logical = value.logical_type();
        let array = rtdb_columnar::build_array_refs(&logical, &[value]).unwrap();
        let field = Arc::new(rtdb_columnar::to_field("key", &logical).unwrap());
        ColumnBatch::settled(vec![Column::Arrow { array, field, logical: Some(logical) }],
            1, memory.reserve(1 << 20).unwrap()).unwrap()
    };
    let floats = page(&floats);
    let bytes = page(&bytes);
    let _held = memory.reserve(memory.available_bytes() - 4096).unwrap();
    let left = Key::for_columns(&floats, 0, false, &[0], context).unwrap();
    let right = Key::for_columns(&bytes, 0, false, &[0], context).unwrap();
    assert_eq!(left.vector_hash().unwrap(), right.vector_hash().unwrap());
    assert_eq!(left.equal_at(&right, 0, false, context, None).unwrap(), Some(false));
}
