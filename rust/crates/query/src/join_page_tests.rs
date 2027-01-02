use crate::operators::EmittedRelation;
use rtdb_storage_encoding::ordered::StructFields;
use super::*;
use rtdb_columnar::{BoxBatchCursor, ColumnBatch};
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::{BinaryOp,ColumnId,Field,JoinKind,ScalarId};
use rtdb_unit_store::cache::BufferPool;
use {rtdb_storage_encoding::logical::{LogicalType, ScalarType}, rtdb_value::timestamp::Timestamp};
use tokio_util::sync::CancellationToken;
use rtdb_eval::parameters::BoundParameters;
use crate::{CatalogSnapshot,DatabaseSnapshot,QueryContext,QueryOptions};
use crate::operators::expression_execution::OuterRows;

fn execution(batch_rows: usize,threshold: i64) -> Execution {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), crate::open_source);
    let catalog = CatalogSnapshot::new("xtdb",BTreeMap::from([("xtdb".into(),database)])).unwrap();
    let context = QueryContext::new(catalog,MemoryBudget::new(1 << 27),Timestamp(0),"UTC", rtdb_domain::scope::ScopeFilter::Database,QueryOptions { batch_rows,join_build_rows: threshold,..Default::default() },&CancellationToken::new()).unwrap();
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
    build_columns(runtime,execution.clone()).await.unwrap().unwrap()
}
fn rows(page: ColumnBatch) -> Vec<Vec<Value>> {
    (0..page.len).map(|row| page.columns.iter().map(|column| column.value(row).unwrap()).collect()).collect()
}
async fn collect(mut cursor: BoxBatchCursor) -> Vec<Vec<Vec<Value>>> {
    let mut pages = Vec::new();while let Some(page) = cursor.next_batch().await.unwrap() { pages.push(rows(page)); }pages
}
fn inverse(column: Expr) -> Expr { Expr::binary(BinaryOp::Divide,Expr::Literal(Value::I64(1)),column) }

#[tokio::test]
async fn either_build_side_funds_one_computed_key_layout_and_emits_logical_order() {
    let execution = execution(32, 100);
    let memory = &execution.context.memory;
    let left = numbers(0, &[3, 7]);
    let right = numbers(1, &[4, 8]);
    let key = Expr::binary(BinaryOp::Add, left.schema().fields()[0].expression(), Expr::Literal(Value::I64(1)));
    let condition = Expr::binary(BinaryOp::Eq, key, right.schema().fields()[0].expression());
    let relation = join(left, right, JoinKind::Inner, Some(condition.clone()));
    let runtime = EmittedRelation::derive(relation, &[], memory).unwrap();
    let baseline = memory.used_bytes();
    let mut held = Vec::new();
    for build_left in [true, false] {
        let evidence = rtdb_plan::JoinPlanEvidence {
            build_left, build_rows: Some(2), probe_rows: Some(2), reason: rtdb_plan::JoinBuildReason::ExistingOrder,
        };
        let plan = JoinPlan { kind: JoinKind::Inner, condition: Some(&condition), evidence: Some(evidence) };
        let cursor = open_join(plan, Arc::clone(&runtime), execution.clone(), None, false).await.unwrap().unwrap();
        held.push(memory.used_bytes() - baseline);
        assert_eq!(collect(cursor).await, [vec![vec![Value::I64(3), Value::I64(4)], vec![Value::I64(7), Value::I64(8)]]]);
        assert_eq!(memory.used_bytes(), baseline);
    }
    assert!(held[0] > 0);
    assert_eq!(held[0], held[1]);
}

#[tokio::test]
async fn memory_hash_join_finishes_each_probe_page_before_client_batching() {
    for batch_rows in [1,1024] {
        let execution = execution(batch_rows,100);let baseline = execution.context.memory.used_bytes();
        let relation = join(numbers(0,&[10,11]),union(numbers(1,&[20,21]),numbers(1,&[22])),JoinKind::Inner,None);
        let actual = collect(open(relation,&execution).await).await;
        assert_eq!(actual,[vec![vec![Value::I64(10),Value::I64(20)],vec![Value::I64(11),Value::I64(20)],vec![Value::I64(10),Value::I64(21)],vec![Value::I64(11),Value::I64(21)]],vec![vec![Value::I64(10),Value::I64(22)],vec![Value::I64(11),Value::I64(22)]]]);
        assert_eq!(execution.context.memory.used_bytes(),baseline);crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;assert_eq!(execution.context.spill_peak_bytes(),0);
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
async fn membership_drops_temporary_probe_keys_before_returning_the_payload() {
    for (kind, build, expected) in [
        (JoinKind::Semi, vec![2, 3, 4], vec![2, 3, 4]),
        (JoinKind::Anti, vec![5], vec![2, 3, 4]),
        (JoinKind::Semi, vec![2, 4], vec![2, 4]),
    ] {
        let probe = numbers(0, &[2, 3, 4]);
        let build = numbers(1, &build);
        let key = Expr::Coalesce(vec![probe.schema().fields()[0].expression(), Expr::Literal(Value::I64(0))]);
        let computed = Expr::binary(BinaryOp::Eq, key, build.schema().fields()[0].expression());
        let both = Expr::binary(BinaryOp::And, computed.clone(), equal(&probe, &build));
        for condition in [computed, both] {
            let relation = join(probe.clone(), build.clone(), kind, Some(condition));
            for threshold in [100, 0] {
                let execution = execution(32, threshold);
                let baseline = execution.context.memory.used_bytes();
                let pages = collect(open(relation.clone(), &execution).await).await;
                let mut values = pages.into_iter().flatten().map(|row| {
                    let [Value::I64(value)] = row.as_slice() else { panic!("Unexpected probe payload {row:?}") };
                    *value
                }).collect::<Vec<_>>();
                if threshold == 0 { values.sort_unstable(); }
                assert_eq!(values, expected);
                crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
                assert_eq!(execution.context.memory.used_bytes(), baseline);
            }
        }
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
                let selected = (0i64..8).filter(|value|crate::operators::keys::hash_values([&Value::I64(*value)]).unwrap() as usize & 7 == probe_group * 4 + build_part).map(|value|vec![Value::I64(value),Value::I64(value)]).collect::<Vec<_>>();
                if !selected.is_empty() { expected.push(selected); }
            }
        }
        assert_eq!(actual,expected);assert!(execution.context.spill_peak_bytes() > 0);
        assert_eq!(execution.context.memory.used_bytes(),baseline);crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
    }
}

#[tokio::test]
async fn hash_join_traces_completed_spill_bytes_and_decoded_replay_frames() {
    use rtdb_observe::Tracer;

    for threshold in [1, 100] {
        let mut execution = execution(32, threshold);
        let (tracer, mut receiver) = rtdb_observe::recording::trace_recording(16, true, false).unwrap();
        let parent = tracer.start(None, "rtdb.query", &[]).unwrap();
        execution.context = Arc::clone(&execution.context).traced(Some(tracer.clone()), Some(parent.context()));
        let build = numbers(0, &[1, 1]);
        let probe = numbers(1, &[1]);
        let condition = equal(&build, &probe);
        let output = collect(open(join(build, probe, JoinKind::Inner, Some(condition)), &execution).await).await;
        assert_eq!(output.iter().map(Vec::len).sum::<usize>(), 2);
        crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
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
        assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"rtdb.lang/division-by-zero");
        drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
    }
}

#[tokio::test]
async fn computed_join_keys_finish_first_column_before_preparing_second_column() {
    let execution = execution(1,0);let baseline = execution.context.memory.used_bytes();
    let left = numbers(0,&[1,0]);let right = table(1,&[Value::Utf8("a".into()),Value::Utf8("b".into()),Value::Utf8("c".into())]);
    let left_key = left.schema().fields()[0].expression();
    let right_key = right.schema().fields()[0].expression();
    let first = Expr::binary(BinaryOp::Eq, inverse(left_key.clone()), right_key.clone());
    let reached_pattern = Expr::Case {
        branches: vec![(Expr::binary(BinaryOp::Eq, left_key, Expr::Literal(Value::I64(1))),
            Expr::Literal(Value::Utf8("[".into())))],
        otherwise: Box::new(Expr::Literal(Value::Utf8("a".into()))),
    };
    let second_key = Expr::call(ScalarId::RegexpReplace, vec![
        Expr::Literal(Value::Utf8("a".into())), reached_pattern, Expr::Literal(Value::Utf8("b".into())),
    ]).unwrap();
    let second = Expr::binary(BinaryOp::Eq, second_key, right_key);
    let mut cursor = open(join(Arc::clone(&left), Arc::clone(&right), JoinKind::Inner, Some(second.clone())), &execution).await;
    assert_eq!(cursor.next_batch().await.err().unwrap().code.name, "rtdb.regex/invalid-pattern");
    drop(cursor);
    let mut cursor = open(join(left,right,JoinKind::Inner,Some(Expr::binary(BinaryOp::And,first,second))),&execution).await;
    assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"rtdb.lang/division-by-zero");
    drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
}

#[tokio::test]
async fn an_empty_probe_batch_prepares_residual_metadata() {
    let execution = execution(1, 100);
    let right = numbers(1, &[]);
    let empty = Arc::new(Relation::new(right.schema().clone(), RelationNode::LiteralPages { pages: vec![vec![]] }).unwrap());
    let theta = Expr::Like {
        expr: Box::new(Expr::Literal(Value::Utf8("x".into()))),
        pattern: Box::new(Expr::Literal(Value::Utf8("!".into()))),
        escape: Some('!'),
        case_insensitive: false,
        negated: false,
    };
    let mut absent = open(join(numbers(0, &[1]), right, JoinKind::Inner, Some(theta.clone())), &execution).await;
    assert!(absent.next_batch().await.unwrap().is_none());
    let mut present = open(join(numbers(0, &[1]), empty, JoinKind::Inner, Some(theta)), &execution).await;
    assert_eq!(present.next_batch().await.err().unwrap().code, rtdb_eval::errors::INVALID_ESCAPE_SEQUENCE);
}

#[tokio::test]
async fn left_join_on_equal_keys_never_pairs_null_keys_whichever_side_is_built() {
    let execution = execution(1,100);
    let left = table(0,&[Value::Null]);let right = table(1,&[Value::Null]);
    let tied = join(Arc::clone(&left),Arc::clone(&right),JoinKind::Left,Some(equal(&left,&right)));
    assert_eq!(collect(open(tied,&execution).await).await,[vec![vec![Value::Null,Value::Null]]]);
    let left = table(0,&[Value::Null]);let right = table(1,&[Value::Null,Value::Null]);
    let flipped = join(Arc::clone(&left),Arc::clone(&right),JoinKind::Left,Some(equal(&left,&right)));
    assert_eq!(collect(open(flipped,&execution).await).await,[vec![vec![Value::Null,Value::Null]]]);
    let left = table(0,&[Value::Null,Value::Null]);let right = table(1,&[Value::Null,Value::Null]);
    let tied = join(Arc::clone(&left),Arc::clone(&right),JoinKind::Left,Some(equal(&left,&right)));
    assert_eq!(collect(open(tied,&execution).await).await,[vec![vec![Value::Null,Value::Null];2]]);
}

#[tokio::test]
async fn full_join_emits_unmatched_build_rows_as_a_separate_complete_page() {
    for threshold in [0,100] {
        let execution = execution(1,threshold);
        let left = numbers(0,&[1,2]);let right = numbers(1,&[1]);
        let mut cursor = open(join(Arc::clone(&left),Arc::clone(&right),JoinKind::Full,Some(equal(&left,&right))),&execution).await;
        let mut all = Vec::new();while let Some(page) = cursor.next_batch().await.unwrap() { all.extend(rows(page)); }
        assert_eq!(all.len(),2);assert!(all.contains(&vec![Value::I64(1),Value::I64(1)]));assert!(all.contains(&vec![Value::I64(2),Value::Null]));
        drop(cursor);crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
    }
}

#[tokio::test]
async fn returned_join_page_survives_cursor_drop_and_cancelled_next_pull() {
    for threshold in [0,100] {
        let execution = execution(1,threshold);let baseline = execution.context.memory.used_bytes();
        let mut cursor = open(join(numbers(0,&[1,2]),numbers(1,&[3,4]),JoinKind::Inner,None),&execution).await;
        let page = cursor.next_batch().await.unwrap().unwrap();assert_eq!(page.len,4);
        execution.context.cancellation.cancel();assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"rtdb.query-operators/query-cancelled");
        drop(cursor);crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;assert!(execution.context.memory.used_bytes() > baseline);
        drop(page);assert_eq!(execution.context.memory.used_bytes(),baseline);
    }
}

#[test]
fn outer_build_estimates_use_catalog_rows_and_preserve_unknown_live_only_counts() {
    use rtdb_fold_persisted::snapshot::Snapshot;
    use rtdb_catalog::TrieCatalog;
    use rtdb_fold_persisted::live::LiveIndex;
    use rtdb_catalog::{TableCatalog, TableMeta};
    use rtdb_plan::{QualifiedTable,Scan,TableBinding,TemporalFilter};
    use rtdb_storage_encoding::id::TableRef;
    let table_name = TableRef::new("public","docs");
    let scan = Arc::new(Relation::scan(Scan {
        table: TableBinding::new(QualifiedTable { database: "xtdb".into(),table: table_name.clone() }, None, StructFields::from([("c0".into(),LogicalType::Scalar(ScalarType::I64))])),
        columns: vec![field(0,LogicalType::Scalar(ScalarType::I64))],valid_time: TemporalFilter::All,system_time: TemporalFilter::All,clamp_valid_time: false,access: rtdb_plan::ScanAccess::default(),predicates: vec![],nullness: Default::default(), includes_expired: false,
    }).unwrap());
    for (catalog_rows,expected_left) in [(None,false),(Some(1),true),(Some(2),false),(Some(10),false)] {
        let catalog = match catalog_rows {
            None => TableCatalog::default(),
            Some(rows) => TableCatalog::default().fold(&BTreeMap::from([(table_name.clone(),TableMeta { row_count: rows,..Default::default() })])).unwrap(),
        };
        let snapshot = Snapshot::new(Arc::new(TrieCatalog::default()),Arc::new(catalog),Arc::new(LiveIndex::new(None, rtdb_format::trie::TrieConfig::default())), rtdb_keys::memory::lineage_keys());
        let database = DatabaseSnapshot::from_read(rtdb_fold_persisted::read::over_bare_snapshot(snapshot), Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), crate::open_source);
        let catalog = CatalogSnapshot::new("xtdb",BTreeMap::from([("xtdb".into(),database)])).unwrap();
        let context = QueryContext::new(catalog,MemoryBudget::new(1 << 24),Timestamp(0),"UTC", rtdb_domain::scope::ScopeFilter::Database,QueryOptions::default(),&CancellationToken::new()).unwrap();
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
    drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
}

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
        let mut cursor = crate::open_columns::build_columns(runtime, execution).await.unwrap().unwrap();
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
                expected_keys.sort_by_key(|value| crate::operators::keys::hash_values([value]).unwrap() & 1);
            }
            assert_eq!(actual.into_iter().flatten().collect::<Vec<_>>(),
                expected_keys.map(|value| vec![value.clone(), value]));
            assert_eq!(execution.context.spill_peak_bytes() > 0, threshold == 1);
            crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
            assert_eq!(execution.context.memory.used_bytes(), baseline);
        }
    }
}
