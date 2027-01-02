use crate::operators::EmittedRelation;
use super::*;
use rtdb_columnar::{BoxBatchCursor, ColumnBatch};
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::{BinaryOp,ColumnId,Field};
use rtdb_unit_store::cache::BufferPool;
use {rtdb_storage_encoding::logical::{LogicalType, ScalarType}, rtdb_value::timestamp::Timestamp};
use tokio_util::sync::CancellationToken;
use rtdb_eval::parameters::BoundParameters;
use crate::{CatalogSnapshot,DatabaseSnapshot,QueryContext,QueryOptions};
use crate::operators::expression_execution::OuterRows;

fn execution(batch_rows: usize) -> Execution {
    execution_threshold(batch_rows,100_000)
}
fn execution_threshold(batch_rows: usize,join_build_rows: i64) -> Execution {
    execution_budget(batch_rows,join_build_rows,1 << 26)
}
fn execution_budget(batch_rows: usize,join_build_rows: i64,memory: usize) -> Execution {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), crate::open_source);
    let catalog = CatalogSnapshot::new("xtdb",BTreeMap::from([("xtdb".into(),database)])).unwrap();
    let context = QueryContext::new(catalog,MemoryBudget::new(memory),Timestamp(0),"UTC", rtdb_domain::scope::ScopeFilter::Database,QueryOptions { batch_rows,join_build_rows,..Default::default() },&CancellationToken::new()).unwrap();
    Execution { parameters: Arc::new(BoundParameters::infer(vec![],&context.memory).unwrap()),outer: OuterRows::empty(&context.memory).unwrap(),context,bindings: None,analysis: None }
}
fn field(id: u32,data_type: LogicalType) -> Field { Field { id: ColumnId(id),name: format!("c{id}"),qualifier: None,qualified_only: false,unnamed: false,data_type } }
fn column(id: u32) -> Expr { Expr::column(ColumnId(id),LogicalType::Scalar(ScalarType::I64)) }
fn literal(value: i64) -> Expr { Expr::Literal(Value::I64(value)) }
fn table(id: u32,values: &[i64]) -> Arc<Relation> {
    Arc::new(Relation::new(Schema::new(vec![field(id,LogicalType::Scalar(ScalarType::I64))]).unwrap(),RelationNode::Values { rows: values.iter().map(|value|vec![literal(*value)]).collect() }).unwrap())
}
fn union(left: Arc<Relation>,right: Arc<Relation>) -> Arc<Relation> {
    Arc::new(Relation::new(left.schema().clone(),RelationNode::Set { left,right,operator: SetOperator::Union,all: true }).unwrap())
}
fn mark(input: Arc<Relation>,dependent: Arc<Relation>,comparison: Expr,correlated: bool) -> Arc<Relation> {
    let output = field(2,LogicalType::Scalar(ScalarType::Bool).maybe());
    let schema = input.schema().concat(&Schema::new(vec![output.clone()]).unwrap()).unwrap();
    Arc::new(Relation::new(schema,RelationNode::Mark { input,dependent,arguments: if correlated { vec![(0,column(0))] } else { vec![] },condition: None,comparison,output }).unwrap())
}
async fn open(relation: Arc<Relation>,execution: &Execution) -> BoxBatchCursor {
    let runtime = EmittedRelation::derive(Arc::clone(&relation),execution.parameters.types(),&execution.context.memory).unwrap();
    build_columns(runtime,execution.clone()).await.unwrap().unwrap()
}
fn inverse_equals_one(column: Expr) -> Expr { Expr::binary(BinaryOp::Eq,Expr::binary(BinaryOp::Divide,literal(1),column),literal(1)) }

#[tokio::test]
async fn correlated_apply_uses_the_same_probe_order_for_semi_anti_and_exists_bits() {
    use rtdb_plan::ApplyKind;

    let execution = execution(17);
    let baseline = execution.context.memory.used_bytes();
    let probes = (0..131).collect::<Vec<i64>>();
    let hits = [0, 63, 64, 130];
    for kind in [ApplyKind::Semi, ApplyKind::Anti, ApplyKind::Exists] {
        let input = table(0, &probes);
        let parameter = Expr::Parameter { index: 0, data_type: LogicalType::Scalar(ScalarType::I64) };
        let dependent = Arc::new(table(1, &hits).filter(Expr::binary(BinaryOp::Eq, column(1), parameter)).unwrap());
        let output = (kind == ApplyKind::Exists).then(|| field(2, LogicalType::Scalar(ScalarType::Bool)));
        let schema = kind.result_schema(input.schema(), dependent.schema(), output.as_ref()).unwrap();
        let relation = Arc::new(Relation::new(schema, RelationNode::Apply {
            input, dependent, arguments: vec![(0, column(0))], kind, output,
        }).unwrap());
        let mut cursor = open(relation, &execution).await;
        let expected = probes.iter().filter_map(|&id| {
            let found = hits.contains(&id);
            if kind == ApplyKind::Exists { Some(vec![Value::I64(id), Value::Bool(found)]) }
            else { (found == (kind == ApplyKind::Semi)).then(|| vec![Value::I64(id)]) }
        }).collect::<Vec<_>>();
        let mut actual = Vec::new();
        while let Some(page) = cursor.next_batch().await.unwrap() { actual.extend(page_rows(page)); }
        assert_eq!(actual, expected);
        drop(cursor);
        assert_eq!(execution.context.memory.used_bytes(), baseline);
    }
}

#[tokio::test]
async fn correlated_mark_adds_a_nullable_boolean_to_the_original_arrow_input() {
    let execution = execution(1);
    let relation = mark(table(0, &[1, 2]), table(1, &[1]), Expr::binary(BinaryOp::Eq, column(0), column(1)), true);
    let runtime = EmittedRelation::derive(relation, &[], &execution.context.memory).unwrap();
    let mut cursor = crate::open_columns::build_columns(runtime, execution).await.unwrap().expect("Expected an Arrow mark");
    let batch = cursor.next_batch().await.unwrap().unwrap();
    assert_eq!(batch.len, 2);
    assert!(batch.columns.iter().all(|column| matches!(column, rtdb_columnar::Column::Arrow { .. })));
    assert_eq!(batch.columns[1].value(0).unwrap(), Value::Bool(true));
    assert_eq!(batch.columns[1].value(1).unwrap(), Value::Bool(false));
    assert!(cursor.next_batch().await.unwrap().is_none());
}

#[tokio::test]
async fn correlated_mark_admits_argument_layout_only_when_an_outer_row_is_reached() {
    let execution = execution(2);
    let relation = |rows: &[i64]| {
        let input = table(0, rows);
        let output = field(2, LogicalType::Scalar(ScalarType::Bool).maybe());
        let schema = input.schema().concat(&Schema::new(vec![output.clone()]).unwrap()).unwrap();
        Arc::new(Relation::new(schema, RelationNode::Mark {
            input,
            dependent: table(1, &[1]),
            arguments: vec![(usize::MAX, column(0))],
            condition: None,
            comparison: Expr::binary(BinaryOp::Eq, column(0), column(1)),
            output,
        }).unwrap())
    };
    let mut empty = open(relation(&[]), &execution).await;
    while let Some(page) = empty.next_batch().await.unwrap() {
        assert_eq!(page.len, 0);
    }

    let mut reached = open(relation(&[1]), &execution).await;
    let error = reached.next_batch().await.err().unwrap();
    assert_eq!(error.code.name, "rtdb.query/parameter-count");
}

#[test]
fn scalar_membership_admits_nullable_and_encoded_legs_in_either_operand_order() {
    use crate::operators::mark::batch_membership_keys;
    use rtdb_storage_encoding::logical::RunEndWidth;

    let integer = LogicalType::Scalar(ScalarType::I64);
    let scalars = integer.join(&LogicalType::Scalar(ScalarType::Utf8)).maybe();
    let nested = integer.join(&LogicalType::list(integer.clone()));
    let probe = Schema::new(vec![field(0, integer.clone()), field(1, integer.clone().maybe())]).unwrap();
    for (ty, expected) in [
        (LogicalType::Null, Some((1, 0))),
        (scalars, Some((1, 0))),
        (integer.maybe().run_end_encoded(RunEndWidth::I32).unwrap(), Some((1, 0))),
        (nested, None),
    ] {
        let build = Schema::new(vec![field(3, ty)]).unwrap();
        let left = probe.fields()[1].expression();
        let right = build.fields()[0].expression();
        for (a, b) in [(left.clone(), right.clone()), (right, left)] {
            let comparison = Expr::binary(BinaryOp::Eq, a, b);
            assert_eq!(batch_membership_keys(&probe, &build, &comparison), expected);
        }
    }
}

#[tokio::test]
async fn uncorrelated_arrow_membership_handles_null_and_empty_builds() {
    let execution = execution(2);
    let schema = |id| Schema::new(vec![field(id, LogicalType::Scalar(ScalarType::I64).maybe())]).unwrap();
    let values = |id, values: &[Value]| Arc::new(Relation::new(schema(id), RelationNode::Values {
        rows: values.iter().cloned().map(|value| vec![Expr::Literal(value)]).collect(),
    }).unwrap());
    let input = [Value::I64(1), Value::I64(4), Value::Null];
    for (candidates, expected) in [
        (vec![Value::I64(1), Value::Null], [Value::Bool(true), Value::Null, Value::Null]),
        (vec![Value::I64(1)], [Value::Bool(true), Value::Bool(false), Value::Null]),
        (vec![], [Value::Bool(false), Value::Bool(false), Value::Bool(false)]),
    ] {
        let relation = mark(values(0, &input), values(1, &candidates),
            Expr::binary(BinaryOp::Eq, schema(0).fields()[0].expression(), schema(1).fields()[0].expression()), false);
        let runtime = EmittedRelation::derive(Arc::clone(&relation), &[], &execution.context.memory).unwrap();
        let mut columns = crate::open_columns::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected Arrow membership");
        let batch = columns.next_batch().await.unwrap().unwrap();
        assert_eq!(batch.len, 3);
        assert!(batch.columns.iter().all(|column| matches!(column, rtdb_columnar::Column::Arrow { .. })));
        assert_eq!((0..3).map(|row| batch.columns[1].value(row).unwrap()).collect::<Vec<_>>(), expected);
        assert!(columns.next_batch().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn membership_spill_keeps_probe_payloads_and_global_null_facts() {
    let execution = execution_threshold(1, 1);
    let data_type = LogicalType::Scalar(ScalarType::I64).maybe();
    let candidate = field(1, data_type);
    let dependent = Arc::new(Relation::new(Schema::new(vec![candidate.clone()]).unwrap(), RelationNode::Values {
        rows: vec![vec![literal(1)], vec![literal(2)], vec![Expr::Literal(Value::Null)]],
    }).unwrap());
    let relation = mark(table(0, &[1, 3, 2]), dependent,
        Expr::binary(BinaryOp::Eq, column(0), candidate.expression()), false);
    let mut pages = open(Arc::clone(&relation), &execution).await;
    let mut expected = Vec::new();
    while let Some(page) = pages.next_batch().await.unwrap() {
        expected.extend(page_rows(page));
    }
    drop(pages);
    let runtime = EmittedRelation::derive(relation, &[], &execution.context.memory).unwrap();
    let mut columns = crate::open_columns::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected Arrow membership spill");
    let mut actual = Vec::new();
    while let Some(batch) = columns.next_batch().await.unwrap() {
        assert!(execution.context.spill_bytes() > 0);
        actual.extend((0..batch.len).map(|row| batch.columns.iter().map(|column| column.value(row).unwrap()).collect::<Vec<_>>()));
    }
    assert_eq!(actual, expected);
    assert!(actual.contains(&vec![Value::I64(3), Value::Null]));
    assert_eq!(actual.len(), 3);
    crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
}

#[tokio::test]
async fn scalar_membership_marks_the_probe_key_at_its_payload_position() {
    let ty = LogicalType::Scalar(ScalarType::I64).maybe();
    let probe_key = field(0, ty.clone());
    let build_key = field(1, ty.clone());
    let values = |payload, key: &Field, rows: &[(i64, Value)]| {
        Arc::new(Relation::new(
            Schema::new(vec![field(payload, ty.clone()), key.clone()]).unwrap(),
            RelationNode::Values {
                rows: rows.iter().map(|(payload, key)| vec![literal(*payload), Expr::Literal(key.clone())]).collect(),
            },
        ).unwrap())
    };
    let input = values(3, &probe_key, &[(7, Value::I64(1)), (1, Value::I64(3)), (9, Value::Null)]);
    let dependent = values(4, &build_key, &[(3, Value::I64(1)), (9, Value::Null)]);
    let comparison = Expr::binary(BinaryOp::Eq, probe_key.expression(), build_key.expression());
    let relation = mark(input, dependent, comparison, false);
    for threshold in [0, 10] {
        let execution = execution_threshold(32, threshold);
        let runtime = EmittedRelation::derive(Arc::clone(&relation), &[], &execution.context.memory).unwrap();
        let mut cursor = crate::open_columns::build_columns(runtime, execution.clone()).await.unwrap().unwrap();
        let mut rows = Vec::new();
        while let Some(page) = cursor.next_batch().await.unwrap() {
            rows.extend(page_rows(page));
        }
        assert_eq!(execution.context.spill_peak_bytes() > 0, threshold == 0);
        assert_eq!(rows.len(), 3);
        assert!(rows.contains(&vec![Value::I64(7), Value::I64(1), Value::Bool(true)]));
        assert!(rows.contains(&vec![Value::I64(1), Value::I64(3), Value::Null]));
        assert!(rows.contains(&vec![Value::I64(9), Value::Null, Value::Null]));
    }
}

#[tokio::test]
async fn correlated_scalar_apply_keeps_computed_dependent_vectors() {
    use rtdb_plan::{ApplyKind, NamedExpr};
    let execution = execution(2);
    let input = table(0, &[1, 2]);
    let value = field(2, LogicalType::Scalar(ScalarType::I64));
    let dependent = Arc::new(table(1, &[10]).project(vec![NamedExpr { field: value.clone(), expr: Expr::binary(
        BinaryOp::Add, column(1), Expr::Parameter { index: 0, data_type: LogicalType::Scalar(ScalarType::I64) },
    ) }]).unwrap());
    let output = field(3, value.data_type.maybe());
    let schema = input.schema().concat(&Schema::new(vec![output.clone()]).unwrap()).unwrap();
    let relation = Arc::new(Relation::new(schema, RelationNode::Apply {
        input, dependent, arguments: vec![(0, column(0))], kind: ApplyKind::Scalar, output: Some(output),
    }).unwrap());
    let runtime = EmittedRelation::derive(Arc::clone(&relation), &[], &execution.context.memory).unwrap();
    let mut columns = crate::open_columns::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected Arrow Apply");
    let batch = columns.next_batch().await.unwrap().unwrap();
    assert_eq!(batch.len, 2);
    let actual = (0..batch.len).map(|row| batch.columns[1].value(row).unwrap()).collect::<Vec<_>>();
    assert_eq!(actual, [Value::I64(11), Value::I64(12)]);
    assert!(columns.next_batch().await.unwrap().is_none());
}

#[tokio::test]
async fn correlated_mark_checks_every_comparison_in_the_reached_dependent_page() {
    let execution = execution(100);
    let dependent = union(table(1, &[0; 100]), table(1, &[1, 2]));
    let dependent = Arc::new(dependent.filter(Expr::Literal(Value::Bool(true))).unwrap());
    let eq = |value| Expr::binary(BinaryOp::Eq, column(1), literal(value));
    let comparison = Expr::Case {
        branches: vec![(eq(0), Expr::Literal(Value::Bool(false))), (eq(1), Expr::Literal(Value::Bool(true)))],
        otherwise: Box::new(inverse_equals_one(Expr::binary(BinaryOp::Subtract, column(1), literal(2)))),
    };
    let relation = mark(table(0, &[1]), dependent, comparison, true);
    let runtime = EmittedRelation::derive(Arc::clone(&relation), &[], &execution.context.memory).unwrap();
    let mut columns = crate::open_columns::build_columns(runtime, execution.clone()).await.unwrap().expect("Expected Arrow membership output");
    // A `true` comparison settles the mark and absorbs later comparisons on the page.
    assert_eq!(page_rows(columns.next_batch().await.unwrap().unwrap()), [[Value::I64(1), Value::Bool(true)]]);
    assert!(columns.next_batch().await.unwrap().is_none());
}

#[tokio::test]
async fn mark_checks_eligibility_and_keeps_unknown_marks_in_memory_and_on_disk() {
    let data_type = LogicalType::Scalar(ScalarType::I64).maybe();
    let left_field = field(0,data_type.clone());
    let left_schema = Schema::new(vec![left_field.clone()]).unwrap();
    let input = Arc::new(Relation::new(left_schema.clone(),RelationNode::Values {
        rows: [Value::I64(1),Value::I64(2),Value::I64(3),Value::Null].into_iter().map(|value|vec![Expr::Literal(value)]).collect(),
    }).unwrap());
    let right_key = field(1,data_type.clone());
    let right_value = field(2,data_type);
    let dependent = Arc::new(Relation::new(Schema::new(vec![right_key.clone(),right_value.clone()]).unwrap(),RelationNode::Values {
        rows: vec![
            vec![literal(2),literal(2)], vec![literal(3),Expr::Literal(Value::Null)],
            vec![literal(5),literal(7)], vec![Expr::Literal(Value::Null),literal(9)],
        ],
    }).unwrap());
    let condition = Expr::binary(BinaryOp::Eq,Expr::binary(BinaryOp::Add,left_field.expression(),literal(1)),right_key.expression());
    let comparison = Expr::binary(BinaryOp::Gt,right_value.expression(),literal(0));
    let output = field(3,LogicalType::Scalar(ScalarType::Bool).maybe());
    let schema = left_schema.concat(&Schema::new(vec![output.clone()]).unwrap()).unwrap();
    let relation = Arc::new(Relation::new(schema,RelationNode::Mark {
        input,dependent,arguments: vec![],condition: Some(condition),comparison,output,
    }).unwrap());
    for threshold in [1,100] {
        let execution = execution_threshold(1,threshold);
        let baseline = execution.context.memory.used_bytes();
        let mut cursor = open(Arc::clone(&relation),&execution).await;
        let mut results = std::collections::BTreeMap::new();
        while let Some(page) = cursor.next_batch().await.unwrap() {
            if threshold == 1 { assert!(execution.context.spill_bytes() > 0); }
            for row in page_rows(page) {
                let [probe,mark] = <[Value;2]>::try_from(row).unwrap();
                let key = match probe { Value::I64(value) => Some(value),Value::Null => None,_ => panic!("Unexpected mark input") };
                assert!(results.insert(key,mark).is_none());
            }
        }
        assert_eq!(results,std::collections::BTreeMap::from([
            (Some(1),Value::Bool(true)),(Some(2),Value::Null),(Some(3),Value::Bool(false)),(None,Value::Bool(false)),
        ]));
        drop(cursor);
        assert_eq!(execution.context.memory.used_bytes(),baseline);
        crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
    }
}

/// An equality beside `OR FALSE` is no key, so the mark compares every pair with it.
#[tokio::test]
async fn a_hashed_mark_is_the_mark_of_every_pair_in_memory_and_on_disk() {
    use Value::{F64, I64, Null};
    let (int, double) = (LogicalType::Scalar(ScalarType::I64).maybe(), LogicalType::Scalar(ScalarType::F64).maybe());
    let values = |fields: Vec<Field>, rows: &[(Value, Value)]| Arc::new(Relation::new(Schema::new(fields).unwrap(), RelationNode::Values {
        rows: rows.iter().map(|(key, value)| vec![Expr::Literal(key.clone()), Expr::Literal(value.clone())]).collect(),
    }).unwrap());
    let [key, value, other_key, other] = [field(0, double.clone()), field(1, int.clone()), field(3, int), field(4, double)];
    let keys = [F64(0.0), F64(-0.0), F64(1.0), F64(2.0), F64(1.5), F64(f64::NAN), Null];
    let input = values(vec![key.clone(), value.clone()], &keys.iter().flat_map(|key| [(key.clone(), I64(1)), (key.clone(), Null)]).collect::<Vec<_>>());
    let dependent = values(vec![other_key.clone(), other.clone()], &[
        (I64(0), F64(1.0)), (I64(1), F64(2.0)), (I64(1), Null), (I64(2), F64(3.0)), (Null, F64(1.0)), (I64(7), F64(1.0)),
    ]);
    let equality = Expr::binary(BinaryOp::Eq, key.expression(), other_key.expression());
    let every_pair = Expr::binary(BinaryOp::Or, equality.clone(), Expr::Literal(Value::Bool(false)));
    for comparison in [Expr::binary(BinaryOp::Eq, value.expression(), other.expression()), Expr::Literal(Value::Bool(true))] {
        for threshold in [1, 100] {
            let mut answers = Vec::new();
            for condition in [&equality, &every_pair] {
                assert_eq!(crate::operators::mark::hashed_equalities(&Some(condition.clone()), &comparison).is_some(), std::ptr::eq(condition, &equality));
                let output = field(5, LogicalType::Scalar(ScalarType::Bool).maybe());
                let schema = input.schema().concat(&Schema::new(vec![output.clone()]).unwrap()).unwrap();
                let relation = Arc::new(Relation::new(schema, RelationNode::Mark { input: Arc::clone(&input), dependent: Arc::clone(&dependent),
                    arguments: vec![], condition: Some(condition.clone()), comparison: comparison.clone(), output }).unwrap());
                let execution = execution_threshold(2, threshold);
                let mut cursor = open(relation, &execution).await;
                let mut rows = Vec::new();
                while let Some(page) = cursor.next_batch().await.unwrap() { rows.extend(page_rows(page).into_iter().map(|row| format!("{row:?}"))); }
                assert_eq!(execution.context.spill_peak_bytes() > 0, threshold == 1);
                drop(cursor);
                crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
                rows.sort();
                assert_eq!(rows.len(), 2 * keys.len());
                answers.push(rows);
            }
            assert_eq!(answers[0], answers[1]);
        }
    }
}

/// All candidates with a key share it, so one part holds them, and it is larger than the memory of the query. It is read in
/// turns, and a match in the last turn counts. The candidates without a key are not kept.
#[tokio::test]
async fn a_spilled_mark_reads_the_part_of_one_frequent_key_in_turns() {
    const ROWS: i64 = 512;
    let int = LogicalType::Scalar(ScalarType::I64).maybe();
    let table = |fields: [Field; 2], rows: Vec<(Value, i64)>| Arc::new(Relation::new(Schema::new(fields.to_vec()).unwrap(), RelationNode::Values {
        rows: rows.into_iter().map(|(key, value)| vec![Expr::Literal(key), literal(value)]).collect(),
    }).unwrap());
    // 64 copies of each value of the column `id` beside the key and the value, 64 times over.
    let widened = |input: Arc<Relation>, id: u32, into: u32| {
        let wide = Expr::List(vec![input.schema().get(ColumnId(id)).unwrap().expression(); 64]);
        let kept = [3, 4].map(|id| input.schema().get(ColumnId(id)).unwrap().clone());
        let expressions = kept.into_iter().map(|field| rtdb_plan::NamedExpr { expr: field.expression(), field })
            .chain([rtdb_plan::NamedExpr { field: field(into, wide.data_type()), expr: wide }]).collect();
        Arc::new(input.project(expressions).unwrap())
    };
    let [key, value, other_key, other] = [0, 1, 3, 4].map(|id| field(id, int.clone()));
    let asked = [(Value::I64(7), 0, true), (Value::I64(7), ROWS - 1, true), (Value::I64(7), ROWS, false), (Value::I64(8), 0, false), (Value::Null, 0, false)];
    let input = table([key.clone(), value.clone()], asked.iter().map(|(key, value, _)| (key.clone(), *value)).collect());
    let candidates: Vec<(Value, i64)> = (0..ROWS).flat_map(|value| [(Value::I64(7), value), (Value::Null, value)]).collect();
    let candidate_pages: Vec<Vec<Vec<Expr>>> = candidates.chunks(1).map(|chunk| {
        chunk.iter().map(|(key, value)| vec![Expr::Literal(key.clone()), literal(*value)]).collect()
    }).collect();
    let candidate_source = Arc::new(Relation::new(
        Schema::new(vec![other_key.clone(), other.clone()]).unwrap(),
        RelationNode::LiteralPages { pages: candidate_pages },
    ).unwrap());
    let dependent = widened(widened(candidate_source, 4, 6), 6, 7);
    let output = field(5, LogicalType::Scalar(ScalarType::Bool).maybe());
    let schema = input.schema().concat(&Schema::new(vec![output.clone()]).unwrap()).unwrap();
    let relation = Arc::new(Relation::new(schema, RelationNode::Mark { input, dependent, arguments: vec![],
        condition: Some(Expr::binary(BinaryOp::Eq, key.expression(), other_key.expression())),
        comparison: Expr::binary(BinaryOp::Eq, value.expression(), other.expression()), output }).unwrap());
    let execution = execution_budget(1, 3, 12 << 20);
    assert!(ROWS as usize * 64 * 64 * size_of::<i64>() > execution.context.memory.limit_bytes());
    let mut cursor = open(relation, &execution).await;
    let mut marks = Vec::new();
    while let Some(page) = cursor.next_batch().await.unwrap() {
        assert!(execution.context.spill_bytes() > 0);
        marks.extend(page_rows(page).into_iter().map(|row| format!("{row:?}")));
    }
    marks.sort();
    let mut expected = asked.map(|(key, value, mark)| format!("{:?}", vec![key, Value::I64(value), Value::Bool(mark)]));
    expected.sort();
    assert_eq!(marks, expected);
    drop(cursor);
    crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
}

#[tokio::test]
async fn mark_publishes_one_complete_page_for_each_nonempty_probe_page() {
    for batch_rows in [1,1024] {
        for correlated in [false,true] {
            let execution = execution(batch_rows);let baseline = execution.context.memory.used_bytes();
            let input = union(table(0,&[1,2]),table(0,&[3]));
            let relation = mark(input,table(1,&[1,3]),Expr::binary(BinaryOp::Eq,column(0),column(1)),correlated);
            let mut cursor = open(relation,&execution).await;
            let first = cursor.next_batch().await.unwrap().unwrap();
            let second = cursor.next_batch().await.unwrap().unwrap();
            assert_eq!(page_rows(first), [[Value::I64(1), Value::Bool(true)], [Value::I64(2), Value::Bool(false)]]);
            assert_eq!(page_rows(second), [[Value::I64(3), Value::Bool(true)]]);
            assert!(cursor.next_batch().await.unwrap().is_none());
            drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
        }
    }
}

#[tokio::test]
async fn correlated_mark_finishes_dependent_pages_after_true() {
    let execution = execution(1);
    let baseline = execution.context.memory.used_bytes();
    // Under `Query.Failures`, a settled `true` absorbs later comparison failures.
    for dependent in [union(table(1, &[1]), table(1, &[0])), table(1, &[1, 0])] {
        let relation = mark(table(0, &[1]), dependent, inverse_equals_one(column(1)), true);
        let mut cursor = open(relation, &execution).await;
        assert_eq!(page_rows(cursor.next_batch().await.unwrap().unwrap()), [[Value::I64(1), Value::Bool(true)]]);
        assert!(cursor.next_batch().await.unwrap().is_none());
        drop(cursor);
        assert_eq!(execution.context.memory.used_bytes(), baseline);
        crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
    }
    // Without a settling `true`, a failing comparison still errors.
    let relation = mark(table(0, &[1]), union(table(1, &[2]), table(1, &[0])), inverse_equals_one(column(1)), true);
    let mut cursor = open(relation, &execution).await;
    assert_eq!(cursor.next_batch().await.err().unwrap().code.name, "rtdb.lang/division-by-zero");
    drop(cursor);
    assert_eq!(execution.context.memory.used_bytes(), baseline);
    crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
}

#[tokio::test]
async fn limit_cannot_hide_later_probe_row_failure_in_mark_page() {
    let execution = execution(1);let baseline = execution.context.memory.used_bytes();
    for correlated in [false,true] {
        let input = mark(table(0,&[1,0]),table(1,&[1]),inverse_equals_one(column(0)),correlated);
        let relation = Arc::new(Relation::new(input.schema().clone(),RelationNode::Limit { input,offset: None,fetch: Some(literal(1)) }).unwrap());
        let mut cursor = open(relation,&execution).await;
        assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"rtdb.lang/division-by-zero");
        drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
    }
}

#[tokio::test]
async fn empty_values_produce_no_mark_page_for_correlated_or_shared_candidates() {
    let execution = execution(1);
    for correlated in [false,true] {
        let relation = mark(table(0,&[]),table(1,&[1]),Expr::binary(BinaryOp::Eq,column(0),column(1)),correlated);
        let mut cursor = open(relation,&execution).await;
        assert!(cursor.next_batch().await.unwrap().is_none());
        assert!(cursor.next_batch().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn shared_mark_stops_after_true_within_loaded_candidate_rows() {
    let execution = execution(1);
    let relation = mark(table(0,&[1]),table(1,&[1,0]),inverse_equals_one(column(1)),false);
    let mut cursor = open(relation,&execution).await;
    assert_eq!(page_rows(cursor.next_batch().await.unwrap().unwrap()),[[Value::I64(1),Value::Bool(true)]]);
}

#[tokio::test]
async fn shared_mark_reuses_the_first_spill_page_until_a_later_page_is_reached() {
    use rtdb_observe::Tracer;
    use Value::{Bool, I64, Null};

    let comparison = Expr::binary(BinaryOp::Eq, column(0), Expr::binary(BinaryOp::Add, column(1), literal(0)));
    let nullable = LogicalType::Scalar(ScalarType::I64).maybe();
    let single = typed_table(1, &[I64(1), Null], nullable.clone());
    let multiple = union(typed_table(1, &[I64(1)], nullable.clone()), typed_table(1, &[I64(2), Null], nullable));
    for (dependent, two, expected_frames) in [(single, Null, 1), (multiple, Bool(true), 5)] {
        let mut execution = execution_threshold(1, 0);
        let baseline = execution.context.memory.used_bytes();
        let (tracer, mut receiver) = rtdb_observe::recording::trace_recording(16, true, false).unwrap();
        let parent = tracer.start(None, "rtdb.query", &[]).unwrap();
        execution.context = Arc::clone(&execution.context).traced(Some(tracer.clone()), Some(parent.context()));
        let relation = mark(table(0, &[1, 1, 2, 1, 3, 1]), dependent, comparison.clone(), false);
        let mut cursor = open(relation, &execution).await;
        let page = cursor.next_batch().await.unwrap().unwrap();
        assert_eq!(page_rows(page), [
            vec![I64(1), Bool(true)], vec![I64(1), Bool(true)], vec![I64(2), two],
            vec![I64(1), Bool(true)], vec![I64(3), Null], vec![I64(1), Bool(true)],
        ]);
        assert!(cursor.next_batch().await.unwrap().is_none());
        drop((cursor, parent));
        assert!(execution.context.spill_peak_bytes() > 0);
        crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
        assert_eq!(execution.context.memory.used_bytes(), baseline);
        tracer.close();

        let mut frames = Vec::new();
        while let Some(span) = receiver.next().await {
            for (_, value) in span.attributes().filter(|(name, _)| *name == "cursor.mark_spill.candidate_replay_frames") {
                assert_eq!(span.name, "query.cursor.mark-join");
                frames.push(value.parse::<u64>().unwrap());
            }
        }
        assert_eq!(frames, [expected_frames]);
    }
}

#[tokio::test]
async fn shared_mark_reports_the_first_reached_spill_comparison_error_after_page_reuse() {
    let execution = execution_threshold(1, 0);
    let baseline = execution.context.memory.used_bytes();
    let dependent = union(table(1, &[1]), table(1, &[0]));
    let comparison = Expr::Case {
        branches: vec![(Expr::binary(BinaryOp::Eq, column(0), column(1)), Expr::Literal(Value::Bool(true)))],
        otherwise: Box::new(Expr::binary(BinaryOp::Eq,
            Expr::binary(BinaryOp::Divide, literal(1), column(1)), literal(2))),
    };
    let mut cursor = open(mark(table(0, &[1, 1, 3]), dependent, comparison, false), &execution).await;
    assert_eq!(cursor.next_batch().await.err().unwrap().code.name, "rtdb.lang/division-by-zero");
    drop(cursor);
    assert!(execution.context.spill_peak_bytes() > 0);
    crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
    assert_eq!(execution.context.memory.used_bytes(), baseline);
}

fn typed_table(id: u32,values: &[Value],data_type: LogicalType) -> Arc<Relation> {
    Arc::new(Relation::new(Schema::new(vec![field(id,data_type)]).unwrap(),RelationNode::Values { rows: values.iter().cloned().map(|value|vec![Expr::Literal(value)]).collect() }).unwrap())
}
fn page_rows(page: ColumnBatch) -> Vec<Vec<Value>> {
    (0..page.len).map(|row| page.columns.iter().map(|column| column.value(row).unwrap()).collect()).collect()
}

#[tokio::test]
async fn spilled_timestamp_membership_preserves_the_typed_multiset() {
    use rtdb_storage_encoding::logical::TimeUnit;
    use Value::{Bool, Null};

    let timestamp = |value, zone: &str| Value::instant(value, TimeUnit::Microsecond, zone);
    let probe_key = timestamp(-1_000_001, "America/New_York");
    let miss = timestamp(1_000_001, "America/New_York");
    let build_key = timestamp(-1_000_001, "UTC");
    let input = typed_table(0, &[probe_key.clone(), miss.clone(), Null, probe_key.clone()], probe_key.logical_type().maybe());
    let dependent = typed_table(1, &[build_key.clone(), Null], build_key.logical_type().maybe());
    let comparison = Expr::binary(BinaryOp::Eq, input.schema().fields()[0].expression(), dependent.schema().fields()[0].expression());
    let relation = mark(input, dependent, comparison, false);
    let expected = [vec![probe_key.clone(), Bool(true)], vec![probe_key, Bool(true)], vec![miss, Null], vec![Null, Null]];
    for threshold in [0, 10] {
        let execution = execution_threshold(1, threshold);
        let baseline = execution.context.memory.used_bytes();
        let mut cursor = open(Arc::clone(&relation), &execution).await;
        let mut rows = Vec::new();
        while let Some(page) = cursor.next_batch().await.unwrap() {
            rows.extend(page_rows(page));
        }
        assert_eq!(rows.len(), expected.len());
        for row in &expected {
            let index = rows.iter().position(|actual| actual == row).unwrap_or_else(|| panic!("Missing row {row:?}"));
            rows.swap_remove(index);
        }
        drop(cursor);
        assert_eq!(execution.context.spill_peak_bytes() > 0, threshold == 0);
        crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
        assert_eq!(execution.context.memory.used_bytes(), baseline);
    }
}

#[tokio::test]
async fn spilled_scalar_mark_uses_build_then_probe_partition_schedule() {
    for batch_rows in [1,1024] {
        let execution = execution_threshold(batch_rows,0);let baseline = execution.context.memory.used_bytes();
        let dependent = union(table(1,&[0,1,2,3]),table(1,&[4,5,6,7]));
        let input = union(union(table(0,&[0,1]),table(0,&[2,3])),union(table(0,&[4,5]),table(0,&[6,7])));
        let mut cursor = open(mark(input,dependent,Expr::binary(BinaryOp::Eq,column(0),column(1)),false),&execution).await;
        let mut actual = Vec::new();while let Some(page) = cursor.next_batch().await.unwrap() { actual.push(page_rows(page)); }
        let mut expected = Vec::new();
        for build_part in 0..4 { for probe_group in 0..2 {
            let rows = (0i64..8).filter(|value|crate::operators::keys::hash_values([&Value::I64(*value)]).unwrap() as usize & 7 == probe_group * 4 + build_part).map(|value|vec![Value::I64(value),Value::Bool(true)]).collect::<Vec<_>>();
            if !rows.is_empty() { expected.push(rows); }
        } }
        assert_eq!(actual,expected);assert!(execution.context.spill_peak_bytes() > 0);
        drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
    }
}

#[tokio::test]
async fn spilled_scalar_mark_retains_null_facts_from_other_partitions() {
    let execution = execution_threshold(1,0);let baseline = execution.context.memory.used_bytes();
    let ty = LogicalType::Scalar(ScalarType::I64).maybe();
    let dependent = union(typed_table(1,&[Value::I64(1)],ty.clone()),typed_table(1,&[Value::Null],ty.clone()));
    let input = typed_table(0,&[Value::I64(1),Value::I64(2),Value::Null],ty);
    let mut cursor = open(mark(input,dependent,Expr::binary(BinaryOp::Eq,column(0),column(1)),false),&execution).await;
    let mut actual = Vec::new();while let Some(page) = cursor.next_batch().await.unwrap() { actual.extend(page_rows(page)); }
    assert_eq!(actual.len(),3);
    for expected in [vec![Value::I64(1),Value::Bool(true)],vec![Value::I64(2),Value::Null],vec![Value::Null,Value::Null]] { assert!(actual.contains(&expected)); }
    drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
}

#[tokio::test]
async fn scalar_membership_traces_replay_and_peak_rows_across_build_partitions() {
    use rtdb_observe::Tracer;
    use Value::{Bool, I64, Null};

    let ty = LogicalType::Scalar(ScalarType::I64).maybe();
    let repeated = vec![I64(1); 600];
    let dependent = union(
        union(
            typed_table(1, &repeated, ty.clone()),
            typed_table(1, &repeated, ty.clone()),
        ),
        typed_table(1, &[Null], ty.clone()),
    );
    let input = typed_table(0, &[I64(1), Null], ty);
    let relation = mark(input, dependent, Expr::binary(BinaryOp::Eq, column(0), column(1)), false);

    for (threshold, tracing, drain) in [(1, true, true), (1, true, false), (1, false, true), (10_000, true, true)] {
        let mut execution = execution_threshold(32, threshold);
        let (tracer, mut receiver) = rtdb_observe::recording::trace_recording(16, tracing, false).unwrap();
        let parent = tracer.start(None, "rtdb.query", &[]).unwrap();
        execution.context = Arc::clone(&execution.context).traced(Some(tracer.clone()), Some(parent.context()));
        let mut cursor = open(Arc::clone(&relation), &execution).await;
        let mut rows = Vec::new();
        while let Some(batch) = cursor.next_batch().await.unwrap() {
            rows.extend(page_rows(batch));
            if !drain { break; }
        }
        let matched = vec![I64(1), Bool(true)];
        let unknown = vec![Null, Null];
        let spilled = threshold == 1;
        let expected = match (spilled, drain) {
            (true, true) => vec![unknown, matched],
            (true, false) => vec![unknown],
            (false, _) => vec![matched, unknown],
        };
        assert_eq!(rows, expected);
        drop((cursor, parent));
        crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
        assert_eq!(execution.context.spill_peak_bytes() > 0, spilled);
        tracer.close();

        let mut replay = BTreeMap::new();
        while let Some(span) = receiver.next().await {
            for (name, value) in span.attributes().filter(|(name, _)| name.starts_with("cursor.join_spill.")) {
                assert_eq!(span.name, "query.cursor.mark-join");
                assert!(replay.insert(name.to_owned(), value.parse::<u64>().unwrap()).is_none());
            }
        }
        if tracing {
            let expected = match (spilled, drain) {
                (true, true) => [3, 2, 1200],
                (true, false) => [1, 1, 1],
                (false, _) => [0, 0, 0],
            };
            assert_eq!([
                replay["cursor.join_spill.build_replay_frames"],
                replay["cursor.join_spill.probe_replay_frames"],
                replay["cursor.join_spill.peak_build_partition_rows"],
            ], expected);
        } else {
            assert!(replay.is_empty());
        }
    }
}

#[tokio::test]
async fn spilled_nested_mark_keeps_probe_pages_and_compares_all_build_partitions() {
    let execution = execution_threshold(1,0);let baseline = execution.context.memory.used_bytes();
    let nested = |left,right|Value::list(vec![Value::I64(left),right]);
    let ty = nested(1,Value::Null).logical_type().join(&nested(2,Value::I64(3)).logical_type()).maybe();
    let dependent = union(typed_table(1,&[nested(1,Value::Null)],ty.clone()),typed_table(1,&[nested(2,Value::I64(3))],ty.clone()));
    let input = union(typed_table(0,&[nested(1,Value::I64(2)),nested(2,Value::I64(3))],ty.clone()),typed_table(0,&[Value::Null],ty));
    let mut cursor = open(mark(input,dependent,Expr::binary(BinaryOp::Eq,column(0),column(1)),false),&execution).await;
    assert_eq!(page_rows(cursor.next_batch().await.unwrap().unwrap()),[vec![nested(1,Value::I64(2)),Value::Null],vec![nested(2,Value::I64(3)),Value::Bool(true)]]);
    assert_eq!(page_rows(cursor.next_batch().await.unwrap().unwrap()),[vec![Value::Null,Value::Null]]);
    assert!(cursor.next_batch().await.unwrap().is_none());
    drop(cursor);assert_eq!(execution.context.memory.used_bytes(),baseline);crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
}

#[tokio::test]
async fn spilled_keyless_mark_preserves_first_true_short_circuit_between_partitions() {
    let execution = execution_threshold(1,0);let baseline = execution.context.memory.used_bytes();
    let relation = mark(union(table(0,&[1,2]),table(0,&[3])),union(table(1,&[1]),table(1,&[0])),inverse_equals_one(column(1)),false);
    let mut cursor = open(relation,&execution).await;
    let retained = cursor.next_batch().await.unwrap().unwrap();assert_eq!(retained.len,2);
    execution.context.cancellation.cancel();assert_eq!(cursor.next_batch().await.err().unwrap().code.name,"rtdb.query-operators/query-cancelled");
    drop(cursor);crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;assert!(execution.context.memory.used_bytes() > baseline);
    assert_eq!(page_rows(retained),[vec![Value::I64(1),Value::Bool(true)],vec![Value::I64(2),Value::Bool(true)]]);
    assert_eq!(execution.context.memory.used_bytes(),baseline);
}

#[tokio::test]
async fn arrow_vector_membership_preserves_unknown_and_signed_zero_across_candidate_pages() {
    let vector = |value| Value::list(vec![value]);
    let probe = [vector(Value::F32(-0.0)), vector(Value::F32(4.0)), vector(Value::Null), Value::Null];
    let build = [vector(Value::F64(0.0)), vector(Value::Null)];
    let values = |id, rows: &[Value]| {
        let ty = LogicalType::join_all(rows.iter().map(Value::logical_type).collect::<Vec<_>>().iter());
        Arc::new(Relation::new(Schema::new(vec![field(id, ty)]).unwrap(), RelationNode::Values {
            rows: rows.iter().cloned().map(|value| vec![Expr::Literal(value)]).collect(),
        }).unwrap())
    };
    for threshold in [0, 10] {
        let execution = execution_threshold(32, threshold);
        let input = values(0, &probe);
        let dependent = values(1, &build);
        let comparison = Expr::binary(BinaryOp::Eq, input.schema().fields()[0].expression(), dependent.schema().fields()[0].expression());
        let relation = mark(input, dependent, comparison, false);
        let runtime = EmittedRelation::derive(relation, &[], &execution.context.memory).unwrap();
        let mut cursor = crate::open_columns::build_columns(runtime, execution).await.unwrap().unwrap();
        let mut marks = Vec::new();
        while let Some(batch) = cursor.next_batch().await.unwrap() {
            marks.extend((0..batch.len).map(|row| batch.columns[1].value(row).unwrap()));
        }
        assert_eq!(marks, [Value::Bool(true), Value::Null, Value::Null, Value::Null]);
    }
}

#[tokio::test]
async fn plain_list_marks_keep_unknown_and_later_true_across_candidate_pages() {
    let list = |first, second: &str| Value::list(vec![first, Value::Utf8(second.into())]);
    let probe = [list(Value::Utf8("a".into()), "x"), list(Value::Utf8("b".into()), "x"), list(Value::Null, "z"), Value::Null];
    let build = [list(Value::Null, "x"), list(Value::Utf8("a".into()), "x")];
    let ty = LogicalType::list(LogicalType::Scalar(ScalarType::Utf8).maybe()).maybe();
    for threshold in [0, 10] {
        let execution = execution_threshold(2, threshold);
        let baseline = execution.context.memory.used_bytes();
        let input = typed_table(0, &probe, ty.clone());
        let candidates = union(typed_table(1, &build[..1], ty.clone()), typed_table(1, &build[1..], ty.clone()));
        let comparison = Expr::binary(BinaryOp::Eq, candidates.schema().fields()[0].expression(), input.schema().fields()[0].expression());
        let mut cursor = open(mark(input, candidates, comparison, false), &execution).await;
        let mut marks = Vec::new();
        while let Some(page) = cursor.next_batch().await.unwrap() {
            marks.extend((0..page.len).map(|row| page.columns[1].value(row).unwrap()));
        }
        assert_eq!(marks, [Value::Bool(true), Value::Null, Value::Bool(false), Value::Null]);
        drop(cursor);
        assert_eq!(execution.context.memory.used_bytes(), baseline);
        assert_eq!(execution.context.spill_peak_bytes() > 0, threshold == 0);
        crate::test_support::assert_spill_released(|| execution.context.spill_bytes()).await;
    }
}

mod facts_tests {
    use std::{collections::BTreeMap, sync::Arc};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_columnar::{Column, ColumnBatch};
    use crate::operators::{
        BatchShape,
        join_key::hash_join_page,
        keys::{KeyHash, combine_cell_hash},
        mark::{compare_page, mark_keys},
    };
    use rtdb_unit_store::cache::BufferPool;
    use {rtdb_storage_encoding::{logical::{LogicalType, TimeUnit}, value::Value}, rtdb_value::timestamp::Timestamp};
    use tokio_util::sync::CancellationToken;

    fn hash_context() -> Arc<crate::QueryContext> {
        let database = crate::DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), crate::open_source);
        let catalog = crate::CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
        crate::QueryContext::new(catalog, MemoryBudget::new(64 * 1024), Timestamp(0), "UTC",
            rtdb_domain::scope::ScopeFilter::Database,
            crate::QueryOptions::default(), &CancellationToken::new()).unwrap()
    }

    #[test]
    fn spilled_membership_hashes_only_the_projected_key_in_page_order() {
        let context = hash_context();
        let hashing = KeyHash::join("UTC");
        let source = MemoryBudget::new(1 << 20);
        let rows = [
            vec![Value::I64(5), Value::F64(-0.0)],
            vec![Value::I64(6), Value::F64(f64::NAN)],
            vec![Value::I64(7), Value::Null],
        ];
        let page = ColumnBatch::from_rows(&rows, &source).unwrap();
        let _full = context.memory.reserve(context.memory.available_bytes()).unwrap();
        let mut hashes = Vec::with_capacity(rows.len() * 2);
        for shape in [BatchShape::Native, BatchShape::Projected] {
            hash_join_page(&page, &[1], shape, hashing, context.as_ref(), &mut hashes).unwrap();
        }
        let expected = rows.iter().map(|row| combine_cell_hash(0, hashing.value(&row[1]).unwrap() as i32)).collect::<Vec<_>>();
        assert_eq!(hashes, expected.repeat(2));
    }

    #[test]
    fn membership_hash_reads_timestamp_vectors_without_scalar_scratch() {
        let context = hash_context();
        let source = MemoryBudget::new(1 << 20);
        let _full = context.memory.reserve(context.memory.available_bytes()).unwrap();
        for unit in [TimeUnit::Second, TimeUnit::Millisecond, TimeUnit::Microsecond, TimeUnit::Nanosecond] {
            for zone in [None, Some("America/New_York")] {
                let timestamp = |value| Value::timestamp(value, unit, zone.map(str::to_owned)).unwrap();
                let logical = timestamp(0).logical_type().maybe();
                let (lo, hi) = if zone.is_none() && unit == TimeUnit::Second {
                    (-31_557_014_135_596_800, 31_556_889_832_780_799)
                } else {
                    (i64::MIN, i64::MAX)
                };
                let values = [timestamp(lo), timestamp(0), Value::Null, timestamp(hi)];
                let field = Arc::new(rtdb_columnar::to_field("t", &logical).unwrap());
                let array = rtdb_columnar::build_array(&logical, &values).unwrap();
                let charge = source.reserve(array.get_array_memory_size() + 1024).unwrap();
                let column = Column::Arrow { array, field, logical: Some(logical) };
                let batch = ColumnBatch::settled(vec![column], values.len(), charge).unwrap();
                let hashing = KeyHash::join("UTC");
                let mut hashes = Vec::with_capacity(batch.len);
                hash_join_page(&batch, &[0], BatchShape::Native, hashing, context.as_ref(), &mut hashes).unwrap();
                assert_eq!(hashes.len(), values.len());
                for (hash, value) in hashes.into_iter().zip(&values) {
                    assert_eq!(hash, combine_cell_hash(0, hashing.value(value).unwrap() as i32));
                }
            }
        }
    }

    #[tokio::test]
    async fn mark_compares_funded_text_and_binary_cells_below_the_decode_budget() {
        use arrow_array::{ArrayRef, BinaryArray, StringArray};
        use rtdb_plan::{BinaryOp, ColumnId, Expr, Field, Schema};
        use rtdb_storage_encoding::logical::ScalarType;
        use rtdb_eval::parameters::BoundParameters;
        use crate::execution::Execution;
        use crate::operators::expressions::BatchRow;
        use crate::operators::expression_execution::OuterRows;

        let context = hash_context();
        let execution = Execution {
            parameters: Arc::new(BoundParameters::infer(vec![], &context.memory).unwrap()),
            outer: OuterRows::empty(&context.memory).unwrap(),
            context: Arc::clone(&context), bindings: None, analysis: None,
        };
        let expressions = execution.expressions();
        let field = |id, scalar| Field {
            id: ColumnId(id), name: format!("k{id}"), qualifier: None,
            qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(scalar).maybe(),
        };
        let left = field(0, ScalarType::Utf8);
        let right = field(1, ScalarType::Binary);
        let comparison = Expr::binary(BinaryOp::Eq, right.expression(), left.expression());
        let schema = Schema::new(vec![left.clone(), right.clone()]).unwrap();
        let keys = mark_keys(&schema, &comparison, 1);
        assert_eq!(keys, Some((0, 0)));

        let source = MemoryBudget::new(1 << 20);
        let batch = |field: &Field, array: ArrayRef| {
            let len = array.len();
            let arrow = Arc::new(rtdb_columnar::to_field(&field.name, &field.data_type).unwrap());
            ColumnBatch::settled(vec![Column::Arrow { array, field: arrow, logical: Some(field.data_type.clone()) }],
                len, source.reserve(1 << 18).unwrap()).unwrap()
        };
        let spelling = "été".repeat(16_384);
        let probe = batch(&left, Arc::new(StringArray::from(vec![spelling.as_str()])));
        let unequal = batch(&right, Arc::new(BinaryArray::from(vec![b"other".as_slice()])));
        let unknown = batch(&right, Arc::new(BinaryArray::from(vec![None::<&[u8]>])));
        let matched = batch(&right, Arc::new(BinaryArray::from(vec![Some(spelling.as_bytes())])));
        assert!(probe.columns[0].bound(0).unwrap() > context.memory.limit_bytes());
        assert!(matched.columns[0].bound(0).unwrap() > context.memory.limit_bytes());
        let probe = BatchRow { batch: &probe, row: 0, admit_dates: true };
        let metadata = expressions.scope().unwrap();
        let invocation = expressions.prepare_expression(&comparison, &schema, &metadata).unwrap();
        let mut mark = Ok(Some(false));
        compare_page(&probe, &unequal, &invocation, &mut mark, keys, &expressions).await.unwrap();
        assert_eq!(mark.clone().unwrap(), Some(false));
        compare_page(&probe, &unknown, &invocation, &mut mark, keys, &expressions).await.unwrap();
        assert_eq!(mark.clone().unwrap(), None);
        compare_page(&probe, &matched, &invocation, &mut mark, keys, &expressions).await.unwrap();
        assert_eq!(mark.unwrap(), Some(true));

        let small = batch(&left, Arc::new(StringArray::from(vec!["match"])));
        let probe = BatchRow { batch: &small, row: 0, admit_dates: true };
        let short_array: ArrayRef = Arc::new(BinaryArray::from(vec![b"match".as_slice()]));
        let short_field = Arc::new(rtdb_columnar::to_field(&right.name, &right.data_type).unwrap());
        let short_selected = rtdb_columnar::SelectedColumn::new(
            vec![Some((short_array, short_field, Some(right.data_type.clone()), None))],
            Arc::new(vec![(0, 0)]),
        );
        let missing = ColumnBatch::settled(vec![Column::Selected(short_selected)], 2, source.reserve(4096).unwrap()).unwrap();
        // The second row has no cell. The first one is equal, so it is not read.
        let mut mark = Ok(Some(false));
        compare_page(&probe, &missing, &invocation, &mut mark, keys, &expressions).await.unwrap();
        assert_eq!(mark.unwrap(), Some(true));
    }

    #[test]
    fn membership_hash_reads_decorated_float_lists_under_the_cell_decode_budget() {
        use std::collections::HashMap;
        use arrow_array::{Array, Float32Array, ListArray};
        use arrow_buffer::OffsetBuffer;
        use arrow_schema::{DataType, Field};

        let context = hash_context();
        let values = Float32Array::from((0..8192).map(|row| (row % 2 == 0).then_some(-(row as f32))).collect::<Vec<_>>());
        let items = Arc::new(Field::new("item", DataType::Float32, true).with_metadata(HashMap::from([("source".into(), "test".into())])));
        let array = Arc::new(ListArray::new(items, OffsetBuffer::new(vec![0, 8192].into()), Arc::new(values.clone()), None));
        let field = Arc::new(Field::new("v", array.data_type().clone(), false));
        let column = Column::Arrow { array, logical: Some(rtdb_columnar::from_field(&field).unwrap()), field };
        assert!(column.bound(0).unwrap() > context.memory.limit_bytes());
        let charge = MemoryBudget::new(1 << 20).reserve(column.retained_bytes().unwrap() + 512).unwrap();
        let batch = ColumnBatch::settled(vec![column], 1, charge).unwrap();
        let value = Value::List(rtdb_storage_encoding::list_value::ListValue::from_f32(values));

        let hashing = KeyHash::join("UTC");
        let mut hashes = Vec::with_capacity(batch.len);
        hash_join_page(&batch, &[0], BatchShape::Native, hashing, context.as_ref(), &mut hashes).unwrap();
        assert_eq!(hashes, [combine_cell_hash(0, hashing.value(&value).unwrap() as i32)]);
        let seed = rtdb_keys::memory::stats_seed();
        let crate::operators::keys::BloomKey { hashes: actual, scalar, .. } = crate::operators::keys::direct_bloom_hashes(&batch.columns[0], 0, seed).unwrap();
        assert_eq!(actual, (rtdb_columnar::hash_value(&value, seed.bloom.0).unwrap(), rtdb_columnar::hash_value_murmur3(&value, seed.bloom.1).unwrap()));
        assert!(scalar.is_none());
    }
}
