use super::*;
use rtdb_budget::memory::MemoryBudget;
use rtdb_unit_store::cache::BufferPool;
use rtdb_eval::parameters::BoundParameters;
use crate::operators::expression_execution::OuterRows;
use rtdb_value::timestamp::Timestamp;
use tokio_util::sync::CancellationToken;
use crate::{CatalogSnapshot, DatabaseSnapshot, QueryContext, QueryOptions};

fn execution() -> Execution {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), crate::open_source);
    let catalog = CatalogSnapshot::new("xtdb",BTreeMap::from([("xtdb".into(),database)])).unwrap();
    let context = QueryContext::new(catalog,MemoryBudget::new(1 << 26),Timestamp(0),"UTC", rtdb_domain::scope::ScopeFilter::Database,QueryOptions { batch_rows: 1,..Default::default() },&CancellationToken::new()).unwrap();
    Execution { parameters: Arc::new(BoundParameters::infer(vec![],&context.memory).unwrap()),outer: OuterRows::empty(&context.memory).unwrap(),context,bindings: None,analysis: None }
}

#[tokio::test]
async fn entity_sort_key_borrows_exact_bound_ids_without_caching_scalar_values() {
    use crate::operators::EmittedRelation;
    use arrow_array::RecordBatch;
    use rtdb_columnar::{FundedBatch, build_array, execution_type, to_field};
    use rtdb_storage_encoding::id::{EntityId, Keyword};

    let mut binder = rtdb_plan::Binder::default();
    let row = binder.field("i", None, rtdb_storage_encoding::logical::LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::I64)).unwrap();
    let data_type = rtdb_storage_encoding::logical::LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Binary).maybe();
    let field = binder.field("sort_key", None, data_type.clone()).unwrap();
    let input = Arc::new(rtdb_plan::Relation::new(
        Schema::new(vec![row]).unwrap(),
        RelationNode::Values { rows: vec![vec![Expr::Literal(Value::I64(0))], vec![Expr::Literal(Value::I64(1))]] },
    ).unwrap());
    let Expr::Call { dispatch, args, .. } = Expr::call(
        rtdb_plan::ScalarId::EntitySortKey,
        vec![Expr::Parameter { index: 0, data_type: rtdb_storage_encoding::logical::LogicalType::Null }],
    ).unwrap() else { unreachable!() };
    let expression = Expr::Call { dispatch, args, return_type: data_type };
    let relation = Arc::new(input.project(vec![rtdb_plan::NamedExpr { field, expr: expression }]).unwrap());
    let cases = [
        (Value::Utf8("outside".into()), Value::Utf8("東京".into())),
        (Value::I16(7), Value::I16(-128)),
        (Value::U8(7), Value::U8(u8::MAX)),
        (
            Value::Keyword(Keyword::from_name("outside")),
            Value::Keyword(Keyword::from_name(":ns/東京")),
        ),
        (Value::Uuid([0; 16]), Value::Uuid([0xa5; 16])),
        (Value::Utf8("outside".into()), Value::Null),
        (Value::Binary(vec![0]), Value::Binary(vec![4])),
    ];
    for (outside, selected) in cases {
        let mut execution = execution();
        let memory = &execution.context.memory;
        let query = crate::PreparedQuery::new_in(Arc::clone(&relation), memory).unwrap();
        assert!(!query.is_parameter_projection());
        let ty = outside.logical_type().maybe();
        let expected = match &selected {
            Value::Null => Ok(Value::Null),
            Value::U8(value) => Ok(Value::Binary(
                EntityId::Integer(i64::from(*value as i8)).handle_bytes(),
            )),
            value => value.entity_id().map(|id| Value::Binary(id.handle_bytes())),
        };
        let fields = arrow_schema::Schema::new(vec![to_field("arg", &ty).unwrap()]);
        let array = build_array(&ty, &[outside, selected]).unwrap();
        let arguments = FundedBatch::admit_raw(
            RecordBatch::try_new(Arc::new(fields), vec![array]).unwrap(),
            memory,
        )
        .unwrap();
        execution.parameters = Arc::new(
            BoundParameters::from_arrow(arguments, 1, vec![execution_type(&ty)], memory).unwrap(),
        );
        let runtime = EmittedRelation::derive(
            Arc::clone(query.relation()),
            execution.parameters.types(),
            memory,
        )
        .unwrap();
        let mut cursor = crate::open_columns::build_columns(runtime, execution.clone())
            .await
            .unwrap()
            .unwrap();
        match expected {
            Ok(expected) => {
                let mut rows = 0;
                while let Some(batch) = cursor.next_batch().await.unwrap() {
                    for row in 0..batch.len {
                        assert_eq!(batch.columns[0].value(row).unwrap(), expected);
                        rows += 1;
                    }
                }
                assert_eq!(rows, 2);
                assert!(execution.parameters.known_value(0).is_none());
            }
            Err(expected) => {
                let error = cursor.next_batch().await.err().unwrap();
                assert_eq!(
                    (error.code, error.message),
                    (expected.code, expected.message)
                );
            }
        }
    }
}

#[tokio::test]
async fn mixed_order_keys_borrow_the_input_and_append_only_computations_in_order() {
    use rtdb_plan::{BinaryOp, ColumnId};
    use rtdb_storage_encoding::logical::ScalarType;

    let execution = execution();
    let memory = &execution.context.memory;
    let baseline = memory.used_bytes();
    let field = |id| Field {
        id: ColumnId(id), name: format!("k{id}"), qualifier: None, qualified_only: false, unnamed: false,
        data_type: LogicalType::Scalar(ScalarType::I64),
    };
    let schema = Schema::new(vec![field(0), field(u32::MAX)]).unwrap();
    let a = schema.fields()[0].expression();
    let b = schema.fields()[1].expression();
    let order = [
        SortExpr { expr: Expr::binary(BinaryOp::Subtract, a.clone(), b.clone()), descending: true, nulls_first: false },
        SortExpr { expr: b.clone(), descending: false, nulls_first: true },
        SortExpr { expr: Expr::binary(BinaryOp::Add, a, b), descending: false, nulls_first: false },
    ];
    let page = rtdb_columnar::ColumnBatch::from_rows(&[
        vec![Value::I64(5), Value::I64(8)], vec![Value::I64(3), Value::I64(2)],
    ], memory).unwrap();
    let owners = [0, 1].map(|i| Arc::downgrade(page.column_reservation(i)));
    let input = crate::operators::single_batch(Some(page), Arc::clone(&execution.context));
    let (mut input, output, keys) = project_sort_keys(input, schema, &order, false, &execution).unwrap();
    assert_eq!(output.fields().iter().map(|field| field.id.0).collect::<Vec<_>>(), [0, u32::MAX, 1, 2]);
    assert_eq!(keys, [
        SortExpr { expr: output.fields()[2].expression(), descending: true, nulls_first: false },
        order[1].clone(),
        SortExpr { expr: output.fields()[3].expression(), descending: false, nulls_first: false },
    ]);
    let page = input.batches.next_batch().await.unwrap().unwrap();
    for (i, owner) in owners.iter().enumerate() {
        assert!(Arc::ptr_eq(page.column_reservation(i), &owner.upgrade().unwrap()));
    }
    let row = |index| page.columns.iter().map(|column| column.value(index).unwrap()).collect::<Vec<_>>();
    assert_eq!(row(0), [5, 8, -3, 13].map(Value::I64));
    assert_eq!(row(1), [3, 2, 1, 5].map(Value::I64));
    assert!(input.batches.next_batch().await.unwrap().is_none());
    drop((page, input));
    assert_eq!(memory.used_bytes(), baseline);
}

#[tokio::test]
async fn offset_cannot_hide_a_scalar_refusal_on_the_first_sorted_row() {
    use rtdb_plan::{BinaryOp, SortExpr};
    use rtdb_storage_encoding::logical::ScalarType;

    let context = execution().context;
    let mut binder = rtdb_plan::Binder::default();
    let key = binder.field("k", None, LogicalType::Scalar(ScalarType::I64)).unwrap();
    let result = binder.field("q", None, LogicalType::Scalar(ScalarType::I64)).unwrap();
    let one = Expr::Literal(Value::I64(1));
    let input = Arc::new(Relation::new(Schema::new(vec![key.clone()]).unwrap(), RelationNode::Values {
        rows: vec![vec![one.clone()], vec![Expr::Literal(Value::I64(0))]],
    }).unwrap());
    let sorted = Arc::new(Relation::new(input.schema().clone(), RelationNode::Sort {
        input, order_by: vec![SortExpr { expr: key.expression(), descending: false, nulls_first: false }],
    }).unwrap());
    let projected = Arc::new(sorted.project(vec![NamedExpr {
        field: result, expr: Expr::binary(BinaryOp::Divide, one.clone(), key.expression()),
    }]).unwrap());
    let limited = Relation::new(projected.schema().clone(), RelationNode::Limit {
        input: projected, offset: Some(one.clone()), fetch: Some(one),
    }).unwrap();
    let query = crate::PreparedQuery::new_in(Arc::new(limited), &context.memory).unwrap();
    let mut cursor = query.execute_columns(context, vec![]).await.unwrap();
    assert_eq!(cursor.next_batch().await.err().unwrap().code.name, "rtdb.lang/division-by-zero");
}

#[tokio::test]
async fn selecting_a_copy_cannot_hide_a_sibling_division_by_zero() {
    use rtdb_plan::BinaryOp;
    use rtdb_storage_encoding::logical::ScalarType;

    let mut binder = rtdb_plan::Binder::default();
    let ty = LogicalType::Scalar(ScalarType::I64);
    let key = binder.field("k", None, ty.clone()).unwrap();
    let copy = binder.field("c", None, ty.clone()).unwrap();
    let result = binder.field("q", None, ty).unwrap();
    let one = Expr::Literal(Value::I64(1));
    let input = Arc::new(Relation::new(Schema::new(vec![key.clone()]).unwrap(), RelationNode::Values {
        rows: vec![vec![Expr::Literal(Value::I64(0))], vec![one.clone()], vec![one.clone()]],
    }).unwrap());
    for computed in [false, true] {
        let context = execution().context;
        let expr = if computed { Expr::binary(BinaryOp::Divide, one.clone(), key.expression()) } else { key.expression() };
        let projected = Arc::new(input.clone().project(vec![
            NamedExpr { field: copy.clone(), expr: key.expression() },
            NamedExpr { field: result.clone(), expr },
        ]).unwrap());
        let selected = projected.filter(Expr::binary(BinaryOp::Eq, copy.expression(), one.clone())).unwrap();
        let query = crate::PreparedQuery::new_in(Arc::new(selected), &context.memory).unwrap();
        let mut cursor = query.execute_columns(context, vec![]).await.unwrap();
        if computed {
            assert_eq!(cursor.next_batch().await.err().unwrap().code.name, "rtdb.lang/division-by-zero");
        } else {
            let mut rows = 0;
            while let Some(batch) = cursor.next_batch().await.unwrap() {
                let col0 = batch.columns()[0]
                    .array()
                    .as_any()
                    .downcast_ref::<arrow_array::Int64Array>()
                    .unwrap();
                let col1 = batch.columns()[1]
                    .array()
                    .as_any()
                    .downcast_ref::<arrow_array::Int64Array>()
                    .unwrap();
                for row in 0..batch.num_rows() {
                    assert_eq!(col0.value(row), 1);
                    assert_eq!(col1.value(row), 1);
                    rows += 1;
                }
            }
            assert_eq!(rows, 2);
        }
    }
}
