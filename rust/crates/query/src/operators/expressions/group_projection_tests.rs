use std::sync::Arc;
use arrow_schema::{DataType, Field as ArrowField};
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::{BinaryOp, ColumnId, Expr, Field, Schema};
use rtdb_columnar::{Column, ColumnBatch};
use {rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, value::Value}, rtdb_value::timestamp::Timestamp};

use super::super::expression_execution::{ExpressionExecution, OuterRows};

use super::{fixture_context, project_group_keys};

#[tokio::test]
async fn mixed_group_keys_append_only_computations_and_keep_each_source_owner() {
    let memory = MemoryBudget::new(1 << 20);
    let context = fixture_context(Arc::clone(&memory), "UTC", Timestamp(0));
    let parameters = Arc::new(rtdb_eval::parameters::BoundParameters::infer(Vec::new(), &memory).unwrap());
    let execution = ExpressionExecution { context, parameters, outer: OuterRows::empty(&memory).unwrap() };
    let field = |id| Field {
        id: ColumnId(id), name: format!("c{id}"), qualifier: None, qualified_only: false, unnamed: false,
        data_type: LogicalType::Scalar(ScalarType::I64),
    };
    let schema = Schema::new(vec![field(4), field(1)]).unwrap();
    let key = |id, expr| rtdb_plan::NamedExpr { field: field(id), expr };
    let direct = key(20, field(1).expression());
    let page = ColumnBatch::from_rows(&[vec![Value::I64(5), Value::I64(8)], vec![Value::I64(3), Value::I64(2)]], &memory).unwrap();
    let owners = [0, 1].map(|i| Arc::downgrade(page.column_reservation(i)));
    let input = super::super::single_batch(Some(page), execution.context.clone());
    let (input, shared, _) = project_group_keys(input, schema.clone(), std::slice::from_ref(&direct), &execution).unwrap();
    assert!(std::ptr::eq(shared.fields(), schema.fields()));
    let keys = [
        key(21, Expr::binary(BinaryOp::Add, field(4).expression(), field(1).expression())),
        direct.clone(),
        key(22, Expr::binary(BinaryOp::Subtract, field(4).expression(), field(1).expression())),
    ];
    let (mut grouped, output, rewritten) = project_group_keys(input, schema, &keys, &execution).unwrap();
    assert_eq!(output.len(), 4);
    assert_eq!(rewritten[0].expr, output.fields()[2].expression());
    assert_eq!(rewritten[1], direct);
    assert_eq!(rewritten[2].expr, output.fields()[3].expression());
    let page = grouped.next_batch().await.unwrap().unwrap();
    assert_eq!((page.columns.len(), page.len), (4, 2));
    for (position, owner) in owners.iter().enumerate() {
        assert!(Arc::ptr_eq(page.column_reservation(position), &owner.upgrade().unwrap()));
    }
    let row = |index| page.columns.iter().map(|column| column.value(index).unwrap()).collect::<Vec<_>>();
    assert_eq!(row(0), [5, 8, 13, -3].map(Value::I64));
    assert_eq!(row(1), [3, 2, 5, 1].map(Value::I64));
    drop((page, grouped));
    assert!(owners.iter().all(|owner| owner.upgrade().is_none()));
}

#[tokio::test]
async fn computed_group_keys_validate_their_batch_only_where_a_key_is_not_shaped() {
    use arrow_array::{Int64Array, StringArray};

    let memory = MemoryBudget::new(1 << 20);
    let context = fixture_context(Arc::clone(&memory), "UTC", Timestamp(0));
    let parameters = Arc::new(rtdb_eval::parameters::BoundParameters::infer(Vec::new(), &memory).unwrap());
    let execution = ExpressionExecution { context, parameters, outer: OuterRows::empty(&memory).unwrap() };
    let field = |id, scalar| Field { id: ColumnId(id), name: format!("c{id}"), qualifier: None, qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(scalar).maybe() };
    let schema = Schema::new(vec![field(0, ScalarType::I64), field(1, ScalarType::Uri)]).unwrap();
    let uri = LogicalType::Scalar(ScalarType::Uri);
    let uris = Column::Arrow {
        array: Arc::new(StringArray::from(vec!["https://xtdb.com", "not a URI"])),
        field: Arc::new(rtdb_columnar::to_field("uri", &uri).unwrap()), logical: Some(uri),
    };
    let expected = uris.validate_readable_cell(1, &memory).unwrap_err();
    let input = |context| -> rtdb_columnar::BoxBatchCursor {
        let numbers = Column::Arrow { array: Arc::new(Int64Array::from(vec![4, 6])),
            field: Arc::new(ArrowField::new("c0", DataType::Int64, true)), logical: Some(LogicalType::Scalar(ScalarType::I64)) };
        super::super::single_batch(Some(ColumnBatch::settled(vec![numbers, uris.duplicate()], 2, memory.reserve(0).unwrap()).unwrap()), context)
    };
    let group = |expr: Expr| rtdb_plan::NamedExpr { field: rtdb_plan::Field { data_type: expr.data_type(), ..field(9, ScalarType::I64) }, expr };

    let halved = group(Expr::binary(BinaryOp::Divide, schema.fields()[0].expression(), Expr::Literal(Value::I64(2))));
    let (mut keyed, _, _) = project_group_keys(input(execution.context.clone()), schema.clone(), &[halved], &execution).unwrap();
    let page = keyed.next_batch().await.unwrap().unwrap();
    assert_eq!((0..2).map(|row| page.columns[2].value(row).unwrap()).collect::<Vec<_>>(), [Value::I64(2), Value::I64(3)]);
    drop((page, keyed));

    let _ = expected;
    let concatenated = group(Expr::binary(BinaryOp::Concat, Expr::Literal(Value::Utf8("a".into())), Expr::Literal(Value::Utf8("b".into()))));
    let (mut keyed, _, _) = project_group_keys(input(execution.context.clone()), schema, &[concatenated], &execution).unwrap();
    let page = keyed.next_batch().await.unwrap().unwrap();
    assert_eq!((0..2).map(|row| page.columns[2].value(row).unwrap()).collect::<Vec<_>>(), [Value::Utf8("ab".into()), Value::Utf8("ab".into())]);
}
