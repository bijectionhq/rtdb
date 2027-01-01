use rtdb_budget::memory::MemoryBudget;
use rtdb_storage_encoding::logical::ScalarType;

use super::super::{expression_execution::OuterRows, expressions::fixtures::fixture_context};

use super::*;

#[tokio::test]
async fn literal_pages_pack_borrowed_cells_with_one_payload_charge() {
    use arrow_array::{Array, StringArray};
    use rtdb_columnar::Column;
    use rtdb_eval::parameters::BoundParameters;

    let payload = 1 << 20;
    let memory = MemoryBudget::new(payload + (128 << 10));
    let execution = ExpressionExecution {
        parameters: Arc::new(BoundParameters::infer(Vec::new(), &memory).unwrap()),
        outer: OuterRows::empty(&memory).unwrap(),
        context: fixture_context(Arc::clone(&memory), "UTC", rtdb_value::timestamp::Timestamp(0)),
    };
    let baseline = memory.used_bytes();
    let rows = [
        vec![Expr::Literal(Value::Utf8("z".repeat(payload))), Expr::Literal(Value::I64(42))],
        vec![Expr::Literal(Value::Null), Expr::Literal(Value::I64(-7))],
        vec![Expr::Literal(Value::Utf8(String::new())), Expr::Literal(Value::I64(42))],
    ];
    let batch = materialize_columns(&rows, 2, &execution).await.unwrap().unwrap();
    drop(rows);
    let [Column::Arrow { array, field, .. }, numbers] = batch.columns.as_slice() else { panic!("Expected two columns") };
    let strings = array.as_any().downcast_ref::<StringArray>().unwrap();
    assert!(field.is_nullable());
    assert_eq!(strings.value(0).len(), payload);
    assert!(strings.is_null(1));
    assert_eq!(strings.value(2), "");
    for (row, value) in [42, -7, 42].into_iter().enumerate() {
        assert_eq!(numbers.value(row).unwrap(), Value::I64(value));
    }
    assert!(memory.used_bytes() >= baseline + payload);
    assert!(batch.column_reservation(0).bytes() < 4096);
    drop(batch);
    assert_eq!(memory.used_bytes(), baseline);
    assert!(materialize_columns(&[], 3, &execution).await.unwrap().is_none());
    let units = materialize_columns(&[vec![], vec![]], 0, &execution).await.unwrap().unwrap();
    assert_eq!((units.len, units.columns.len()), (2, 0));
    let short = [vec![Expr::Literal(Value::I64(1))]];
    assert_eq!(materialize_columns(&short, 2, &execution).await.err().unwrap().code, super::super::errors::TABLE_WIDTH);
    drop((units, execution));
    assert_eq!(memory.used_bytes(), 0);
}

#[tokio::test]
async fn uniform_multi_row_values_gather_bound_cells_with_order_duplicates_and_nulls() {
    use arrow_array::{BinaryArray, RecordBatch, StringArray};
    use arrow_buffer::NullBuffer;
    use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use {rtdb_eval::parameters::BoundParameters, rtdb_columnar::Column};

    let memory = MemoryBudget::new(1 << 20);
    let context = fixture_context(Arc::clone(&memory), "UTC", rtdb_value::timestamp::Timestamp(0));
    let argument_fields = ArrowSchema::new(vec![
        ArrowField::new("a", DataType::Utf8, false), ArrowField::new("b", DataType::Binary, false),
        ArrowField::new("c", DataType::Utf8, false), ArrowField::new("d", DataType::Binary, false),
        ArrowField::new("n", DataType::Utf8, true),
    ]);
    let types = argument_fields.fields().iter().map(|field| rtdb_columnar::from_field(field).unwrap()).collect::<Vec<_>>();
    let hidden = StringArray::from(vec!["ignored", "hidden"]);
    let arguments = RecordBatch::try_new(Arc::new(argument_fields), vec![
        Arc::new(StringArray::from(vec!["unused", "é"])),
        Arc::new(BinaryArray::from_vec(vec![b"x", b"\0\xff"])),
        Arc::new(StringArray::from(vec!["ignored", ""])),
        Arc::new(BinaryArray::from_vec(vec![b"y", b""])),
        Arc::new(StringArray::new(hidden.offsets().clone(), hidden.values().clone(), Some(NullBuffer::from(vec![true, false])))),
    ]).unwrap();
    let bound = rtdb_columnar::FundedBatch::admit_raw(arguments, &memory).unwrap();
    let execution = ExpressionExecution {
        parameters: Arc::new(BoundParameters::from_arrow(bound, 1, types.clone(), &memory).unwrap()),
        outer: OuterRows::empty(&memory).unwrap(),
        context,
    };
    let param = |index: usize| Expr::Parameter { index, data_type: types[index].clone() };
    let rows = vec![vec![param(2), param(1)], vec![param(0), param(3)], vec![param(2), param(1)]];
    let batch = materialize_columns(&rows, 2, &execution).await.unwrap().unwrap();
    let nullable_rows = [vec![param(4), param(4)], vec![param(0), param(4)], vec![param(4), param(4)]];
    let nullable_batch = materialize_columns(&nullable_rows, 2, &execution).await.unwrap().unwrap();
    assert!((0..types.len()).all(|slot| execution.parameters.known_value(slot).is_none()));
    let different_layouts = [vec![param(4)], vec![param(1)]];
    assert!(materialize_bound_rows(&different_layouts, 1, &execution).unwrap().is_none());
    let fallback = materialize_columns(&different_layouts, 1, &execution).await.unwrap().unwrap();
    assert_eq!(fallback.columns[0].value(0).unwrap(), Value::Null);
    assert_eq!(fallback.columns[0].value(1).unwrap(), Value::Binary(vec![0, 255]));
    let ragged = [vec![param(2), param(1)], vec![param(0)]];
    assert!(materialize_bound_rows(&ragged, 2, &execution).unwrap().is_none());
    assert!(materialize_columns(&ragged, 2, &execution).await.is_err());
    let single = materialize_columns(&[vec![param(4), param(0)]], 2, &execution).await.unwrap().unwrap();
    assert_eq!(single.columns[0].value(0).unwrap(), Value::Null);
    assert_eq!(single.columns[1].value(0).unwrap(), Value::Utf8("é".into()));
    drop(execution);

    let Column::Arrow { array, field, logical } = &nullable_batch.columns[0] else { panic!("Expected nullable text"); };
    let ty = LogicalType::Scalar(ScalarType::Utf8).maybe();
    assert_eq!(field.as_ref(), &rtdb_columnar::to_field("value", &ty).unwrap());
    assert_eq!(logical.as_ref(), Some(&ty));
    let text = array.as_any().downcast_ref::<StringArray>().unwrap();
    assert_eq!(text.iter().collect::<Vec<_>>(), vec![None, Some("é"), None]);
    assert_eq!(text.value_data(), "é".as_bytes());
    let Column::Arrow { array, field, logical } = &nullable_batch.columns[1] else { panic!("Expected Arrow Null"); };
    assert_eq!(field.as_ref(), &rtdb_columnar::to_field("value", &LogicalType::Null).unwrap());
    assert_eq!(logical.as_ref(), Some(&LogicalType::Null));
    assert_eq!(array.len(), 3);

    assert_eq!(batch.columns[0].value(0).unwrap(), Value::Utf8("".into()));
    assert_eq!(batch.columns[0].value(1).unwrap(), Value::Utf8("é".into()));
    assert_eq!(batch.columns[0].value(2).unwrap(), Value::Utf8("".into()));
    assert_eq!(batch.columns[1].value(0).unwrap(), Value::Binary(vec![0, 255]));
    assert_eq!(batch.columns[1].value(1).unwrap(), Value::Binary(vec![]));
    assert_eq!(batch.columns[1].value(2).unwrap(), Value::Binary(vec![0, 255]));
}

#[test]
fn only_an_unevaluated_singleton_probes_for_a_borrow() {
    use literals_step::{PreparedCell, prepared_step};
    let pending = ColumnInput::<()>::Evaluate;
    assert!(matches!(prepared_step(&pending, 1), PreparedCell::TryBorrow));
    assert!(matches!(prepared_step(&pending, 2), PreparedCell::Evaluate));
    assert!(matches!(prepared_step(&ColumnInput::Borrow(()), 1), PreparedCell::Ready));
    assert!(matches!(prepared_step(&ColumnInput::<()>::Gather { nulls: 1 }, 2), PreparedCell::Ready));
}
