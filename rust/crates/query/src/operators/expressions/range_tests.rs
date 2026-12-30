use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field as ArrowField};
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::FundedBatch;
use rtdb_eval::{Program, parameters::BoundParameters};
use rtdb_plan::{BinaryOp, ColumnId, Expr, Field, Schema};
use rtdb_columnar::{Column, ColumnBatch, SelectedColumn};
use {rtdb_storage_encoding::{
    logical::{LogicalType, ScalarType},
    value::Value,
}, rtdb_value::timestamp::Timestamp};

use super::{admitted_predicate_selection, fixture_context};
use super::super::expression_execution::{ExpressionExecution, OuterRows};

fn input(scalar: ScalarType) -> Field {
    Field {
        id: ColumnId(0),
        name: "x".into(),
        qualifier: None,
        qualified_only: false,
        unnamed: false,
        data_type: LogicalType::Scalar(scalar).maybe(),
    }
}

fn column(field: &Field, array: ArrayRef) -> Column {
    Column::Arrow {
        array,
        field: Arc::new(rtdb_columnar::to_field(&field.name, &field.data_type).unwrap()),
        logical: Some(field.data_type.clone()),
    }
}

fn between(field: &Field, low: Expr, high: Expr) -> Expr {
    Expr::Between {
        operand: Box::new(field.expression()),
        low: Box::new(low),
        high: Box::new(high),
        symmetric: false,
        order: rtdb_storage_encoding::order::PredicateOrder::Shared,
    }
}

fn check(
    program: &Program,
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
    expected: &[Option<bool>],
) {
    assert_eq!(batch.len, expected.len());
    let selection = execution.eval_program_selection(program, batch).unwrap();
    for (row, truth) in expected.iter().enumerate() {
        assert_eq!(selection.contains(row), *truth == Some(true), "row {row}");
    }
    assert_eq!(execution.eval_program_truth(program, batch).unwrap(), expected);
}

#[test]
fn prepared_arrow_bounds_can_change_without_rebinding_the_range_layout() {
    let memory = MemoryBudget::new(1 << 20);
    let field = input(ScalarType::I64);
    let schema = Schema::new(vec![field.clone()]).unwrap();
    let base = 9_007_199_254_740_992_i64;
    let values = Arc::new(Int64Array::from(vec![None, Some(base), Some(base + 1), Some(base + 2)]));
    let batch = ColumnBatch::settled(vec![column(&field, values)], 4, memory.reserve(0).unwrap()).unwrap();
    let bound = |index| Expr::Parameter { index, data_type: field.data_type.clone() };
    let range = Expr::binary(
        BinaryOp::And,
        Expr::binary(BinaryOp::Gt, bound(1), field.expression()),
        Expr::binary(BinaryOp::GtEq, field.expression(), bound(0)),
    );
    let compiled = Program::bind_builtin(&range, &schema).unwrap();
    let arguments = RecordBatch::try_from_iter([
        ("low", Arc::new(Int64Array::from(vec![Some(base + 1), Some(base + 2), None])) as ArrayRef),
        ("high", Arc::new(Int64Array::from(vec![Some(base + 2), Some(base + 1), Some(base + 2)])) as ArrayRef),
    ]).unwrap();
    for (row, expected) in [
        [None, Some(false), Some(true), Some(false)],
        [None, Some(false), Some(false), Some(false)],
        [None, None, None, Some(false)],
    ].into_iter().enumerate() {
        let args = FundedBatch::admit_raw(arguments.clone(), &memory).unwrap();
        let parameters = BoundParameters::from_arrow(args, row, vec![field.data_type.clone(); 2], &memory).unwrap();
        let execution = ExpressionExecution {
            context: fixture_context(Arc::clone(&memory), "UTC", Timestamp(0)),
            parameters: Arc::new(parameters),
            outer: OuterRows::empty(&memory).unwrap(),
        };
        check(&compiled, &batch, &execution, &expected);
    }
}

#[test]
fn selected_float_ranges_share_canonical_zero_and_preserve_unknown() {
    let memory = MemoryBudget::new(1 << 20);
    let field = input(ScalarType::F64);
    let schema = Schema::new(vec![field.clone()]).unwrap();
    let arrow = Arc::new(ArrowField::new("x", DataType::Float64, true));
    let selected = SelectedColumn::new(
        vec![
            Some((
                Arc::new(Float64Array::from(vec![Some(0.0), Some(-0.0), Some(f64::NAN), None])),
                Arc::clone(&arrow),
                Some(field.data_type.clone()),
                None,
            )),
            None,
        ],
        Arc::new(vec![(0, 1), (0, 0), (0, 2), (0, 3), (1, 0)]),
    );
    let batch = ColumnBatch::settled(vec![Column::Selected(selected)], 5, memory.reserve(0).unwrap()).unwrap();
    let execution = ExpressionExecution {
        context: fixture_context(Arc::clone(&memory), "UTC", Timestamp(0)),
        parameters: Arc::new(BoundParameters::infer(vec![], &memory).unwrap()),
        outer: OuterRows::empty(&memory).unwrap(),
    };
    let zero = |value| Expr::Literal(Value::F64(value));
    for (low, high, expected) in [
        (zero(-0.0), zero(-0.0), [Some(true), Some(true), Some(false), None, None]),
        (zero(0.0), zero(-0.0), [Some(true), Some(true), Some(false), None, None]),
        (Expr::Literal(Value::Null), zero(-0.0), [None, None, Some(false), None, None]),
        (zero(-0.0), zero(f64::NAN), [Some(true), Some(true), Some(true), None, None]),
    ] {
        let range = between(&field, low, high);
        let compiled = Program::bind_builtin(&range, &schema).unwrap();
        check(&compiled, &batch, &execution, &expected);
    }
}

#[tokio::test]
async fn unsigned_physical_storage_uses_its_admitted_signed_values() {
    let memory = MemoryBudget::new(1 << 20);
    let context = fixture_context(Arc::clone(&memory), "UTC", Timestamp(0));
    let execution = ExpressionExecution {
        parameters: Arc::new(BoundParameters::infer(vec![], &memory).unwrap()),
        outer: OuterRows::empty(&memory).unwrap(),
        context,
    };
    let field = input(ScalarType::I64);
    let schema = Schema::new(vec![field.clone()]).unwrap();
    let batch = ColumnBatch::settled(
        vec![Column::Arrow {
            array: Arc::new(UInt64Array::from(vec![None, Some(u64::MAX), Some(0), Some(1)])),
            field: Arc::new(ArrowField::new("x", DataType::UInt64, true)),
            logical: None,
        }],
        4,
        memory.reserve(0).unwrap(),
    )
    .unwrap();
    let predicate = between(&field, Expr::Literal(Value::I64(-1)), Expr::Literal(Value::I64(0)));
    let compiled = Program::bind_builtin(&predicate, &schema).unwrap();
    let selection = admitted_predicate_selection(&batch, &execution, &compiled).unwrap();
    assert_eq!((0..batch.len).filter(|&row| selection.contains(row)).collect::<Vec<_>>(), [1, 2]);
}
