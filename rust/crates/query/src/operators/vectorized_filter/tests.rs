use super::*;
use crate::operators::aggregate::fixtures::{TestExecution, TestOptions};
use arrow_array::{ArrayRef, Int64Array};
use rtdb_columnar::Column;
use rtdb_eval::parameters::BoundParameters;
use rtdb_plan::{ColumnId, Expr, Field, Schema};

#[test]
fn selected_filter_operands_keep_independent_array_and_bitmap_offsets() {
    use rtdb_columnar::{SelectedColumn, SelectedRows};
    let exec = TestExecution::new(TestOptions::default(), 1 << 22);
    let memory = &exec.context.memory;
    let baseline = memory.used_bytes();
    let mut binder = rtdb_plan::Binder::default();
    let mut fields = Vec::new();
    let mut columns = Vec::new();
    let len = 131;
    let mut add = |name: &str, ty, array: ArrayRef, start: usize| {
        let logical = LogicalType::Scalar(ty).maybe();
        let field = binder.field(name, None, logical.clone()).unwrap();
        let expr = field.expression();
        fields.push(field);
        let arrow = Arc::new(rtdb_columnar::to_field(name, &logical).unwrap());
        let cells = if start % 2 == 0 {
            SelectedRows::Picks(Arc::new((start..start + len).map(|row| (0, row)).collect()))
        } else {
            SelectedRows::Span(start..start + len)
        };
        let sources = Arc::new(vec![Some((array.slice(5, 151), arrow, Some(logical), None))]);
        columns.push(Column::Selected(SelectedColumn { sources, cells }));
        expr
    };
    let ints = Arc::new(Int64Array::from_iter((0_i64..160).map(|i| (i % 7 != 2).then_some(i))));
    let left = add("l", ScalarType::I64, ints.clone(), 3);
    let right = add("r", ScalarType::I64, ints.clone(), 8);
    let flags = Arc::new(BooleanArray::from_iter((0..160).map(|i| (i % 5 != 0).then_some(i % 3 == 0))));
    let first = add("b", ScalarType::Bool, flags.clone(), 1);
    let second = add("c", ScalarType::Bool, flags, 12);
    let strings = Arc::new(StringArray::from_iter((0..160).map(|i| (i % 6 != 0).then_some(if i % 4 == 0 { "sun" } else { "moon" }))));
    let text = add("s", ScalarType::Utf8, strings, 7);
    let bytes = Arc::new(BinaryArray::from_iter((0..160).map(|i| (i % 4 != 0).then_some(if i % 3 == 0 { &b"x"[..] } else { &b"y"[..] }))));
    let binary = add("v", ScalarType::Binary, bytes, 10);
    let schema = Schema::new(fields).unwrap();
    let page = ColumnBatch::settled(columns, len, memory.reserve(1 << 16).unwrap()).unwrap();
    let Cells::Ticks(values) = bind_flat_col(&page, 0, &schema.fields()[0].data_type).unwrap().cells else { panic!() };
    assert_eq!(values.as_ptr(), ints.values()[8..].as_ptr());
    assert_eq!(values.len(), len);
    for expr in [
        Expr::binary(BinaryOp::Lt, left.clone(), right),
        Expr::unary(UnaryOp::IsNull, left),
        first.clone(),
        Expr::binary(BinaryOp::Eq, first, second),
        Expr::Like { expr: Box::new(text), pattern: Box::new(Expr::Literal(Value::Utf8("s%".into()))),
            escape: None, case_insensitive: false, negated: false },
        Expr::In { expr: Box::new(binary), values: vec![Expr::Literal(Value::Binary(vec![b'x'])), Expr::Literal(Value::Null)], negated: false },
    ] {
        let program = Program::bind_builtin(&expr, &schema).unwrap();
        let expected = exec.expressions.eval_program_truth_fallback(&program, &page).unwrap();
        assert_eq!(try_eval_truth(&program, &page, &exec.expressions).unwrap().unwrap(), expected);
        let mask = try_eval_predicate_selection(&program, &page, &exec.expressions).unwrap().unwrap();
        for (row, value) in expected.iter().enumerate() { assert_eq!(mask.contains(row), *value == Some(true)); }
    }
    drop(page);
    assert_eq!(memory.used_bytes(), baseline);
}

fn page(array: ArrayRef, ty: ScalarType, memory: &Arc<MemoryBudget>) -> (ColumnBatch, Schema) {
    let len = array.len();
    let logical = LogicalType::Scalar(ty).maybe();
    let schema = Schema::new(vec![Field {
        id: ColumnId(0), name: "v".into(), qualifier: None, qualified_only: false, unnamed: false,
        data_type: logical.clone(),
    }]).unwrap();
    let field = Arc::new(rtdb_columnar::to_field("v", &logical).unwrap());
    let column = Column::Arrow { array, field, logical: Some(logical) };
    (ColumnBatch::settled(vec![column], len, memory.reserve(0).unwrap()).unwrap(), schema)
}

#[test]
fn text_members_borrow_the_program_and_each_executions_parameters() {
    let mut exec = TestExecution::new(TestOptions::default(), 1 << 20);
    let memory = &exec.context.memory;
    let (batch, schema) = page(
        Arc::new(StringArray::from(vec![Some("one"), None, Some("two"), Some("three"), Some("other")])),
        ScalarType::Utf8, memory,
    );
    let mut values = vec![
        Expr::Literal(Value::Utf8("one".into())),
        Expr::Parameter { index: 0, data_type: LogicalType::Scalar(ScalarType::Utf8) },
        Expr::Literal(Value::Null),
    ];
    values.extend((0..8).map(|i| Expr::Literal(Value::Utf8(i.to_string()))));
    let expr = Expr::In { expr: Box::new(schema.fields()[0].expression()), values, negated: false };
    let program = Program::bind_builtin(&expr, &schema).unwrap();
    let ProgramNode::Lowered(LoweredNode::Selection(SelectionNode::In { values, .. })) = program.root() else {
        panic!("direct membership")
    };
    let ProgramNode::Lowered(LoweredNode::Literal { value, .. }) = &values[0] else { panic!("literal") };
    for (param, row) in [("two", 2), ("three", 3)] {
        exec.expressions.parameters = Arc::new(BoundParameters::infer(vec![Value::Utf8(param.into())], memory).unwrap());
        let bound = exec.expressions.parameters.get(0).unwrap().unwrap();
        assert!(std::ptr::eq(known_scalar(&values[0], &exec.expressions).unwrap(), value));
        assert!(std::ptr::eq(known_scalar(&values[1], &exec.expressions).unwrap(), bound));
        let before = memory.used_bytes();
        let truth = try_eval_truth(&program, &batch, &exec.expressions).unwrap().unwrap();
        assert_eq!(truth, (0..5).map(|i| (i == 0 || i == row).then_some(true)).collect::<Vec<_>>());
        assert_eq!(memory.used_bytes(), before);
    }
}

fn arrow_parameter(array: ArrayRef, ty: LogicalType, row: usize, memory: &Arc<MemoryBudget>) -> Arc<BoundParameters> {
    let rows = array.len();
    let schema = Arc::new(arrow_schema::Schema::new(vec![rtdb_columnar::to_field("p", &ty).unwrap()]));
    let column = rtdb_columnar::FundedColumn::admit_raw(array, &MemoryBudget::new(1 << 24)).unwrap();
    let batch = rtdb_columnar::FundedBatch::from_columns(schema, vec![column], rows).unwrap();
    Arc::new(BoundParameters::from_arrow(batch, row, vec![ty], memory).unwrap())
}

#[test]
fn sliced_arrow_arguments_match_checked_reading_without_populating_scalar_slots() {
    use arrow_array::{Float64Array, TimestampMicrosecondArray};
    let mut exec = TestExecution::new(TestOptions::default(), 1 << 21);
    let memory = &exec.context.memory;
    let instant = ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) };
    let arrays: [(ScalarType, ArrayRef); 6] = [
        (ScalarType::I64, Arc::new(Int64Array::from(vec![Some(-2), None, Some(13)]))),
        (ScalarType::F64, Arc::new(Float64Array::from(vec![Some(0.0), None, Some(-0.0)]))),
        (ScalarType::Bool, Arc::new(BooleanArray::from(vec![Some(false), None, Some(true)]))),
        (ScalarType::Utf8, Arc::new(StringArray::from(vec![Some("a"), None, Some("b")]))),
        (ScalarType::Binary, Arc::new(BinaryArray::from(vec![Some(&b"x"[..]), None, Some(&b"yy"[..])]))),
        (instant, Arc::new(TimestampMicrosecondArray::from(vec![Some(0), None, Some(2)]).with_timezone("UTC"))),
    ];
    for (ty, array) in arrays {
        let (batch, schema) = page(array.clone(), ty.clone(), memory);
        let data_type = LogicalType::Scalar(ty).maybe();
        let parameter = Expr::Parameter { index: 0, data_type: data_type.clone() };
        let column = schema.fields()[0].expression();
        for expr in [
            Expr::binary(BinaryOp::Eq, parameter.clone(), column.clone()),
            Expr::In { expr: Box::new(column), values: vec![parameter.clone()], negated: true },
            Expr::unary(UnaryOp::IsNull, parameter),
        ] {
            let program = Program::bind_builtin(&expr, &schema).unwrap();
            for row in 0..2 {
                exec.expressions.parameters = arrow_parameter(array.slice(1, 2), data_type.clone(), row, memory);
                let before = memory.used_bytes();
                let truth = try_eval_truth(&program, &batch, &exec.expressions).unwrap().unwrap();
                assert!(exec.expressions.parameters.known_value(0).is_none());
                assert_eq!(memory.used_bytes(), before);
                assert_eq!(truth, exec.expressions.eval_program_truth_fallback(&program, &batch).unwrap());
            }
        }
    }
}

#[test]
fn a_text_pattern_larger_than_the_query_budget_stays_in_its_argument_buffer() {
    let mut exec = TestExecution::new(TestOptions::default(), 1 << 20);
    let memory = &exec.context.memory;
    let (batch, schema) = page(Arc::new(StringArray::from(vec![None, Some("a"), Some("abc")])), ScalarType::Utf8, memory);
    let data_type = LogicalType::Scalar(ScalarType::Utf8);
    let pattern = Arc::new(StringArray::from(vec!["a%".to_owned(), "x".repeat(1 << 21)]));
    let parameter = Expr::Parameter { index: 0, data_type: data_type.clone() };
    let expr = Expr::Like {
        expr: Box::new(schema.fields()[0].expression()), pattern: Box::new(parameter),
        escape: None, case_insensitive: false, negated: false,
    };
    let program = Program::bind_builtin(&expr, &schema).unwrap();
    for row in [1, 0] {
        exec.expressions.parameters = arrow_parameter(pattern.clone(), data_type.clone(), row, memory);
        let before = memory.used_bytes();
        let truth = try_eval_truth(&program, &batch, &exec.expressions).unwrap().unwrap();
        assert_eq!(truth, [None, Some(row == 0), Some(row == 0)]);
        assert_eq!(memory.used_bytes(), before);
        assert!(exec.expressions.parameters.known_value(0).is_none());
        if row == 1 { assert!(exec.expressions.parameters.get(0).unwrap_err().is_memory_exhausted()); }
    }
}

#[test]
fn a_checked_arrow_operand_is_read_only_for_rows_that_reach_it() {
    let mut exec = TestExecution::new(TestOptions::default(), 1 << 21);
    let memory = &exec.context.memory;
    let (batch, schema) = page(Arc::new(Int64Array::from(vec![2, 3])), ScalarType::I64, memory);
    let data_type = LogicalType::Scalar(ScalarType::Uri).maybe();
    exec.expressions.parameters = arrow_parameter(Arc::new(StringArray::from(vec!["bad uri"])), data_type.clone(), 0, memory);
    let test = Expr::unary(UnaryOp::IsNull, Expr::Parameter { index: 0, data_type });
    let checked = Program::bind_builtin(&test, &schema).unwrap();
    assert!(try_eval_truth(&checked, &batch, &exec.expressions).unwrap().is_none());
    let skipped = Expr::binary(BinaryOp::And, Expr::Literal(Value::Bool(false)), test);
    let program = Program::bind_builtin(&skipped, &schema).unwrap();
    assert_eq!(exec.expressions.eval_program_truth(&program, &batch).unwrap(), [Some(false), Some(false)]);
    let expected = exec.expressions.parameters.get(0).unwrap_err().code;
    assert_eq!(exec.expressions.eval_program_truth(&checked, &batch).unwrap_err().code, expected);
}

#[test]
fn eight_distinct_members_need_only_truth_words_and_the_ninth_funds_one_typed_buffer() {
    let exec = TestExecution::new(TestOptions::default(), 1 << 20);
    let memory = &exec.context.memory;
    let (batch, schema) = page(
        Arc::new(Int64Array::from(vec![Some(0), Some(7), Some(8), Some(9), None])), ScalarType::I64, memory,
    );
    for (count, negated) in [(8_i64, false), (9, true)] {
        let mut values = (0..count).rev().map(|n| Expr::Literal(Value::I64(n))).collect::<Vec<_>>();
        values.extend((0..32).map(|_| Expr::Literal(Value::I64(7))));
        values.push(Expr::Literal(Value::Null));
        let keys = if count == 8 { 0 } else { size_of::<i64>() * values.len() };
        let expr = Expr::In { expr: Box::new(schema.fields()[0].expression()), values, negated };
        let program = Program::bind_builtin(&expr, &schema).unwrap();
        let expected = exec.expressions.eval_program_truth_fallback(&program, &batch).unwrap();
        let before = memory.used_bytes();
        for short in [1, 0] {
            let bound = 2 * size_of::<u64>() + keys;
            let pressure = memory.reserve(memory.limit_bytes() - before - bound + short).unwrap();
            let actual = try_eval_truth_serial(&program, &batch, &exec.expressions).unwrap();
            assert_eq!(actual.as_ref(), (short == 0).then_some(&expected));
            drop(pressure);
            assert_eq!(memory.used_bytes(), before);
        }
    }
}

#[test]
fn boolean_members_keep_named_sides_and_unknown_separate() {
    let exec = TestExecution::new(TestOptions::default(), 1 << 20);
    let memory = &exec.context.memory;
    let (batch, schema) = page(Arc::new(BooleanArray::from(vec![Some(false), None, Some(true)])), ScalarType::Bool, memory);
    let mut values = vec![Expr::Literal(Value::Bool(true)); 64];
    values.push(Expr::Literal(Value::Null));
    let expr = Expr::In { expr: Box::new(schema.fields()[0].expression()), values, negated: true };
    let program = Program::bind_builtin(&expr, &schema).unwrap();
    let _pressure = memory.reserve(memory.limit_bytes() - memory.used_bytes() - 2 * size_of::<u64>()).unwrap();
    assert_eq!(try_eval_truth_serial(&program, &batch, &exec.expressions).unwrap().unwrap(), [None, None, Some(false)]);
}

#[test]
fn contiguous_survivors_of_an_offset_morsel_keep_the_parent_buffers_and_charges() {
    let exec = TestExecution::new(TestOptions::default(), 1 << 20);
    let memory = &exec.context.memory;
    let before = memory.used_bytes();
    let source = Arc::new(Int64Array::from_iter_values(0..192));
    let (batch, schema) = page(source.clone(), ScalarType::I64, memory);
    let column = schema.fields()[0].expression();
    let programs = [
        Expr::Literal(Value::Bool(true)),
        Expr::binary(BinaryOp::GtEq, column.clone(), Expr::Literal(Value::I64(54))),
        Expr::binary(BinaryOp::Lt, column, Expr::Literal(Value::I64(131))),
    ].map(|expr| Program::bind_builtin(&expr, &schema).unwrap());
    let (output, counts) = filter_morsel(&batch, &programs, 30..159, &exec.expressions).unwrap().unwrap();
    assert_eq!(counts, [129, 105, 77]);
    let output = output.unwrap();
    assert!(Arc::ptr_eq(output.column_reservation(0), batch.column_reservation(0)));
    drop(batch);
    let Column::Arrow { array, .. } = &output.columns[0] else { panic!("Arrow slice") };
    let selected = array.as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(selected.len(), 77);
    assert_eq!(selected.values().as_ptr(), source.values()[54..].as_ptr());
    drop(output);
    assert_eq!(memory.used_bytes(), before);
}

#[test]
fn stacked_filters_count_intersections_with_nulls_and_stop_at_an_empty_mask() {
    let exec = TestExecution::new(TestOptions::default(), 1 << 20);
    let values = (0_i64..197).map(|i| (i % 5 != 1).then_some(i)).collect::<Vec<_>>();
    let (batch, schema) = page(Arc::new(Int64Array::from(values.clone())), ScalarType::I64, &exec.context.memory);
    let column = schema.fields()[0].expression();
    let cmp = |op, n| Expr::binary(op, column.clone(), Expr::Literal(Value::I64(n)));
    let mut programs = [
        cmp(BinaryOp::GtEq, 20), cmp(BinaryOp::NotEq, 48), cmp(BinaryOp::Lt, 99),
    ].iter().map(|expr| Program::bind_builtin(expr, &schema).unwrap()).collect::<Vec<_>>();
    let expected = values.into_iter().flatten().filter(|v| (20..99).contains(v) && *v != 48).collect::<Vec<_>>();
    let mut serial = Vec::new();
    let selection = try_stage_selection(&programs, &batch, &exec.expressions, |kept| serial.push(kept)).unwrap().unwrap();
    assert_eq!(serial, [141, 140, expected.len()]);
    assert_eq!(selection.mask().values().set_indices().map(|i| i as i64).collect::<Vec<_>>(), expected);
    let config = MorselConfig::with_threads(3).with_morsel_rows(64).with_min_parallel_rows(64);
    let (outputs, parallel) = try_filter_batch_parallel(&batch, &programs, &exec.expressions, config).unwrap().unwrap();
    assert_eq!(parallel, serial);
    let rows = outputs.iter().flat_map(|out| (0..out.len).map(move |i| out.columns[0].value(i).unwrap())).collect::<Vec<_>>();
    assert_eq!(rows, expected.into_iter().map(Value::I64).collect::<Vec<_>>());
    let arithmetic = Expr::binary(BinaryOp::Add, column.clone(), Expr::Literal(Value::I64(1)));
    let later = Expr::binary(BinaryOp::Gt, arithmetic, Expr::Literal(Value::I64(0)));
    programs.push(Program::bind_builtin(&later, &schema).unwrap());
    assert!(try_stage_selection(&programs, &batch, &exec.expressions, |_| {}).unwrap().is_none());
    programs.insert(3, Program::bind_builtin(&cmp(BinaryOp::Lt, 0), &schema).unwrap());
    let mut counts = Vec::new();
    let none = try_stage_selection(&programs, &batch, &exec.expressions, |n| counts.push(n)).unwrap().unwrap();
    assert!(none.is_empty());
    assert_eq!(counts, [141, 140, selection.count(), 0]);
}

#[test]
fn arrow_like_matches_the_evaluator_for_rebound_runs_escapes_case_and_nulls() {
    let mut exec = TestExecution::new(TestOptions::default(), 1 << 20);
    let memory = &exec.context.memory;
    let texts = StringArray::from(vec![
        Some("skipped"), Some(""), Some("a"), None, Some("İ"), Some("CAfÉ"), Some("café"), Some("a%b"),
        Some("café☀"), Some("au café"), Some("a\nb"), Some("☀café☀"),
    ]);
    let (batch, schema) = page(Arc::new(texts.slice(1, 11)), ScalarType::Utf8, memory);
    for negated in [false, true] {
        let like = |pattern, escape, case_insensitive| {
            let expr = Expr::Like {
                expr: Box::new(schema.fields()[0].expression()), pattern: Box::new(pattern),
                escape, case_insensitive, negated,
            };
            Program::bind_builtin(&expr, &schema).unwrap()
        };
        let check = |program: &Program, execution: &ExpressionExecution| {
            let truth = try_eval_truth(program, &batch, execution).unwrap().unwrap();
            assert_eq!(truth, execution.eval_program_truth_fallback(program, &batch).unwrap());
            assert_eq!(truth[2], None);
        };
        for (pattern, escape, folded) in [("i", None, true), ("a!%b", Some('!'), false), ("c_fé%", None, true)] {
            let program = like(Expr::Literal(Value::Utf8(pattern.into())), escape, folded);
            check(&program, &exec.expressions);
        }
        let parameter = Expr::Parameter { index: 0, data_type: LogicalType::Scalar(ScalarType::Utf8) };
        let program = like(parameter, Some('!'), false);
        for pattern in ["", "café", "café%%", "%café", "%café%", "%", "%%", "a%b", "c_fé", "a!%b", "bad!"] {
            exec.expressions.parameters = Arc::new(BoundParameters::infer(vec![Value::Utf8(pattern.into())], memory).unwrap());
            if matches!(pattern, "a%b" | "c_fé" | "a!%b" | "bad!") {
                assert!(try_eval_truth(&program, &batch, &exec.expressions).unwrap().is_none());
            } else {
                check(&program, &exec.expressions);
            }
        }
    }
}

#[test]
fn selection_funding_retries_only_exhaustion() {
    assert_eq!(step::selection_failure::<(), _>(true, 7), Ok(None));
    assert_eq!(step::selection_failure::<(), _>(false, 7), Err(7));
}

#[test]
fn narrow_numeric_date_and_dictionary_columns_filter_vectorized_with_parity() {
    use arrow_array::{Date32Array, DictionaryArray, Float32Array, Int32Array};

    let exec = TestExecution::new(TestOptions::default(), 1 << 22);
    let memory = &exec.context.memory;
    let baseline = memory.used_bytes();

    let (batch, schema) = page(
        Arc::new(Int32Array::from(vec![Some(-10), None, Some(0), Some(42), Some(100)])),
        ScalarType::I32,
        memory,
    );
    let col = schema.fields()[0].expression();
    for expr in [
        Expr::binary(BinaryOp::GtEq, col.clone(), Expr::Literal(Value::I32(0))),
        Expr::In {
            expr: Box::new(col),
            values: vec![Expr::Literal(Value::I32(-10)), Expr::Literal(Value::I32(42)), Expr::Literal(Value::Null)],
            negated: false,
        },
    ] {
        let program = Program::bind_builtin(&expr, &schema).unwrap();
        let expected = exec.expressions.eval_program_truth_fallback(&program, &batch).unwrap();
        assert_eq!(try_eval_truth(&program, &batch, &exec.expressions).unwrap().unwrap(), expected);
    }
    drop(batch);

    let (batch, schema) = page(
        Arc::new(Float32Array::from(vec![Some(-0.0), None, Some(1.5), Some(f32::NAN), Some(3.25)])),
        ScalarType::F32,
        memory,
    );
    let col = schema.fields()[0].expression();
    for expr in [
        Expr::binary(BinaryOp::Eq, col.clone(), Expr::Literal(Value::F32(0.0))),
        Expr::binary(BinaryOp::Lt, col, Expr::Literal(Value::F32(2.0))),
    ] {
        let program = Program::bind_builtin(&expr, &schema).unwrap();
        let expected = exec.expressions.eval_program_truth_fallback(&program, &batch).unwrap();
        assert_eq!(try_eval_truth(&program, &batch, &exec.expressions).unwrap().unwrap(), expected);
    }
    drop(batch);

    let (batch, schema) = page(
        Arc::new(Date32Array::from(vec![Some(-1), None, Some(0), Some(19_000)])),
        ScalarType::DateDay,
        memory,
    );
    let col = schema.fields()[0].expression();
    let expr = Expr::binary(BinaryOp::Gt, col, Expr::Literal(Value::DateDay(0)));
    let program = Program::bind_builtin(&expr, &schema).unwrap();
    let expected = exec.expressions.eval_program_truth_fallback(&program, &batch).unwrap();
    assert_eq!(try_eval_truth(&program, &batch, &exec.expressions).unwrap().unwrap(), expected);
    drop(batch);

    // Dictionary(Int32, Utf8): evaluates predicates once per dictionary entry in O(|dict| + N).
    let dict_values = Arc::new(StringArray::from(vec!["alpha", "beta", "gamma", "alpha-2"]));
    let keys = Int32Array::from(vec![Some(0), None, Some(1), Some(3), Some(2), Some(0)]);
    let dict_array = Arc::new(DictionaryArray::<Int32Type>::try_new(keys, dict_values).unwrap());
    let logical = LogicalType::Scalar(ScalarType::Utf8).maybe();
    let dict_schema = Schema::new(vec![Field {
        id: ColumnId(0),
        name: "tag".into(),
        qualifier: None,
        qualified_only: false,
        unnamed: false,
        data_type: logical.clone(),
    }])
    .unwrap();
    let dict_field = Arc::new(arrow_schema::Field::new("tag", dict_array.data_type().clone(), true));
    let dict_batch = ColumnBatch::settled(
        vec![Column::Arrow { array: dict_array, field: dict_field, logical: Some(logical) }],
        6,
        memory.reserve(0).unwrap(),
    )
    .unwrap();
    let col = dict_schema.fields()[0].expression();
    for (expr, expected) in [
        (
            Expr::binary(BinaryOp::Eq, col.clone(), Expr::Literal(Value::Utf8("alpha".into()))),
            vec![Some(true), None, Some(false), Some(false), Some(false), Some(true)],
        ),
        (
            Expr::binary(BinaryOp::Lt, col.clone(), Expr::Literal(Value::Utf8("beta".into()))),
            vec![Some(true), None, Some(false), Some(true), Some(false), Some(true)],
        ),
        (
            Expr::In {
                expr: Box::new(col.clone()),
                values: vec![Expr::Literal(Value::Utf8("beta".into())), Expr::Literal(Value::Utf8("gamma".into()))],
                negated: false,
            },
            vec![Some(false), None, Some(true), Some(false), Some(true), Some(false)],
        ),
        (
            Expr::Like {
                expr: Box::new(col),
                pattern: Box::new(Expr::Literal(Value::Utf8("alpha%".into()))),
                escape: None,
                case_insensitive: false,
                negated: false,
            },
            vec![Some(true), None, Some(false), Some(true), Some(false), Some(true)],
        ),
    ] {
        let program = Program::bind_builtin(&expr, &dict_schema).unwrap();
        let truth = try_eval_truth(&program, &dict_batch, &exec.expressions).unwrap().unwrap();
        assert_eq!(truth, expected);
    }
    drop(dict_batch);
    assert_eq!(memory.used_bytes(), baseline);
}
