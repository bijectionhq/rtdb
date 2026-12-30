use super::*;

#[test]
fn monomorphic_comparison_cast_and_case_keep_arrow_buffers() {
    use arrow_array::{Array, Int64Array};

    let effects = DeterministicEffects::new(Seed(7), FaultPlan::empty())
        .unwrap()
        .effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = test_ctx(&effects, &budget, &scope, &[]);
    let ty = LogicalType::Scalar(ScalarType::I64);
    let schema = Schema::new(vec![int_field(0, "x")]).unwrap();
    let x = Expr::column(ColumnId(0), ty.clone());
    let expr = Expr::Case {
        branches: vec![(
            Expr::binary(BinaryOp::Gt, x.clone(), Expr::Literal(Value::I64(0))),
            x.clone(),
        )],
        otherwise: Box::new(Expr::Literal(Value::I64(11))),
    };
    let batch = batch_with_i64(vec![Value::I64(3), Value::I64(-1), Value::I64(7)], &budget);
    let params = BoundParameters::empty();
    let program = Program::bind_builtin(&expr, &schema).unwrap();
    let output = ProgramRun::with_builtins(&program, &params)
        .eval_batch(&batch, &ctx)
        .unwrap();
    let output_array = output
        .array()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(output_array.values().as_ref(), [3, 11, 7]);

    let baseline = budget.used_bytes();
    let cast = Expr::Cast {
        expr: Box::new(x),
        plan: Box::new(rtdb_lang::CastPlan::plan(&ty, &rtdb_lang::CastTarget::Logical(ty.clone())).unwrap()),
    };
    let program = Program::bind_builtin(&cast, &schema).unwrap();
    let Column::Arrow { array: source, .. } = &batch.columns[0] else {
        panic!("Arrow input");
    };
    let result = ProgramRun::with_builtins(&program, &params)
        .eval_batch(&batch, &ctx)
        .unwrap();
    assert_eq!(
        source.to_data().buffers()[0].as_ptr(),
        result.array().to_data().buffers()[0].as_ptr()
    );
    assert_eq!(budget.used_bytes(), baseline);
    let output_buffers = output_array.to_data();
    drop(result);
    drop(output);
    assert!(budget.used_bytes() > 0);
    drop(output_buffers);
    assert!(budget.used_bytes() < baseline);
}

#[test]
fn cancelled_batch_releases_intermediate_columns() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CancelAfter(AtomicUsize);
    impl rtdb_lang::Cancellation for CancelAfter {
        fn is_cancelled(&self) -> bool {
            self.0.fetch_add(1, Ordering::Relaxed) >= 5
        }
    }

    let effects = DeterministicEffects::new(Seed(8), FaultPlan::empty())
        .unwrap()
        .effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let cancellation = CancelAfter(AtomicUsize::new(0));
    let ctx = EvalContext {
        cancellation: &cancellation,
        ..test_ctx(&effects, &budget, &scope, &[])
    };
    let ty = LogicalType::Scalar(ScalarType::I64);
    let schema = Schema::new(vec![int_field(0, "x")]).unwrap();
    let expr = Expr::binary(
        BinaryOp::Divide,
        Expr::column(ColumnId(0), ty),
        Expr::Literal(Value::I64(1)),
    );
    let program = Program::bind_builtin(&expr, &schema).unwrap();
    let batch = batch_with_i64((1..=4_096).map(Value::I64).collect(), &budget);
    let params = BoundParameters::empty();
    let baseline = budget.used_bytes();
    let err = ProgramRun::with_builtins(&program, &params)
        .eval_batch(&batch, &ctx)
        .unwrap_err();
    assert_eq!(err.code, rtdb_lang::errors::CANCELLED);
    assert_eq!(budget.used_bytes(), baseline);
}

#[test]
fn run_const_retries_a_failed_column_kernel_on_next_reach() {
    use rtdb_lang::{Kernel, Operand, Selected, Volatility, catalog::*};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct FailOnce(AtomicUsize);
    impl bijection_effects::Entropy for FailOnce {
        fn fill_bytes(&self, out: &mut [u8]) -> Result<(), bijection_effects::EntropyFailed> {
            if self.0.fetch_add(1, Ordering::Relaxed) == 0 {
                return Err(bijection_effects::EntropyFailed);
            }
            out.fill(0);
            Ok(())
        }
    }
    fn compute(
        _: &[Operand<'_>],
        rows: usize,
        _: &LogicalType,
        ctx: &EvalContext<'_>,
    ) -> rtdb_value::error::Result<rtdb_columnar::ChargedColumn> {
        ctx.entropy.expect("a columnar test gives an entropy port").fill_bytes(&mut [0]).map_err(|_| rtdb_value::errors::entropy_failed())?;
        let array = arrow_array::Int64Array::from_iter_values(std::iter::repeat_n(42, rows));
        rtdb_columnar::ChargedColumn::built(Arc::new(array), ctx.budget)
    }

    let id = ScalarId::Extension(ExtensionFnId(42));
    let ty = LogicalType::Scalar(ScalarType::I64);
    let catalog = FunctionCatalogBuilder::with_builtins()
        .add_scalar(FunctionDef {
            id,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Fixed(vec![]),
                result: ResultRule::Fixed(ty),
                kernel: Kernel::Column {
                    batch: compute,
                    row: None,
                },
                volatility: Volatility::Stable,
            }]),
        })
        .build()
        .unwrap();
    let Selected::Compute {
        dispatch,
        result_type,
    } = catalog.select_scalar(id, &[]).unwrap()
    else {
        panic!("compute dispatch");
    };
    let expr = Expr::Call {
        dispatch,
        args: vec![],
        return_type: result_type,
    };
    let program = Program::bind(&expr, &Schema::default(), &catalog).unwrap();
    let entropy = FailOnce(AtomicUsize::new(0));
    let effects = DeterministicEffects::new(Seed(9), FaultPlan::empty())
        .unwrap()
        .effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = EvalContext {
        entropy: Some(&entropy),
        ..test_ctx(&effects, &budget, &scope, &[])
    };
    let empty = ColumnBatch::with_column_capacity(0, 0, &budget).unwrap();
    let batch = ColumnBatch::with_column_capacity(3, 0, &budget).unwrap();
    let params = BoundParameters::empty();
    let mut run = ProgramRun::new(&program, &catalog, &params);

    assert!(run.eval_batch(&empty, &ctx).unwrap().is_empty());
    assert_eq!(entropy.0.load(Ordering::Relaxed), 0);
    assert_eq!(
        run.eval_batch(&batch, &ctx).unwrap_err().code,
        rtdb_value::errors::ENTROPY
    );
    for _ in 0..2 {
        assert_eq!(
            run.eval_values(&batch, &ctx).unwrap(),
            vec![Value::I64(42); 3]
        );
    }
    assert_eq!(entropy.0.load(Ordering::Relaxed), 2);
}

#[test]
fn monomorphic_column_kernel_receives_and_returns_the_original_arrow_buffer() {
    use arrow_array::{Array, make_array};
    use rtdb_lang::{Kernel, Operand, Selected, Volatility, catalog::*};

    fn identity(
        args: &[Operand<'_>],
        rows: usize,
        _: &LogicalType,
        _: &EvalContext<'_>,
    ) -> rtdb_value::error::Result<rtdb_columnar::ChargedColumn> {
        let [Operand::Column { array, .. }] = args else {
            panic!("expected an Arrow operand");
        };
        assert_eq!(array.len(), rows);
        Ok(rtdb_columnar::ChargedColumn::shared(make_array(
            array.to_data(),
        )))
    }

    let id = ScalarId::Extension(ExtensionFnId(43));
    let ty = LogicalType::Scalar(ScalarType::I64);
    let catalog = FunctionCatalogBuilder::with_builtins()
        .add_scalar(FunctionDef {
            id,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Fixed(vec![TypePattern::Exact(ScalarType::I64)]),
                result: ResultRule::SameAsArg(0),
                kernel: Kernel::Column {
                    batch: identity,
                    row: None,
                },
                volatility: Volatility::Immutable,
            }]),
        })
        .build()
        .unwrap();
    let Selected::Compute {
        dispatch,
        result_type,
    } = catalog
        .select_scalar(id, std::slice::from_ref(&ty))
        .unwrap()
    else {
        panic!("compute dispatch");
    };
    let program = Program::bind(
        &Expr::Call {
            dispatch,
            args: vec![Expr::column(ColumnId(0), ty)],
            return_type: result_type,
        },
        &Schema::new(vec![int_field(0, "x")]).unwrap(),
        &catalog,
    )
    .unwrap();
    assert!(program.root().is_lowered());

    let effects = DeterministicEffects::new(Seed(10), FaultPlan::empty())
        .unwrap()
        .effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = test_ctx(&effects, &budget, &scope, &[]);
    let batch = batch_with_i64(
        vec![Value::I64(10), Value::I64(20), Value::I64(30)],
        &budget,
    );
    let Column::Arrow { array: input, .. } = &batch.columns[0] else {
        panic!("expected Arrow input");
    };
    let input_buffer = input.to_data().buffers()[0].as_ptr();
    let params = BoundParameters::empty();
    let output = ProgramRun::new(&program, &catalog, &params)
        .eval_batch(&batch, &ctx)
        .unwrap();
    assert_eq!(output.array().to_data().buffers()[0].as_ptr(), input_buffer);
    drop(batch);
    assert!(budget.used_bytes() > 0);
    drop(output);
    assert_eq!(budget.used_bytes(), 0);
}

#[test]
fn searched_case_keeps_volatile_payloads_in_row_order() {
    use std::sync::atomic::{AtomicU64, Ordering};

    struct Draws(AtomicU64);
    impl bijection_effects::Entropy for Draws {
        fn fill_bytes(&self, out: &mut [u8]) -> Result<(), bijection_effects::EntropyFailed> {
            let draw = self.0.fetch_add(1, Ordering::Relaxed) << 61;
            out.copy_from_slice(&draw.to_le_bytes());
            Ok(())
        }
    }

    let effects = DeterministicEffects::new(Seed(11), FaultPlan::empty())
        .unwrap()
        .effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let draws = Draws(AtomicU64::new(0));
    let ctx = EvalContext {
        entropy: Some(&draws),
        ..test_ctx(&effects, &budget, &scope, &[])
    };
    let ty = LogicalType::Scalar(ScalarType::I64);
    let schema = Schema::new(vec![int_field(0, "x")]).unwrap();
    let random = Expr::call(rtdb_lang::ScalarId::Random, vec![]).unwrap();
    let expr = Expr::Case {
        branches: vec![(
            Expr::binary(
                BinaryOp::Gt,
                Expr::column(ColumnId(0), ty),
                Expr::Literal(Value::I64(0)),
            ),
            random.clone(),
        )],
        otherwise: Box::new(random),
    };
    let program = Program::bind_builtin(&expr, &schema).unwrap();
    let batch = batch_with_i64(
        vec![Value::I64(1), Value::I64(0), Value::I64(1), Value::I64(0)],
        &budget,
    );
    let params = BoundParameters::empty();
    let expected = vec![
        Value::F64(0.0),
        Value::F64(0.125),
        Value::F64(0.25),
        Value::F64(0.375),
    ];
    assert_eq!(
        ProgramRun::with_builtins(&program, &params)
            .eval_values(&batch, &ctx)
            .unwrap(),
        expected
    );
    assert_eq!(draws.0.load(Ordering::Relaxed), 4);
}

#[test]
fn a_repeat_after_a_failure_never_draws_again() {
    use std::sync::atomic::{AtomicU64, Ordering};

    struct Draws(AtomicU64);
    impl bijection_effects::Entropy for Draws {
        fn fill_bytes(&self, out: &mut [u8]) -> Result<(), bijection_effects::EntropyFailed> {
            let draw = self.0.fetch_add(1, Ordering::Relaxed) << 61;
            out.copy_from_slice(&draw.to_le_bytes());
            Ok(())
        }
    }

    let effects = DeterministicEffects::new(Seed(11), FaultPlan::empty()).unwrap().effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let schema = Schema::new(vec![int_field(0, "x")]).unwrap();
    let params = BoundParameters::empty();
    let x = Expr::column(ColumnId(0), LogicalType::Scalar(ScalarType::I64));
    let int = |value| Expr::Literal(Value::I64(value));
    // The draws are 0, 1/8, 2/8 and so on.
    let random = Expr::call(rtdb_lang::ScalarId::Random, vec![]).unwrap();
    // It fails where `x` is 0, and the other comparison does not decide.
    let fails = Expr::binary(BinaryOp::Divide, int(1), x);
    let between = |low, high, symmetric| Expr::Between {
        operand: Box::new(random.clone()), low: Box::new(low), high: Box::new(high),
        symmetric, order: rtdb_storage_encoding::order::PredicateOrder::Shared,
    };
    let listed = Expr::In { expr: Box::new(random.clone()), values: vec![int(5), fails.clone()], negated: false };
    // The first draw is 0, so `1 / draw` fails for the first row. A second draw would let that failure go.
    let ty = LogicalType::Scalar(ScalarType::I64);
    let eighths = Expr::binary(BinaryOp::Multiply, random.clone(), Expr::Literal(Value::F64(8.0)));
    let plan = rtdb_lang::CastPlan::plan(&eighths.data_type(), &rtdb_lang::CastTarget::Logical(ty)).unwrap();
    let draw = Expr::Cast { expr: Box::new(eighths), plan: Box::new(plan) };
    let joined = |op, other| Expr::binary(op, Expr::binary(BinaryOp::GtEq, Expr::binary(BinaryOp::Divide, int(1), draw.clone()), int(0)),
        Expr::Literal(Value::Bool(other)));
    let both = joined(BinaryOp::And, true);
    for failing in [between(int(0), fails, false), listed, both.clone(), joined(BinaryOp::Or, false), Expr::unary(rtdb_plan::UnaryOp::IsTrue, both)] {
        let draws = Draws(AtomicU64::new(0));
        let ctx = EvalContext { entropy: Some(&draws), ..test_ctx(&effects, &budget, &scope, &[]) };
        let program = Program::bind_builtin(&failing, &schema).unwrap();
        let batch = batch_with_i64(vec![Value::I64(1), Value::I64(1), Value::I64(0)], &budget);
        assert!(ProgramRun::with_builtins(&program, &params).eval_values(&batch, &ctx).is_err(), "{failing:?}");
        assert_eq!(draws.0.load(Ordering::Relaxed), 3, "{failing:?}");
    }

    // The bounds of a symmetric form are read twice and drawn once, in a page and in a row.
    let draws = Draws(AtomicU64::new(0));
    let ctx = EvalContext { entropy: Some(&draws), ..test_ctx(&effects, &budget, &scope, &[]) };
    let program = Program::bind_builtin(&between(int(5), random.clone(), true), &schema).unwrap();
    let mut run = ProgramRun::with_builtins(&program, &params);
    run.eval_values(&batch_with_i64(vec![Value::I64(1), Value::I64(1)], &budget), &ctx).unwrap();
    assert_eq!(draws.0.load(Ordering::Relaxed), 4);
    run.eval_row(crate::ExpressionRow::Values(&[Value::I64(1)]), &ctx).unwrap();
    assert_eq!(draws.0.load(Ordering::Relaxed), 6, "a new row has draws of its own");
}

#[test]
fn selection_masks_keep_nulls_and_skip_already_decided_rows() {
    let effects = DeterministicEffects::new(Seed(12), FaultPlan::empty())
        .unwrap()
        .effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = test_ctx(&effects, &budget, &scope, &[]);
    let ty = LogicalType::Scalar(ScalarType::I64).maybe();
    let schema = Schema::new(vec![Field {
        data_type: ty.clone(),
        ..int_field(0, "x")
    }])
    .unwrap();
    let input = Expr::column(ColumnId(0), ty);
    let seven = Expr::Literal(Value::I64(7));
    let params = BoundParameters::empty();
    let rows = vec![Value::I64(7), Value::Null, Value::I64(9)];
    let batch = batch_with_i64(rows.clone(), &budget);
    let cases = [
        (
            Expr::Coalesce(vec![input.clone(), seven.clone()]),
            vec![Value::I64(7), Value::I64(7), Value::I64(9)],
        ),
        (
            Expr::In {
                expr: Box::new(input.clone()),
                values: vec![seven.clone(), Expr::Literal(Value::Null)],
                negated: false,
            },
            vec![Value::Bool(true), Value::Null, Value::Null],
        ),
        (
            Expr::Between {
                operand: Box::new(input.clone()),
                low: Box::new(Expr::Literal(Value::I64(10))),
                high: Box::new(Expr::Literal(Value::I64(20))),
                symmetric: false,
                order: rtdb_storage_encoding::order::PredicateOrder::Shared,
            },
            vec![Value::Bool(false), Value::Null, Value::Bool(false)],
        ),
        (
            Expr::binary(
                BinaryOp::And,
                Expr::binary(BinaryOp::Gt, input.clone(), seven.clone()),
                Expr::binary(BinaryOp::Eq, input.clone(), Expr::Literal(Value::I64(9))),
            ),
            vec![Value::Bool(false), Value::Null, Value::Bool(true)],
        ),
        (
            Expr::binary(
                BinaryOp::Or,
                Expr::binary(BinaryOp::Eq, input.clone(), seven),
                Expr::binary(BinaryOp::Eq, input, Expr::Literal(Value::I64(9))),
            ),
            vec![Value::Bool(true), Value::Null, Value::Bool(true)],
        ),
    ];
    for (expr, expected) in cases {
        let program = Program::bind_builtin(&expr, &schema).unwrap();
        let mut run = ProgramRun::with_builtins(&program, &params);
        assert_eq!(run.eval_values(&batch, &ctx).unwrap(), expected);
        for (row, expected) in rows.iter().zip(expected) {
            assert_eq!(
                run.eval_row(ExpressionRow::Values(std::slice::from_ref(row)), &ctx)
                    .unwrap(),
                expected
            );
        }
    }
}

fn builtin_call(id: rtdb_lang::ScalarId, args: Vec<Expr>) -> Expr {
    let types = args.iter().map(Expr::data_type).collect::<Vec<_>>();
    let rtdb_lang::Selected::Compute {
        dispatch,
        result_type,
    } = FunctionCatalog::shared_builtins()
        .select_scalar(id, &types)
        .unwrap()
    else {
        panic!("expected compute");
    };
    Expr::Call {
        dispatch,
        args,
        return_type: result_type,
    }
}

fn typed_batch(columns: &[(&LogicalType, &[Value])], budget: &Arc<MemoryBudget>) -> ColumnBatch {
    let mut batch =
        ColumnBatch::with_column_capacity(columns[0].1.len(), columns.len(), budget).unwrap();
    for (ty, values) in columns {
        let funded = rtdb_columnar::build_funded_column(ty, values, budget).unwrap();
        let column = Column::Arrow {
            array: Arc::clone(funded.array()),
            field: Arc::new(rtdb_columnar::to_field("value", ty).unwrap()),
            logical: Some((*ty).clone()),
        };
        batch
            .append_funded_column(column, budget.reserve(0).unwrap(), budget)
            .unwrap();
    }
    batch
}

fn assert_arrow_row_parity(
    expr: &Expr,
    schema: &Schema,
    batch: &ColumnBatch,
    ctx: &EvalContext<'_>,
) -> arrow_schema::DataType {
    let program = Program::bind_builtin(expr, schema).unwrap();
    let params = BoundParameters::empty();
    let expected = ProgramRun::with_builtins(&program, &params)
        .eval_values(batch, ctx)
        .unwrap();
    let actual = ProgramRun::with_builtins(&program, &params)
        .eval_batch(batch, ctx)
        .unwrap();
    let ty = program.result_type();
    let field = rtdb_columnar::to_field("value", ty).unwrap();
    for (row, value) in expected.iter().enumerate() {
        assert_eq!(
            rtdb_columnar::read_execution_value_as(ty, &field, actual.array().as_ref(), row)
                .unwrap(),
            *value,
            "row {row} of {expr:?}"
        );
    }
    actual.array().data_type().clone()
}

#[test]
fn builtin_arrow_kernels_preserve_nullable_math_and_text_values() {
    use arrow_schema::DataType as D;
    use rtdb_lang::{ScalarId as S, Selected};
    use rtdb_plan::UnaryOp;

    let effects = DeterministicEffects::new(Seed(14), FaultPlan::empty())
        .unwrap()
        .effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = test_ctx(&effects, &budget, &scope, &[]);
    let int = LogicalType::Scalar(ScalarType::I64).maybe();
    let text = LogicalType::Scalar(ScalarType::Utf8).maybe();
    let boolean = LogicalType::Scalar(ScalarType::Bool).maybe();
    let binary = LogicalType::Scalar(ScalarType::Binary).maybe();
    let schema = Schema::new(vec![
        Field {
            data_type: int.clone(),
            ..int_field(0, "x")
        },
        Field {
            data_type: text.clone(),
            ..int_field(1, "s")
        },
        Field {
            data_type: boolean.clone(),
            ..int_field(2, "b")
        },
        Field {
            data_type: binary.clone(),
            ..int_field(3, "bytes")
        },
    ])
    .unwrap();
    let batch = typed_batch(
        &[
            (&int, &[Value::I64(-7), Value::Null, Value::I64(5)]),
            (
                &text,
                &[
                    Value::Utf8("ΟΣ".into()),
                    Value::Null,
                    Value::Utf8("Straße 🦀".into()),
                ],
            ),
            (
                &boolean,
                &[Value::Bool(true), Value::Null, Value::Bool(false)],
            ),
            (
                &binary,
                &[Value::Binary(vec![1]), Value::Null, Value::Binary(vec![])],
            ),
        ],
        &budget,
    );
    let x = Expr::column(ColumnId(0), int);
    let s = Expr::column(ColumnId(1), text);
    let b = Expr::column(ColumnId(2), boolean);
    let two = Expr::Literal(Value::I64(2));
    let catalog = FunctionCatalog::shared_builtins();
    for (id, args, physical) in [
        (S::Abs, vec![x.clone()], D::Int64),
        (S::Div, vec![x.clone(), two.clone()], D::Int64),
        (S::Mod, vec![x.clone(), two.clone()], D::Int64),
        (S::Floor, vec![x.clone()], D::Float64),
        (S::Ceil, vec![x.clone()], D::Float64),
        (S::Round, vec![x.clone()], D::Float64),
        (S::Round, vec![x.clone(), two], D::Float64),
        (S::Lower, vec![s.clone()], D::Utf8),
        (S::Upper, vec![s.clone()], D::Utf8),
        (S::Length, vec![s.clone()], D::Int32),
        (S::OctetLength, vec![s.clone()], D::Int32),
        (
            S::Concat,
            vec![s, Expr::Literal(Value::Utf8("!".into()))],
            D::Utf8,
        ),
        (
            S::Concat,
            vec![
                Expr::column(ColumnId(3), binary),
                Expr::Literal(Value::Binary(vec![2])),
            ],
            D::Binary,
        ),
        (S::IsTrue, vec![b.clone()], D::Boolean),
        (S::IsFalse, vec![b.clone()], D::Boolean),
    ] {
        let types = args.iter().map(Expr::data_type).collect::<Vec<_>>();
        let Selected::Compute {
            dispatch: rtdb_lang::ComputeDispatch::Single(handle),
            ..
        } = catalog.select_scalar(id, &types).unwrap()
        else {
            panic!("expected a monomorphic overload of {id:?}");
        };
        assert!(catalog.compute_overload(handle).unwrap().kernel.is_columnar());
        assert_eq!(
            assert_arrow_row_parity(&builtin_call(id, args), &schema, &batch, &ctx),
            physical
        );
    }
    for (op, input, physical) in [
        (UnaryOp::Negate, x, D::Int64),
        (UnaryOp::IsTrue, b.clone(), D::Boolean),
        (UnaryOp::IsFalse, b, D::Boolean),
    ] {
        let expr = Expr::Unary {
            op,
            expr: Box::new(input),
        };
        assert_eq!(
            assert_arrow_row_parity(&expr, &schema, &batch, &ctx),
            physical
        );
    }
}

#[test]
fn builtin_arrow_kernel_releases_its_budget_on_error_and_on_drop() {
    use rtdb_lang::ScalarId;
    let effects = DeterministicEffects::new(Seed(15), FaultPlan::empty())
        .unwrap()
        .effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = test_ctx(&effects, &budget, &scope, &[]);
    let schema = Schema::new(vec![int_field(0, "x")]).unwrap();
    let expr = builtin_call(
        ScalarId::Abs,
        vec![Expr::column(
            ColumnId(0),
            LogicalType::Scalar(ScalarType::I64),
        )],
    );
    let program = Program::bind_builtin(&expr, &schema).unwrap();
    let params = BoundParameters::empty();
    let ok = batch_with_i64(vec![Value::I64(-1); 2048], &budget);
    let invalid = batch_with_i64(vec![Value::I64(-1), Value::I64(i64::MIN)], &budget);
    let baseline = budget.used_bytes();
    let mut run = ProgramRun::with_builtins(&program, &params);
    let row_error = run.eval_values(&invalid, &ctx).unwrap_err();
    assert_eq!(row_error.code, rtdb_value::errors::OVERFLOW_ERROR);
    assert_eq!(run.eval_batch(&invalid, &ctx).unwrap_err(), row_error);
    assert_eq!(budget.used_bytes(), baseline);

    let result = run.eval_batch(&ok, &ctx).unwrap();
    assert!(budget.used_bytes() >= baseline + 2048 * size_of::<i64>());
    drop(result);
    assert_eq!(budget.used_bytes(), baseline);

    let tight = MemoryBudget::new(1024);
    let tight_scope = AllocationScope::new(&tight).unwrap();
    let tight_ctx = test_ctx(&effects, &tight, &tight_scope, &[]);
    assert_eq!(
        run.eval_batch(&ok, &tight_ctx).unwrap_err().code,
        rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED
    );
    assert_eq!(tight.used_bytes(), 0);
}

#[test]
fn arrow_casts_keep_sql_overflow_null_and_display_semantics() {
    use arrow_schema::DataType as D;
    use rtdb_lang::{CastPlan, CastTarget};
    let effects = DeterministicEffects::new(Seed(16), FaultPlan::empty())
        .unwrap()
        .effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = test_ctx(&effects, &budget, &scope, &[]);
    for (source, values) in [
        (ScalarType::I8, [Value::I8(-2), Value::Null]),
        (ScalarType::I16, [Value::I16(-3), Value::Null]),
        (ScalarType::I32, [Value::I32(42), Value::Null]),
        (ScalarType::I64, [Value::I64(127), Value::Null]),
        (
            ScalarType::F32,
            [Value::F32(f32::from_bits(1)), Value::Null],
        ),
    ] {
        let input = LogicalType::Scalar(source.clone()).maybe();
        let schema = Schema::new(vec![Field {
            data_type: input.clone(),
            ..int_field(0, "x")
        }])
        .unwrap();
        let batch = typed_batch(&[(&input, &values)], &budget);
        let mut targets = vec![(ScalarType::F64, D::Float64), (ScalarType::Utf8, D::Utf8)];
        if source != ScalarType::F32 {
            targets.push((ScalarType::I8, D::Int8));
        }
        for (target, physical) in targets {
            let expr = Expr::Cast {
                expr: Box::new(Expr::column(ColumnId(0), input.clone())),
                plan: Box::new(CastPlan::plan(&input, &CastTarget::Logical(LogicalType::Scalar(target)))
                    .unwrap()),
            };
            assert_eq!(
                assert_arrow_row_parity(&expr, &schema, &batch, &ctx),
                physical
            );
        }
    }

    let input = LogicalType::Scalar(ScalarType::I64);
    let expr = Expr::Cast {
        expr: Box::new(Expr::column(ColumnId(0), input.clone())),
        plan: Box::new(CastPlan::plan(
            &input,
            &CastTarget::Logical(LogicalType::Scalar(ScalarType::I8)),
        )
        .unwrap()),
    };
    let program =
        Program::bind_builtin(&expr, &Schema::new(vec![int_field(0, "x")]).unwrap()).unwrap();
    let params = BoundParameters::empty();
    let mut run = ProgramRun::with_builtins(&program, &params);
    let batch = batch_with_i64(vec![Value::I64(1), Value::I64(128)], &budget);
    assert_eq!(
        run.eval_batch(&batch, &ctx).unwrap_err(),
        run.eval_values(&batch, &ctx).unwrap_err()
    );
}

#[test]
fn arrow_comparisons_keep_sql_nan_zero_and_temporal_semantics() {
    use arrow_schema::DataType as D;
    use rtdb_storage_encoding::logical::TimeUnit;
    let effects = DeterministicEffects::new(Seed(17), FaultPlan::empty())
        .unwrap()
        .effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = EvalContext {
        timezone: ZoneId::parse("Europe/Paris").unwrap(),
        ..test_ctx(&effects, &budget, &scope, &[])
    };
    let timestamp = |value| Value::timestamp(value, TimeUnit::Second, None).unwrap();
    for (values, literal) in [
        (
            vec![
                Value::F64(-0.0),
                Value::F64(f64::from_bits(0xfff8_0000_0000_0001)),
                Value::Null,
            ],
            Value::F64(0.0),
        ),
        (
            vec![Value::F64(f64::NAN), Value::F64(f64::INFINITY), Value::Null],
            Value::F64(f64::NAN),
        ),
        (
            vec![Value::DateDay(-1), Value::DateDay(0), Value::Null],
            Value::DateDay(0),
        ),
        (
            vec![Value::DateMilli(-1), Value::DateMilli(10), Value::Null],
            Value::DateMilli(0),
        ),
        (
            vec![
                timestamp(1_711_851_000),
                timestamp(1_711_854_600),
                Value::Null,
            ],
            timestamp(1_711_854_600),
        ),
    ] {
        let ty = literal.logical_type().maybe();
        let schema = Schema::new(vec![Field {
            data_type: ty.clone(),
            ..int_field(0, "x")
        }])
        .unwrap();
        let batch = typed_batch(&[(&ty, &values)], &budget);
        for op in [
            BinaryOp::Eq,
            BinaryOp::NotEq,
            BinaryOp::Lt,
            BinaryOp::LtEq,
            BinaryOp::Gt,
            BinaryOp::GtEq,
        ] {
            let lhs = Expr::column(ColumnId(0), ty.clone());
            let rhs = Expr::Literal(literal.clone());
            let call = builtin_call(
                crate::program::binary_op_to_scalar(op).unwrap(),
                vec![lhs.clone(), rhs.clone()],
            );
            assert_eq!(
                assert_arrow_row_parity(&call, &schema, &batch, &ctx),
                D::Boolean
            );
            assert_eq!(
                assert_arrow_row_parity(&Expr::binary(op, lhs, rhs), &schema, &batch, &ctx),
                D::Boolean
            );
        }
    }
}

#[test]
fn searched_case_batches_short_circuited_boolean_and_arithmetic_operands() {
    use rtdb_lang::{
        CastPlan, CastTarget, Kernel, Operand, ScalarId, Selected, Volatility, catalog::*,
    };

    fn selected_rows(
        args: &[Operand<'_>],
        rows: usize,
        _: &LogicalType,
        ctx: &EvalContext<'_>,
    ) -> rtdb_value::error::Result<rtdb_columnar::ChargedColumn> {
        let [Operand::Column { array, .. }] = args else {
            panic!("expected an Arrow operand")
        };
        assert_eq!(rows, 2);
        rtdb_columnar::ChargedColumn::built(array.slice(0, rows), ctx.budget)
    }

    let effects = DeterministicEffects::new(Seed(18), FaultPlan::empty())
        .unwrap()
        .effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = test_ctx(&effects, &budget, &scope, &[]);
    let ty = LogicalType::Scalar(ScalarType::I64);
    let id = ScalarId::Extension(ExtensionFnId(44));
    let catalog = FunctionCatalogBuilder::with_builtins()
        .add_scalar(FunctionDef {
            id,
            names: Nameable::SyntaxOnly,
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Exact(ScalarType::I64)]),
                result: ResultRule::SameAsArg(0),
                kernel: Kernel::Column {
                    batch: selected_rows,
                    row: None,
                },
                volatility: Volatility::Immutable,
            }]),
        })
        .build()
        .unwrap();
    let Selected::Compute {
        dispatch,
        result_type,
    } = catalog
        .select_scalar(id, std::slice::from_ref(&ty))
        .unwrap()
    else {
        panic!("expected compute");
    };
    let x = Expr::column(ColumnId(0), ty.clone());
    let zero = Expr::Literal(Value::I64(0));
    let one = Expr::Literal(Value::I64(1));
    let division = Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(12)), x.clone());
    let guard = Expr::binary(
        BinaryOp::And,
        Expr::binary(BinaryOp::Gt, x.clone(), zero.clone()),
        Expr::binary(
            BinaryOp::Or,
            Expr::binary(BinaryOp::Gt, division, zero.clone()),
            Expr::binary(
                BinaryOp::Gt,
                Expr::binary(BinaryOp::Divide, one.clone(), zero.clone()),
                zero.clone(),
            ),
        ),
    );
    let take = Expr::Cast {
        expr: Box::new(Expr::binary(BinaryOp::Add, x.clone(), one)),
        plan: Box::new(CastPlan::plan(&ty, &CastTarget::Logical(ty.clone())).unwrap()),
    };
    let expr = Expr::Case {
        branches: vec![(
            guard,
            Expr::Call {
                dispatch,
                args: vec![take],
                return_type: result_type,
            },
        )],
        otherwise: Box::new(zero),
    };
    let schema = Schema::new(vec![int_field(0, "x")]).unwrap();
    let program = Program::bind(&expr, &schema, &catalog).unwrap();
    let params = BoundParameters::empty();
    let batch = batch_with_i64(
        vec![Value::I64(2), Value::I64(0), Value::I64(3), Value::I64(-1)],
        &budget,
    );
    let result = ProgramRun::new(&program, &catalog, &params)
        .eval_batch(&batch, &ctx)
        .unwrap();
    let result = result
        .array()
        .as_any()
        .downcast_ref::<arrow_array::Int64Array>()
        .unwrap();
    assert_eq!(result.values().as_ref(), [3, 0, 4, 0]);
}

#[test]
fn bound_operator_keeps_nullable_union_legs_and_deferred_parameter_types() {
    use rtdb_plan::UnaryOp;
    let effects = DeterministicEffects::new(Seed(19), FaultPlan::empty())
        .unwrap()
        .effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = test_ctx(&effects, &budget, &scope, &[]);
    let int = LogicalType::Scalar(ScalarType::I64);
    let ty = LogicalType::from_legs([
        int.clone(),
        LogicalType::Scalar(ScalarType::F64),
        LogicalType::Null,
    ]);
    let schema = Schema::new(vec![Field {
        data_type: ty.clone(),
        ..int_field(0, "x")
    }])
    .unwrap();
    let batch = typed_batch(
        &[(
            &ty,
            &[Value::I64(4), Value::Null, Value::F64(2.5), Value::I64(-8)],
        )],
        &budget,
    );
    let expr = Expr::Unary {
        op: UnaryOp::Negate,
        expr: Box::new(Expr::binary(
            BinaryOp::Divide,
            Expr::column(ColumnId(0), ty),
            Expr::Parameter {
                index: 0,
                data_type: LogicalType::Nothing,
            },
        )),
    };
    let program = Program::bind_builtin(&expr, &schema).unwrap();
    let values = &[Value::I64(2)][..];
    let mut run = ProgramRun::with_builtins(&program, &values);
    assert_eq!(
        run.eval_values(&batch, &ctx).unwrap(),
        [
            Value::I64(-2),
            Value::Null,
            Value::F64(-1.25),
            Value::I64(4)
        ]
    );
    let result = run.eval_batch(&batch, &ctx).unwrap();
    let field = arrow_schema::Field::new("value", result.array().data_type().clone(), true);
    let values = (0..batch.len)
        .map(|row| {
            rtdb_columnar::read_execution_value(&field, result.array().as_ref(), row).unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        values,
        [
            Value::I64(-2),
            Value::Null,
            Value::F64(-1.25),
            Value::I64(4)
        ]
    );
}

#[test]
fn real_arithmetic_matches_the_promoted_type_in_rows_and_columns() {
    let effects = DeterministicEffects::new(Seed(21), FaultPlan::empty()).unwrap().effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = test_ctx(&effects, &budget, &scope, &[]);
    let ty = LogicalType::Scalar(ScalarType::F32).maybe();
    let schema = Schema::new(vec![Field { data_type: ty.clone(), ..int_field(0, "x") }]).unwrap();
    let rows = [Value::F32(7.5), Value::Null];
    let batch = typed_batch(&[(&ty, &rows)], &budget);
    let params = BoundParameters::empty();
    for (op, rhs, expected) in [
        (BinaryOp::Add, Value::I32(2), Value::F32(9.5)),
        (BinaryOp::Subtract, Value::F32(2.0), Value::F32(5.5)),
        (BinaryOp::Multiply, Value::I32(2), Value::F32(15.0)),
        (BinaryOp::Divide, Value::I32(2), Value::F32(3.75)),
        (BinaryOp::Modulo, Value::F32(2.0), Value::F32(1.5)),
        (BinaryOp::Divide, Value::I64(2), Value::F64(3.75)),
        (BinaryOp::Add, Value::F64(2.0), Value::F64(9.5)),
    ] {
        let expr = Expr::binary(op, Expr::column(ColumnId(0), ty.clone()), Expr::Literal(rhs));
        assert_eq!(expr.data_type(), expected.logical_type().maybe(), "{op:?}");
        let program = Program::bind_builtin(&expr, &schema).unwrap();
        let mut run = ProgramRun::with_builtins(&program, &params);
        let (column, _charge) = run.eval_column(&batch, &ctx).unwrap();
        for (index, expected) in [expected, Value::Null].into_iter().enumerate() {
            let row = ExpressionRow::Values(std::slice::from_ref(&rows[index]));
            assert_eq!(run.eval_row(row, &ctx).unwrap(), expected, "{op:?}");
            assert_eq!(column.value(index).unwrap(), expected, "{op:?}");
        }
    }
}

/// The inner quotient of a union fills a column of REAL where each row of the batch is one. The plan of the outer one is
/// still a union, so the table decides its column. (Unrun.)
#[test]
fn a_quotient_of_reals_under_a_union_is_a_real_in_rows_and_columns() {
    let effects = DeterministicEffects::new(Seed(23), FaultPlan::empty()).unwrap().effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = test_ctx(&effects, &budget, &scope, &[]);
    let ty = LogicalType::Scalar(ScalarType::F32).join(&LogicalType::Scalar(ScalarType::F64));
    let schema = Schema::new(vec![Field { data_type: ty.clone(), ..int_field(0, "x") }]).unwrap();
    let rows = [Value::F32(1.0), Value::F32(7.5)];
    let batch = typed_batch(&[(&ty, &rows)], &budget);
    let params = BoundParameters::empty();
    for op in [BinaryOp::Divide, BinaryOp::Modulo] {
        let inner = Expr::binary(op, Expr::column(ColumnId(0), ty.clone()), Expr::Literal(Value::F32(3.0)));
        let expr = Expr::binary(op, inner, Expr::Literal(Value::F32(0.7)));
        let program = Program::bind_builtin(&expr, &schema).unwrap();
        let mut run = ProgramRun::with_builtins(&program, &params);
        let (column, _charge) = run.eval_column(&batch, &ctx).unwrap();
        for index in 0..rows.len() {
            let row = run.eval_row(ExpressionRow::Values(std::slice::from_ref(&rows[index])), &ctx).unwrap();
            assert!(matches!(row, Value::F32(_)), "{op:?} {row:?}");
            assert_eq!(column.value(index).unwrap(), row, "{op:?}");
        }
    }
}

#[test]
fn integer_arithmetic_preserves_row_widening_in_mixed_columns() {
    let effects = DeterministicEffects::new(Seed(22), FaultPlan::empty()).unwrap().effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = test_ctx(&effects, &budget, &scope, &[]);
    let ty = LogicalType::Scalar(ScalarType::I32).maybe();
    let schema = Schema::new(vec![Field { data_type: ty.clone(), ..int_field(0, "x") }]).unwrap();
    let rows = [Value::I32(1), Value::I32(i32::MAX), Value::Null];
    let batch = typed_batch(&[(&ty, &rows)], &budget);
    let params = BoundParameters::empty();
    for (op, rhs, narrow, wide) in [
        (BinaryOp::Add, 1, 2, 1_i64 << 31),
        (BinaryOp::Subtract, -1, 2, 1_i64 << 31),
        (BinaryOp::Multiply, 2, 2, 2 * i64::from(i32::MAX)),
    ] {
        let expr = Expr::binary(op, Expr::column(ColumnId(0), ty.clone()), Expr::Literal(Value::I32(rhs)));
        let program = Program::bind_builtin(&expr, &schema).unwrap();
        let mut run = ProgramRun::with_builtins(&program, &params);
        let (column, _charge) = run.eval_column(&batch, &ctx).unwrap();
        for (index, expected) in [Value::I32(narrow), Value::I64(wide), Value::Null].into_iter().enumerate() {
            let row = ExpressionRow::Values(std::slice::from_ref(&rows[index]));
            assert_eq!(run.eval_row(row, &ctx).unwrap(), expected, "{op:?}");
            assert_eq!(column.value(index).unwrap(), expected, "{op:?}");
        }
    }
}

#[test]
fn arrow_integer_division_preserves_row_widening_and_skips_null_pairs() {
    let effects = DeterministicEffects::new(Seed(20), FaultPlan::empty())
        .unwrap()
        .effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = test_ctx(&effects, &budget, &scope, &[]);
    let ty = LogicalType::Scalar(ScalarType::I32).maybe();
    let schema = Schema::new(vec![
        Field {
            data_type: ty.clone(),
            ..int_field(0, "x")
        },
        Field {
            data_type: ty.clone(),
            ..int_field(1, "y")
        },
    ])
    .unwrap();
    let expr = Expr::binary(
        BinaryOp::Divide,
        Expr::column(ColumnId(0), ty.clone()),
        Expr::column(ColumnId(1), ty.clone()),
    );
    let program = Program::bind_builtin(&expr, &schema).unwrap();
    let params = BoundParameters::empty();
    let mut run = ProgramRun::with_builtins(&program, &params);
    let batch = typed_batch(
        &[
            (&ty, &[Value::I32(1), Value::I32(i32::MIN), Value::Null]),
            (&ty, &[Value::I32(-1), Value::I32(-1), Value::I32(0)]),
        ],
        &budget,
    );
    let (column, _charge) = run.eval_column(&batch, &ctx).unwrap();
    let values = (0..batch.len)
        .map(|row| column.value(row).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(values, [Value::I32(-1), Value::I64(1 << 31), Value::Null]);

    let failing = typed_batch(
        &[
            (&ty, &[Value::Null, Value::I32(1)]),
            (&ty, &[Value::I32(0), Value::I32(0)]),
        ],
        &budget,
    );
    let error = run.eval_batch(&failing, &ctx).unwrap_err();
    assert_eq!(error.code, rtdb_lang::errors::DIVISION_BY_ZERO);
    assert_eq!(error, run.eval_values(&failing, &ctx).unwrap_err());
}

#[test]
fn arrow_kernels_keep_null_only_result_types_without_hiding_nonfinite_round_results() {
    use arrow_schema::DataType;
    use rtdb_lang::ScalarId;
    let effects = DeterministicEffects::new(Seed(21), FaultPlan::empty())
        .unwrap()
        .effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = test_ctx(&effects, &budget, &scope, &[]);
    let ty = LogicalType::Scalar(ScalarType::F64);
    let schema = Schema::new(vec![Field {
        data_type: ty.clone(),
        ..int_field(0, "x")
    }])
    .unwrap();
    let expr = builtin_call(
        ScalarId::Round,
        vec![
            Expr::column(ColumnId(0), ty.clone()),
            Expr::Literal(Value::Null),
        ],
    );
    let program = Program::bind_builtin(&expr, &schema).unwrap();
    assert_eq!(*program.result_type(), LogicalType::Null);
    let params = BoundParameters::empty();
    let mut run = ProgramRun::with_builtins(&program, &params);
    let finite = typed_batch(&[(&ty, &[Value::F64(1.0), Value::F64(3.0)])], &budget);
    let result = run.eval_batch(&finite, &ctx).unwrap();
    assert_eq!(*result.array().data_type(), DataType::Null);
    let infinite = typed_batch(
        &[(&ty, &[Value::F64(f64::INFINITY), Value::F64(3.0)])],
        &budget,
    );
    let (result, _charge) = run.eval_column(&infinite, &ctx).unwrap();
    assert_eq!(result.value(0).unwrap(), Value::F64(f64::INFINITY));
    assert_eq!(result.value(1).unwrap(), Value::Null);
}

/// (Unrun.)
#[test]
fn a_field_of_a_patch_is_the_field_of_the_patched_record() {
    let effects = DeterministicEffects::new(Seed(7), FaultPlan::empty()).unwrap().effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = test_ctx(&effects, &budget, &scope, &[]);
    let schema = Schema::new(vec![int_field(0, "x")]).unwrap();
    let batch = batch_with_i64(vec![Value::I64(1), Value::Null], &budget);
    let x = || Expr::column(ColumnId(0), LogicalType::Scalar(ScalarType::I64).maybe());
    let record = |fields: Vec<(&str, Expr)>| Expr::Struct(fields.into_iter().map(|(name, value)| (name.into(), value)).collect());
    let old = || record(vec![("a", Expr::Literal(Value::I64(7))), ("b", Expr::Literal(Value::I64(8)))]);
    let run = |expr: Expr| {
        let program = Program::bind_builtin(&expr, &schema).unwrap();
        ProgramRun::with_builtins(&program, &BoundParameters::empty()).eval_values(&batch, &ctx).unwrap()
    };
    let patched = |updates: Expr| Expr::call(rtdb_lang::ScalarId::Patch, vec![old(), updates]).unwrap();
    for updates in [record(vec![("a", x())]), record(vec![("c", x())])] {
        let whole = run(patched(updates.clone()));
        for name in ["a", "b", "c"] {
            let field = Expr::Field { expr: Box::new(patched(updates.clone())), name: name.into(), data_type: LogicalType::Scalar(ScalarType::I64).maybe() };
            let expected: Vec<_> = whole.iter().map(|record| {
                let Value::Struct(fields) = record else { panic!("a record") };
                fields.get(name).cloned().unwrap_or(Value::Null)
            }).collect();
            assert_eq!(run(field), expected, "{name}");
        }
    }
    let field = Expr::Field { expr: Box::new(patched(record(vec![("a", x())]))), name: "a".into(), data_type: LogicalType::Scalar(ScalarType::I64).maybe() };
    assert_eq!(run(field), [Value::I64(1), Value::Null]);
}

#[test]
fn deferred_concatenation_dispatches_on_runtime_binary_types() {
    let effects = DeterministicEffects::new(Seed(22), FaultPlan::empty())
        .unwrap()
        .effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = test_ctx(&effects, &budget, &scope, &[]);
    let parameter = |index| Expr::Parameter {
        index,
        data_type: LogicalType::Nothing,
    };
    let schema = Schema::new(vec![int_field(0, "x")]).unwrap();
    let condition = Expr::binary(
        BinaryOp::Gt,
        Expr::column(ColumnId(0), LogicalType::Scalar(ScalarType::I64)),
        Expr::Literal(Value::I64(0)),
    );
    let left = Expr::Case {
        branches: vec![(condition, parameter(0))],
        otherwise: Box::new(parameter(1)),
    };
    let expr = Expr::binary(BinaryOp::Concat, left, parameter(2));
    let program = Program::bind_builtin(&expr, &schema).unwrap();
    let params = &[
        Value::Binary(vec![1]),
        Value::Binary(vec![2]),
        Value::Binary(vec![3]),
    ][..];
    let mut run = ProgramRun::with_builtins(&program, &params);
    let batch = batch_with_i64(vec![Value::I64(1), Value::I64(0)], &budget);
    let (column, _charge) = run.eval_column(&batch, &ctx).unwrap();
    assert_eq!(column.value(0).unwrap(), Value::Binary(vec![1, 3]));
    assert_eq!(column.value(1).unwrap(), Value::Binary(vec![2, 3]));
}

/// BETWEEN and IN give, row by row and as a page, what their written-out forms give, also where a comparison fails.
#[test]
fn a_short_form_answers_as_its_long_form() {
    use rtdb_plan::UnaryOp;

    let effects_owner = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
    let effects = effects_owner.effects();
    let budget = MemoryBudget::new(1 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let path = vec!["public".to_owned()];
    let ctx = test_ctx(&effects, &budget, &scope, &path);
    let ty = LogicalType::Scalar(ScalarType::I64).maybe();
    let schema = Schema::new(vec![Field { data_type: ty.clone(), ..int_field(0, "x") }]).unwrap();
    let params = BoundParameters::empty();
    let rows = vec![Value::I64(7), Value::I64(3), Value::Null, Value::I64(0)];
    let x = Expr::column(ColumnId(0), ty);
    let int = |value| Expr::Literal(Value::I64(value));
    let binary = Expr::binary;
    let fails = binary(BinaryOp::Divide, int(1), int(0));
    // It fails for the last row only.
    let sometimes = binary(BinaryOp::Divide, int(21), x.clone());
    let bounds = [int(1), int(5), Expr::Literal(Value::Null), fails, sometimes];
    let mut cases = Vec::new();
    for low in &bounds {
        for high in &bounds {
            let range = |low: &Expr, high: &Expr| binary(BinaryOp::And,
                binary(BinaryOp::GtEq, x.clone(), low.clone()), binary(BinaryOp::LtEq, x.clone(), high.clone()));
            for symmetric in [false, true] {
                let long = if symmetric { binary(BinaryOp::Or, range(low, high), range(high, low)) } else { range(low, high) };
                let short = Expr::Between {
                    operand: Box::new(x.clone()), low: Box::new(low.clone()), high: Box::new(high.clone()),
                    symmetric, order: rtdb_storage_encoding::order::PredicateOrder::Shared,
                };
                cases.push((Expr::unary(UnaryOp::Not, short.clone()), Expr::unary(UnaryOp::Not, long.clone())));
                cases.push((short, long));
            }
            let listed = binary(BinaryOp::Or, binary(BinaryOp::Eq, x.clone(), low.clone()), binary(BinaryOp::Eq, x.clone(), high.clone()));
            for negated in [false, true] {
                let short = Expr::In { expr: Box::new(x.clone()), values: vec![low.clone(), high.clone()], negated };
                cases.push((short, if negated { Expr::unary(UnaryOp::Not, listed.clone()) } else { listed.clone() }));
            }
        }
    }
    let row = |expr: &Expr, value: &Value| {
        let program = Program::bind_builtin(expr, &schema).unwrap();
        ProgramRun::with_builtins(&program, &params).eval_row(ExpressionRow::Values(std::slice::from_ref(value)), &ctx)
            .map_err(|error| error.code.name)
    };
    let page = |expr: &Expr, values: Vec<Value>| {
        let program = Program::bind_builtin(expr, &schema).unwrap();
        ProgramRun::with_builtins(&program, &params).eval_values(&batch_with_i64(values, &budget), &ctx)
            .map_err(|error| error.code.name)
    };
    for (short, long) in &cases {
        for value in &rows {
            let expected = row(long, value);
            assert_eq!(row(short, value), expected, "{short:?} for {value:?}");
            assert_eq!(page(short, vec![value.clone()]), expected.map(|truth| vec![truth]), "{short:?} for a page of {value:?}");
        }
        assert_eq!(page(short, rows.clone()), page(long, rows.clone()), "{short:?} for the page");
        assert_eq!(page(short, rows[..2].to_vec()), page(long, rows[..2].to_vec()), "{short:?} for two rows");
    }
    let above = Expr::Between {
        operand: Box::new(x), low: Box::new(bounds[3].clone()), high: Box::new(int(5)),
        symmetric: false, order: rtdb_storage_encoding::order::PredicateOrder::Shared,
    };
    assert_eq!(row(&above, &Value::I64(7)), Ok(Value::Bool(false)));
    assert_eq!(row(&above, &Value::I64(3)), Err("rtdb.lang/division-by-zero"));
    assert_eq!(row(&above, &Value::Null), Err("rtdb.lang/division-by-zero"));
}

#[test]
fn spatial_constructors_and_nullable_ordinates_agree_in_rows_and_arrow() {
    use rtdb_lang::ScalarId as S;

    let effects = DeterministicEffects::new(Seed(14), FaultPlan::empty()).unwrap().effects();
    let budget = MemoryBudget::new(32 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = test_ctx(&effects, &budget, &scope, &[]);
    let ty = LogicalType::Scalar(ScalarType::Utf8).maybe();
    let schema = Schema::new(vec![Field { data_type: ty.clone(), ..int_field(0, "wkt") }]).unwrap();
    let rows = [
        Value::Utf8("POINT(-0.1 40)".into()),
        Value::Utf8("POINT EMPTY".into()),
        Value::Utf8("LINESTRING(1 2,3 4)".into()),
        Value::Null,
    ];
    let batch = typed_batch(&[(&ty, &rows)], &budget);
    let unary = |id, arg| builtin_call(id, vec![arg]);
    let g = unary(S::StGeomFromText, Expr::column(ColumnId(0), ty));
    let g = unary(S::StGeomFromGeoJson, unary(S::StAsGeoJson, g));
    let point = builtin_call(S::StMakePoint, vec![unary(S::StX, g.clone()), unary(S::StY, g.clone())]);
    let expr = unary(S::StAsText, point);
    let program = Program::bind_builtin(&expr, &schema).unwrap();
    let params = BoundParameters::empty();
    let mut run = ProgramRun::with_builtins(&program, &params);
    let expected = [rows[0].clone(), Value::Null, Value::Null, Value::Null];
    assert_eq!(run.eval_values(&batch, &ctx).unwrap(), expected);
    for (row, value) in rows.iter().zip(expected) {
        assert_eq!(run.eval_row(ExpressionRow::Values(std::slice::from_ref(row)), &ctx).unwrap(), value);
    }
    for expr in [expr, unary(S::StGeometryType, g.clone()), unary(S::StIsEmpty, g)] {
        assert_arrow_row_parity(&expr, &schema, &batch, &ctx);
    }
}

#[test]
fn constructive_geometries_agree_in_arrow_and_rows() {
    use rtdb_lang::ScalarId as S;

    let effects = DeterministicEffects::new(Seed(15), FaultPlan::empty()).unwrap().effects();
    let budget = MemoryBudget::new(32 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = test_ctx(&effects, &budget, &scope, &[]);
    let ty = LogicalType::Scalar(ScalarType::Utf8).maybe();
    let schema = Schema::new(vec![Field { data_type: ty.clone(), ..int_field(0, "wkt") }]).unwrap();
    let rows = [Value::Utf8("POINT(179 0)".into()), Value::Utf8("POINT EMPTY".into()), Value::Null];
    let batch = typed_batch(&[(&ty, &rows)], &budget);
    let g = builtin_call(S::StGeomFromText, vec![Expr::column(ColumnId(0), ty)]);
    let other = builtin_call(S::StMakePoint, vec![Expr::Literal(Value::I64(-179)), Expr::Literal(Value::I64(0))]);
    for id in [S::StBuffer, S::StIntersection, S::StUnion, S::StDifference, S::StSymDifference] {
        let rhs = if id == S::StBuffer { Expr::Literal(Value::I64(100)) } else { other.clone() };
        let expr = builtin_call(id, vec![g.clone(), rhs]);
        assert_arrow_row_parity(&expr, &schema, &batch, &ctx);
        let program = Program::bind_builtin(&expr, &schema).unwrap();
        let params = BoundParameters::empty();
        let mut run = ProgramRun::with_builtins(&program, &params);
        let expected = run.eval_values(&batch, &ctx).unwrap();
        assert_eq!(expected.last(), Some(&Value::Null));
        for (row, value) in rows.iter().zip(expected) {
            assert_eq!(run.eval_row(ExpressionRow::Values(std::slice::from_ref(row)), &ctx).unwrap(), value);
        }
    }
}

#[test]
fn geometry_bounds_and_part_accessors_agree_in_arrow_and_rows() {
    use rtdb_lang::ScalarId as S;

    let effects = DeterministicEffects::new(Seed(16), FaultPlan::empty()).unwrap().effects();
    let budget = MemoryBudget::new(32 << 20);
    let scope = AllocationScope::new(&budget).unwrap();
    let ctx = test_ctx(&effects, &budget, &scope, &[]);
    let ty = LogicalType::Scalar(ScalarType::Utf8).maybe();
    let schema = Schema::new(vec![Field { data_type: ty.clone(), ..int_field(0, "wkt") }]).unwrap();
    let rows = [
        Value::Utf8("MULTIPOINT((170 10),(-170 20))".into()),
        Value::Utf8("POINT EMPTY".into()),
        Value::Utf8("GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 0,1 1))".into()),
        Value::Null,
    ];
    let batch = typed_batch(&[(&ty, &rows)], &budget);
    let g = builtin_call(S::StGeomFromText, vec![Expr::column(ColumnId(0), ty)]);
    let part2 = builtin_call(S::StGeometryN, vec![g.clone(), Expr::Literal(Value::I64(2))]);
    for expr in [
        builtin_call(S::StXMin, vec![g.clone()]),
        builtin_call(S::StYMin, vec![g.clone()]),
        builtin_call(S::StXMax, vec![g.clone()]),
        builtin_call(S::StYMax, vec![g.clone()]),
        builtin_call(S::StNumGeometries, vec![g.clone()]),
        builtin_call(S::StNPoints, vec![g.clone()]),
        builtin_call(S::StAsText, vec![part2]),
        builtin_call(S::StGeometryN, vec![g, Expr::Literal(Value::I64(0))]),
    ] {
        assert_arrow_row_parity(&expr, &schema, &batch, &ctx);
    }
    let boundary_rows = [
        Value::Utf8("POLYGON((0 0,2 0,2 2,0 2,0 0))".into()),
        Value::Utf8("LINESTRING(0 0,1 0,1 1)".into()),
        Value::Utf8("POINT(1 2)".into()),
        Value::Utf8("POLYGON EMPTY".into()),
        Value::Null,
    ];
    let boundary_ty = LogicalType::Scalar(ScalarType::Utf8).maybe();
    let boundary_batch = typed_batch(&[(&boundary_ty, &boundary_rows)], &budget);
    let bg = builtin_call(S::StGeomFromText, vec![Expr::column(ColumnId(0), boundary_ty)]);
    let p0 = builtin_call(S::StMakePoint, vec![Expr::Literal(Value::F64(0.0)), Expr::Literal(Value::F64(0.0))]);
    let eq_line = builtin_call(S::StGeomFromText, vec![Expr::Literal(Value::Utf8("LINESTRING(0 0,10 0)".into()))]);
    for expr in [
        builtin_call(S::StBoundary, vec![bg.clone()]),
        builtin_call(S::StPointOnSurface, vec![bg.clone()]),
        builtin_call(S::StConvexHull, vec![bg.clone()]),
        builtin_call(S::StRelate, vec![bg.clone(), p0.clone()]),
        builtin_call(S::StRelate, vec![bg, p0.clone(), Expr::Literal(Value::Utf8("T*****FF*".into()))]),
        builtin_call(S::StLineInterpolatePoint, vec![eq_line.clone(), Expr::Literal(Value::F64(0.5))]),
        builtin_call(S::StLineLocatePoint, vec![eq_line, p0.clone()]),
    ] {
        assert_arrow_row_parity(&expr, &schema, &boundary_batch, &ctx);
    }
    let pt_rows = [
        Value::Utf8("POINT(1 0)".into()),
        Value::Utf8("POINT(0 1)".into()),
        Value::Utf8("POINT EMPTY".into()),
        Value::Null,
    ];
    let pt_ty = LogicalType::Scalar(ScalarType::Utf8).maybe();
    let pt_batch = typed_batch(&[(&pt_ty, &pt_rows)], &budget);
    let pg = builtin_call(S::StGeomFromText, vec![Expr::column(ColumnId(0), pt_ty)]);
    for expr in [
        builtin_call(S::StAzimuth, vec![p0.clone(), pg.clone()]),
        builtin_call(S::StProject, vec![pg.clone(), Expr::Literal(Value::I64(1000)), Expr::Literal(Value::F64(90.0))]),
        builtin_call(S::StMakeLine, vec![p0, pg]),
    ] {
        assert_arrow_row_parity(&expr, &schema, &pt_batch, &ctx);
    }
}
