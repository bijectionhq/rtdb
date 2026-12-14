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
        plan: rtdb_lang::CastPlan::plan(&ty, &rtdb_lang::CastTarget::Logical(ty.clone())).unwrap(),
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
    impl rtdb_effects::Entropy for FailOnce {
        fn fill_bytes(&self, out: &mut [u8]) -> rtdb_value::error::Result<()> {
            if self.0.fetch_add(1, Ordering::Relaxed) == 0 {
                return Err(rtdb_value::error::Anomaly::from_code(
                    rtdb_lang::errors::DIVISION_BY_ZERO,
                    "test failure",
                ));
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
        ctx.entropy.fill_bytes(&mut [0])?;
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
                kernel: Kernel::Column(compute),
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
        entropy: &entropy,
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
        rtdb_lang::errors::DIVISION_BY_ZERO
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
                kernel: Kernel::Column(identity),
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
    impl rtdb_effects::Entropy for Draws {
        fn fill_bytes(&self, out: &mut [u8]) -> rtdb_value::error::Result<()> {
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
        entropy: &draws,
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
    let division = Expr::binary(
        BinaryOp::Divide,
        Expr::Literal(Value::I64(1)),
        Expr::Literal(Value::I64(0)),
    );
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
                high: Box::new(division),
                symmetric: false,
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
