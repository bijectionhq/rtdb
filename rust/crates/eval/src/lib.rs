//! Sole synchronous expression evaluator for RTDB (`Program` + `ProgramRun`, Pass I §3.3).
//!
//! `rtdb-eval` sits above `rtdb-plan` and `rtdb-lang` and owns:
//! - [`Program::bind`]: binds a typed `Expr` and input `Schema` into `Lowered | RowOnly` nodes
//!   with lazy run-constant slot assignment (M12b) and per-program regex compilation.
//! - [`ProgramRun`]: single-owner transient runner over `ColumnBatch` returning `ChargedColumn`,
//!   with lazy run-constant memoisation (`Slot::{Pending, Ready}`, errors uncached) and
//!   short-circuiting active-row-mask selection.
//! - [`fold_unconditional_immutable`]: bind-time constant folding strictly for unconditional
//!   `Immutable` calls/casts on literals (failed fold is a bind error, zero catch-and-discard).

pub mod fold;
pub mod parameters;
pub mod program;
pub mod regex_cache;
pub mod run;
pub mod selection;

pub use fold::fold_unconditional_immutable;
pub use parameters::{ParameterValues, Parameters};
pub use program::{
    LikePattern, LoweredNode, Program, ProgramNode, RowOnlyNode, RunConstSlot, is_compute_expr,
};
pub use regex_cache::{REGEX_SIZE_LIMIT, compile_like_pattern, compile_regex};
pub use run::{ExpressionRow, ProgramRun, RowInput};
pub use selection::{RowMask, SelectionNode};

/// Evaluates one expression against a single row using the shared built-in catalog.
pub fn evaluate(
    expr: &rtdb_plan::Expr,
    schema: &rtdb_plan::Schema,
    row: &[rtdb_value::value::Value],
    parameters: &dyn ParameterValues,
    ctx: &rtdb_lang::EvalContext<'_>,
) -> rtdb_value::error::Result<rtdb_value::value::Value> {
    let program = Program::bind_builtin(expr, schema)?;
    let mut run = ProgramRun::with_builtins(&program, parameters);
    run.eval_row(ExpressionRow::Values(row), ctx)
}

/// Evaluates a plan [`rtdb_plan::CastTarget`] against a single value in `timezone`.
pub fn cast_target(
    value: &rtdb_value::value::Value,
    target: &rtdb_plan::CastTarget,
    timezone: &str,
) -> rtdb_value::error::Result<rtdb_value::value::Value> {
    if matches!(
        value,
        rtdb_value::value::Value::Null | rtdb_value::value::Value::Undefined
    ) {
        return Ok(rtdb_value::value::Value::Null);
    }
    let plan = program::lower_plan_cast(&value.logical_type(), target)?;
    let zone = rtdb_value::zone::ZoneId::parse(timezone)?;
    let budget = rtdb_budget::memory::MemoryBudget::new(64 << 20);
    let scope = rtdb_budget::allocation::AllocationScope::new(&budget)?;
    let path: [String; 0] = [];
    let ctx = rtdb_lang::EvalContext {
        timezone: zone,
        statement_instant: rtdb_lang::StatementInstant::pinned(
            rtdb_value::instant_text::Instant::default(),
        ),
        entropy: &rtdb_lang::UnsupportedEntropy,
        budget: &budget,
        allocation: &scope,
        cancellation: &rtdb_lang::NeverCancelled,
        names: &rtdb_lang::EmptyCatalogNames,
        principal: "",
        database: "",
        search_path: &path,
        server_version: "",
    };
    plan.apply_value(value, &ctx)
}

/// Reports whether evaluation needs relation names from its captured catalog (`regclass`).
pub fn requires_pg_catalog(expression: &rtdb_plan::Expr) -> bool {
    use rtdb_plan::{CastTarget, Expr};
    use rtdb_value::logical::{LogicalType, ScalarType};

    fn contains(ty: &LogicalType) -> bool {
        match ty {
            LogicalType::Scalar(ScalarType::RegClass) => true,
            LogicalType::Maybe(inner)
            | LogicalType::RunEndEncoded { value: inner, .. }
            | LogicalType::List { element: inner, .. } => contains(inner),
            LogicalType::Union(legs) => legs.iter().any(contains),
            _ => false,
        }
    }
    fn requires_target(target: &CastTarget) -> bool {
        match target {
            CastTarget::Fixed(ty) => contains(ty),
            CastTarget::List(inner) | CastTarget::Checked { target: inner, .. } => {
                requires_target(inner)
            }
            _ => false,
        }
    }
    let mut required = false;
    expression.visit(&mut |expr| match expr {
        Expr::Cast { expr, target } => {
            required |= requires_target(target) || contains(&expr.data_type());
        }
        Expr::Call { name, args, .. } if name.is(rtdb_plan::BuiltinFunction::Str) => {
            required |= args.iter().any(|arg| contains(&arg.data_type()));
        }
        _ => (),
    });
    required
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_budget::{allocation::AllocationScope, memory::MemoryBudget};
    use rtdb_effects::{
        Effects,
        deterministic::{DeterministicEffects, FaultPlan, Seed},
    };
    use rtdb_lang::{
        EmptyCatalogNames, EvalContext, FunctionCatalog, NeverCancelled, StatementInstant,
    };
    use rtdb_plan::{
        BinaryOp, ColumnId, Expr, Field, Schema,
        parameters::{BoundParameters, ParameterSlot},
    };
    use rtdb_columnar::{Column, ColumnBatch};
    use rtdb_value::{
        instant_text::Instant,
        logical::{LogicalType, ScalarType},
        value::Value,
        zone::ZoneId,
    };

    use super::*;

    fn test_ctx<'a>(
        effects: &'a Effects,
        budget: &'a Arc<MemoryBudget>,
        allocation: &'a AllocationScope,
        search_path: &'a [String],
    ) -> EvalContext<'a> {
        EvalContext {
            timezone: ZoneId::utc(),
            statement_instant: StatementInstant::pinned(Instant::new(1_700_000_000, 0).unwrap()),
            entropy: effects.entropy().as_ref(),
            budget,
            allocation,
            cancellation: &NeverCancelled,
            names: &EmptyCatalogNames,
            principal: "test",
            database: "rtdb",
            search_path,
            server_version: "rtdb-test",
        }
    }

    fn int_field(id: u32, name: &str) -> Field {
        Field {
            id: ColumnId(id),
            name: name.to_owned(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64),
        }
    }

    fn batch_with_i64(values: Vec<Value>, budget: &Arc<MemoryBudget>) -> ColumnBatch {
        let len = values.len();
        let mut batch = ColumnBatch::with_column_capacity(len, 1, budget).unwrap();
        let res = budget.reserve(len * 32 + 256).unwrap();
        batch.append_column(Column::Values(values), res, budget).unwrap();
        batch
    }

    #[test]
    fn untaken_conditional_branch_with_div_zero_never_raises_and_is_not_folded() {
        let catalog = FunctionCatalog::builtins();
        let det = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let path = vec!["public".to_owned()];
        let ctx = test_ctx(&effects, &budget, &scope, &path);

        let schema = Schema::new(vec![int_field(0, "x")]).unwrap();
        // CASE WHEN x > 0 THEN 10 ELSE 1 / 0 END
        let expr = Expr::Case {
            branches: vec![(
                Expr::binary(
                    BinaryOp::Gt,
                    Expr::column(ColumnId(0), LogicalType::Scalar(ScalarType::I64)),
                    Expr::Literal(Value::I64(0)),
                ),
                Expr::Literal(Value::I64(10)),
            )],
            otherwise: Box::new(Expr::binary(
                BinaryOp::Divide,
                Expr::Literal(Value::I64(1)),
                Expr::Literal(Value::I64(0)),
            )),
        };

        // Bind-time fold must NOT attempt to fold inside CASE.
        let folded = fold_unconditional_immutable(&expr, &catalog, &ctx).unwrap();
        let program = Program::bind(&folded, &schema, &catalog).unwrap();
        assert!(program.run_const_count() >= 1);

        let params = BoundParameters::empty();
        let mut run = ProgramRun::new(&program, &catalog, &params);
        let batch = batch_with_i64(vec![Value::I64(1), Value::I64(5)], &budget);
        let out = run.eval_values(&batch, &ctx).unwrap();
        assert_eq!(out, vec![Value::I64(10), Value::I64(10)]);

        // When a row DOES reach the untaken branch, it raises division-by-zero (uncached).
        let failing_batch = batch_with_i64(vec![Value::I64(0)], &budget);
        let err = run.eval_values(&failing_batch, &ctx).unwrap_err();
        assert_eq!(err.code, "xtdb.expression/division-by-zero");
    }

    #[test]
    fn unconditional_immutable_div_zero_fails_at_bind_fold() {
        let catalog = FunctionCatalog::builtins();
        let det = DeterministicEffects::new(Seed(2), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let path = vec!["public".to_owned()];
        let ctx = test_ctx(&effects, &budget, &scope, &path);

        let expr = Expr::binary(
            BinaryOp::Divide,
            Expr::Literal(Value::I64(1)),
            Expr::Literal(Value::I64(0)),
        );
        let err = fold_unconditional_immutable(&expr, &catalog, &ctx).unwrap_err();
        assert_eq!(err.code, "xtdb.expression/division-by-zero");
    }

    #[test]
    fn volatile_calls_never_get_run_const_slots() {
        let catalog = FunctionCatalog::builtins();
        let det = DeterministicEffects::new(Seed(3), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let path = vec!["public".to_owned()];
        let ctx = test_ctx(&effects, &budget, &scope, &path);

        let schema = Schema::new(vec![int_field(0, "x")]).unwrap();
        let expr = Expr::Call {
            name: "random".into(),
            args: vec![],
            return_type: LogicalType::Scalar(ScalarType::F64),
        };
        let program = Program::bind(&expr, &schema, &catalog).unwrap();
        assert_eq!(program.run_const_count(), 0);

        let params = BoundParameters::empty();
        let mut run = ProgramRun::new(&program, &catalog, &params);
        let batch = batch_with_i64(vec![Value::I64(1), Value::I64(2)], &budget);
        let vals = run.eval_values(&batch, &ctx).unwrap();
        assert_ne!(vals[0], vals[1]);
    }

    #[test]
    fn bound_parameter_constant_subtree_uses_run_const_slot() {
        let catalog = FunctionCatalog::builtins();
        let det = DeterministicEffects::new(Seed(4), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let path = vec!["public".to_owned()];
        let ctx = test_ctx(&effects, &budget, &scope, &path);

        let schema = Schema::new(vec![int_field(0, "x")]).unwrap();
        let expr = Expr::binary(
            BinaryOp::Add,
            Expr::column(ColumnId(0), LogicalType::Scalar(ScalarType::I64)),
            Expr::binary(
                BinaryOp::Multiply,
                Expr::Parameter { index: 0, data_type: LogicalType::Scalar(ScalarType::I64) },
                Expr::Literal(Value::I64(10)),
            ),
        );
        let program = Program::bind(&expr, &schema, &catalog).unwrap();
        assert_eq!(program.run_const_count(), 1);

        let params = BoundParameters::bind(
            &[ParameterSlot::Value(LogicalType::Scalar(ScalarType::I64))],
            vec![Value::I64(3)],
        )
        .unwrap();
        let mut run = ProgramRun::new(&program, &catalog, &params);
        let batch = batch_with_i64(vec![Value::I64(1), Value::I64(2)], &budget);
        let vals = run.eval_values(&batch, &ctx).unwrap();
        assert_eq!(vals, vec![Value::I64(31), Value::I64(32)]);
    }
}
