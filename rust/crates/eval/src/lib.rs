//! Sole synchronous expression evaluator for RTDB (`Program` + `ProgramRun`, Pass I §3.3).
//!
//! `rtdb-eval` sits above `rtdb-plan` and `rtdb-lang` and owns:
//! - [`Program::bind`]: binds a typed `Expr` and input `Schema` into `Lowered | RowOnly` nodes
//!   with lazy run-constant slot assignment (M12b) and per-program compilation of `LIKE` patterns.
//! - [`ProgramRun`]: single-owner transient runner over `ColumnBatch` returning `ChargedColumn`,
//!   with lazy run-constant memoisation (`Slot::{Pending, Ready}`, errors uncached) and
//!   short-circuiting active-row-mask selection.
//! - [`fold_unconditional_immutable`]: bind-time constant folding strictly for unconditional
//!   `Immutable` calls/casts on literals (failed fold is a bind error, zero catch-and-discard).
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod draws;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pieces;
pub mod fold;
pub mod parameters;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod parameters_step;
pub mod program;
pub mod run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod run_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_mask;
pub mod selection;
pub mod errors;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod walk_step;

pub use fold::fold_unconditional_immutable;
pub use parameters::{ParameterValues, Parameters};
pub use program::{
    DrawSlot, LikePattern, LoweredNode, Program, ProgramNode, RowOnlyNode, RunConstSlot, SelectionNode, is_compute_expr,
};
pub use run::{ExpressionRow, ProgramRun, RowInput};
pub use row_mask::RowMask;

/// Evaluates one expression against a single row using the shared built-in catalog.
pub fn evaluate(
    expr: &rtdb_plan::Expr,
    schema: &rtdb_plan::Schema,
    row: &[rtdb_storage_encoding::value::Value],
    parameters: &dyn ParameterValues,
    ctx: &rtdb_lang::EvalContext<'_>,
) -> rtdb_value::error::Result<rtdb_storage_encoding::value::Value> {
    let (program, row) = walk_step::bound_row(Program::bind_builtin(expr, schema), row)?;
    let mut run = ProgramRun::with_builtins(&program, parameters);
    run.eval_row(ExpressionRow::Values(row), ctx)
}

/// Runs one level of a walk over an expression with a stack to run on, so an expression may be as deep as the parser admits.
fn nested<T>(walk: impl FnOnce() -> T) -> T {
    let (red_zone, segment) = walk_step::walk_stack();
    stacker::maybe_grow(red_zone, segment, walk)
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
    use rtdb_storage_encoding::{
        instant_text::Instant,
        logical::{LogicalType, ScalarType},
        value::Value,
        zone::ZoneId,
    };

    use super::*;

    pub(super) fn test_ctx<'a>(
        effects: &'a Effects,
        budget: &'a Arc<MemoryBudget>,
        allocation: &'a AllocationScope,
        search_path: &'a [String],
    ) -> EvalContext<'a> {
        EvalContext {
            text_scores: None,
            snapshot_token: None,
            timezone: ZoneId::utc(),
            statement_instant: StatementInstant::pinned(Instant::new(1_700_000_000, 0).unwrap()),
            entropy: Some(effects.entropy().as_ref()),
            budget,
            allocation,
            cancellation: &NeverCancelled,
            names: &EmptyCatalogNames,
            principal: Some("test"),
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
        let (column, res) = rtdb_columnar::pack_evaluated_column(&values, budget).unwrap();
        batch.append_column(column, res, budget).unwrap();
        batch
    }

    #[test]
    fn subscripts_borrow_broadcast_lists_and_broadcast_indices_at_both_origins() {
        use rtdb_plan::SubscriptBase;

        let effects = DeterministicEffects::new(Seed(37), FaultPlan::empty()).unwrap().effects();
        let budget = MemoryBudget::new(1 << 22);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let params = BoundParameters::empty();
        let mut field = int_field(0, "position");
        field.data_type = field.data_type.maybe();
        let index = Expr::column(field.id, field.data_type.clone());
        let schema = Schema::new(vec![field]).unwrap();
        let rows = vec![Value::I64(-1), Value::I64(0), Value::I64(1), Value::I64(2), Value::Null, Value::I64(3)];
        let batch = batch_with_i64(rows.clone(), &budget);
        let first = Value::Utf8("payload".repeat(512));
        let last = Value::Utf8("last".into());
        let items = Expr::Literal(Value::list(vec![first.clone(), last.clone()]));
        for (base, offset) in [(SubscriptBase::Zero, 0), (SubscriptBase::One, 1)] {
            let select = Expr::subscript(items.clone(), index.clone(), base).unwrap();
            let program = Program::bind_builtin(&select, &schema).unwrap();
            let result = ProgramRun::with_builtins(&program, &params).eval_values(&batch, &ctx).unwrap();
            assert_eq!(result.len(), rows.len());
            for (position, value) in rows.iter().zip(result) {
                let expected = match position {
                    Value::I64(i) if *i == offset => &first,
                    Value::I64(i) if *i == offset + 1 => &last,
                    _ => &Value::Null,
                };
                assert_eq!(&value, expected);
            }

            let lists = Expr::List(vec![index.clone(), Expr::Literal(Value::I64(9))]);
            let select = Expr::subscript(lists, Expr::Literal(Value::I64(offset)), base).unwrap();
            let program = Program::bind_builtin(&select, &schema).unwrap();
            assert_eq!(ProgramRun::with_builtins(&program, &params).eval_values(&batch, &ctx).unwrap(), rows);
        }
    }

    #[test]
    fn list_output_keeps_the_declared_field_and_the_shared_element_layout() {
        let effects = DeterministicEffects::new(Seed(34), FaultPlan::empty()).unwrap().effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let params = BoundParameters::empty();
        let field = int_field(0, "source");
        let x = Expr::column(field.id, field.data_type.clone());
        let schema = Schema::new(vec![field]).unwrap();
        let expr = Expr::List(vec![x, Expr::Literal(Value::Null), Expr::Literal(Value::I64(9))]);
        let program = Program::bind_builtin(&expr, &schema).unwrap();
        let batch = batch_with_i64(vec![Value::I64(2), Value::I64(3)], &budget);
        let (column, _charge) = ProgramRun::with_builtins(&program, &params).eval_column(&batch, &ctx).unwrap();
        let Column::Arrow { field, logical: Some(ty), .. } = &column else { panic!() };
        assert_eq!(field.as_ref(), &rtdb_columnar::to_field("value", ty).unwrap());
        for (row, n) in [2, 3].into_iter().enumerate() {
            assert_eq!(column.value(row).unwrap(), Value::list(vec![Value::I64(n), Value::Null, Value::I64(9)]));
        }
    }

    #[test]
    fn broadcast_literals_retain_nested_types_and_nulls() {
        let effects = DeterministicEffects::new(Seed(32), FaultPlan::empty()).unwrap().effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let params = BoundParameters::empty();
        let items = Value::list(vec![Value::I64(5), Value::Null]);
        for value in [Value::Null, Value::Struct([("items".to_owned(), items)].into())] {
            let program = Program::bind_builtin(&Expr::Literal(value.clone()), &Schema::default()).unwrap();
            let mut run = ProgramRun::with_builtins(&program, &params);
            for len in [1, 17] {
                let batch = ColumnBatch::with_column_capacity(len, 0, &budget).unwrap();
                let (column, _charge) = run.eval_column(&batch, &ctx).unwrap();
                assert_eq!(column.value(0).unwrap(), value);
                assert_eq!(column.value(len - 1).unwrap(), value);
            }
        }
    }

    #[test]
    fn a_funded_selection_keeps_only_true_rows_across_word_boundaries() {
        let effects = DeterministicEffects::new(Seed(18), FaultPlan::empty()).unwrap().effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let mut field = int_field(0, "x");
        field.data_type = field.data_type.maybe();
        let x = Expr::column(field.id, field.data_type.clone());
        let schema = Schema::new(vec![field]).unwrap();
        let expr = Expr::binary(
            BinaryOp::And,
            Expr::binary(BinaryOp::GtEq, x.clone(), Expr::Literal(Value::I64(60))),
            Expr::binary(BinaryOp::Lt, x, Expr::Literal(Value::I64(128))),
        );
        let program = Program::bind_builtin(&expr, &schema).unwrap();
        let params = BoundParameters::empty();
        let mut run = ProgramRun::with_builtins(&program, &params);
        let values = (0..129).map(|row| if row % 7 == 0 { Value::Null } else { Value::I64(row) }).collect();
        let batch = batch_with_i64(values, &budget);
        let baseline = budget.used_bytes();
        let selected = run.eval_predicate_selection(&batch, &ctx).unwrap();
        let expected = (60usize..128).filter(|&row| row % 7 != 0).collect::<Vec<_>>();
        assert_eq!((0..129).filter(|&row| selected.contains(row)).collect::<Vec<_>>(), expected);
        assert_eq!(selected.count(), expected.len());
        drop(selected);
        assert_eq!(budget.used_bytes(), baseline);
    }

    #[test]
    fn row_patch_keeps_an_omitted_member_and_accepts_an_explicit_null() {
        let effects = DeterministicEffects::new(Seed(31), FaultPlan::empty()).unwrap().effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let record = Value::Struct([("a".to_owned(), Value::I64(7)), ("b".to_owned(), Value::I64(8))].into());
        let field = Field { data_type: record.logical_type(), ..int_field(0, "record") };
        let base = Expr::column(field.id, field.data_type.clone());
        let schema = Schema::new(vec![field]).unwrap();
        let params = BoundParameters::empty();
        let read = |input| {
            let expr = Expr::Field {
                expr: Box::new(input), name: "a".into(), data_type: LogicalType::Scalar(ScalarType::I64).maybe(),
            };
            evaluate(&expr, &schema, std::slice::from_ref(&record), &params, &ctx).unwrap()
        };
        assert_eq!(read(base.clone()), Value::I64(7));
        for (name, expected) in [("a", Value::Null), ("b", Value::I64(7))] {
            let updates = Expr::Struct([(name.to_owned(), Expr::Literal(Value::Null))].into_iter().collect());
            let patch = Expr::call(rtdb_lang::ScalarId::Patch, vec![base.clone(), updates]).unwrap();
            assert_eq!(read(patch), expected);
        }
    }

    #[test]
    fn row_membership_reads_the_subject_once_and_skips_a_missing_parameter_after_a_hit() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Source(AtomicUsize);
        impl RowInput for Source {
            fn value(&self, index: usize, scope: Option<&AllocationScope>) -> rtdb_value::error::Result<Option<Value>> {
                assert_eq!(index, 0);
                assert!(scope.is_some());
                self.0.fetch_add(1, Ordering::Relaxed);
                Ok(Some(Value::Utf8("hit".into())))
            }
        }

        let effects = DeterministicEffects::new(Seed(21), FaultPlan::empty()).unwrap().effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let mut field = int_field(0, "x");
        field.data_type = LogicalType::Scalar(ScalarType::Utf8);
        let x = Expr::column(field.id, field.data_type.clone());
        let missing = Expr::Parameter { index: 0, data_type: field.data_type.clone() };
        let schema = Schema::new(vec![field]).unwrap();
        let expr = Expr::In {
            expr: Box::new(x),
            values: vec![Expr::Literal(Value::Utf8("miss".into())), Expr::Literal(Value::Utf8("hit".into())), missing],
            negated: false,
        };
        let program = Program::bind_builtin(&expr, &schema).unwrap();
        let params = BoundParameters::empty();
        let mut run = ProgramRun::with_builtins(&program, &params);
        let source = Source(AtomicUsize::new(0));
        assert!(run.row_passes(ExpressionRow::Borrowed(&source), &ctx).unwrap());
        assert_eq!(source.0.load(Ordering::Relaxed), 1);
        let other = [Value::Utf8("absent".into())];
        assert_eq!(run.eval_row(ExpressionRow::Values(&other), &ctx).unwrap_err().code, rtdb_plan::errors::MISSING_PARAMETER);
    }

    #[test]
    fn row_calls_keep_eager_argument_order_and_selected_nulls() {
        use rtdb_lang::ScalarId;
        let effects = DeterministicEffects::new(Seed(23), FaultPlan::empty()).unwrap().effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let params = BoundParameters::empty();
        let mut field = int_field(0, "x");
        field.data_type = LogicalType::Scalar(ScalarType::Utf8);
        let x = Expr::column(field.id, field.data_type.clone());
        let schema = Schema::new(vec![field]).unwrap();
        let text = |s: &str| Expr::Literal(Value::Utf8(s.to_owned()));
        let lower = Expr::call(ScalarId::Lower, vec![x]).unwrap();
        let equal = Expr::call(ScalarId::Nullif, vec![lower.clone(), text("abc")]).unwrap();
        let row = [Value::Utf8("ABC".into())];
        assert_eq!(evaluate(&equal, &schema, &row, &params, &ctx).unwrap(), Value::Null);
        let greatest = Expr::call(ScalarId::Greatest, vec![text("aaa"), lower, text("aba")]).unwrap();
        assert_eq!(evaluate(&greatest, &schema, &row, &params, &ctx).unwrap(), Value::Utf8("abc".into()));

        let int = |i| Expr::Literal(Value::I64(i));
        let division = Expr::binary(BinaryOp::Divide, int(1), int(0));
        let missing = Expr::Parameter { index: 0, data_type: LogicalType::Scalar(ScalarType::I64) };
        for (first, second, code) in [
            (division.clone(), missing.clone(), rtdb_lang::errors::DIVISION_BY_ZERO),
            (missing, division, rtdb_plan::errors::MISSING_PARAMETER),
        ] {
            let call = Expr::call(ScalarId::Greatest, vec![first, second]).unwrap();
            assert_eq!(evaluate(&call, &schema, &row, &params, &ctx).unwrap_err().code, code);
        }
    }

    #[test]
    fn row_patterns_use_the_selected_text_and_leave_unreached_patterns_unread() {
        let effects = DeterministicEffects::new(Seed(22), FaultPlan::empty()).unwrap().effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let mut field = int_field(0, "x");
        field.data_type = LogicalType::Scalar(ScalarType::Utf8).maybe();
        let x = Expr::column(field.id, field.data_type.clone());
        let schema = Schema::new(vec![field]).unwrap();
        let like = |pattern| Expr::Like {
            expr: Box::new(x.clone()), pattern: Box::new(pattern),
            escape: None, case_insensitive: false, negated: false,
        };
        let literal = like(Expr::Literal(Value::Utf8("hé%".into())));
        let dynamic = like(Expr::Parameter { index: 0, data_type: LogicalType::Scalar(ScalarType::Utf8) });
        let params = BoundParameters::empty();
        let expr = Expr::List(vec![literal, Expr::unary(rtdb_plan::UnaryOp::IsNull, x)]);
        let program = Program::bind_builtin(&expr, &schema).unwrap();
        let mut run = ProgramRun::with_builtins(&program, &params);
        let row = [Value::Utf8("héllo".into())];
        let expected = Value::list(vec![Value::Bool(true), Value::Bool(false)]);
        assert_eq!(run.eval_row(ExpressionRow::Values(&row), &ctx).unwrap(), expected);
        let captured = run.eval_capture(ExpressionRow::Values(&row), &ctx).unwrap();
        assert!(matches!(captured, parameters::OverlayValue::Scalar(value) if value == expected));
        assert_eq!(evaluate(&dynamic, &schema, &[Value::Null], &params, &ctx).unwrap(), Value::Null);
        assert_eq!(evaluate(&dynamic, &schema, &row, &params, &ctx).unwrap_err().code, rtdb_plan::errors::MISSING_PARAMETER);
    }

    #[test]
    fn a_broadcast_regex_fits_one_program_and_the_truth_buffers() {
        let effects = DeterministicEffects::new(Seed(25), FaultPlan::empty()).unwrap().effects();
        let page = MemoryBudget::new(1 << 26);
        let budget = page.scope_with_limit(2 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let mut field = int_field(0, "x");
        field.data_type = LogicalType::Scalar(ScalarType::Utf8).maybe();
        let x = Expr::column(field.id, field.data_type.clone());
        let schema = Schema::new(vec![field]).unwrap();
        let rows = [Value::Utf8("Alpha".into()), Value::Null, Value::Utf8("beta".into()), Value::Utf8("a".into())];
        let values = rows.iter().cycle().take(32_768).cloned().collect::<Vec<_>>();
        let mut batch = ColumnBatch::with_column_capacity(values.len(), 1, &page).unwrap();
        let (column, charge) = rtdb_columnar::pack_evaluated_column(&values, &page).unwrap();
        batch.append_column(column, charge, &page).unwrap();
        let text = |s: &str| Expr::Literal(Value::Utf8(s.to_owned()));
        let expr = Expr::call(rtdb_lang::ScalarId::LikeRegex, vec![x, text("^a"), text("i")]).unwrap();
        let program = Program::bind_builtin(&expr, &schema).unwrap();
        let params = BoundParameters::empty();
        let mut run = ProgramRun::with_builtins(&program, &params);
        let baseline = budget.used_bytes();
        let truth = run.eval_truth(&batch, &ctx).unwrap();
        let expected = [Some(true), None, Some(false), Some(true)];
        assert!(truth.into_iter().eq(expected.into_iter().cycle().take(values.len())));
        assert_eq!(budget.used_bytes(), baseline);
        for (row, answer) in rows.iter().zip(expected) {
            let row = ExpressionRow::Values(std::slice::from_ref(row));
            assert_eq!(run.eval_row(row, &ctx).unwrap(), answer.map_or(Value::Null, Value::Bool));
        }
    }

    #[test]
    fn regex_flags_select_rows_before_compilation_and_patterns_precede_text() {
        let effects = DeterministicEffects::new(Seed(26), FaultPlan::empty()).unwrap().effects();
        let budget = MemoryBudget::new(1 << 24);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let mut field = int_field(0, "x");
        field.data_type = LogicalType::Scalar(ScalarType::Utf8).maybe();
        let x = Expr::column(field.id, field.data_type.clone());
        let schema = Schema::new(vec![field]).unwrap();
        let text = |s: &str| Expr::Literal(Value::Utf8(s.to_owned()));
        let flags = Expr::Case {
            branches: vec![(Expr::binary(BinaryOp::Eq, x.clone(), text("omit")), Expr::Literal(Value::Null))],
            otherwise: Box::new(text("i")),
        };
        let rows = ["omit", "abc", "ABC", "omit", "abc"].map(|s| Value::Utf8(s.into()));
        let mut batch = ColumnBatch::with_column_capacity(rows.len(), 1, &budget).unwrap();
        let (column, charge) = rtdb_columnar::pack_evaluated_column(&rows, &budget).unwrap();
        batch.append_column(column, charge, &budget).unwrap();
        let params = BoundParameters::empty();
        let regex = |input, pattern| Expr::call(rtdb_lang::ScalarId::LikeRegex, vec![input, pattern, flags.clone()]).unwrap();
        for expr in [regex(x.clone(), text("abc")), regex(text("abc"), x)] {
            let program = Program::bind_builtin(&expr, &schema).unwrap();
            let mut run = ProgramRun::with_builtins(&program, &params);
            let expected = [None, Some(true), Some(false), None, Some(true)];
            assert_eq!(run.eval_truth(&batch, &ctx).unwrap(), expected);
            for (row, answer) in rows.iter().zip(expected) {
                let row = ExpressionRow::Values(std::slice::from_ref(row));
                assert_eq!(run.eval_row(row, &ctx).unwrap(), answer.map_or(Value::Null, Value::Bool));
            }
        }
        let missing = Expr::Parameter { index: 0, data_type: LogicalType::Scalar(ScalarType::Utf8) };
        let program = Program::bind_builtin(&regex(missing, text("[")), &schema).unwrap();
        let mut run = ProgramRun::with_builtins(&program, &params);
        let row = |s: &str| Value::Utf8(s.to_owned());
        assert_eq!(run.eval_row(ExpressionRow::Values(&[row("omit")]), &ctx).unwrap(), Value::Null);
        assert_eq!(run.eval_row(ExpressionRow::Values(&[row("abc")]), &ctx).unwrap_err().code, rtdb_lang::errors::INVALID_PATTERN);
        assert_eq!(run.eval_truth(&batch, &ctx).unwrap_err().code, rtdb_lang::errors::INVALID_PATTERN);
    }

    #[test]
    fn like_keeps_pattern_positions_across_null_inputs_and_selected_payloads() {
        let effects = DeterministicEffects::new(Seed(27), FaultPlan::empty()).unwrap().effects();
        let budget = MemoryBudget::new(1 << 22);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let params = BoundParameters::empty();
        let ty = LogicalType::Scalar(ScalarType::Utf8).maybe();
        let field = |id, name| Field { data_type: ty.clone(), ..int_field(id, name) };
        let schema = Schema::new(vec![field(0, "x"), field(1, "p")]).unwrap();
        let column = |id| Expr::column(ColumnId(id), ty.clone());
        let like = |pattern| Expr::Like {
            expr: Box::new(column(0)), pattern: Box::new(pattern),
            escape: Some('!'), case_insensitive: false, negated: true,
        };
        let text = |s: &str| Value::Utf8(s.to_owned());
        let inputs = [Value::Null, text("abc"), text("x"), Value::Null, text("été"), text("a_")];
        let patterns = [text("!"), text("a%"), Value::Null, text("!"), text("_x%"), text("a!_")];
        let mut batch = ColumnBatch::with_column_capacity(inputs.len(), 2, &budget).unwrap();
        for values in [&inputs, &patterns] {
            let (column, charge) = rtdb_columnar::pack_evaluated_column(values, &budget).unwrap();
            batch.append_column(column, charge, &budget).unwrap();
        }
        for pattern in [column(1), Expr::Coalesce(vec![column(1), Expr::Literal(Value::Null)])] {
            let program = Program::bind_builtin(&like(pattern), &schema).unwrap();
            let mut run = ProgramRun::with_builtins(&program, &params);
            assert_eq!(run.eval_truth(&batch, &ctx).unwrap(), [None, Some(false), None, None, Some(true), Some(false)]);
        }
        let missing = Expr::Parameter { index: 0, data_type: ty.clone() };
        let selected = Expr::Case {
            branches: vec![(Expr::unary(rtdb_plan::UnaryOp::IsNull, column(0)), missing)],
            otherwise: Box::new(column(1)),
        };
        let program = Program::bind_builtin(&like(selected), &schema).unwrap();
        let mut run = ProgramRun::with_builtins(&program, &params);
        assert_eq!(run.eval_truth(&batch, &ctx).unwrap_err().code, rtdb_plan::errors::MISSING_PARAMETER);
    }

    #[test]
    fn like_keeps_a_parameter_scalar_on_a_sparse_page_and_skips_it_without_demand() {
        let effects = DeterministicEffects::new(Seed(28), FaultPlan::empty()).unwrap().effects();
        let page = MemoryBudget::new(1 << 24);
        let budget = page.scope_with_limit(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let ty = LogicalType::Scalar(ScalarType::Utf8);
        let field = Field { data_type: ty.clone().maybe(), ..int_field(0, "x") };
        let expr = Expr::Like {
            expr: Box::new(Expr::column(field.id, field.data_type.clone())),
            pattern: Box::new(Expr::Parameter { index: 0, data_type: ty.clone() }),
            escape: None, case_insensitive: false, negated: false,
        };
        let program = Program::bind_builtin(&expr, &Schema::new(vec![field]).unwrap()).unwrap();
        let params = BoundParameters::bind(&[ParameterSlot::Value(ty)], vec![Value::Utf8("%".repeat(1024))]).unwrap();
        let make = |values: &[Value]| {
            let mut batch = ColumnBatch::with_column_capacity(values.len(), 1, &page).unwrap();
            let (column, charge) = rtdb_columnar::pack_evaluated_column(values, &page).unwrap();
            batch.append_column(column, charge, &page).unwrap();
            batch
        };
        let values = [Value::Null, Value::Utf8("ok".into())].into_iter().cycle().take(4096).collect::<Vec<_>>();
        let baseline = budget.used_bytes();
        let result = ProgramRun::with_builtins(&program, &params).eval_truth(&make(&values), &ctx).unwrap();
        assert!(result.into_iter().eq([None, Some(true)].into_iter().cycle().take(values.len())));
        assert_eq!(budget.used_bytes(), baseline);
        let empty = BoundParameters::empty();
        let result = ProgramRun::with_builtins(&program, &empty).eval_truth(&make(&[Value::Null]), &ctx).unwrap();
        assert_eq!(result, [None]);
    }

    #[test]
    fn a_selected_broadcast_like_only_compiles_when_a_text_demands_it() {
        let effects = DeterministicEffects::new(Seed(30), FaultPlan::empty()).unwrap().effects();
        let budget = MemoryBudget::new(1 << 22);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let ty = LogicalType::Scalar(ScalarType::Utf8);
        let field = Field { data_type: ty.clone().maybe(), ..int_field(0, "x") };
        let pattern = Expr::Coalesce(vec![
            Expr::Parameter { index: 0, data_type: ty.clone() },
            Expr::Literal(Value::Utf8("%".into())),
        ]);
        let expr = Expr::Like {
            expr: Box::new(Expr::column(field.id, field.data_type.clone())), pattern: Box::new(pattern),
            escape: Some('!'), case_insensitive: true, negated: true,
        };
        let program = Program::bind_builtin(&expr, &Schema::new(vec![field]).unwrap()).unwrap();
        let bindings = |s: &str| BoundParameters::bind(
            &[ParameterSlot::Value(ty.clone())], vec![Value::Utf8(s.to_owned())],
        ).unwrap();
        let make = |values: &[Option<&str>]| {
            let mut batch = ColumnBatch::with_column_capacity(values.len(), 1, &budget).unwrap();
            let (array, charge) = rtdb_columnar::pack_utf8_cells(values.iter().copied(), &budget).unwrap();
            let logical = ty.clone().maybe();
            let field = Arc::new(rtdb_columnar::to_field("x", &logical).unwrap());
            batch.append_column(Column::Arrow { array, field, logical: Some(logical) }, charge, &budget).unwrap();
            batch
        };
        let empty = make(&[None, None]);
        let texts = make(&[None, Some("I_"), Some("ıx"), None, Some("İ_tail")]);
        let invalid = bindings("i!");
        let mut run = ProgramRun::with_builtins(&program, &invalid);
        assert_eq!(run.eval_truth(&empty, &ctx).unwrap(), [None, None]);
        assert_eq!(run.eval_truth(&texts, &ctx).unwrap_err().code, errors::INVALID_ESCAPE_SEQUENCE);
        let valid = bindings("i!_%");
        let mut run = ProgramRun::with_builtins(&program, &valid);
        assert_eq!(run.eval_truth(&texts, &ctx).unwrap(), [None, Some(false), Some(true), None, Some(false)]);
    }

    #[test]
    fn binary_like_reads_bytes_across_holes_with_literal_and_column_patterns() {
        let effects = DeterministicEffects::new(Seed(29), FaultPlan::empty()).unwrap().effects();
        let budget = MemoryBudget::new(1 << 22);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let params = BoundParameters::empty();
        let ty = LogicalType::Scalar(ScalarType::Binary).maybe();
        let field = |id, name| Field { data_type: ty.clone(), ..int_field(id, name) };
        let schema = Schema::new(vec![field(0, "x"), field(1, "p")]).unwrap();
        let bytes = |s: &[u8]| Value::Binary(s.to_vec());
        let inputs = [bytes(b"a\xff"), Value::Null, bytes(b"a\0"), bytes(b"a"), bytes(b"a\n\xff"), bytes(b"")];
        let patterns = [bytes(b"a_"), bytes(b"%"), bytes(b"%\0"), Value::Null, bytes(b"a_%"), bytes(b"%")];
        let mut batch = ColumnBatch::with_column_capacity(inputs.len(), 2, &budget).unwrap();
        for values in [&inputs, &patterns] {
            let (column, charge) = rtdb_columnar::pack_evaluated_column(values, &budget).unwrap();
            batch.append_column(column, charge, &budget).unwrap();
        }
        for (pattern, expected) in [
            (Expr::Literal(bytes(b"a_")), [Some(true), None, Some(true), Some(false), Some(false), Some(false)]),
            (Expr::column(ColumnId(1), ty.clone()), [Some(true), None, Some(true), None, Some(true), Some(true)]),
        ] {
            let expr = Expr::Like {
                expr: Box::new(Expr::column(ColumnId(0), ty.clone())), pattern: Box::new(pattern),
                escape: None, case_insensitive: false, negated: false,
            };
            let program = Program::bind_builtin(&expr, &schema).unwrap();
            let mut run = ProgramRun::with_builtins(&program, &params);
            assert_eq!(run.eval_truth(&batch, &ctx).unwrap(), expected);
            for ((input, pattern), answer) in inputs.iter().zip(&patterns).zip(expected) {
                let row = [input.clone(), pattern.clone()];
                assert_eq!(run.eval_row(ExpressionRow::Values(&row), &ctx).unwrap(), answer.map_or(Value::Null, Value::Bool));
            }
        }
    }

    #[test]
    fn comparisons_keep_sql_order_on_matching_and_mixed_arrow_layouts() {
        let effects = DeterministicEffects::new(Seed(33), FaultPlan::empty()).unwrap().effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let params = BoundParameters::empty();
        for (zero, positive, literal) in [
            (Value::F64(-0.0), Value::F64(3.0), Value::F64(0.0)),
            (Value::I64(0), Value::I64(3), Value::I32(0)),
            (Value::Utf8("a".into()), Value::Utf8("b".into()), Value::Utf8("a".into())),
        ] {
            let field = Field { data_type: zero.logical_type().maybe(), ..int_field(0, "x") };
            let x = Expr::column(field.id, field.data_type.clone());
            let schema = Schema::new(vec![field]).unwrap();
            let mut batch = ColumnBatch::with_column_capacity(3, 1, &budget).unwrap();
            let (column, charge) = rtdb_columnar::pack_evaluated_column(&[zero, Value::Null, positive], &budget).unwrap();
            batch.append_column(column, charge, &budget).unwrap();
            let limit = Expr::Literal(literal);
            let eq = [Some(true), None, Some(false)];
            let lt = [Some(false), None, Some(true)];
            for (expr, expected) in [
                (Expr::binary(BinaryOp::Eq, x.clone(), limit.clone()), eq),
                (Expr::binary(BinaryOp::Lt, limit.clone(), x.clone()), lt),
                (Expr::In { expr: Box::new(x), values: vec![limit], negated: false }, eq),
            ] {
                let program = Program::bind_builtin(&expr, &schema).unwrap();
                let mut run = ProgramRun::with_builtins(&program, &params);
                assert_eq!(run.eval_truth(&batch, &ctx).unwrap(), expected);
            }
        }
    }

    #[test]
    fn literal_membership_matches_row_truth_across_words_and_nulls() {
        let effects = DeterministicEffects::new(Seed(24), FaultPlan::empty()).unwrap().effects();
        let budget = MemoryBudget::new(1 << 22);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let params = BoundParameters::empty();
        for text in [false, true] {
            let make = |n| if text { Value::Utf8(format!("clé-{n}")) } else { Value::I64(n) };
            let mut field = int_field(0, "x");
            field.data_type = make(0).logical_type().maybe();
            let x = Expr::column(field.id, field.data_type.clone());
            let schema = Schema::new(vec![field]).unwrap();
            let rows = (0..131).map(|row| if row % 17 == 0 { Value::Null } else { make(row % 19) }).collect::<Vec<_>>();
            let mut batch = ColumnBatch::with_column_capacity(rows.len(), 1, &budget).unwrap();
            let (column, charge) = rtdb_columnar::pack_evaluated_column(&rows, &budget).unwrap();
            batch.append_column(column, charge, &budget).unwrap();
            for (count, absent, negated) in [(0, true, true), (3, false, false), (12, true, false), (12, false, true), (12, true, true)] {
                let mut values = (0..count).rev().map(|n| Expr::Literal(make(n))).collect::<Vec<_>>();
                if absent { values.push(Expr::Literal(Value::Null)); }
                values.push(values.first().unwrap().clone());
                let expr = Expr::In { expr: Box::new(x.clone()), values, negated };
                let program = Program::bind_builtin(&expr, &schema).unwrap();
                let mut run = ProgramRun::with_builtins(&program, &params);
                let baseline = budget.used_bytes();
                let actual = run.eval_truth(&batch, &ctx).unwrap();
                assert_eq!(budget.used_bytes(), baseline);
                for (value, truth) in rows.iter().zip(actual) {
                    let row = ExpressionRow::Values(std::slice::from_ref(value));
                    assert_eq!(run.eval_row(row, &ctx).unwrap(), truth.map_or(Value::Null, Value::Bool));
                }
            }
        }
    }

    #[test]
    fn nested_candidate_masks_use_operand_positions_for_sparse_branches() {
        let effects = DeterministicEffects::new(Seed(19), FaultPlan::empty()).unwrap().effects();
        let budget = MemoryBudget::new(1 << 22);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let mut field = int_field(0, "x");
        field.data_type = field.data_type.maybe();
        let x = Expr::column(field.id, field.data_type.clone());
        let schema = Schema::new(vec![field]).unwrap();
        let int = |i| Expr::Literal(Value::I64(i));
        let between = Expr::Between {
            operand: Box::new(x.clone()), low: Box::new(int(7)), high: Box::new(int(3)),
            symmetric: true, order: rtdb_storage_encoding::order::PredicateOrder::Shared,
        };
        let listed = Expr::In {
            expr: Box::new(x.clone()), values: vec![int(3), int(6), int(7)], negated: false,
        };
        let pick = Expr::SimpleCase {
            operand: Box::new(x.clone()),
            branches: vec![(int(3), int(30)), (int(6), int(60))],
            otherwise: Box::new(x.clone()),
        };
        let expr = Expr::Case {
            branches: vec![(Expr::binary(BinaryOp::And, between, listed), pick)],
            otherwise: Box::new(Expr::Coalesce(vec![
                Expr::call(rtdb_lang::ScalarId::Nullif, vec![x, int(5)]).unwrap(),
                int(-1),
            ])),
        };
        let program = Program::bind_builtin(&expr, &schema).unwrap();
        let params = BoundParameters::empty();
        let mut run = ProgramRun::with_builtins(&program, &params);
        let values = (0..145).map(|row| match row % 10 { 0 => Value::Null, n => Value::I64(n) }).collect();
        let batch = batch_with_i64(values, &budget);
        let expected = (0..145).map(|row| Value::I64(match row % 10 {
            0 | 5 => -1, 3 => 30, 6 => 60, n => n,
        }));
        assert!(run.eval_values(&batch, &ctx).unwrap().into_iter().eq(expected));
    }

    #[test]
    fn a_whole_branch_skips_unreached_errors_and_keeps_nonmatching_nullif() {
        let effects = DeterministicEffects::new(Seed(20), FaultPlan::empty()).unwrap().effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let schema = Schema::new(vec![int_field(0, "x")]).unwrap();
        let x = Expr::column(ColumnId(0), LogicalType::Scalar(ScalarType::I64));
        let int = |i| Expr::Literal(Value::I64(i));
        let fail = Expr::binary(BinaryOp::Divide, int(1), int(0));
        let expr = Expr::Case {
            branches: vec![(Expr::binary(BinaryOp::Lt, x.clone(), int(0)), fail.clone())],
            otherwise: Box::new(Expr::Coalesce(vec![
                Expr::call(rtdb_lang::ScalarId::Nullif, vec![x, int(-1)]).unwrap(),
                fail,
            ])),
        };
        let program = Program::bind_builtin(&expr, &schema).unwrap();
        let params = BoundParameters::empty();
        let mut run = ProgramRun::with_builtins(&program, &params);
        let values = (0..95).map(Value::I64).collect::<Vec<_>>();
        let batch = batch_with_i64(values.clone(), &budget);
        assert_eq!(run.eval_values(&batch, &ctx).unwrap(), values);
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
        assert_eq!(err.code.name, "rtdb.lang/division-by-zero");
    }

    #[test]
    fn greatest_folds_every_literal_operand() {
        let catalog = FunctionCatalog::builtins();
        let effects = DeterministicEffects::new(Seed(13), FaultPlan::empty()).unwrap().effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let ty = LogicalType::Scalar(ScalarType::I64);
        let rtdb_lang::Selected::Compute { dispatch, result_type } = catalog
            .select_scalar(rtdb_lang::ScalarId::Greatest, &[LogicalType::Null, ty])
            .unwrap() else { panic!("GREATEST must be compute"); };
        let expr = Expr::Call {
            dispatch,
            return_type: result_type,
            args: vec![
                Expr::Literal(Value::Null),
                Expr::binary(BinaryOp::Divide, Expr::Literal(Value::I64(1)), Expr::Literal(Value::I64(0))),
            ],
        };
        // A NULL argument is skipped, not a stop, so every operand is read and the division refuses at bind fold.
        let err = fold_unconditional_immutable(&expr, &catalog, &ctx).unwrap_err();
        assert_eq!(err.code.name, "rtdb.lang/division-by-zero");
    }

    /// (Unrun.)
    #[test]
    fn greatest_and_least_refuse_a_month_beside_days_and_keep_a_single_one() {
        let catalog = FunctionCatalog::shared_builtins();
        let effects = DeterministicEffects::new(Seed(15), FaultPlan::empty()).unwrap().effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let (schema, params) = (Schema::default(), BoundParameters::empty());
        let interval = |months, days| Value::IntervalMonthDayNano { months, days, nanoseconds: 0 };
        for id in [rtdb_lang::ScalarId::Greatest, rtdb_lang::ScalarId::Least] {
            let answer = |values: Vec<Value>| {
                let call = Expr::call(id, values.into_iter().map(Expr::Literal).collect()).unwrap();
                let program = Program::bind(&call, &schema, catalog).unwrap();
                ProgramRun::new(&program, catalog, &params).eval_scalar(&ctx)
            };
            for pair in [vec![interval(1, 0), interval(0, 40)], vec![interval(0, 40), interval(1, 0)]] {
                assert_eq!(answer(pair).unwrap_err().code.name, "rtdb.lang/cannot-compare-mdn-interval-with-months");
            }
            assert_eq!(answer(vec![interval(1, 0), Value::Null]).unwrap(), interval(1, 0));
            let most = if matches!(id, rtdb_lang::ScalarId::Greatest) { 40 } else { 2 };
            assert_eq!(answer(vec![interval(0, 40), interval(0, 2)]).unwrap(), interval(0, most));
            // Of the two zeros -0.0 is the smaller, whichever comes first, as in MIN and MAX.
            let zero = if matches!(id, rtdb_lang::ScalarId::Greatest) { 0.0_f64 } else { -0.0 };
            for pair in [[0.0, -0.0], [-0.0, 0.0]] {
                let Value::F64(kept) = answer(pair.map(Value::F64).to_vec()).unwrap() else { panic!("a DOUBLE") };
                assert_eq!(kept.to_bits(), zero.to_bits());
            }
        }
    }

    #[test]
    fn a_comparison_waits_for_the_session_that_runs_it() {
        let catalog = FunctionCatalog::builtins();
        let effects = DeterministicEffects::new(Seed(14), FaultPlan::empty()).unwrap().effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let ctx = test_ctx(&effects, &budget, &scope, &[]);
        let midnight = Value::instant(0, rtdb_storage_encoding::logical::TimeUnit::Second, "UTC");
        for op in [BinaryOp::Eq, BinaryOp::NotEq, BinaryOp::Lt, BinaryOp::LtEq, BinaryOp::Gt, BinaryOp::GtEq,
            BinaryOp::IsDistinctFrom, BinaryOp::IsNotDistinctFrom] {
            let expr = Expr::binary(op, Expr::Literal(Value::DateDay(0)), Expr::Literal(midnight.clone()));
            assert_eq!(fold_unconditional_immutable(&expr, &catalog, &ctx).unwrap(), expr);
        }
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
        assert_eq!(err.code.name, "rtdb.lang/division-by-zero");
    }

    #[test]
    fn scalar_trace_locates_strict_null_fold_divergence() {
        use rtdb_lang::{ScalarId, errors::DIVISION_BY_ZERO};

        let catalog = FunctionCatalog::shared_builtins();
        let det = DeterministicEffects::new(Seed(5), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let path = vec!["public".to_owned()];
        let ctx = test_ctx(&effects, &budget, &scope, &path);
        let division = Expr::binary(
            BinaryOp::Divide,
            Expr::Literal(Value::I64(1)),
            Expr::Literal(Value::I64(0)),
        );
        let power = Expr::call(ScalarId::Power, vec![division, Expr::Literal(Value::Null)]).unwrap();
        let schema = Schema::default();
        let params = BoundParameters::empty();

        assert_eq!(evaluate(&power, &schema, &[], &params, &ctx).unwrap(), Value::Null);
        let program = Program::bind(&power, &schema, catalog).unwrap();
        let batch = ColumnBatch::with_column_capacity(2, 0, &budget).unwrap();
        let (column, _reservation) = ProgramRun::new(&program, catalog, &params).eval_column(&batch, &ctx).unwrap();
        assert_eq!(column.value(0).unwrap(), Value::Null);
        assert_eq!(column.value(1).unwrap(), Value::Null);

        let failure = fold_unconditional_immutable(&power, catalog, &ctx).unwrap_err();
        assert_eq!(failure.code, DIVISION_BY_ZERO);
    }

    #[test]
    fn scalar_trace_distinguishes_one_membership_needle_from_two_equalities() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Default)]
        struct Draws(AtomicUsize);

        impl bijection_effects::Entropy for Draws {
            fn fill_bytes(&self, dest: &mut [u8]) -> Result<(), bijection_effects::EntropyFailed> {
                let draw = [1u64 << 62, 3u64 << 62][self.0.fetch_add(1, Ordering::Relaxed)];
                dest.copy_from_slice(&draw.to_le_bytes());
                Ok(())
            }
        }

        let det = DeterministicEffects::new(Seed(6), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        let budget = MemoryBudget::new(1 << 20);
        let scope = AllocationScope::new(&budget).unwrap();
        let path = vec!["public".to_owned()];
        let needle = Expr::call(rtdb_lang::ScalarId::Random, vec![]).unwrap();
        let first = Expr::Literal(Value::F64(0.0));
        let second = Expr::Literal(Value::F64(0.25));
        let once = Expr::In { expr: Box::new(needle.clone()), values: vec![first.clone(), second.clone()], negated: false };
        let twice = Expr::binary(BinaryOp::Or,
            Expr::binary(BinaryOp::Eq, needle.clone(), first),
            Expr::binary(BinaryOp::Eq, needle, second),
        );
        for (expr, expected, draw_count) in [(once, true, 1), (twice, false, 2)] {
            let schema = Schema::default();
            let params = BoundParameters::empty();
            let row_draws = Draws::default();
            let row_ctx = EvalContext { entropy: Some(&row_draws), ..test_ctx(&effects, &budget, &scope, &path) };
            assert_eq!(evaluate(&expr, &schema, &[], &params, &row_ctx).unwrap(), Value::Bool(expected));
            assert_eq!(row_draws.0.load(Ordering::Relaxed), draw_count);

            let column_draws = Draws::default();
            let column_ctx = EvalContext { entropy: Some(&column_draws), ..test_ctx(&effects, &budget, &scope, &path) };
            let program = Program::bind_builtin(&expr, &schema).unwrap();
            let batch = ColumnBatch::with_column_capacity(1, 0, &budget).unwrap();
            let mut run = ProgramRun::with_builtins(&program, &params);
            assert_eq!(run.eval_values(&batch, &column_ctx).unwrap(), [Value::Bool(expected)]);
            assert_eq!(column_draws.0.load(Ordering::Relaxed), draw_count);
        }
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
        let expr = Expr::call(rtdb_lang::ScalarId::Random, vec![]).unwrap();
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
    mod columnar;

}
