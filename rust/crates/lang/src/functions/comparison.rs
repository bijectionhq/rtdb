//! Comparison, equality, boolean, and type-predicate callables (Pass I §3.2, §3.4).
//!
//! All ordering delegates to `rtdb_storage_encoding::order` (`OrderKey` and `compare_values`) as the single
//! exact order in the workspace.

#[cfg(feature = "eval")]
mod execution;
#[cfg(feature = "eval")]
pub use execution::try_compare_arrow;
#[cfg(feature = "eval")]
use execution::{
    eval_eq, eval_not_eq, eval_null_eq, eval_strict_eq, eval_same_value, eval_distinct_from, eval_lt,
    eval_lt_eq, eval_gt, eval_gt_eq, comparison_kernel, eval_compare, eval_sql_compare,
    eval_compare_nulls_first, eval_compare_nulls_last, eval_is_null, eval_is_true, eval_is_false,
    is_true_column, is_false_column, eval_not, eval_boolean, eval_boolean_pred, eval_number_pred,
    eval_integer_pred, eval_float_pred, eval_keyword_pred, eval_list_pred, eval_map_pred, eval_string_pred,
    eval_uuid_pred, eval_set_pred, eval_id_eq_any,
};
#[cfg(feature = "eval")]
use rtdb_scalar::truth::Relation;
use rtdb_storage_encoding::logical::{LogicalType, ScalarType};
use rtdb_value::error::Result;
use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::kernel::{ColumnFn, Kernel, RowFn};
use crate::volatility::Volatility;

fn comparison_result(args: &[LogicalType]) -> Result<LogicalType> {
    crate::types::validate_scalar_comparison_types(super::operand(args, 0)?, super::operand(args, 1)?)?;
    Ok(LogicalType::Scalar(ScalarType::I32))
}

fn bool_nullable() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::Bool))
}

fn bool_nonnull() -> ResultRule {
    ResultRule::Fixed(LogicalType::Scalar(ScalarType::Bool))
}

fn binary_pred_def(id: ScalarId, names: Nameable, result: ResultRule, kernel: Kernel) -> FunctionDef {
    pred_def(id, names, result, kernel, Volatility::Immutable)
}

fn pred_def(id: ScalarId, names: Nameable, result: ResultRule, kernel: Kernel, volatility: Volatility) -> FunctionDef {
    FunctionDef {
        id,
        names,
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::Any, TypePattern::Any]),
            result,
            kernel,
            volatility,
        }]),
    }
}

fn unary_pred_def(id: ScalarId, names: Nameable, result: ResultRule, kernel: Kernel) -> FunctionDef {
    FunctionDef {
        id,
        names,
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::Any]),
            result,
            kernel,
            volatility: Volatility::Immutable,
        }]),
    }
}

/// A comparison operator places a date and a local timestamp beside an instant in the session zone.
fn ordered_pred_def(id: ScalarId, batch: ColumnFn, row: RowFn) -> FunctionDef {
    pred_def(id, Nameable::SyntaxOnly, bool_nullable(), Kernel::column(batch, row), Volatility::Stable)
}

fn ordered_comparison_defs() -> Vec<FunctionDef> {
    vec![
        ordered_pred_def(ScalarId::Eq, callback!(|args, len, ty, ctx| {
            comparison_kernel(Relation::Eq, args, len, ty, ctx, eval_eq)
        }), callback!(eval_eq)),
        ordered_pred_def(ScalarId::NotEq, callback!(|args, len, ty, ctx| {
            comparison_kernel(Relation::NotEq, args, len, ty, ctx, eval_not_eq)
        }), callback!(eval_not_eq)),
        ordered_pred_def(ScalarId::Lt, callback!(|args, len, ty, ctx| {
            comparison_kernel(Relation::Lt, args, len, ty, ctx, eval_lt)
        }), callback!(eval_lt)),
        ordered_pred_def(ScalarId::LtEq, callback!(|args, len, ty, ctx| {
            comparison_kernel(Relation::LtEq, args, len, ty, ctx, eval_lt_eq)
        }), callback!(eval_lt_eq)),
        ordered_pred_def(ScalarId::Gt, callback!(|args, len, ty, ctx| {
            comparison_kernel(Relation::Gt, args, len, ty, ctx, eval_gt)
        }), callback!(eval_gt)),
        ordered_pred_def(ScalarId::GtEq, callback!(|args, len, ty, ctx| {
            comparison_kernel(Relation::GtEq, args, len, ty, ctx, eval_gt_eq)
        }), callback!(eval_gt_eq)),
    ]
}

fn equality_and_compare_defs() -> Vec<FunctionDef> {
    vec![
        binary_pred_def(ScalarId::StrictEq, Nameable::named("strict_eq"), bool_nonnull(), Kernel::Elementwise(callback!(eval_strict_eq))),
        binary_pred_def(ScalarId::SameValue, Nameable::SyntaxOnly, bool_nonnull(), Kernel::Elementwise(callback!(eval_same_value))),
        binary_pred_def(ScalarId::NullEq, Nameable::named("null_eq"), ResultRule::Derived(|args| {
            crate::validate_equality_types(super::operand(args, 0)?, super::operand(args, 1)?)?;
            Ok(LogicalType::Scalar(ScalarType::Bool))
        }), Kernel::Elementwise(callback!(eval_null_eq))),
        binary_pred_def(ScalarId::DistinctFrom, Nameable::named("distinct_from"), ResultRule::Derived(|args| {
            crate::validate_equality_types(super::operand(args, 0)?, super::operand(args, 1)?)?;
            Ok(LogicalType::Scalar(ScalarType::Bool).maybe())
        }), Kernel::Elementwise(callback!(eval_distinct_from))),
        binary_pred_def(ScalarId::Compare, Nameable::named("compare"), ResultRule::Derived(|args| {
            ResultRule::FixedNullable(comparison_result(args)?).derive(args)
        }), Kernel::Elementwise(callback!(eval_compare))),
        binary_pred_def(ScalarId::CompareNullsFirst, Nameable::named("compare_nulls_first"), ResultRule::Derived(comparison_result), Kernel::Elementwise(callback!(eval_compare_nulls_first))),
        binary_pred_def(ScalarId::CompareNullsLast, Nameable::named("compare_nulls_last"), ResultRule::Derived(comparison_result), Kernel::Elementwise(callback!(eval_compare_nulls_last))),
        binary_pred_def(ScalarId::SqlCompare, Nameable::SyntaxOnly, ResultRule::Derived(|args| {
            crate::validate_predicate_comparison_types(super::operand(args, 0)?, super::operand(args, 1)?)?;
            ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::I32)).derive(args)
        }), Kernel::Elementwise(callback!(eval_sql_compare))),
        binary_pred_def(ScalarId::IdEqAny, Nameable::named("_id_eq_any"), ResultRule::Fixed(LogicalType::Scalar(ScalarType::Bool).maybe()), Kernel::Elementwise(callback!(eval_id_eq_any))),
    ]
}

fn unary_predicate_defs() -> Vec<FunctionDef> {
    vec![
        unary_pred_def(ScalarId::IsNull, Nameable::SyntaxOnly, bool_nonnull(), Kernel::Elementwise(callback!(eval_is_null))),
        unary_pred_def(ScalarId::IsTrue, Nameable::SyntaxOnly, bool_nonnull(), Kernel::column(callback!(is_true_column), callback!(eval_is_true))),
        unary_pred_def(ScalarId::IsFalse, Nameable::SyntaxOnly, bool_nonnull(), Kernel::column(callback!(is_false_column), callback!(eval_is_false))),
        unary_pred_def(ScalarId::Not, Nameable::named("not"), bool_nullable(), Kernel::Elementwise(callback!(eval_not))),
        unary_pred_def(ScalarId::Boolean, Nameable::named("boolean"), bool_nonnull(), Kernel::Elementwise(callback!(eval_boolean))),
        unary_pred_def(ScalarId::BooleanPred, Nameable::named("boolean?"), bool_nonnull(), Kernel::Elementwise(callback!(eval_boolean_pred))),
        unary_pred_def(ScalarId::NilPred, Nameable::named("nil?"), bool_nonnull(), Kernel::Elementwise(callback!(eval_is_null))),
        unary_pred_def(ScalarId::NumberPred, Nameable::named("number?"), bool_nonnull(), Kernel::Elementwise(callback!(eval_number_pred))),
        unary_pred_def(ScalarId::IntegerPred, Nameable::named("integer?"), bool_nonnull(), Kernel::Elementwise(callback!(eval_integer_pred))),
        unary_pred_def(ScalarId::FloatPred, Nameable::named("float?"), bool_nonnull(), Kernel::Elementwise(callback!(eval_float_pred))),
        unary_pred_def(ScalarId::KeywordPred, Nameable::named("keyword?"), bool_nonnull(), Kernel::Elementwise(callback!(eval_keyword_pred))),
        unary_pred_def(ScalarId::ListPred, Nameable::named("list?"), bool_nonnull(), Kernel::Elementwise(callback!(eval_list_pred))),
        unary_pred_def(ScalarId::MapPred, Nameable::named("map?"), bool_nonnull(), Kernel::Elementwise(callback!(eval_map_pred))),
        unary_pred_def(ScalarId::FalsePred, Nameable::named("false?"), bool_nonnull(), Kernel::Elementwise(callback!(eval_is_false))),
        unary_pred_def(ScalarId::TruePred, Nameable::named("true?"), bool_nonnull(), Kernel::Elementwise(callback!(eval_is_true))),
        unary_pred_def(ScalarId::StringPred, Nameable::named("string?"), bool_nonnull(), Kernel::Elementwise(callback!(eval_string_pred))),
        unary_pred_def(ScalarId::UuidPred, Nameable::named("uuid?"), bool_nonnull(), Kernel::Elementwise(callback!(eval_uuid_pred))),
        unary_pred_def(ScalarId::SetPred, Nameable::named("set?"), bool_nonnull(), Kernel::Elementwise(callback!(eval_set_pred))),
    ]
}

pub fn defs() -> Vec<FunctionDef> {
    let mut out = ordered_comparison_defs();
    out.extend(equality_and_compare_defs());
    out.extend(unary_predicate_defs());
    out
}
