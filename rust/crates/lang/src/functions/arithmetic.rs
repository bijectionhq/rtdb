//! Arithmetic and mathematical scalar callables (Pass I §3.2).

#[cfg(feature = "eval")]
mod execution;
#[cfg(feature = "eval")]
use execution::{
    eval_add, eval_sub, eval_mul, eval_div, eval_mod, div_column, mod_column, eval_negate, eval_abs,
    abs_column, negate_column, floor_column, ceil_column, round_column, sql_round_column, eval_ceil,
    eval_floor, eval_sql_round, eval_round, eval_power, eval_sqrt, eval_exp, eval_ln, eval_log10, eval_log,
    eval_sin, eval_cos, eval_tan, eval_asin, eval_acos, eval_atan, eval_sinh, eval_cosh, eval_tanh, in_range,
    in_range_nonzero, eval_sql_power, eval_sql_log, eval_greatest, eval_least, eval_real_as_double,
    eval_double_as_real, eval_double, eval_meta_double,
};
use rtdb_scalar::{arithmetic::Arithmetic, decimal_row::whole_scale};
use crate::types::arithmetic_result;
use rtdb_storage_encoding::logical::{LogicalType, ScalarType};
use rtdb_value::error::Result;
use crate::catalog::{Body, ComputeOverload, FunctionDef, Nameable, Params, ResultRule, ScalarId, TypePattern};
use crate::kernel::{Kernel, RowFn};
use crate::volatility::Volatility;

fn scalar_operand(ty: &LogicalType) -> Option<ScalarType> {
    match ty.unencoded() {
        LogicalType::Scalar(scalar) => Some(scalar),
        LogicalType::Maybe(inner) => match *inner {
            LogicalType::Scalar(scalar) => Some(scalar),
            _ => None,
        },
        _ => None,
    }
}

/// The type of the one operand, with `to` in the place of `from`.
fn with_float(args: &[LogicalType], from: ScalarType, to: ScalarType) -> Result<LogicalType> {
    let from = LogicalType::Scalar(from);
    let to = LogicalType::Scalar(to);
    let legs: Vec<_> = super::operand(args, 0)?.legs().into_iter().map(|leg| if leg == from { to.clone() } else { leg }).collect();
    Ok(LogicalType::join_all(&legs))
}

fn float_def(id: ScalarId, result: fn(&[LogicalType]) -> Result<LogicalType>, kernel: RowFn) -> FunctionDef {
    FunctionDef {
        id,
        names: Nameable::SyntaxOnly,
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::Any]),
            result: ResultRule::Derived(result),
            kernel: Kernel::Elementwise(kernel),
            volatility: Volatility::Immutable,
        }]),
    }
}

fn f64_rule() -> ResultRule {
    ResultRule::FixedNullable(LogicalType::Scalar(ScalarType::F64))
}

fn unary_math_def(id: ScalarId, names: Nameable, kernel: Kernel) -> FunctionDef {
    FunctionDef {
        id,
        names,
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::Numeric]),
            result: f64_rule(),
            kernel,
            volatility: Volatility::Immutable,
        }]),
    }
}

/// The whole number beside a decimal, as a decimal of its precision.
fn whole_type(args: &[LogicalType]) -> Result<LogicalType> {
    let ty = super::operand(args, 0)?;
    let Some(ScalarType::Decimal { precision, scale, bit_width }) = scalar_operand(ty) else { return Ok(ty.clone()); };
    let whole = LogicalType::Scalar(ScalarType::Decimal { precision, scale: whole_scale(scale), bit_width });
    Ok(if ty.nullable() { whole.maybe() } else { whole })
}

/// FLOOR, CEIL or ROUND of a decimal. It stands before the overload that takes every number and gives a DOUBLE.
fn whole_overload(kernel: RowFn) -> ComputeOverload {
    ComputeOverload {
        params: Params::fixed([TypePattern::Decimal]),
        result: ResultRule::Derived(whole_type),
        kernel: Kernel::Elementwise(kernel),
        volatility: Volatility::Immutable,
    }
}

fn whole_def(id: ScalarId, names: Nameable, column: Kernel, row: RowFn) -> FunctionDef {
    let mut def = unary_math_def(id, names, column);
    if let Body::Compute(overloads) = &mut def.body { overloads.insert(0, whole_overload(row)); }
    def
}

/// A number of any leg gives a DOUBLE, and each other leg NULL.
fn meta_double_type(args: &[LogicalType]) -> Result<LogicalType> {
    let legs: Vec<_> = super::operand(args, 0)?.legs().into_iter().map(|leg| match leg {
        LogicalType::Scalar(scalar) if crate::types::is_numeric_scalar(&scalar) => LogicalType::Scalar(ScalarType::F64),
        _ => LogicalType::Null,
    }).collect();
    Ok(LogicalType::join_all(&legs))
}

/// A function under SQL's rule. Only the SQL binder calls it; XTQL keeps the function of the same name without `Sql`.
fn sql_math_def(id: ScalarId, kernel: RowFn) -> FunctionDef {
    unary_math_def(id, Nameable::SyntaxOnly, Kernel::Elementwise(kernel))
}

fn sql_math_pair_def(id: ScalarId, kernel: RowFn) -> FunctionDef {
    FunctionDef {
        id,
        names: Nameable::SyntaxOnly,
        body: Body::Compute(vec![ComputeOverload {
            params: Params::fixed([TypePattern::Numeric, TypePattern::Numeric]),
            result: f64_rule(),
            kernel: Kernel::Elementwise(kernel),
            volatility: Volatility::Immutable,
        }]),
    }
}

/// The one overload of an operator. Its table refuses the pairs that nothing computes, and names the kernel of the others.
fn operator_overload(op: Arithmetic, kernel: Kernel) -> ComputeOverload {
    ComputeOverload {
        params: Params::fixed([TypePattern::Any, TypePattern::Any]),
        result: ResultRule::Derived(match op {
            Arithmetic::Add => |args| arithmetic_result(Arithmetic::Add, args),
            Arithmetic::Subtract => |args| arithmetic_result(Arithmetic::Subtract, args),
            Arithmetic::Multiply => |args| arithmetic_result(Arithmetic::Multiply, args),
            Arithmetic::Divide => |args| arithmetic_result(Arithmetic::Divide, args),
            Arithmetic::Remainder => |args| arithmetic_result(Arithmetic::Remainder, args),
        }),
        kernel,
        volatility: Volatility::Immutable,
    }
}

fn arithmetic_def(id: ScalarId, overloads: Vec<ComputeOverload>) -> FunctionDef {
    FunctionDef { id, names: Nameable::SyntaxOnly, body: Body::Compute(overloads) }
}

fn round_def(id: ScalarId, names: Nameable, kernel: Kernel, row: RowFn) -> FunctionDef {
    let overload = |params| ComputeOverload { params, result: f64_rule(), kernel, volatility: Volatility::Immutable };
    FunctionDef {
        id,
        names,
        body: Body::Compute(vec![
            whole_overload(row),
            overload(Params::fixed([TypePattern::Numeric])),
            overload(Params::fixed([TypePattern::Numeric, TypePattern::Int])),
        ]),
    }
}

fn operator_and_sign_defs() -> Vec<FunctionDef> {
    vec![
        arithmetic_def(ScalarId::Add, vec![operator_overload(Arithmetic::Add, Kernel::Elementwise(callback!(eval_add)))]),
        arithmetic_def(ScalarId::Sub, vec![operator_overload(Arithmetic::Subtract, Kernel::Elementwise(callback!(eval_sub)))]),
        arithmetic_def(ScalarId::Mul, vec![
            ComputeOverload {
                params: Params::fixed([TypePattern::Period, TypePattern::Period]),
                result: ResultRule::FixedNullable(super::period::period_ty().maybe()),
                kernel: Kernel::Elementwise(callback!(super::period::eval_intersection)),
                volatility: Volatility::Immutable,
            },
            operator_overload(Arithmetic::Multiply, Kernel::Elementwise(callback!(eval_mul))),
        ]),
        arithmetic_def(ScalarId::Div, vec![operator_overload(Arithmetic::Divide, Kernel::column(callback!(div_column), callback!(eval_div)))]),
        FunctionDef {
            id: ScalarId::Mod,
            names: Nameable::named("mod"),
            body: Body::Compute(vec![operator_overload(Arithmetic::Remainder, Kernel::column(callback!(mod_column), callback!(eval_mod)))]),
        },
        FunctionDef {
            id: ScalarId::Negate,
            names: Nameable::SyntaxOnly,
            body: Body::Compute([TypePattern::Numeric, TypePattern::Interval].into_iter().map(|operand| {
                let kernel = if matches!(operand, TypePattern::Numeric) {
                    Kernel::column(callback!(negate_column), callback!(eval_negate))
                } else {
                    Kernel::Elementwise(callback!(eval_negate))
                };
                ComputeOverload { params: Params::fixed([operand]), result: ResultRule::SameAsArg(0), kernel, volatility: Volatility::Immutable }
            }).collect()),
        },
        float_def(ScalarId::RealAsDouble, |args| with_float(args, ScalarType::F32, ScalarType::F64), callback!(eval_real_as_double)),
        float_def(ScalarId::DoubleAsReal, |args| with_float(args, ScalarType::F64, ScalarType::F32), callback!(eval_double_as_real)),
        FunctionDef {
            id: ScalarId::Abs,
            names: Nameable::named("abs"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Numeric]),
                result: ResultRule::SameAsArg(0),
                kernel: Kernel::column(callback!(abs_column), callback!(eval_abs)),
                volatility: Volatility::Immutable,
            }]),
        },
        whole_def(ScalarId::Ceil, Nameable::with_aliases("ceil", &["ceiling"]), Kernel::column(callback!(ceil_column), callback!(eval_ceil)), callback!(eval_ceil)),
        whole_def(ScalarId::Floor, Nameable::named("floor"), Kernel::column(callback!(floor_column), callback!(eval_floor)), callback!(eval_floor)),
        round_def(ScalarId::Round, Nameable::named("round"), Kernel::column(callback!(round_column), callback!(eval_round)), callback!(eval_round)),
        round_def(ScalarId::SqlRound, Nameable::SyntaxOnly, Kernel::column(callback!(sql_round_column), callback!(eval_sql_round)), callback!(eval_sql_round)),
    ]
}

fn math_and_trig_defs() -> Vec<FunctionDef> {
    vec![
        FunctionDef {
            id: ScalarId::Power,
            names: Nameable::with_aliases("power", &["pow"]),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Numeric, TypePattern::Numeric]),
                result: f64_rule(),
                kernel: Kernel::Elementwise(callback!(eval_power)),
                volatility: Volatility::Immutable,
            }]),
        },
        unary_math_def(ScalarId::Sqrt, Nameable::named("sqrt"), Kernel::Elementwise(callback!(eval_sqrt))),
        unary_math_def(ScalarId::Exp, Nameable::named("exp"), Kernel::Elementwise(callback!(eval_exp))),
        unary_math_def(ScalarId::Ln, Nameable::named("ln"), Kernel::Elementwise(callback!(eval_ln))),
        FunctionDef {
            id: ScalarId::Log,
            names: Nameable::named("log"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Numeric, TypePattern::Numeric]),
                result: f64_rule(),
                kernel: Kernel::Elementwise(callback!(eval_log)),
                volatility: Volatility::Immutable,
            }]),
        },
        unary_math_def(ScalarId::Log10, Nameable::named("log10"), Kernel::Elementwise(callback!(eval_log10))),
        unary_math_def(ScalarId::Sin, Nameable::named("sin"), Kernel::Elementwise(callback!(eval_sin))),
        unary_math_def(ScalarId::Cos, Nameable::named("cos"), Kernel::Elementwise(callback!(eval_cos))),
        unary_math_def(ScalarId::Tan, Nameable::named("tan"), Kernel::Elementwise(callback!(eval_tan))),
        unary_math_def(ScalarId::Asin, Nameable::named("asin"), Kernel::Elementwise(callback!(eval_asin))),
        unary_math_def(ScalarId::Acos, Nameable::named("acos"), Kernel::Elementwise(callback!(eval_acos))),
        unary_math_def(ScalarId::Atan, Nameable::named("atan"), Kernel::Elementwise(callback!(eval_atan))),
        unary_math_def(ScalarId::Sinh, Nameable::named("sinh"), Kernel::Elementwise(callback!(eval_sinh))),
        unary_math_def(ScalarId::Cosh, Nameable::named("cosh"), Kernel::Elementwise(callback!(eval_cosh))),
        unary_math_def(ScalarId::Tanh, Nameable::named("tanh"), Kernel::Elementwise(callback!(eval_tanh))),
    ]
}

fn sql_math_and_extremum_defs() -> Vec<FunctionDef> {
    vec![
        sql_math_def(ScalarId::SqlSqrt, callback!(|args, ctx| in_range(args, eval_sqrt(args, ctx)))),
        sql_math_def(ScalarId::SqlExp, callback!(|args, ctx| in_range_nonzero(args, eval_exp(args, ctx)))),
        sql_math_def(ScalarId::SqlLn, callback!(|args, ctx| in_range(args, eval_ln(args, ctx)))),
        sql_math_def(ScalarId::SqlLog10, callback!(|args, ctx| in_range(args, eval_log10(args, ctx)))),
        sql_math_def(ScalarId::SqlSin, callback!(|args, ctx| in_range(args, eval_sin(args, ctx)))),
        sql_math_def(ScalarId::SqlCos, callback!(|args, ctx| in_range(args, eval_cos(args, ctx)))),
        sql_math_def(ScalarId::SqlTan, callback!(|args, ctx| in_range(args, eval_tan(args, ctx)))),
        sql_math_def(ScalarId::SqlAsin, callback!(|args, ctx| in_range(args, eval_asin(args, ctx)))),
        sql_math_def(ScalarId::SqlAcos, callback!(|args, ctx| in_range(args, eval_acos(args, ctx)))),
        sql_math_pair_def(ScalarId::SqlPower, callback!(eval_sql_power)),
        sql_math_pair_def(ScalarId::SqlLog, callback!(eval_sql_log)),
        FunctionDef {
            id: ScalarId::Double,
            names: Nameable::named("double"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any]),
                result: f64_rule(),
                kernel: Kernel::Elementwise(callback!(eval_double)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::MetaDouble,
            names: Nameable::named("_meta_double"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::fixed([TypePattern::Any]),
                result: ResultRule::Derived(meta_double_type),
                kernel: Kernel::Elementwise(callback!(eval_meta_double)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::Greatest,
            names: Nameable::named("greatest"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 1, pattern: TypePattern::Any },
                result: ResultRule::PromotePresent,
                kernel: Kernel::Typed(callback!(eval_greatest)),
                volatility: Volatility::Immutable,
            }]),
        },
        FunctionDef {
            id: ScalarId::Least,
            names: Nameable::named("least"),
            body: Body::Compute(vec![ComputeOverload {
                params: Params::Variadic { min: 1, pattern: TypePattern::Any },
                result: ResultRule::PromotePresent,
                kernel: Kernel::Typed(callback!(eval_least)),
                volatility: Volatility::Immutable,
            }]),
        },
    ]
}

pub fn defs() -> Vec<FunctionDef> {
    let mut out = operator_and_sign_defs();
    out.extend(math_and_trig_defs());
    out.extend(sql_math_and_extremum_defs());
    out
}
