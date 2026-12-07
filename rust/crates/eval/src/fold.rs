//! Bind-time constant folding for unconditional `Immutable` calls/casts on literal operands
//! (Pass I §3.3, M12b).
//!
//! Rules:
//! - Only `Volatility::Immutable` calls, casts, unary/binary ops on literal operands in
//!   unconditionally evaluated positions are folded.
//! - Under any selection node (`CASE`, `SimpleCase`, `BETWEEN`, `COALESCE`, `IN`, `AND`, `OR`),
//!   NO fold is made or attempted; constant subtrees there remain lazy run constants in
//!   [`crate::program::Program`].
//! - A failed fold in an unconditional position is a bind error — there is zero catch-and-discard.
//! - `Stable` and `Volatile` expressions NEVER fold at bind, keeping prepared plans
//!   zone-independent.

use rtdb_lang::{EvalContext, FunctionCatalog, Selected, Volatility};
use rtdb_plan::{BinaryOp, Expr, Schema, UnaryOp, parameters::BoundParameters};
use rtdb_value::{error::Result, value::Value};

use crate::program::{Program, binary_op_to_scalar, lower_plan_cast, resolve_plan_function};
use crate::run::ProgramRun;

/// Folds unconditional `Immutable` subexpressions whose operands are all literals.
/// Any error raised while folding an unconditional `Immutable` call is returned directly as a
/// bind error (never caught and discarded).
pub fn fold_unconditional_immutable(
    expr: &Expr,
    catalog: &FunctionCatalog,
    ctx: &EvalContext<'_>,
) -> Result<Expr> {
    fold_node(expr, catalog, ctx, true)
}

fn fold_node(
    expr: &Expr,
    catalog: &FunctionCatalog,
    ctx: &EvalContext<'_>,
    unconditional: bool,
) -> Result<Expr> {
    match expr {
        // Under selection nodes, stop folding so untaken branches never raise bind errors.
        Expr::Case { .. }
        | Expr::SimpleCase { .. }
        | Expr::Between { .. }
        | Expr::Coalesce(_)
        | Expr::In { .. }
        | Expr::Binary { op: BinaryOp::And | BinaryOp::Or, .. } => Ok(expr.clone()),

        Expr::Literal(_)
        | Expr::DurationLiteral(_)
        | Expr::Column { .. }
        | Expr::Parameter { .. }
        | Expr::Correlated { .. }
        | Expr::RowCopy(_) => Ok(expr.clone()),

        Expr::Unary { op, expr: inner } => {
            let inner = fold_node(inner, catalog, ctx, unconditional)?;
            if unconditional && matches!(inner, Expr::Literal(_)) {
                let rebuilt = Expr::Unary { op: *op, expr: Box::new(inner) };
                let val = eval_closed_literal(&rebuilt, catalog, ctx)?;
                return Ok(Expr::Literal(val));
            }
            Ok(Expr::Unary { op: *op, expr: Box::new(inner) })
        }

        Expr::Binary { op, left, right } => {
            let left = fold_node(left, catalog, ctx, unconditional)?;
            let right = fold_node(right, catalog, ctx, unconditional)?;
            if unconditional && matches!((&left, &right), (Expr::Literal(_), Expr::Literal(_))) {
                let scalar = binary_op_to_scalar(*op);
                let arg_types = [left.data_type(), right.data_type()];
                if let Some(id) = scalar
                    && let Ok(Selected::Compute { dispatch, .. }) = catalog.select_scalar(id, &arg_types)
                    && dispatch.volatility() == Volatility::Immutable
                {
                    let rebuilt = Expr::Binary {
                        op: *op,
                        left: Box::new(left),
                        right: Box::new(right),
                    };
                    let val = eval_closed_literal(&rebuilt, catalog, ctx)?;
                    return Ok(Expr::Literal(val));
                }
            }
            Ok(Expr::Binary { op: *op, left: Box::new(left), right: Box::new(right) })
        }

        Expr::Call { name, args, return_type } => {
            let folded_args = args
                .iter()
                .map(|arg| fold_node(arg, catalog, ctx, unconditional))
                .collect::<Result<Vec<_>>>()?;
            if unconditional
                && folded_args.iter().all(|a| matches!(a, Expr::Literal(_)))
                && let Some(scalar_id) = resolve_plan_function(name, catalog)
            {
                let arg_types: Vec<_> = folded_args.iter().map(Expr::data_type).collect();
                if let Ok(Selected::Compute { dispatch, .. }) = catalog.select_scalar(scalar_id, &arg_types)
                    && dispatch.volatility() == Volatility::Immutable
                {
                    let rebuilt = Expr::Call {
                        name: name.clone(),
                        args: folded_args,
                        return_type: return_type.clone(),
                    };
                    let val = eval_closed_literal(&rebuilt, catalog, ctx)?;
                    return Ok(Expr::Literal(val));
                }
            }
            Ok(Expr::Call {
                name: name.clone(),
                args: folded_args,
                return_type: return_type.clone(),
            })
        }

        Expr::Cast { expr: inner, target } => {
            let inner = fold_node(inner, catalog, ctx, unconditional)?;
            if unconditional && matches!(inner, Expr::Literal(_)) {
                let source = inner.data_type();
                if let Ok(plan) = lower_plan_cast(&source, target)
                    && plan.volatility() == Volatility::Immutable
                {
                    let Expr::Literal(val) = &inner else { unreachable!() };
                    let cast_val = plan.apply_value(val, ctx)?;
                    return Ok(Expr::Literal(cast_val));
                }
            }
            Ok(Expr::Cast { expr: Box::new(inner), target: target.clone() })
        }

        Expr::Like { expr: inner, pattern, escape, case_insensitive, negated } => {
            let inner = fold_node(inner, catalog, ctx, unconditional)?;
            let pattern = fold_node(pattern, catalog, ctx, unconditional)?;
            if unconditional && matches!((&inner, &pattern), (Expr::Literal(_), Expr::Literal(_))) {
                let rebuilt = Expr::Like {
                    expr: Box::new(inner),
                    pattern: Box::new(pattern),
                    escape: *escape,
                    case_insensitive: *case_insensitive,
                    negated: *negated,
                };
                let val = eval_closed_literal(&rebuilt, catalog, ctx)?;
                return Ok(Expr::Literal(val));
            }
            Ok(Expr::Like {
                expr: Box::new(inner),
                pattern: Box::new(pattern),
                escape: *escape,
                case_insensitive: *case_insensitive,
                negated: *negated,
            })
        }

        Expr::Field { expr: inner, name, data_type } => {
            let inner = fold_node(inner, catalog, ctx, unconditional)?;
            Ok(Expr::Field { expr: Box::new(inner), name: name.clone(), data_type: data_type.clone() })
        }

        Expr::Subscript { expr: inner, index, data_type } => {
            let inner = fold_node(inner, catalog, ctx, unconditional)?;
            let index = fold_node(index, catalog, ctx, unconditional)?;
            Ok(Expr::Subscript {
                expr: Box::new(inner),
                index: Box::new(index),
                data_type: data_type.clone(),
            })
        }

        Expr::List(items) => {
            let items = items
                .iter()
                .map(|i| fold_node(i, catalog, ctx, unconditional))
                .collect::<Result<Vec<_>>>()?;
            Ok(Expr::List(items))
        }

        Expr::Struct(fields) => {
            let fields = fields
                .iter()
                .map(|(k, v)| Ok((k.clone(), fold_node(v, catalog, ctx, unconditional)?)))
                .collect::<Result<Vec<_>>>()?;
            Ok(Expr::Struct(fields))
        }
    }
}

fn eval_closed_literal(
    expr: &Expr,
    catalog: &FunctionCatalog,
    ctx: &EvalContext<'_>,
) -> Result<Value> {
    let schema = Schema::default();
    let program = Program::bind(expr, &schema, catalog)?;
    let params = BoundParameters::empty();
    let mut run = ProgramRun::new(&program, catalog, &params);
    run.eval_scalar(ctx)
}

#[allow(dead_code)]
fn _unary_is_immutable(_op: UnaryOp) -> bool {
    true
}
