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
//! - `Stable` and `Volatile` expressions and comparisons in the session zone NEVER fold at bind, keeping prepared plans
//!   zone-independent.

use rtdb_lang::{CastPlan, ComputeDispatch, EvalContext, FunctionCatalog, Selected, Volatility};
use rtdb_plan::{BinaryOp, Expr, Schema, UnaryOp, parameters::BoundParameters};
use {rtdb_value::error::Result, rtdb_storage_encoding::{logical::LogicalType, value::Value}};

use crate::program::{Program, binary_op_to_scalar};
use crate::run::ProgramRun;

#[path = "fold_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fold_step;
use fold_step as step;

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
    crate::nested(|| fold_node_at(expr, catalog, ctx, unconditional))
}

/// Each node that evaluates every operand folds its operands, and then itself where the rules above admit it.
fn fold_node_at(
    expr: &Expr,
    catalog: &FunctionCatalog,
    ctx: &EvalContext<'_>,
    unconditional: bool,
) -> Result<Expr> {
    match expr {
        Expr::Unary { op, expr } => fold_unary(*op, expr, catalog, ctx, unconditional),
        Expr::Binary { op, left, right } => fold_binary(*op, left, right, catalog, ctx, unconditional),
        remaining => fold_application(remaining, catalog, ctx, unconditional),
    }
}

fn fold_application(
    expr: &Expr,
    catalog: &FunctionCatalog,
    ctx: &EvalContext<'_>,
    unconditional: bool,
) -> Result<Expr> {
    match expr {
        Expr::Call { dispatch, args, return_type } => fold_call(dispatch, args, return_type, catalog, ctx, unconditional),
        Expr::Cast { expr, plan } => fold_cast(expr, plan, catalog, ctx, unconditional),
        Expr::Like { expr, pattern, escape, case_insensitive, negated } => fold_like(
            LikeOptions { escape: *escape, case_insensitive: *case_insensitive, negated: *negated },
            expr, pattern, catalog, ctx, unconditional,
        ),
        Expr::Unary { .. } | Expr::Binary { .. }
        | Expr::Field { .. } | Expr::Subscript { .. } | Expr::List(_) | Expr::Struct(_)
        | Expr::Case { .. } | Expr::SimpleCase { .. } | Expr::Between { .. } | Expr::Coalesce(_) | Expr::In { .. }
        | Expr::Literal(_) | Expr::DurationLiteral(_) | Expr::Column { .. } | Expr::Parameter { .. }
        | Expr::Correlated { .. } | Expr::RowCopy(_) => fold_parts(expr, catalog, ctx, unconditional),
    }
}

/// Folds only what a node is made of. Under a selection node nothing folds, so an untaken branch never raises a bind error.
fn fold_parts(
    expr: &Expr,
    catalog: &FunctionCatalog,
    ctx: &EvalContext<'_>,
    unconditional: bool,
) -> Result<Expr> {
    let fold = |part: &Expr| fold_node(part, catalog, ctx, unconditional);
    Ok(match expr {
        Expr::Field { expr, name, data_type } =>
            Expr::Field { expr: Box::new(fold(expr)?), name: name.clone(), data_type: data_type.clone() },
        Expr::Subscript { expr, index, base } =>
            Expr::Subscript { expr: Box::new(fold(expr)?), index: Box::new(fold(index)?), base: *base },
        other => return fold_collection(other, catalog, ctx, unconditional),
    })
}

fn fold_collection(
    expr: &Expr,
    catalog: &FunctionCatalog,
    ctx: &EvalContext<'_>,
    unconditional: bool,
) -> Result<Expr> {
    let fold = |part: &Expr| fold_node(part, catalog, ctx, unconditional);
    Ok(match expr {
        Expr::List(items) => Expr::List(items.iter().map(fold).collect::<Result<Vec<_>>>()?),
        Expr::Struct(fields) =>
            Expr::Struct(fields.iter().map(|(name, field)| Ok((name.clone(), fold(field)?))).collect::<Result<Vec<_>>>()?),
        Expr::Field { .. } | Expr::Subscript { .. }
        | Expr::Case { .. } | Expr::SimpleCase { .. } | Expr::Between { .. } | Expr::Coalesce(_) | Expr::In { .. }
        | Expr::Literal(_) | Expr::DurationLiteral(_) | Expr::Column { .. } | Expr::Parameter { .. }
        | Expr::Correlated { .. } | Expr::RowCopy(_) | Expr::Unary { .. } | Expr::Binary { .. } | Expr::Call { .. }
        | Expr::Cast { .. } | Expr::Like { .. } => expr.clone(),
    })
}

fn is_literal(expr: &Expr) -> bool { matches!(expr, Expr::Literal(_)) }

/// The node, or its value where it is evaluated at bind.
fn settled(node: Expr, evaluates: bool, catalog: &FunctionCatalog, ctx: &EvalContext<'_>) -> Result<Expr> {
    if evaluates { eval_closed_literal(&node, catalog, ctx).map(Expr::Literal) } else { Ok(node) }
}

fn fold_unary(
    op: UnaryOp, operand: &Expr, catalog: &FunctionCatalog, ctx: &EvalContext<'_>, unconditional: bool,
) -> Result<Expr> {
    let operand = fold_node(operand, catalog, ctx, unconditional)?;
    let evaluates = step::evaluates_one(unconditional, is_literal(&operand));
    settled(Expr::Unary { op, expr: Box::new(operand) }, evaluates, catalog, ctx)
}

fn fold_binary(
    op: BinaryOp, left: &Expr, right: &Expr, catalog: &FunctionCatalog, ctx: &EvalContext<'_>, unconditional: bool,
) -> Result<Expr> {
    let node = |left, right| Expr::Binary { op, left: Box::new(left), right: Box::new(right) };
    if step::selects(op == BinaryOp::And, op == BinaryOp::Or) { return Ok(node(left.clone(), right.clone())); }
    let left = fold_node(left, catalog, ctx, unconditional)?;
    let right = fold_node(right, catalog, ctx, unconditional)?;
    let evaluates = step::evaluates_pair(unconditional, is_literal(&left), is_literal(&right))
        && is_immutable_operator(op, &left, &right, catalog);
    settled(node(left, right), evaluates, catalog, ctx)
}

/// Whether the catalog computes the operator over these operands by an immutable function.
fn is_immutable_operator(op: BinaryOp, left: &Expr, right: &Expr, catalog: &FunctionCatalog) -> bool {
    binary_op_to_scalar(op)
        .filter(|id| step::zone_free(id.compares_in_session_zone()))
        .map(|id| catalog.select_scalar(id, &[left.data_type(), right.data_type()]))
        .is_some_and(|selected| matches!(
            selected, Ok(Selected::Compute { dispatch, .. }) if dispatch.volatility() == Volatility::Immutable
        ))
}

fn fold_call(
    dispatch: &ComputeDispatch, args: &[Expr], return_type: &LogicalType,
    catalog: &FunctionCatalog, ctx: &EvalContext<'_>, unconditional: bool,
) -> Result<Expr> {
    let node = |args| Expr::Call { dispatch: dispatch.clone(), args, return_type: return_type.clone() };
    if !catalog.permits_bind_fold(dispatch.scalar_id()) { return Ok(node(args.to_vec())); }
    let args = args.iter().map(|arg| fold_node(arg, catalog, ctx, unconditional)).collect::<Result<Vec<_>>>()?;
    let literals = args.iter().fold(true, |before, arg| step::still_literal(before, is_literal(arg)));
    let evaluates = step::evaluates_call(
        unconditional, literals,
        dispatch.volatility() == Volatility::Immutable, dispatch.scalar_id().compares_in_session_zone(),
    );
    settled(node(args), evaluates, catalog, ctx)
}

fn fold_cast(
    operand: &Expr, plan: &CastPlan, catalog: &FunctionCatalog, ctx: &EvalContext<'_>, unconditional: bool,
) -> Result<Expr> {
    let operand = fold_node(operand, catalog, ctx, unconditional)?;
    if let Expr::Literal(value) = &operand
        && step::evaluates_cast(unconditional, plan.volatility() == Volatility::Immutable)
    {
        return Ok(Expr::Literal(plan.apply_value(value, ctx)?));
    }
    Ok(Expr::Cast { expr: Box::new(operand), plan: Box::new(plan.clone()) })
}

struct LikeOptions { escape: Option<char>, case_insensitive: bool, negated: bool }

fn fold_like(
    like: LikeOptions, operand: &Expr, pattern: &Expr, catalog: &FunctionCatalog, ctx: &EvalContext<'_>, unconditional: bool,
) -> Result<Expr> {
    let operand = fold_node(operand, catalog, ctx, unconditional)?;
    let pattern = fold_node(pattern, catalog, ctx, unconditional)?;
    let evaluates = step::evaluates_pair(unconditional, is_literal(&operand), is_literal(&pattern));
    let LikeOptions { escape, case_insensitive, negated } = like;
    let node = Expr::Like { expr: Box::new(operand), pattern: Box::new(pattern), escape, case_insensitive, negated };
    settled(node, evaluates, catalog, ctx)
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
