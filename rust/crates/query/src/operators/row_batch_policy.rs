#[path = "row_batch_policy_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_batch_policy_step;
use row_batch_policy_step as step;

use rtdb_plan::{BinaryOp, Expr, JoinKind, PhysicalNode, PhysicalOperator as Op};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod demand;
pub use demand::RowBatchPolicy;

impl RowBatchPolicy {
    pub(crate) fn derive(root: &PhysicalNode) -> Self {
        let mut policy = Self::default();
        let mut pending = vec![(root, false)];
        while let Some((node, nested)) = pending.pop() {
            if policy.include(Self::local(node, nested)) { break; }
            pending.extend(node.children().iter().map(|child| (child.as_ref(), true)));
        }
        policy
    }

    fn local(node: &PhysicalNode, nested: bool) -> Self {
        let kind = match node.operator() {
            Op::Values { .. } | Op::Apply { .. } | Op::Mark { .. } | Op::Let { .. } => step::Fixed::Fill,
            Op::ColumnTable { expr: Expr::Parameter { .. }, .. } => step::Fixed::Parameter,
            Op::Aggregate { groups, .. } => return Self::aggregate(groups.len()),
            Op::Join { kind, condition, .. } => return Self::join_policy(node, kind, condition.as_ref(), nested),
            Op::Sort { order_by, .. } | Op::SortLimit { order_by, .. } => return Self::sort_policy(order_by),
            Op::Project { expressions, .. } | Op::Rename { expressions, .. } | Op::Extend { expressions, .. } => {
                return Self::projection_policy(node, expressions);
            }
            _ => step::Fixed::Neither,
        };
        let (fill, limit) = step::fixed(kind);
        Self { fill, limit }
    }

    fn sort_policy(keys: &[rtdb_plan::SortExpr]) -> Self {
        let computed = keys.iter().any(|key| step::computed_key(matches!(key.expr, Expr::Column { .. })));
        Self::sort(keys.len(), computed)
    }

    fn projection_policy(node: &PhysicalNode, expressions: &[rtdb_plan::NamedExpr]) -> Self {
        let limit = expressions.iter().any(|named| step::requires_limit(rtdb_eval::is_compute_expr(&named.expr)));
        let first = node.children().first().map(|child| is_scan(child));
        Self::project(limit, step::scan_input(first))
    }

    fn join_policy(node: &PhysicalNode, kind: JoinKind, condition: Option<&Expr>, nested: bool) -> Self {
        let direct = step::try_direct(nested, kind == JoinKind::Cross, condition.is_some())
            && matches!((node.children(), condition), ([left, right], Some(expr))
                if step::two_scans(is_scan(left), is_scan(right)) && direct_join(left, right, expr));
        Self::join(kind, condition.is_some(), nested, direct)
    }
}

fn is_scan(node: &PhysicalNode) -> bool {
    matches!(node.operator(), Op::Scan { .. })
}

fn direct_join(left: &PhysicalNode, right: &PhysicalNode, condition: &Expr) -> bool {
    let mut pending = vec![condition];
    while let Some(condition) = pending.pop() {
        let Expr::Binary { op, left: first, right: second } = condition else { return false; };
        match step::predicate(*op == BinaryOp::And, *op == BinaryOp::Eq) {
            step::Predicate::Conjunction => pending.extend([first.as_ref(), second.as_ref()]),
            step::Predicate::Equality => {
                if !column_pair(left, right, first, second) { return false; }
            }
            step::Predicate::Refuse => return false,
        }
    }
    true
}

fn column_pair(left: &PhysicalNode, right: &PhysicalNode, first: &Expr, second: &Expr) -> bool {
    let (Expr::Column { id: a, data_type: a_type }, Expr::Column { id: b, data_type: b_type }) =
        (first, second) else { return false; };
    let spans = demand::crosses_inputs(
        left.schema().get(*a).is_some(), left.schema().get(*b).is_some(),
        right.schema().get(*a).is_some(), right.schema().get(*b).is_some(),
    );
    step::direct_equality(rtdb_plan::validate_equality_types(a_type, b_type).is_ok(), spans)
}
