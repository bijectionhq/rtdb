use rtdb_plan::{BinaryOp, Expr, JoinKind, PhysicalNode, PhysicalOperator as Op};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod demand;
pub use demand::RowBatchPolicy;

impl RowBatchPolicy {
    pub(crate) fn derive(root: &PhysicalNode) -> Self {
        let mut policy = Self::default();
        let mut pending = vec![(root, false)];
        while let Some((node, nested)) = pending.pop() {
            policy = policy.merge(Self::local(node, nested));
            if policy.complete() { break; }
            pending.extend(node.children().iter().map(|child| (child.as_ref(), true)));
        }
        policy
    }

    fn local(node: &PhysicalNode, nested: bool) -> Self {
        match node.operator() {
            Op::Values { .. } | Op::Apply { .. } | Op::Mark { .. } | Op::Let { .. } => Self { fill: true, limit: false },
            Op::Aggregate { groups, .. } => Self::aggregate(groups.len()),
            Op::ColumnTable { expr: Expr::Parameter { .. }, .. } => Self { fill: false, limit: true },
            Op::Join { kind, condition, .. } => {
                let direct = !nested && kind != JoinKind::Cross && condition.as_ref().is_some_and(|condition| {
                    matches!(node.children(), [left, right]
                        if is_scan(left) && is_scan(right) && direct_join(left, right, condition))
                });
                Self::join(kind, condition.is_some(), nested, direct)
            }
            Op::Sort { order_by, .. } | Op::SortLimit { order_by, .. } => {
                let computed = order_by.iter().any(|key| !matches!(key.expr, Expr::Column { .. }));
                Self::sort(order_by.len(), computed)
            }
            Op::Project { expressions, .. } | Op::Rename { expressions, .. } | Op::Extend { expressions, .. } => {
                let limit = expressions.iter().any(|named| !rtdb_eval::is_compute_expr(&named.expr));
                Self::project(limit, node.children().first().is_some_and(|child| is_scan(child)))
            }
            _ => Self::default(),
        }
    }
}

fn is_scan(node: &PhysicalNode) -> bool {
    matches!(node.operator(), Op::Scan { .. })
}

fn direct_join(left: &PhysicalNode, right: &PhysicalNode, condition: &Expr) -> bool {
    let mut pending = vec![condition];
    while let Some(condition) = pending.pop() {
        let Expr::Binary { op, left: first, right: second } = condition else { return false; };
        match op {
            BinaryOp::And => pending.extend([first.as_ref(), second.as_ref()]),
            BinaryOp::Eq => {
                let (Expr::Column { id: a, data_type: a_type }, Expr::Column { id: b, data_type: b_type }) =
                    (first.as_ref(), second.as_ref()) else { return false; };
                if rtdb_plan::validate_equality_types(a_type, b_type).is_err()
                    || !demand::crosses_inputs(
                        left.schema().get(*a).is_some(), left.schema().get(*b).is_some(),
                        right.schema().get(*a).is_some(), right.schema().get(*b).is_some(),
                    )
                {
                    return false;
                }
            }
            _ => return false,
        }
    }
    true
}
