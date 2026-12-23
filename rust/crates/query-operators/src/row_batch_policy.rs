use rtdb_plan::{BinaryOp, Expr, JoinKind, PhysicalNode, PhysicalOperator as Op};

#[derive(Clone, Copy, Default)]
pub struct RowBatchPolicy {
    pub fill: bool,
    pub limit: bool,
}

impl RowBatchPolicy {
    pub(crate) fn derive(root: &PhysicalNode) -> Self {
        let mut policy = Self::default();
        let mut pending = vec![(root, false)];
        while let Some((node, nested)) = pending.pop() {
            let local = Self::local(node, nested);
            policy.fill |= local.fill;
            policy.limit |= local.limit;
            if policy.fill && policy.limit { break; }
            pending.extend(node.children().iter().map(|child| (child.as_ref(), true)));
        }
        policy
    }

    fn local(node: &PhysicalNode, nested: bool) -> Self {
        match node.operator() {
            Op::Values { .. } | Op::Apply { .. } | Op::Mark { .. } | Op::Let { .. } => Self { fill: true, limit: false },
            Op::Aggregate { groups, .. } => Self { fill: true, limit: !groups.is_empty() },
            Op::ColumnTable { expr: Expr::Parameter { .. }, .. } => Self { fill: false, limit: true },
            Op::Join { kind, condition, .. } => {
                let limit = matches!(kind, JoinKind::Left | JoinKind::Right | JoinKind::Full | JoinKind::Single | JoinKind::Semi | JoinKind::Anti);
                let fill = kind != JoinKind::Cross && condition.as_ref().is_some_and(|condition| {
                    let direct = matches!(node.children(), [left, right]
                        if is_scan(left) && is_scan(right) && direct_join(left, right, condition));
                    nested || !direct
                });
                Self { fill, limit }
            }
            Op::Sort { order_by, .. } | Op::SortLimit { order_by, .. } => Self {
                fill: false,
                limit: order_by.len() > 1 && order_by.iter().any(|key| !matches!(key.expr, Expr::Column { .. })),
            },
            Op::Project { expressions, .. } | Op::Rename { expressions, .. } | Op::Extend { expressions, .. } => {
                let limit = expressions.iter().any(|named| !rtdb_eval::is_compute_expr(&named.expr));
                Self { fill: limit && !node.children().first().is_some_and(|child| is_scan(child)), limit }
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
                    || !((left.schema().get(*a).is_some() && right.schema().get(*b).is_some())
                        || (right.schema().get(*a).is_some() && left.schema().get(*b).is_some()))
                {
                    return false;
                }
            }
            _ => return false,
        }
    }
    true
}
