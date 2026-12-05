use rtdb_value::error::Result;

use crate::{BinaryOp, Expr, Field, Relation, RelationNode, Scan, Schema};

/// The one scan whose rows the probe side passes on unmerged, if it is one.
pub fn probe_scan(mut relation: &Relation) -> Option<&Scan> {
    loop {
        relation = match relation.node() {
            RelationNode::Scan(scan) => return Some(scan),
            RelationNode::Filter { input, .. } | RelationNode::Project { input, .. }
            | RelationNode::Rename { input, .. } | RelationNode::Extend { input, .. } => input,
            _ => return None,
        };
    }
}

pub fn join_key_bound(expr: &Expr) -> usize {
    match expr {
        Expr::Binary { op: BinaryOp::And, left, right } => join_key_bound(left).saturating_add(join_key_bound(right)),
        _ => 1,
    }
}

pub fn visit_join_keys(expr: &Expr, build: &Schema, probe: &Schema,
    mut accept: impl FnMut(&Expr, &Field) -> Result<bool>,
) -> Result<()> {
    fn visit(expr: &Expr, build: &Schema, probe: &Schema,
        accept: &mut impl FnMut(&Expr, &Field) -> Result<bool>,
    ) -> Result<()> {
        match expr {
            Expr::Binary { op: BinaryOp::And, left, right } => {
                visit(left, build, probe, accept)?;
                visit(right, build, probe, accept)?;
            }
            Expr::Binary { op: BinaryOp::Eq, left, right } => {
                for (expression, candidate) in [(left.as_ref(), right.as_ref()), (right.as_ref(), left.as_ref())] {
                    let Expr::Column { id, .. } = candidate else { continue; };
                    let Some(field) = probe.get(*id) else { continue; };
                    let columns = expression.referenced_columns();
                    if columns.is_empty() || columns.iter().any(|id| build.get(*id).is_none()) { continue; }
                    if accept(expression, field)? { break; }
                }
            }
            _ => {}
        }
        Ok(())
    }
    visit(expr, build, probe, &mut accept)
}
