use rtdb_value::error::Result;

use crate::{BinaryOp, Expr, Field, NamedExpr, PhysicalOperator, Relation, RelationNode, Scan, Schema};
use crate::{backfill::passes_rows, join_push::filter_passes};

/// The key filters of a join above that one input of an operator may use.
pub enum FilterCarry<'a> {
    Nothing,
    /// Those on the columns that the input itself has.
    Same,
    /// Those on columns that these expressions copy from the input.
    Renamed(&'a [NamedExpr]),
}

/// Which key filters pass from an operator's output to its input `child`.
///
/// Such a filter leaves out rows that cannot meet an equality of a join above. It passes where the rows of the operator
/// that can still meet it are the same without those rows (Lean `Semantics.filter_beneath` and its instances). A
/// condition, a list or a total that fails only on rows left out raises nothing. `join_push::filter_passes` decides it
/// for a join. A row bound, a window, a row number and a mark read rows for the sake of other rows. A group is left out
/// whole, because the filter answers for the group key up to equality.
pub fn filter_carry<'a>(operator: &PhysicalOperator<'a>, child: usize) -> FilterCarry<'a> {
    use PhysicalOperator as Op;
    match operator {
        Op::Join { kind, .. } if filter_passes(*kind, child == 0) => FilterCarry::Same,
        Op::Filter { .. } | Op::Sort { .. } | Op::Distinct | Op::Set { .. } | Op::Unnest { .. }
        | Op::SortLimit { offset: None, fetch: None, .. } => FilterCarry::Same,
        Op::Extend { expressions } if expressions.iter().all(NamedExpr::is_positional) => FilterCarry::Same,
        Op::Project { expressions } | Op::Rename { expressions, .. } if passes_rows(expressions) => {
            FilterCarry::Renamed(expressions)
        }
        Op::Aggregate { groups, .. } => FilterCarry::Renamed(groups),
        Op::Join { .. } | Op::SortLimit { .. } | Op::Extend { .. } | Op::Project { .. } | Op::Rename { .. }
        | Op::Limit { .. } | Op::Window { .. } | Op::Ordinality { .. } | Op::Mark { .. } | Op::Apply { .. }
        | Op::Let { .. } | Op::Effect { .. } | Op::PatchGaps { .. }
        | Op::Values { .. } | Op::LiteralPages { .. } | Op::ArrowLiteralPages { .. } | Op::List { .. }
        | Op::ColumnTable { .. } | Op::Scan { .. } | Op::Reference { .. } => FilterCarry::Nothing,
    }
}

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
