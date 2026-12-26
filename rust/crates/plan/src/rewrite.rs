use std::sync::Arc;

use crate::{ColumnId, Relation, RelationNode};
use crate::rules_step::{Mapped, changed_child, changed_pair, highest_column};
use rtdb_value::error::Result;

/// The relation over the inputs that `f` gives, which have the columns of the old ones.
pub fn with_children(relation: &Arc<Relation>, f: impl FnMut(&Arc<Relation>) -> Result<Arc<Relation>>) -> Result<Arc<Relation>> {
    match over_children(relation, f)? {
        Some(node) => Ok(Arc::new(Relation::new(relation.schema().clone(), node)?)),
        None => Ok(Arc::clone(relation)),
    }
}

/// The operator of the relation over the inputs that `f` gives, or `None` where each of them is the old one.
pub fn over_children(relation: &Relation, mut f: impl FnMut(&Arc<Relation>) -> Result<Arc<Relation>>) -> Result<Option<RelationNode>> {
    let mut map = |child: &Arc<Relation>| -> Result<Mapped<Arc<Relation>>> {
        let mapped = f(child)?;
        Ok(Mapped { reused: Arc::ptr_eq(&mapped, child), child: mapped })
    };
    let node = match relation.node() {
        RelationNode::Values { .. } | RelationNode::LiteralPages { .. } | RelationNode::ArrowLiteralPages { .. } | RelationNode::List { .. }
        | RelationNode::ColumnTable { .. } | RelationNode::Scan(_) | RelationNode::Reference { .. } => return Ok(None),
        RelationNode::Ordinality { input, field, scope } => {
            let Some(input) = changed_child(map(input)?) else { return Ok(None) };
            RelationNode::Ordinality { input, field: field.clone(), scope: *scope }
        }
        RelationNode::Project { input, expressions } => {
            let Some(input) = changed_child(map(input)?) else { return Ok(None) };
            RelationNode::Project { input, expressions: expressions.clone() }
        }
        RelationNode::Extend { input, expressions } => {
            let Some(input) = changed_child(map(input)?) else { return Ok(None) };
            RelationNode::Extend { input, expressions: expressions.clone() }
        }
        RelationNode::Rename { input, prefix, expressions } => {
            let Some(input) = changed_child(map(input)?) else { return Ok(None) };
            RelationNode::Rename { input, prefix: prefix.clone(), expressions: expressions.clone() }
        }
        RelationNode::Let { binding, body } => {
            let Some(body) = changed_child(map(body)?) else { return Ok(None) };
            RelationNode::Let { binding: Arc::clone(binding), body }
        }
        RelationNode::Filter { input, predicate } => {
            let Some(input) = changed_child(map(input)?) else { return Ok(None) };
            RelationNode::Filter { input, predicate: predicate.clone() }
        }
        RelationNode::Join { left, right, kind, condition } => {
            let Some((left, right)) = changed_pair(map(left)?, map(right)?) else { return Ok(None) };
            RelationNode::Join { left, right, kind: *kind, condition: condition.clone() }
        }
        RelationNode::Apply { input, dependent, arguments, kind, output } => {
            let Some((input, dependent)) = changed_pair(map(input)?, map(dependent)?) else { return Ok(None) };
            RelationNode::Apply { input, dependent, arguments: arguments.clone(), kind: *kind, output: output.clone() }
        }
        RelationNode::Mark { input, dependent, arguments, condition, comparison, output } => {
            let Some((input, dependent)) = changed_pair(map(input)?, map(dependent)?) else { return Ok(None) };
            RelationNode::Mark { input, dependent, arguments: arguments.clone(), condition: condition.clone(), comparison: comparison.clone(), output: output.clone() }
        }
        RelationNode::Aggregate { input, groups, aggregates } => {
            let Some(input) = changed_child(map(input)?) else { return Ok(None) };
            RelationNode::Aggregate { input, groups: groups.clone(), aggregates: aggregates.clone() }
        }
        RelationNode::Window { input, partition_by, order_by, expressions } => {
            let Some(input) = changed_child(map(input)?) else { return Ok(None) };
            RelationNode::Window { input, partition_by: partition_by.clone(), order_by: order_by.clone(), expressions: expressions.clone() }
        }
        RelationNode::Sort { input, order_by } => {
            let Some(input) = changed_child(map(input)?) else { return Ok(None) };
            RelationNode::Sort { input, order_by: order_by.clone() }
        }
        RelationNode::SortLimit { input, order_by, offset, fetch } => {
            let Some(input) = changed_child(map(input)?) else { return Ok(None) };
            RelationNode::SortLimit { input, order_by: order_by.clone(), offset: offset.clone(), fetch: fetch.clone() }
        }
        RelationNode::Limit { input, offset, fetch } => {
            let Some(input) = changed_child(map(input)?) else { return Ok(None) };
            RelationNode::Limit { input, offset: offset.clone(), fetch: fetch.clone() }
        }
        RelationNode::Distinct { input } => {
            let Some(input) = changed_child(map(input)?) else { return Ok(None) };
            RelationNode::Distinct { input }
        }
        RelationNode::Set { left, right, operator, all } => {
            let Some((left, right)) = changed_pair(map(left)?, map(right)?) else { return Ok(None) };
            RelationNode::Set { left, right, operator: *operator, all: *all }
        }
        RelationNode::Unnest { input, expr, element, ordinality, outer } => {
            let Some(input) = changed_child(map(input)?) else { return Ok(None) };
            RelationNode::Unnest { input, expr: expr.clone(), element: element.clone(), ordinality: ordinality.clone(), outer: *outer }
        }
        RelationNode::PatchGaps { input, iid, valid_from, valid_to, document, from, to } => {
            let Some(input) = changed_child(map(input)?) else { return Ok(None) };
            RelationNode::PatchGaps { input, iid: *iid, valid_from: *valid_from, valid_to: *valid_to, document: *document, from: *from, to: *to }
        }
        RelationNode::Effect { input, dispatch, args, output } => {
            let Some(input) = changed_child(map(input)?) else { return Ok(None) };
            RelationNode::Effect { input, dispatch: dispatch.clone(), args: args.clone(), output: output.clone() }
        }
    };
    Ok(Some(node))
}

/// Column ids no field or expression of the plan uses, for the columns the optimizer adds.
pub struct Ids(u32);

impl Ids {
    pub fn after(relation: &Relation) -> Result<Self> {
        let mut highest = 0;
        for relation in relation.nodes() {
            let ids = relation.schema().fields().iter().map(|field| field.id.0)
                .chain(relation.expressions().into_iter().flat_map(|expression| expression.referenced_columns()).map(|id| id.0));
            highest = ids.fold(highest, highest_column);
        }
        Ok(Self(rtdb_value::counter::next_u32(highest, exhausted)?))
    }
    pub fn next(&mut self) -> Result<ColumnId> {
        let id = ColumnId(self.0);
        self.0 = rtdb_value::counter::next_u32(self.0, exhausted)?;
        Ok(id)
    }
}

pub(crate) fn exhausted() -> rtdb_value::error::Anomaly { rtdb_value::error::Anomaly::from_code(crate::errors::QUERY_TOO_LARGE, "Column identifier space is exhausted") }

#[cfg(test)]
mod tests {
    use super::*;
    use crate::JoinKind;

    #[test]
    fn a_rewrite_keeps_the_unchanged_side_and_only_reuses_an_unchanged_parent() {
        let left = Arc::new(Relation::unit());
        let right = Arc::new(Relation::unit());
        let join = Arc::new(Relation::join(left.clone(), right.clone(), JoinKind::Cross, None).unwrap());
        for (change_left, change_right) in [(false, false), (true, false), (false, true), (true, true)] {
            let mut visits = Vec::new();
            let mapped = with_children(&join, |child| {
                let first = Arc::ptr_eq(child, &left);
                visits.push(first);
                let change = if first { change_left } else { change_right };
                Ok(if change { Arc::new(Relation::unit()) } else { child.clone() })
            }).unwrap();
            assert_eq!(visits, [true, false]);
            assert_eq!(Arc::ptr_eq(&join, &mapped), !change_left && !change_right);
            let RelationNode::Join { left: a, right: b, .. } = mapped.node() else { panic!() };
            assert_eq!(Arc::ptr_eq(&left, a), !change_left);
            assert_eq!(Arc::ptr_eq(&right, b), !change_right);
        }
    }

    #[test]
    fn a_fresh_column_never_wraps_or_reuses_the_highest_seen_id() {
        assert_eq!([7, 3, 5].into_iter().fold(0, highest_column), 7);
        let mut ids = Ids(u32::MAX - 1);
        assert_eq!(ids.next().unwrap(), ColumnId(u32::MAX - 1));
        assert!(ids.next().is_err());
        assert!(ids.next().is_err());
        assert_eq!(ids.0, u32::MAX);
    }
}
