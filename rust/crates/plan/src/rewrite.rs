use std::sync::Arc;

use crate::{ColumnId, Relation, RelationNode};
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
    let mut changed = false;
    let mut map = |child: &Arc<Relation>| -> Result<Arc<Relation>> {
        let mapped = f(child)?;
        changed |= !Arc::ptr_eq(&mapped, child);
        Ok(mapped)
    };
    let node = match relation.node() {
        RelationNode::Values { .. } | RelationNode::LiteralPages { .. } | RelationNode::ArrowLiteralPages { .. } | RelationNode::List { .. }
        | RelationNode::ColumnTable { .. } | RelationNode::Scan(_) | RelationNode::Reference { .. } => return Ok(None),
        RelationNode::Ordinality { input, field, scope } => {
            let input = map(input)?;
            if !changed { return Ok(None); }
            RelationNode::Ordinality { input, field: field.clone(), scope: *scope }
        }
        RelationNode::Project { input, expressions } => {
            let input = map(input)?;
            if !changed { return Ok(None); }
            RelationNode::Project { input, expressions: expressions.clone() }
        }
        RelationNode::Extend { input, expressions } => {
            let input = map(input)?;
            if !changed { return Ok(None); }
            RelationNode::Extend { input, expressions: expressions.clone() }
        }
        RelationNode::Rename { input, prefix, expressions } => {
            let input = map(input)?;
            if !changed { return Ok(None); }
            RelationNode::Rename { input, prefix: prefix.clone(), expressions: expressions.clone() }
        }
        RelationNode::Let { binding, body } => {
            let body = map(body)?;
            if !changed { return Ok(None); }
            RelationNode::Let { binding: Arc::clone(binding), body }
        }
        RelationNode::Filter { input, predicate } => {
            let input = map(input)?;
            if !changed { return Ok(None); }
            RelationNode::Filter { input, predicate: predicate.clone() }
        }
        RelationNode::Join { left, right, kind, condition } => {
            let left = map(left)?;
            let right = map(right)?;
            if !changed { return Ok(None); }
            RelationNode::Join { left, right, kind: *kind, condition: condition.clone() }
        }
        RelationNode::Apply { input, dependent, arguments, kind, output } => {
            let input = map(input)?;
            let dependent = map(dependent)?;
            if !changed { return Ok(None); }
            RelationNode::Apply { input, dependent, arguments: arguments.clone(), kind: *kind, output: output.clone() }
        }
        RelationNode::Mark { input, dependent, arguments, condition, comparison, output } => {
            let input = map(input)?;
            let dependent = map(dependent)?;
            if !changed { return Ok(None); }
            RelationNode::Mark { input, dependent, arguments: arguments.clone(), condition: condition.clone(), comparison: comparison.clone(), output: output.clone() }
        }
        RelationNode::Aggregate { input, groups, aggregates } => {
            let input = map(input)?;
            if !changed { return Ok(None); }
            RelationNode::Aggregate { input, groups: groups.clone(), aggregates: aggregates.clone() }
        }
        RelationNode::Window { input, partition_by, order_by, expressions } => {
            let input = map(input)?;
            if !changed { return Ok(None); }
            RelationNode::Window { input, partition_by: partition_by.clone(), order_by: order_by.clone(), expressions: expressions.clone() }
        }
        RelationNode::Sort { input, order_by } => {
            let input = map(input)?;
            if !changed { return Ok(None); }
            RelationNode::Sort { input, order_by: order_by.clone() }
        }
        RelationNode::SortLimit { input, order_by, offset, fetch } => {
            let input = map(input)?;
            if !changed { return Ok(None); }
            RelationNode::SortLimit { input, order_by: order_by.clone(), offset: offset.clone(), fetch: fetch.clone() }
        }
        RelationNode::Limit { input, offset, fetch } => {
            let input = map(input)?;
            if !changed { return Ok(None); }
            RelationNode::Limit { input, offset: offset.clone(), fetch: fetch.clone() }
        }
        RelationNode::Distinct { input } => {
            let input = map(input)?;
            if !changed { return Ok(None); }
            RelationNode::Distinct { input }
        }
        RelationNode::Set { left, right, operator, all } => {
            let left = map(left)?;
            let right = map(right)?;
            if !changed { return Ok(None); }
            RelationNode::Set { left, right, operator: *operator, all: *all }
        }
        RelationNode::Unnest { input, expr, element, ordinality, outer } => {
            let input = map(input)?;
            if !changed { return Ok(None); }
            RelationNode::Unnest { input, expr: expr.clone(), element: element.clone(), ordinality: ordinality.clone(), outer: *outer }
        }
        RelationNode::PatchGaps { input, iid, valid_from, valid_to, document, from, to } => {
            let input = map(input)?;
            if !changed { return Ok(None); }
            RelationNode::PatchGaps { input, iid: *iid, valid_from: *valid_from, valid_to: *valid_to, document: *document, from: *from, to: *to }
        }
        RelationNode::Effect { input, dispatch, args, output } => {
            let input = map(input)?;
            if !changed { return Ok(None); }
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
            highest = ids.fold(highest, u32::max);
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
