use std::sync::Arc;

use crate::{ColumnId, Relation, RelationNode};
use rtdb_value::error::Result;

pub fn with_children(relation: &Arc<Relation>, mut f: impl FnMut(&Arc<Relation>) -> Result<Arc<Relation>>) -> Result<Arc<Relation>> {
    let mut changed = false;
    let mut map = |child: &Arc<Relation>| -> Result<Arc<Relation>> {
        let mapped = f(child)?;
        changed |= !Arc::ptr_eq(&mapped, child);
        Ok(mapped)
    };
    let node = match relation.node() {
        RelationNode::Values { .. } | RelationNode::LiteralPages { .. } | RelationNode::ArrowLiteralPages { .. } | RelationNode::List { .. }
        | RelationNode::ColumnTable { .. } | RelationNode::Scan(_) | RelationNode::Reference { .. } => return Ok(Arc::clone(relation)),
        RelationNode::Ordinality { input, field, scope } => RelationNode::Ordinality { input: map(input)?, field: field.clone(), scope: *scope },
        RelationNode::Project { input, expressions } => RelationNode::Project { input: map(input)?, expressions: expressions.clone() },
        RelationNode::Extend { input, expressions } => RelationNode::Extend { input: map(input)?, expressions: expressions.clone() },
        RelationNode::Rename { input, prefix, expressions } => RelationNode::Rename { input: map(input)?, prefix: prefix.clone(), expressions: expressions.clone() },
        RelationNode::Let { binding, body } => RelationNode::Let { binding: Arc::clone(binding), body: map(body)? },
        RelationNode::Filter { input, predicate } => RelationNode::Filter { input: map(input)?, predicate: predicate.clone() },
        RelationNode::Join { left, right, kind, condition } => RelationNode::Join { left: map(left)?, right: map(right)?, kind: *kind, condition: condition.clone() },
        RelationNode::Apply { input, dependent, arguments, kind, output } => RelationNode::Apply {
            input: map(input)?, dependent: map(dependent)?, arguments: arguments.clone(), kind: *kind, output: output.clone(),
        },
        RelationNode::Mark { input, dependent, arguments, condition, comparison, output } => RelationNode::Mark {
            input: map(input)?, dependent: map(dependent)?, arguments: arguments.clone(), condition: condition.clone(), comparison: comparison.clone(), output: output.clone(),
        },
        RelationNode::Aggregate { input, groups, aggregates } => RelationNode::Aggregate { input: map(input)?, groups: groups.clone(), aggregates: aggregates.clone() },
        RelationNode::Window { input, partition_by, order_by, expressions } => RelationNode::Window {
            input: map(input)?, partition_by: partition_by.clone(), order_by: order_by.clone(), expressions: expressions.clone(),
        },
        RelationNode::Sort { input, order_by } => RelationNode::Sort { input: map(input)?, order_by: order_by.clone() },
        RelationNode::SortLimit { input, order_by, offset, fetch } => RelationNode::SortLimit {
            input: map(input)?, order_by: order_by.clone(), offset: offset.clone(), fetch: fetch.clone(),
        },
        RelationNode::Limit { input, offset, fetch } => RelationNode::Limit { input: map(input)?, offset: offset.clone(), fetch: fetch.clone() },
        RelationNode::Distinct { input } => RelationNode::Distinct { input: map(input)? },
        RelationNode::Set { left, right, operator, all } => RelationNode::Set { left: map(left)?, right: map(right)?, operator: *operator, all: *all },
        RelationNode::Unnest { input, expr, element, ordinality, outer } => RelationNode::Unnest {
            input: map(input)?, expr: expr.clone(), element: element.clone(), ordinality: ordinality.clone(), outer: *outer,
        },
        RelationNode::PatchGaps { input, iid, valid_from, valid_to, document, from, to } => RelationNode::PatchGaps {
            input: map(input)?, iid: *iid, valid_from: *valid_from, valid_to: *valid_to, document: *document, from: *from, to: *to,
        },
        RelationNode::Effect { input, dispatch, args, output } => RelationNode::Effect {
            input: map(input)?, dispatch: dispatch.clone(), args: args.clone(), output: output.clone(),
        },
    };
    if !changed { return Ok(Arc::clone(relation)); }
    Ok(Arc::new(Relation::new(relation.schema().clone(), node)?))
}

/// Column ids no field or expression of the plan uses, for the columns the optimizer adds.
pub struct Ids(u32);

impl Ids {
    pub fn after(relation: &Relation) -> Result<Self> {
        let mut highest = 0;
        let mut pending = vec![relation];
        while let Some(relation) = pending.pop() {
            let ids = relation.schema().fields().iter().map(|field| field.id.0)
                .chain(relation.expressions().into_iter().flat_map(|expression| expression.referenced_columns()).map(|id| id.0));
            highest = ids.fold(highest, u32::max);
            pending.extend(relation.children().into_iter().map(Arc::as_ref));
        }
        highest.checked_add(1).map(Self).ok_or_else(exhausted)
    }
    pub fn next(&mut self) -> Result<ColumnId> {
        let id = ColumnId(self.0);
        self.0 = self.0.checked_add(1).ok_or_else(exhausted)?;
        Ok(id)
    }
}

fn exhausted() -> rtdb_value::error::Anomaly { rtdb_value::error::Anomaly::from_code(crate::errors::QUERY_TOO_LARGE, "Column identifier space is exhausted") }
