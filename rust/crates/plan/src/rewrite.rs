use std::sync::Arc;

use crate::node_walk::ChildInputs;
use crate::{ColumnId, Relation, RelationNode};
use crate::rules_step::{Mapped, highest_column};
use rtdb_value::error::Result;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod edges {
    use crate::node_walk::ChildInputs;
    use crate::rules_step::{Mapped, changed_child, changed_pair};
    #[cfg(verus_keep_ghost)]
    use vstd::prelude::*;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match inputs {
            ChildInputs::Leaf => out is None,
            ChildInputs::One(input) => out == if input.reused { None } else { Some(ChildInputs::One(input.child)) },
            ChildInputs::Pair(left, right) => out == if left.reused && right.reused {
                None
            } else {
                Some(ChildInputs::Pair(left.child, right.child))
            },
        },
    ))]
    pub(super) fn changed_inputs_step<T>(inputs: ChildInputs<Mapped<T>>) -> Option<ChildInputs<T>> {
        match inputs {
            ChildInputs::Leaf => None,
            ChildInputs::One(input) => match changed_child(input) {
                Some(child) => Some(ChildInputs::One(child)),
                None => None,
            },
            ChildInputs::Pair(left, right) => match changed_pair(left, right) {
                Some((first, second)) => Some(ChildInputs::Pair(first, second)),
                None => None,
            },
        }
    }
}

/// The relation over the inputs that `f` gives, which have the columns of the old ones.
pub fn with_children(relation: &Arc<Relation>, f: impl FnMut(&Arc<Relation>) -> Result<Arc<Relation>>) -> Result<Arc<Relation>> {
    match over_children(relation, f)? {
        Some(node) => Ok(Arc::new(Relation::new(relation.schema().clone(), node)?)),
        None => Ok(Arc::clone(relation)),
    }
}

/// The operator of the relation over the inputs that `f` gives, or `None` where each of them is the old one.
#[allow(clippy::expect_used, reason = "The rewrite maps each edge of this same node without changing its arity.")]
pub fn over_children(relation: &Relation, mut f: impl FnMut(&Arc<Relation>) -> Result<Arc<Relation>>) -> Result<Option<RelationNode>> {
    let mut map = |child: &Arc<Relation>| -> Result<Mapped<Arc<Relation>>> {
        let mapped = f(child)?;
        Ok(Mapped { reused: Arc::ptr_eq(&mapped, child), child: mapped })
    };
    let node = relation.node();
    let mapped = match node.rewrite_inputs_step() {
        ChildInputs::Leaf => ChildInputs::Leaf,
        ChildInputs::One(child) => ChildInputs::One(map(child)?),
        ChildInputs::Pair(left, right) => ChildInputs::Pair(map(left)?, map(right)?),
    };
    let changes = edges::changed_inputs_step(mapped);
    Ok(changes.map(|edges| node.clone().rewrite_step(edges)
        .expect("mapped edges retain the rewrite arity of this operator")))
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
    fn rewriting_a_let_visits_only_its_body_and_keeps_the_definition() {
        let binding = Arc::new(crate::MaterializedBinding { name: "x".into(), relation: Arc::new(Relation::unit()) });
        let body = Arc::new(Relation::unit());
        let plan = Relation::new(crate::Schema::default(), RelationNode::Let {
            binding: binding.clone(), body: body.clone(),
        }).unwrap();
        let replacement = Arc::new(Relation::unit());
        let mut visits = 0;
        let result = over_children(&plan, |child| {
            assert!(Arc::ptr_eq(child, &body));
            visits += 1;
            Ok(replacement.clone())
        }).unwrap();
        assert_eq!(visits, 1);
        let Some(RelationNode::Let { binding: kept, body: rewritten }) = result else { panic!() };
        assert!(Arc::ptr_eq(&kept, &binding));
        assert!(Arc::ptr_eq(&rewritten, &replacement));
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
