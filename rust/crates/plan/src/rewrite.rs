use std::sync::Arc;

use crate::{ColumnId, Relation, RelationNode};
use crate::rules_step::highest_column;
use rtdb_value::error::Result;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod edges;

/// The relation over the inputs that `f` gives, which have the columns of the old ones.
pub fn with_children(relation: &Arc<Relation>, f: impl FnMut(&Arc<Relation>) -> Result<Arc<Relation>>) -> Result<Arc<Relation>> {
    edges::parent_step(over_children(relation, f), || Arc::clone(relation), |node| {
        Relation::new(relation.schema().clone(), node).map(Arc::new)
    })
}

/// The operator of the relation over the inputs that `f` gives, or `None` where each of them is the old one.
#[allow(clippy::expect_used, reason = "The rewrite maps each edge of this same node without changing its arity.")]
pub fn over_children(relation: &Relation, mut f: impl FnMut(&Arc<Relation>) -> Result<Arc<Relation>>) -> Result<Option<RelationNode>> {
    let node = relation.node();
    let mapped = edges::map_inputs_step(&mut f, node.rewrite_inputs_step(), |rewrite, child| -> Result<_> {
        let mapped = edges::mapped_child_step(rewrite(child), |next| Arc::ptr_eq(next, child))?;
        Ok((rewrite, mapped))
    });
    edges::install_step(mapped, |edges| {
        node.clone().rewrite_step(edges).expect("mapped edges retain the rewrite arity of this operator")
    })
}

/// Fresh ids and column pruning both account for local and correlated reads.
pub(crate) fn visit_references(node: &Relation, mut read: impl FnMut(ColumnId)) {
    node.for_each_expression(|expression| expression.visit_column_ids(true, &mut read));
}

/// Column ids no field or expression of the plan uses, for the columns the optimizer adds.
pub struct Ids(u32);

impl Ids {
    pub fn after(relation: &Relation) -> Result<Self> {
        first_fresh_step(&relation.nodes(), |node| {
            let mut high = highest_node_step(node.schema().fields(), |field| field.id.0);
            visit_references(node, |id| high = highest_column(high, id.0));
            high
        }, exhausted).map(Self)
    }
    pub fn next(&mut self) -> Result<ColumnId> {
        issue_column_step(&mut self.0, exhausted).map(ColumnId)
    }
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn node_covered<T, F: Fn(&T) -> u32>(read: F, node: T, out: u32) -> bool {
    exists|seen: u32| #[trigger] read.ensures((&node,), seen) && seen <= out
}
}

/// The same bound covers the nodes in a plan and the fields in each schema.
/// A nonzero bound must come from the supplied slice.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the node index.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: int| 0 <= i < nodes@.len() ==> #[trigger] read.requires((&nodes@[i],)),
    ensures
        forall|i: int| 0 <= i < nodes@.len() ==> node_covered(read, #[trigger] nodes@[i], out),
        out == 0 || exists|i: int| 0 <= i < nodes@.len() && #[trigger] read.ensures((&nodes@[i],), out),
))]
fn highest_node_step<T, F: Fn(&T) -> u32>(nodes: &[T], read: F) -> u32 {
    let mut highest = 0u32;
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= nodes@.len(),
            forall|i: int| 0 <= i < nodes@.len() ==> #[trigger] read.requires((&nodes@[i],)),
            forall|i: int| 0 <= i < at ==> node_covered(read, #[trigger] nodes@[i], highest),
            highest == 0 || exists|i: int| 0 <= i < at && #[trigger] read.ensures((&nodes@[i],), highest),
        decreases nodes@.len() - at,
    ))]
    while at < nodes.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost prev = highest;
            let ghost idx: int = at as int;
        }
        let seen = read(&nodes[at]);
        highest = highest_column(highest, seen);
        at += 1;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < at implies node_covered(read, #[trigger] nodes@[i], highest) by {
                if i < idx {
                    assert(node_covered(read, nodes@[i], prev));
                    let s = choose|s: u32| read.ensures((&nodes@[i],), s) && s <= prev;
                    assert(read.ensures((&nodes@[i],), s) && s <= highest);
                } else {
                    assert(read.ensures((&nodes@[idx],), seen) && seen <= highest);
                }
            };
        }
    }
    highest
}

/// Start one past the highest node bound, or at one for a plan without columns.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|i: int| 0 <= i < nodes@.len() ==> #[trigger] read.requires((&nodes@[i],)),
        call_requires(refuse, ()),
    ensures match out {
        Ok(next) => next > 0
            && (forall|i: int| 0 <= i < nodes@.len() ==> node_covered(read, #[trigger] nodes@[i], (next - 1) as u32))
            && (next == 1 || exists|i: int| 0 <= i < nodes@.len()
                && #[trigger] read.ensures((&nodes@[i],), (next - 1) as u32)),
        Err(error) => call_ensures(refuse, (), error)
            && exists|i: int| 0 <= i < nodes@.len() && #[trigger] read.ensures((&nodes@[i],), u32::MAX),
    },
))]
fn first_fresh_step<T, E, F: Fn(&T) -> u32, R: FnOnce() -> E>(
    nodes: &[T], read: F, refuse: R,
) -> std::result::Result<u32, E> {
    let highest = highest_node_step(nodes, read);
    rtdb_storage_encoding::counter::next_u32(highest, refuse)
}

/// Issue the current column only if its successor can be reserved.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(refuse, ()),
    ensures match out {
        Ok(id) => id == *old(next) && *final(next) == id + 1,
        Err(error) => *old(next) == u32::MAX && *final(next) == *old(next) && call_ensures(refuse, (), error),
    },
))]
pub(crate) fn issue_column_step<E, F: FnOnce() -> E>(next: &mut u32, refuse: F) -> std::result::Result<u32, E> {
    let id = *next;
    *next = rtdb_storage_encoding::counter::next_u32(id, refuse)?;
    Ok(id)
}

pub(crate) fn exhausted() -> rtdb_value::error::Anomaly { rtdb_value::error::Anomaly::from_code(crate::errors::QUERY_TOO_LARGE, "Column identifier space is exhausted") }

#[cfg(test)]
mod tests {
    use super::*;
    use crate::JoinKind;

    #[test]
    fn reusing_the_only_child_preserves_the_parent() {
        let input = Arc::new(Relation::unit());
        let parent = Arc::new(input.limit(None, Some(crate::Expr::Literal(rtdb_storage_encoding::value::Value::I64(1)))).unwrap());
        let unchanged = with_children(&parent, |child| Ok(child.clone())).unwrap();
        assert!(Arc::ptr_eq(&parent, &unchanged));
    }

    #[test]
    fn rewriting_a_unary_parent_installs_the_exact_replacement() {
        let input = Arc::new(Relation::unit());
        let parent = Arc::new(input.clone().limit(None, Some(crate::Expr::Literal(rtdb_storage_encoding::value::Value::I64(1)))).unwrap());
        let replacement = Arc::new(Relation::unit());
        let rewritten = with_children(&parent, |child| {
            assert!(Arc::ptr_eq(child, &input));
            Ok(Arc::clone(&replacement))
        }).unwrap();
        assert!(!Arc::ptr_eq(&parent, &rewritten));
        assert!(matches!(rewritten.children().as_slice(), [only] if Arc::ptr_eq(only, &replacement)));
    }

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
    fn a_refused_right_child_aborts_a_changed_left_rewrite() {
        let left = Arc::new(Relation::unit());
        let right = Arc::new(Relation::unit());
        let parent = Arc::new(Relation::join(left.clone(), right.clone(), JoinKind::Cross, None).unwrap());
        let mut visited = Vec::new();
        let result = with_children(&parent, |child| {
            visited.push(Arc::clone(child));
            if Arc::ptr_eq(child, &left) { Ok(Arc::new(Relation::unit())) } else { Err(exhausted()) }
        });
        assert!(matches!(result, Err(error) if error.code == crate::errors::QUERY_TOO_LARGE));
        assert!(matches!(visited.as_slice(), [a, b] if Arc::ptr_eq(a, &left) && Arc::ptr_eq(b, &right)));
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
    fn pruning_keeps_nested_row_copy_fields_and_drops_other_projection_outputs() {
        use crate::{Binder, Expr, NamedExpr};
        use rtdb_storage_encoding::value::Value;

        let mut binder = Binder::default();
        let literal = Expr::Literal(Value::I64(7));
        let kept = binder.field("kept", None, literal.data_type()).unwrap();
        let unused = binder.field("unused", None, literal.data_type()).unwrap();
        let input = Arc::new(Relation::unit()).project(vec![
            NamedExpr { field: kept.clone(), expr: literal.clone() }, NamedExpr { field: unused, expr: literal },
        ]).unwrap();
        let expr = Expr::List(vec![Expr::RowCopy(vec![kept.clone()])]);
        let field = binder.field("docs", None, expr.data_type()).unwrap();
        let projected = Arc::new(input).project(vec![NamedExpr { field, expr }]).unwrap();
        let plan = crate::optimize::prepare(Arc::new(projected), true).unwrap();
        let crate::RelationNode::Project { input, .. } = plan.node() else { panic!("expected projection") };
        assert_eq!(input.schema().fields(), &[kept]);
    }

    #[test]
    fn fresh_columns_account_for_references_outside_the_local_schema() {
        use rtdb_storage_encoding::logical::{LogicalType, ScalarType};
        let predicate = crate::Expr::Correlated {
            depth: 1, id: ColumnId(8), data_type: LogicalType::Scalar(ScalarType::Bool),
        };
        assert!(predicate.referenced_columns().is_empty());
        let filtered = Arc::new(Relation::unit()).filter(predicate).unwrap();
        assert_eq!(Ids::after(&filtered).unwrap().next().unwrap(), ColumnId(9));
    }

    #[test]
    fn the_first_fresh_slot_follows_the_maximum_or_reports_exhaustion() {
        let first = |ids: &[u32]| first_fresh_step(ids, |id| *id, || 7);
        assert_eq!(first(&[]), Ok(1));
        assert_eq!(first(&[0]), Ok(1));
        assert_eq!(first(&[2, 9, 3]), Ok(10));
        assert_eq!(first(&[u32::MAX - 1]), Ok(u32::MAX));
        assert_eq!(first(&[u32::MAX, 1]), Err(7));
    }

    #[test]
    fn issuing_a_column_returns_the_old_slot_and_preserves_a_refusal() {
        let mut next = u32::MAX - 1;
        assert_eq!(issue_column_step(&mut next, || -> u8 { panic!() }), Ok(u32::MAX - 1));
        assert_eq!(next, u32::MAX);
        assert_eq!(issue_column_step(&mut next, || 7), Err(7));
        assert_eq!(next, u32::MAX);
    }

    #[test]
    fn a_fresh_column_never_wraps_or_reuses_the_highest_seen_id() {
        assert_eq!(highest_node_step(&[] as &[u32], |_| panic!()), 0);
        assert_eq!(highest_node_step(&[7, 3, 5], |id| *id), 7);
        assert_eq!(highest_node_step(&[1, u32::MAX, 2], |id| *id), u32::MAX);
        let fields = [Box::new(4u32), Box::new(11), Box::new(2)];
        assert_eq!(highest_node_step(&fields, |field| **field), 11);
        let mut ids = Ids(u32::MAX - 1);
        assert_eq!(ids.next().unwrap(), ColumnId(u32::MAX - 1));
        assert!(ids.next().is_err());
        assert!(ids.next().is_err());
        assert_eq!(ids.0, u32::MAX);
    }
}
