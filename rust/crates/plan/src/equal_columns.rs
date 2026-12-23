//! Which columns a set of equations makes equal.
//!
//! [`classes`] gives two columns one label exactly when the equations force their values to agree. A filter
//! `a = constant` then holds for each column of the class, because the derived filter compares under the same SQL
//! equality. No value replaces another, so values that are equal and differ (`-0.0` and `0.0`) would be right too.
//! A comparison across types is not transitive, so the caller admits equations within one type only.
//!
//! Lean `RTDB.Query.Relational` proves that such a filter changes no row (`a_derived_constant_changes_no_row`) and that
//! an equality that is not transitive loses some (`a_loose_equality_loses_a_row`). Verus area `equal_columns` checks
//! the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What a column's label is once the class `from` is part of the class `to`.
// lean-link: equal_columns = RTDB.Query.Relational.relabel
pub open spec fn relabel(label: int, from: int, to: int) -> int {
    if label == from { to } else { label }
}

/// The first `count` equations hold of the values `value`.
pub open spec fn agrees(value: spec_fn(int) -> int, equations: Seq<(usize, usize)>, count: int) -> bool {
    forall|e: int| 0 <= e < count ==> value((#[trigger] equations[e]).0 as int) == value(equations[e].1 as int)
}

/// Columns with one label have one value.
pub open spec fn shares(value: spec_fn(int) -> int, labels: Seq<usize>) -> bool {
    forall|i: int, j: int| 0 <= i < labels.len() && 0 <= j < labels.len()
        && #[trigger] labels[i] == #[trigger] labels[j] ==> value(i) == value(j)
}

} // verus!

/// Makes the class `from` part of the class `to`.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        final(labels)@.len() == old(labels)@.len(),
        forall|i: int| 0 <= i < old(labels)@.len() ==>
            #[trigger] final(labels)@[i] as int == relabel(old(labels)@[i] as int, from as int, to as int),
))]
fn merge(labels: &mut Vec<usize>, from: usize, to: usize) {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= labels@.len(), labels@.len() == old(labels)@.len(),
            forall|i: int| at <= i < labels@.len() ==> #[trigger] labels@[i] == old(labels)@[i],
            forall|i: int| 0 <= i < at ==>
                #[trigger] labels@[i] as int == relabel(old(labels)@[i] as int, from as int, to as int),
        decreases labels@.len() - at,
    ))]
    while at < labels.len() {
        if labels[at] == from { labels[at] = to; }
        at += 1;
    }
}

/// A label for each of `columns` columns. An equation names two of them by position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|e: int| 0 <= e < equations@.len() ==>
            (#[trigger] equations@[e]).0 < columns && equations@[e].1 < columns,
    ensures
        out@.len() == columns,
        forall|e: int| 0 <= e < equations@.len() ==>
            out@[(#[trigger] equations@[e]).0 as int] == out@[equations@[e].1 as int],
        forall|value: spec_fn(int) -> int| #[trigger] agrees(value, equations@, equations@.len() as int)
            ==> shares(value, out@),
))]
pub(crate) fn classes(columns: usize, equations: &[(usize, usize)]) -> Vec<usize> {
    let mut labels = Vec::with_capacity(columns);
    let mut column = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            column <= columns, labels@.len() == column,
            forall|i: int| 0 <= i < column ==> #[trigger] labels@[i] == i,
        decreases columns - column,
    ))]
    while column < columns {
        labels.push(column);
        column += 1;
    }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= equations@.len(), labels@.len() == columns,
            forall|e: int| 0 <= e < equations@.len() ==>
                (#[trigger] equations@[e]).0 < columns && equations@[e].1 < columns,
            forall|e: int| 0 <= e < next ==>
                labels@[(#[trigger] equations@[e]).0 as int] == labels@[equations@[e].1 as int],
            forall|value: spec_fn(int) -> int| #[trigger] agrees(value, equations@, next as int)
                ==> shares(value, labels@),
        decreases equations@.len() - next,
    ))]
    while next < equations.len() {
        let (left, right) = equations[next];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = labels@; }
        let (to, from) = (labels[left], labels[right]);
        merge(&mut labels, from, to);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(equations@[next as int] == (left, right));
            assert forall|value: spec_fn(int) -> int| #[trigger] agrees(value, equations@, next + 1)
                implies shares(value, labels@) by {
                assert(agrees(value, equations@, next as int));
                assert(shares(value, before));
                assert(value(left as int) == value(right as int));
                assert forall|i: int, j: int| 0 <= i < labels@.len() && 0 <= j < labels@.len()
                    && #[trigger] labels@[i] == #[trigger] labels@[j] implies value(i) == value(j) by {
                    assert(before[i] == from ==> value(i) == value(right as int));
                    assert(before[j] == from ==> value(j) == value(right as int));
                    assert(before[i] == to ==> value(i) == value(left as int));
                    assert(before[j] == to ==> value(j) == value(left as int));
                }
            }
        }
        next += 1;
    }
    labels
}

#[cfg(test)]
mod tests {
    use super::classes;

    #[test]
    fn equations_join_columns_through_each_other_and_no_others() {
        let labels = classes(6, &[(0, 1), (3, 4), (4, 1), (5, 5)]);
        assert!([1, 3, 4].iter().all(|&column| labels[column] == labels[0]));
        assert_ne!(labels[2], labels[0]);
        assert_ne!(labels[5], labels[0]);
        assert_ne!(labels[2], labels[5]);
    }
}
