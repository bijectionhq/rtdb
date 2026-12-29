//! How many nodes a packed tree has, and what the tree and its searches are charged. No amount wraps: one that is too large
//! is told as the largest, which every account refuses.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// An amount as an account is told it.
pub open spec fn capped(amount: int) -> usize {
    if amount > usize::MAX { usize::MAX } else if amount < 0 { 0 } else { amount as usize }
}

/// The nodes of a tree whose lowest level has `level` of them, sixteen below each parent.
#[verifier::opaque]
pub open spec fn nodes_over(level: nat) -> nat
    decreases level,
{
    if level <= 1 { level } else { level + nodes_over(((level + 15) / 16) as nat) }
}

pub open spec fn tree_room(nodes: usize, leaves: usize, node: usize, child: usize, scratch: usize) -> usize {
    capped(capped(capped(capped(nodes * node) + capped(nodes * child)) + capped(leaves * scratch)) + 256)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(one + other),
))]
pub(crate) fn plus(one: usize, other: usize) -> usize {
    if one > usize::MAX - other { usize::MAX } else { one + other }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(count * each),
))]
pub(crate) fn times(count: usize, each: usize) -> usize {
    match count.checked_mul(each) {
        Some(product) => product,
        None => usize::MAX,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(edges * 64),
))]
pub(crate) fn edge_box_bytes(edges: usize) -> usize {
    times(edges, 64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(hits * 8),
))]
pub(crate) fn candidate_index_bytes(hits: usize) -> usize {
    times(hits, 8)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(distinct * 32),
))]
pub(crate) fn edge_result_bytes(distinct: usize) -> usize {
    times(distinct, 32)
}

/// The parents that a level of `count` nodes needs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (count + 15) / 16,
        count > 1 ==> 0 < out < count,
))]
pub(super) fn level_above(count: usize) -> usize {
    let full = count / 16;
    if count % 16 == 0 { full } else { full + 1 }
}

/// The nodes of the tree over `leaves` boxes, the leaves included.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(nodes_over(leaves as nat) as int),
))]
pub(super) fn all_nodes(leaves: usize) -> usize {
    let mut level = leaves;
    let mut total = leaves;
    #[cfg(verus_keep_ghost)]
    proof! { reveal(nodes_over); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            nodes_over(level as nat) <= nodes_over(leaves as nat),
            total == capped(nodes_over(leaves as nat) - nodes_over(level as nat) + level),
        decreases level,
    ))]
    while level > 1 {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(nodes_over); }
        level = level_above(level);
        total = plus(total, level);
    }
    total
}

/// The memory of a tree: its nodes, the place of each in its parent, the scratch of the sorting and a fixed part.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == tree_room(nodes, leaves, node, child, scratch),
))]
pub(super) fn tree_bytes(nodes: usize, leaves: usize, node: usize, child: usize, scratch: usize) -> usize {
    let kept = plus(times(nodes, node), times(nodes, child));
    let with_scratch = plus(kept, times(leaves, scratch));
    plus(with_scratch, 256)
}

/// The steps of sorting `length` nodes, where `log` is the whole part of the logarithm of the length.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(length * capped(log + 1)),
))]
pub(super) fn sort_steps(length: usize, log: u32) -> usize {
    times(length, plus(log as usize, 1))
}

/// Where a search for the nearest pair begins. A tree without a root has no pair.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (ours is Some && theirs is Some),
        out is Some ==> out->Some_0 == (ours->Some_0, theirs->Some_0),
))]
pub(super) fn both_roots(ours: Option<usize>, theirs: Option<usize>) -> Option<(usize, usize)> {
    match (ours, theirs) {
        (Some(left), Some(right)) => Some((left, right)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tree_counts_each_level_once_and_no_charge_wraps() {
        for (leaves, nodes) in [(0, 0), (1, 1), (2, 3), (16, 17), (17, 20), (256, 273), (257, 277)] {
            assert_eq!(all_nodes(leaves), nodes, "{leaves}");
        }
        assert_eq!(all_nodes(usize::MAX), usize::MAX);
        assert_eq!(sort_steps(3, 1), 6);
        assert_eq!((times(usize::MAX, 2), plus(usize::MAX, 1)), (usize::MAX, usize::MAX));
        assert_eq!(tree_bytes(3, 2, 10, 8, 32), 3 * 18 + 2 * 32 + 256);
    }
}
