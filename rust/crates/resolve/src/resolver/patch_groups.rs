//! The groups that a patch takes its documents in: those of one row, and then those that name one set of fields.
//!
//! A document that no group holds is a patch that never lands, and the documents of one row land in the order that they
//! came in. The Verus area `patch_groups` proves both over this file.

#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Which of the first `count` documents carry the label `group`, in order.
#[verifier::opaque]
pub open spec fn places(labels: Seq<usize>, group: int, count: int) -> Seq<usize>
    decreases count,
{
    if count <= 0 {
        Seq::empty()
    } else if labels[count - 1] == group {
        places(labels, group, count - 1).push((count - 1) as usize)
    } else {
        places(labels, group, count - 1)
    }
}

}

/// The documents of each of `groups` groups, in order, where `labels` holds the group of each document.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|at: int| 0 <= at < labels@.len() ==> #[trigger] labels@[at] < groups,
    ensures
        out@.len() == groups,
        forall|group: int| 0 <= group < groups ==> #[trigger] out@[group]@ == places(labels@, group, labels@.len() as int),
))]
pub(super) fn grouped(labels: &[usize], groups: usize) -> Vec<Vec<usize>> {
    let mut taken: Vec<Vec<usize>> = Vec::with_capacity(groups);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            taken@.len() <= groups,
            forall|group: int| 0 <= group < taken@.len() ==> #[trigger] taken@[group]@ == places(labels@, group, 0),
        decreases groups - taken@.len(),
    ))]
    while taken.len() < groups {
        let none: Vec<usize> = Vec::new();
        #[cfg(verus_keep_ghost)]
        proof! { assert(none@ =~= places(labels@, taken@.len() as int, 0)) by { reveal(places); } }
        taken.push(none);
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= labels@.len(), taken@.len() == groups,
            forall|at: int| 0 <= at < labels@.len() ==> #[trigger] labels@[at] < groups,
            forall|group: int| 0 <= group < groups ==> #[trigger] taken@[group]@ == places(labels@, group, at as int),
        decreases labels@.len() - at,
    ))]
    while at < labels.len() {
        let label = labels[at];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = taken@; }
        taken[label].push(at);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|group: int| 0 <= group < groups implies #[trigger] taken@[group]@ == places(labels@, group, at + 1) by {
                reveal(places);
                assert(before[group]@ == places(labels@, group, at as int));
            }
        }
        at += 1;
    }
    taken
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_group_holds_its_documents_in_order() {
        assert_eq!(grouped(&[0, 1, 0, 2, 1], 3), [vec![0, 2], vec![1, 4], vec![3]]);
        assert_eq!(grouped(&[], 1), [Vec::<usize>::new()]);
    }
}
