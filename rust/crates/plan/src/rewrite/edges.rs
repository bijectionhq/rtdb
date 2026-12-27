//! Preserve the written order of mapped edges and rebuild only when a child changed.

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
