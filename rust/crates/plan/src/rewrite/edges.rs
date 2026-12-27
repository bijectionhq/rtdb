//! Preserve the written order of mapped edges and rebuild only when a child changed.

use crate::node_walk::ChildInputs;
use crate::rules_step::{Mapped, changed_child, changed_pair};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An unchanged parent keeps its identity. A changed parent must pass schema validation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        call_requires(reuse, ()),
        change matches Some(node) ==> call_requires(rebuild, (node,)),
    ensures
        change matches Some(node) ==> call_ensures(rebuild, (node,), out),
        change is None ==> match out {
            Ok(parent) => call_ensures(reuse, (), parent),
            Err(_) => false,
        },
))]
pub(super) fn parent_step<N, T, E, R: FnOnce() -> T, F: FnOnce(N) -> Result<T, E>>(
    change: Option<N>, reuse: R, rebuild: F,
) -> Result<T, E> {
    match change {
        Some(node) => rebuild(node),
        None => Ok(reuse()),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn unchanged_parents_skip_validation_and_changed_parents_propagate_refusal() {
    assert_eq!(parent_step(None::<u8>, || 3, |_| -> Result<_, u8> { panic!() }), Ok(3));
    assert_eq!(parent_step(Some(5), || 3, Err), Err(5));
}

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
