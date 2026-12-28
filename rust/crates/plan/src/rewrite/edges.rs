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

/// The second edge sees the state left by the first. A refusal stops the walk.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|s: S, child: T| #[trigger] call_requires(map, (s, child)),
    ensures
        match inputs {
            ChildInputs::Leaf => out == Ok::<(S, ChildInputs<U>), E>((state, ChildInputs::Leaf)),
            ChildInputs::One(child) => match out {
                Ok((end, ChildInputs::One(value))) => call_ensures(map, (state, child), Ok::<(S, U), E>((end, value))),
                Err(error) => call_ensures(map, (state, child), Err::<(S, U), E>(error)),
                _ => false,
            },
            ChildInputs::Pair(left, right) => match out {
                Ok((end, ChildInputs::Pair(a, b))) => exists|mid: S|
                    #[trigger] call_ensures(map, (state, left), Ok::<(S, U), E>((mid, a)))
                    && call_ensures(map, (mid, right), Ok::<(S, U), E>((end, b))),
                Err(error) => call_ensures(map, (state, left), Err::<(S, U), E>(error))
                    || (exists|mid: S, a: U| #[trigger] call_ensures(map, (state, left), Ok::<(S, U), E>((mid, a)))
                        && call_ensures(map, (mid, right), Err::<(S, U), E>(error))),
                _ => false,
            },
        },
))]
pub(super) fn map_inputs_step<S, T, U, E, F: Fn(S, T) -> Result<(S, U), E>>(
    state: S, inputs: ChildInputs<T>, map: F,
) -> Result<(S, ChildInputs<U>), E> {
    match inputs {
        ChildInputs::Leaf => Ok((state, ChildInputs::Leaf)),
        ChildInputs::One(child) => {
            let (end, value) = map(state, child)?;
            Ok((end, ChildInputs::One(value)))
        }
        ChildInputs::Pair(left, right) => {
            let (mid, first) = map(state, left)?;
            let (end, second) = map(mid, right)?;
            Ok((end, ChildInputs::Pair(first, second)))
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn rewrites_thread_state_in_order_and_stop_at_the_first_refusal() {
    use ChildInputs::{Leaf, One, Pair};
    let visit = |state: u8, child: u8| -> Result<_, u8> { Ok((state + child, state)) };
    assert!(matches!(map_inputs_step(2, Leaf, visit), Ok((2, Leaf))));
    assert!(matches!(map_inputs_step(2, One(3), visit), Ok((5, One(2)))));
    assert!(matches!(map_inputs_step(2, Pair(3, 7), visit), Ok((12, Pair(2, 5)))));
    let first = map_inputs_step((), Pair(3, 7), |(), child| {
        assert_eq!(child, 3);
        Err::<((), ()), _>(child)
    });
    assert!(matches!(first, Err(3)));
    let second = map_inputs_step(2, Pair(3, 7), |state, child| {
        if child == 7 { Err(state) } else { visit(state, child) }
    });
    assert!(matches!(second, Err(5)));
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

/// Install a changed edge set as a unit, including a sibling that was reused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires match mapped {
        ChildInputs::Leaf => true,
        ChildInputs::One(input) => !input.reused ==> call_requires(install, (ChildInputs::One(input.child),)),
        ChildInputs::Pair(left, right) => !(left.reused && right.reused)
            ==> call_requires(install, (ChildInputs::Pair(left.child, right.child),)),
    },
    ensures match mapped {
        ChildInputs::Leaf => out is None,
        ChildInputs::One(input) => if input.reused {
            out is None
        } else {
            out matches Some(node) && call_ensures(install, (ChildInputs::One(input.child),), node)
        },
        ChildInputs::Pair(left, right) => if left.reused && right.reused {
            out is None
        } else {
            out matches Some(node) && call_ensures(install, (ChildInputs::Pair(left.child, right.child),), node)
        },
    },
))]
pub(super) fn install_step<T, N, F: FnOnce(ChildInputs<T>) -> N>(
    mapped: ChildInputs<Mapped<T>>, install: F,
) -> Option<N> {
    match changed_inputs_step(mapped) {
        None => None,
        Some(edges) => Some(install(edges)),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn installation_skips_reused_inputs_and_keeps_both_sides_of_a_change() {
    use ChildInputs::{One, Pair};
    let kept = || Mapped { child: 2, reused: true };
    assert!(install_step(One(kept()), |_| -> u8 { panic!() }).is_none());
    assert!(install_step(Pair(kept(), kept()), |_| -> u8 { panic!() }).is_none());
    let changed = Mapped { child: 3, reused: false };
    let node = install_step(Pair(kept(), changed), |edges| edges);
    assert!(matches!(node, Some(Pair(2, 3))));
}
