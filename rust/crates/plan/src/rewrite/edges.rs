//! Preserve the written order of mapped edges and rebuild only when a child changed.

use crate::node_walk::ChildInputs;
use crate::rules_step::{Mapped, changed_child, changed_pair};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A refused child stops the rewrite before either parent path is taken.
/// An unchanged parent keeps its identity. A changed parent must pass schema validation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        call_requires(reuse, ()),
        change matches Ok(Some(node)) ==> call_requires(rebuild, (node,)),
    ensures
        change matches Err(error) ==> out == Err::<T, E>(error),
        change matches Ok(Some(node)) ==> call_ensures(rebuild, (node,), out),
        change matches Ok(None) ==> match out {
            Ok(parent) => call_ensures(reuse, (), parent),
            Err(_) => false,
        },
))]
pub(super) fn parent_step<N, T, E, R: FnOnce() -> T, F: FnOnce(N) -> Result<T, E>>(
    change: Result<Option<N>, E>, reuse: R, rebuild: F,
) -> Result<T, E> {
    match change? {
        Some(node) => rebuild(node),
        None => Ok(reuse()),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn unchanged_parents_skip_validation_and_changed_parents_propagate_refusal() {
    assert_eq!(parent_step(Ok(None::<u8>), || 3, |_| -> Result<_, u8> { panic!() }), Ok(3));
    assert_eq!(parent_step(Ok(Some(5)), || 3, Err), Err(5));
    assert_eq!(parent_step(Err::<Option<u8>, _>(7), || -> u8 { panic!() }, |_| panic!()), Err(7));
}

/// Compare only a successful rewrite with its original edge and preserve the refusal otherwise.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires rewritten matches Ok(child) ==> call_requires(same, (&child,)),
    ensures match rewritten {
        Err(error) => out == Err::<Mapped<T>, E>(error),
        Ok(child) => out matches Ok(mapped) && mapped.child == child
            && call_ensures(same, (&child,), mapped.reused),
    },
))]
pub(super) fn mapped_child_step<T, E, F: FnOnce(&T) -> bool>(
    rewritten: Result<T, E>, same: F,
) -> Result<Mapped<T>, E> {
    let child = rewritten?;
    Ok(Mapped { reused: same(&child), child })
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_successful_rewrites_compare_the_returned_child() {
    assert!(matches!(mapped_child_step(Err::<u8, _>(7), |_| panic!()), Err(7)));
    for child in [1, 2] {
        let mapped = mapped_child_step(Ok::<_, u8>(child), |next| *next == 1).unwrap();
        assert_eq!(mapped.child, child);
        assert_eq!(mapped.reused, child == 1);
    }
}

/// The second edge sees the state left by the first. A refusal stops the walk.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|s: S, child: T| #[trigger] call_requires(map, (s, child)),
    ensures
        inputs is Leaf ==> out == Ok::<(S, ChildInputs<U>), E>((state, ChildInputs::Leaf)),
        inputs matches ChildInputs::One(child) ==> match out {
            Ok((end, ChildInputs::One(value))) => call_ensures(map, (state, child), Ok::<(S, U), E>((end, value))),
            Err(error) => call_ensures(map, (state, child), Err::<(S, U), E>(error)),
            _ => false,
        },
        inputs matches ChildInputs::Pair(left, right) ==> out matches Ok((_, ChildInputs::Pair(_, _))) || out is Err,
        inputs matches ChildInputs::Pair(left, right) ==> out matches Ok((end, ChildInputs::Pair(a, b))) ==>
            exists|first: Result<(S, U), E>, second: Result<(S, U), E>|
                first is Ok && first->Ok_0.1 == a && second == Ok::<(S, U), E>((end, b))
                && #[trigger] call_ensures(map, (state, left), first)
                && #[trigger] call_ensures(map, (first->Ok_0.0, right), second),
        inputs matches ChildInputs::Pair(left, right) ==> out matches Err(error) ==>
            call_ensures(map, (state, left), Err::<(S, U), E>(error))
            || (exists|first: Result<(S, U), E>, second: Result<(S, U), E>|
                first is Ok && second == Err::<(S, U), E>(error)
                && #[trigger] call_ensures(map, (state, left), first)
                && #[trigger] call_ensures(map, (first->Ok_0.0, right), second)),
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

/// A failed traversal cannot be installed or reported as an unchanged node.
/// Install a changed edge set as a unit, including a sibling that was reused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires traversal matches Ok((_, mapped)) ==> match mapped {
        ChildInputs::Leaf => true,
        ChildInputs::One(input) => !input.reused ==> call_requires(install, (ChildInputs::One(input.child),)),
        ChildInputs::Pair(left, right) => !(left.reused && right.reused)
            ==> call_requires(install, (ChildInputs::Pair(left.child, right.child),)),
    },
    ensures
        traversal matches Err(error) ==> out == Err::<Option<N>, E>(error),
        traversal matches Ok((_, mapped)) ==> match mapped {
            ChildInputs::Leaf => out == Ok::<Option<N>, E>(None),
            ChildInputs::One(input) => if input.reused {
                out == Ok::<Option<N>, E>(None)
            } else {
                out matches Ok(Some(node)) && call_ensures(install, (ChildInputs::One(input.child),), node)
            },
            ChildInputs::Pair(left, right) => if left.reused && right.reused {
                out == Ok::<Option<N>, E>(None)
            } else {
                out matches Ok(Some(node)) && call_ensures(install, (ChildInputs::Pair(left.child, right.child),), node)
            },
        },
))]
pub(super) fn install_step<S, T, N, E, F: FnOnce(ChildInputs<T>) -> N>(
    traversal: Result<(S, ChildInputs<Mapped<T>>), E>, install: F,
) -> Result<Option<N>, E> {
    let (_, mapped) = traversal?;
    Ok(match changed_inputs_step(mapped) {
        None => None,
        Some(edges) => Some(install(edges)),
    })
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn installation_skips_failed_or_reused_inputs_and_keeps_both_sides_of_a_change() {
    use ChildInputs::{Leaf, One, Pair};
    let kept = || Mapped { child: 2, reused: true };
    let skip = |_| -> u8 { panic!() };
    let mapped = |edges| Ok::<_, u8>(((), edges));
    assert_eq!(install_step(Err::<((), ChildInputs<Mapped<i32>>), _>(7), skip), Err(7));
    assert_eq!(install_step(mapped(Leaf), skip), Ok(None));
    assert_eq!(install_step(mapped(One(kept())), skip), Ok(None));
    assert_eq!(install_step(mapped(Pair(kept(), kept())), skip), Ok(None));
    let changed = Mapped { child: 3, reused: false };
    let node = install_step(mapped(Pair(kept(), changed)), |edges| edges);
    assert!(matches!(node, Ok(Some(Pair(2, 3)))));
}
