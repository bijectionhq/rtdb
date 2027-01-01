//! Reading slots, birth direction and the bounded family walk.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(crate) enum Relative { Parent, Child }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn reading<T>(slot: Option<Option<T>>) -> Option<T> {
    match slot { Some(value) => value, None => None }
}

pub(crate) open spec fn edge(member: usize, relative: usize, kind: Relative) -> (usize, usize) {
    match kind { Relative::Parent => (relative, member), Relative::Child => (member, relative) }
}

pub(crate) open spec fn exhausted(rounds: int, limit: int) -> bool {
    rounds >= limit
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> value is Some,
))]
pub(crate) fn visited<T>(value: Option<T>) -> bool {
    value.is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count == 0,
))]
pub(crate) fn empty(count: usize) -> bool {
    count == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reading(slot),
))]
pub(crate) fn lookup<T>(slot: Option<Option<T>>) -> Option<T> {
    match slot { Some(current) => current, None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match slot {
        Some(current) => if (*current) is None { member } else { None },
        None => None,
    },
))]
pub(crate) fn pending<T, M>(slot: Option<&Option<T>>, member: Option<M>) -> Option<M> {
    match slot {
        Some(current) => if current.is_none() { member } else { None },
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first ==> count < usize::MAX,
    ensures out == if first { count + 1 } else { count as int },
))]
pub(crate) fn recorded(count: usize, first: bool) -> usize {
    if first { count + 1 } else { count }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == edge(member, relative, kind),
))]
pub(crate) fn birth(member: usize, relative: usize, kind: Relative) -> (usize, usize) {
    match kind {
        Relative::Parent => (relative, member),
        Relative::Child => (member, relative),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if exhausted(rounds as int, limit as int) { first } else { None },
))]
pub(crate) fn unsettled<T>(rounds: usize, limit: usize, first: Option<T>) -> Option<T> {
    if rounds >= limit { first } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires rounds < usize::MAX,
    ensures out == rounds + 1,
))]
pub(crate) fn next_round_count(rounds: usize) -> usize {
    rounds + 1
}

/// Spend a round only if the walk can continue. A refusal names the first database still due.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires rounds < usize::MAX,
    ensures
        out is Err <==> (rounds >= limit && first is Some),
        out matches Err(database) ==> first == Some(database),
        out matches Ok(next) ==> next as int == rounds as int + 1,
))]
pub(crate) fn repeat_round<T>(rounds: usize, limit: usize, first: Option<T>) -> Result<usize, T> {
    match unsettled(rounds, limit, first) {
        Some(database) => Err(database),
        None => Ok(next_round_count(rounds)),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_last_round_is_spent_before_refusing_the_first_database_still_due() {
    assert_eq!(repeat_round(2, 3, Some(7)), Ok(3));
    assert_eq!(repeat_round(3, 3, Some(7)), Err(7));
    assert_eq!(repeat_round::<u8>(3, 3, None), Ok(4));
}
