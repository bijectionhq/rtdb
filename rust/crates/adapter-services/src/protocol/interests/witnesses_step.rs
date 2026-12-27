//! Whole-table coverage, feed amendments and independent witness clocks.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Root<T> {
    Exact(T),
    Membership,
    Whole,
}

/// A captured scope is authoritative even when empty. Only an uncaptured,
/// non-membership selection needs its predicate reconstructed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(member, ()), call_requires(grows, ()),
    ensures match rows {
        Some(places) => out == Root::<T>::Exact(places),
        None => (call_ensures(member, (), true) && out == Root::<T>::Membership)
            || (call_ensures(member, (), false) && (
                (call_ensures(grows, (), true) && out == Root::<T>::Whole)
                || (call_ensures(grows, (), false) && out == Root::<T>::Exact(selected)))),
    },
))]
pub(crate) fn root<T, M: FnOnce() -> bool, G: FnOnce() -> bool>(
    rows: Option<T>, member: M, selected: T, grows: G,
) -> Root<T> {
    if let Some(places) = rows {
        Root::Exact(places)
    } else if member() {
        Root::Membership
    } else if grows() {
        Root::Whole
    } else {
        Root::Exact(selected)
    }
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn covers_all(whole: bool, named: bool) -> bool {
    whole || !named
}

pub(crate) open spec fn adds_place(whole: bool, named: bool) -> bool {
    !whole && named
}

pub(crate) open spec fn clocks(premise: i64, wake: i64) -> (i64, i64) {
    (premise, wake)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == covers_all(whole, named),
))]
pub(crate) fn whole_after(whole: bool, named: bool) -> bool {
    whole || !named
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> adds_place(whole, place is Some),
        out is Some ==> out == place,
))]
pub(crate) fn exact_addition<T>(whole: bool, place: Option<T>) -> Option<T> {
    if whole { None } else { place }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if enabled { Some(change) } else { None },
))]
pub(crate) fn change_for<T>(enabled: bool, change: T) -> Option<T> {
    if enabled { Some(change) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == if router { Some(change) } else { None },
        out.1 == if whole { Some(change) } else { None },
))]
pub(crate) fn amendments<T: Copy>(router: bool, whole: bool, change: T) -> (Option<T>, Option<T>) {
    (change_for(router, change), change_for(whole, change))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> live == 0,
))]
pub(crate) fn no_live_witnesses(live: usize) -> bool {
    live == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == clocks(premise, wake),
))]
pub(crate) fn due_times(premise: i64, wake: i64) -> (i64, i64) {
    (premise, wake)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires due matches Some(pair) ==> call_requires(restore, pair),
    ensures due is None ==> out is None,
        due matches Some(pair) ==> out is Some && call_ensures(restore, pair, out->Some_0),
))]
pub(crate) fn restore_times<T, F: FnOnce(i64, i64) -> T>(due: Option<(i64, i64)>, restore: F) -> Option<T> {
    match due {
        None => None,
        Some((premise, wake)) => Some(restore(premise, wake)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first matches Some(at) ==> call_requires(wrap, (at,)),
    ensures first is None ==> out is None,
        first matches Some(at) ==> out is Some && call_ensures(wrap, (at,), out->Some_0),
))]
pub(crate) fn next_deadline<T, F: FnOnce(i64) -> T>(first: Option<i64>, wrap: F) -> Option<T> {
    match first {
        Some(at) => Some(wrap(at)),
        None => None,
    }
}
