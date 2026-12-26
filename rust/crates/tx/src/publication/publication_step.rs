//! Staged part admission, branch visibility and cell placement.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn scope_allows(home: bool, scoped_unique: bool) -> bool {
    scoped_unique ==> home
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        number is None ==> out is None,
        number matches Some(n) ==> out == Some((n, n)),
))]
pub(crate) fn single_cell(number: Option<u64>) -> Option<(u64, u64)> {
    match number {
        Some(n) => Some((n, n)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        arm is None ==> out.0 is None && out.1@.len() == 0,
        arm matches Some(pair) ==> out == (Some(pair.0), pair.1),
))]
pub(crate) fn split_arm<C, M>(arm: Option<(C, Vec<M>)>) -> (Option<C>, Vec<M>) {
    match arm {
        Some((condition, ops)) => (Some(condition), ops),
        None => (None, Vec::new()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (adds_procedure != Some(true)),
))]
pub(crate) fn fragment_allowed(adds_procedure: Option<bool>) -> bool {
    !matches!(adds_procedure, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (sweep || reclaim || seed || expire || fence),
))]
pub(crate) fn writer_control(sweep: bool, reclaim: bool, seed: bool, expire: bool, fence: bool) -> bool {
    sweep || reclaim || seed || expire || fence
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (guards != 0 || condition),
))]
pub(crate) fn reads_condition(guards: usize, condition: bool) -> bool {
    guards != 0 || condition
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (scope_allows(home, scoped_unique)),
))]
pub(crate) fn scope_admitted(home: bool, scoped_unique: bool) -> bool {
    home || !scoped_unique
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (known || home),
))]
pub(crate) fn use_catalog(known: bool, home: bool) -> bool {
    known || home
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        declared matches Some(class) ==> out == class,
        declared is None ==> out == catalog,
))]
pub(crate) fn placement<'a, T>(declared: Option<&'a T>, catalog: &'a T) -> &'a T {
    match declared {
        Some(class) => class,
        None => catalog,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !primary ==> call_requires(fallback, ()),
    ensures
        primary ==> out,
        !primary ==> call_ensures(fallback, (), out),
))]
pub(crate) fn reads_arms<F: FnOnce() -> bool>(primary: bool, fallback: F) -> bool {
    if primary { true } else { fallback() }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        group matches Some(guards) ==> out == guards,
        group is None ==> out@.len() == 0,
))]
pub(crate) fn stage_guards<T>(group: Option<&[T]>) -> &[T] {
    match group {
        Some(guards) => guards,
        None => &[],
    }
}
