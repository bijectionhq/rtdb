//! Staged part admission, branch visibility and cell placement.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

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
        out <==> (sweep || reclaim || seed || expire || fence),
))]
pub(crate) fn writer_control(sweep: bool, reclaim: bool, seed: bool, expire: bool, fence: bool) -> bool {
    sweep || reclaim || seed || expire || fence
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

