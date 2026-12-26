//! Entity and time boundaries, erase precedence and the charge for two row copies.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Action {
    Behind,
    Erase,
    Resolve,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn route(erased: bool, erase: bool) -> Action {
    if erased { Action::Behind } else if erase { Action::Erase } else { Action::Resolve }
}

pub open spec fn resets(previous: Option<i64>, at: i64) -> bool {
    previous != Some(at)
}

pub open spec fn fits(bytes: usize) -> bool {
    2 * bytes <= usize::MAX
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same == Some(false),
))]
pub(crate) fn changed_entity(same: Option<bool>) -> bool {
    match same { Some(equal) => !equal, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!strictly_increasing || has_exception),
))]
pub(crate) fn needs_scan(strictly_increasing: bool, has_exception: bool) -> bool {
    !strictly_increasing || has_exception
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (erase || empty || at_end),
))]
pub(crate) fn exceptional(erase: bool, empty: bool, at_end: bool) -> bool {
    erase || empty || at_end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> resets(previous, at),
))]
pub(crate) fn reset_time(previous: Option<i64>, at: i64) -> bool {
    match previous { Some(time) => time != at, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == route(false, erase),
))]
pub(crate) fn live_action(erase: bool) -> Action {
    if erase { Action::Erase } else { Action::Resolve }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == route(erased, erase),
))]
pub(crate) fn action(erased: bool, erase: bool) -> Action {
    if erased { Action::Behind } else { live_action(erase) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> fits(bytes),
))]
pub(crate) fn copies_fit(bytes: usize) -> bool {
    bytes <= usize::MAX / 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> fits(bytes),
        out matches Some(total) ==> total == 2 * bytes,
))]
pub(crate) fn copy_bytes(bytes: usize) -> Option<usize> {
    if copies_fit(bytes) { Some(bytes * 2) } else { None }
}
