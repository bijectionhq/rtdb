//! Unit-bearing mutations and the order of the Stage label checks.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn names(units: usize, bindings: usize) -> bool {
    units > 0 || bindings > 0
}

pub open spec fn selected<T>(check: bool, write: T) -> Option<T> {
    if !check { None } else { Some(write) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == names(units, 0),
))]
pub(crate) fn names_units(units: usize) -> bool {
    units != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == names(units, bindings),
))]
pub(crate) fn names_bound_units(units: usize, bindings: usize) -> bool {
    names_units(units) || bindings != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(check, write),
))]
pub(crate) fn unit_write<T>(check: bool, write: T) -> Option<T> {
    if check { Some(write) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires by_place ==> call_requires(writable, ()),
    ensures !by_place ==> out,
        by_place ==> call_ensures(writable, (), out),
))]
pub(crate) fn place_allowed<F: FnOnce() -> bool>(by_place: bool, writable: F) -> bool {
    if by_place { writable() } else { true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires valid ==> call_requires(live, ()),
    ensures !valid ==> !out,
        valid ==> call_ensures(live, (), out),
))]
pub(crate) fn standing<F: FnOnce() -> bool>(valid: bool, live: F) -> bool {
    if valid { live() } else { false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires stated ==> call_requires(replacements, ()),
    ensures !stated ==> !out,
        stated ==> call_ensures(replacements, (), out),
))]
pub(crate) fn put_allowed<F: FnOnce() -> bool>(stated: bool, replacements: F) -> bool {
    if stated { replacements() } else { false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires present ==> call_requires(ended, ()),
    ensures !present ==> out,
        present ==> call_ensures(ended, (), out),
))]
pub(crate) fn delete_allowed<F: FnOnce() -> bool>(present: bool, ended: F) -> bool {
    if present { ended() } else { true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires readable ==> call_requires(writable, ()),
    ensures !readable ==> !out,
        readable ==> call_ensures(writable, (), out),
))]
pub(crate) fn retract_allowed<F: FnOnce() -> bool>(readable: bool, writable: F) -> bool {
    if readable { writable() } else { false }
}
