//! Choose the valid-time clock before opening a system window at the admitted limit.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum System {
    Window(i64),
    Empty,
    Validate,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn clock_for(default: bool, range: bool, at: Option<i64>, minimum: i64) -> Option<i64> {
    if !default { Some(minimum) } else if range { None } else { at }
}

pub(crate) open spec fn system_for(limit: Option<i64>, default: bool) -> System {
    match limit {
        Some(cut) => System::Window(cut),
        None => if default { System::Empty } else { System::Validate },
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !explicit,
))]
pub(crate) fn use_defaults(explicit: bool) -> bool {
    !explicit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(read, ()),
    ensures default ==> call_ensures(read, (), out),
        !default ==> out is None,
))]
pub(crate) fn range_for<T, F: FnOnce() -> Option<T>>(default: bool, read: F) -> Option<T> {
    if default { read() } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (default && !range),
))]
pub(crate) fn read_point(default: bool, range: bool) -> bool {
    default && !range
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if range { None } else { at },
))]
pub(crate) fn default_clock(range: bool, at: Option<i64>) -> Option<i64> {
    if range { None } else { at }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == clock_for(default, range, at, minimum),
))]
pub(crate) fn clock(default: bool, range: bool, at: Option<i64>, minimum: i64) -> Option<i64> {
    if default { default_clock(range, at) } else { Some(minimum) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == system_for(None, default),
))]
pub(crate) fn without_limit(default: bool) -> System {
    if default { System::Empty } else { System::Validate }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == system_for(limit, default),
))]
pub(crate) fn system(limit: Option<i64>, default: bool) -> System {
    match limit {
        Some(cut) => System::Window(cut),
        None => without_limit(default),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (minimum, minimum),
))]
pub(crate) fn empty_window(minimum: i64) -> (i64, i64) {
    (minimum, minimum)
}
