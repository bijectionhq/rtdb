//! Public details take priority over the general error kind.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn chosen<T>(detail: Option<T>, kind: T) -> T {
    match detail { Some(class) => class, None => kind }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == chosen(detail, kind),
))]
pub(super) fn classify<T>(detail: Option<T>, kind: T) -> T {
    match detail {
        Some(class) => class,
        None => kind,
    }
}
