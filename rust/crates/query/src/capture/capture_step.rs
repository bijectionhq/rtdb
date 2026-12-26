//! Which capture a database name of a statement means.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn meant<T>(names_default: bool, default: T, other: Option<T>) -> Option<T> {
    if names_default { Some(default) } else { other }
}
}

/// The default database is there by construction, so its name never needs an entry among the others.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == meant(names_default, default, other),
))]
pub(super) fn chosen<T>(names_default: bool, default: T, other: Option<T>) -> Option<T> {
    if names_default { Some(default) } else { other }
}
