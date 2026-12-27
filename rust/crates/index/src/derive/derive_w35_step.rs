//! Which slices of a change an index writes, and on which side of the change its row stands.
//!
//! `verification/verus/w35_c10_steps` mounts this file and `rust/crates/index` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the half-open slice from `from` to `to` holds the instant `at`.
pub open spec fn inside(from: i64, to: i64, at: i64) -> bool {
    from <= at < to
}

/// The image before a change and the image after it: a change that asserts a version has it only after.
pub open spec fn sides<T>(asserts: bool, row: T) -> (Option<T>, Option<T>) {
    if asserts { (None, Some(row)) } else { (Some(row), None) }
}

}

/// Whether a half-open slice holds an instant. One that holds none has no entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> inside(from, to, from),
    !out ==> forall|at: i64| !(#[trigger] inside(from, to, at)),
))]
pub(super) fn holds_instant(from: i64, to: i64) -> bool {
    from < to
}

/// `row` as the image before or after the change that asserts or ends it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sides(asserts, row)))]
pub(super) fn delta_sides<T>(asserts: bool, row: T) -> (Option<T>, Option<T>) {
    if asserts { (None, Some(row)) } else { (Some(row), None) }
}
