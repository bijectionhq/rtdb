//! Select a pool signer before interpreting any rule bytes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Selection<T> {
    Missing,
    Unique(T),
    Duplicate,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn selected<T>(first: Option<T>, another: bool) -> Selection<T> {
    if another { Selection::Duplicate }
    else {
        match first {
            None => Selection::Missing,
            Some(root) => Selection::Unique(root),
        }
    }
}

}

/// The two observations are consecutive reads of the same filtered slice iterator.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires another ==> first is Some,
    ensures out == selected(first, another),
))]
pub(super) fn select<T>(first: Option<T>, another: bool) -> Selection<T> {
    match first {
        None => Selection::Missing,
        Some(root) => if another { Selection::Duplicate } else { Selection::Unique(root) },
    }
}
