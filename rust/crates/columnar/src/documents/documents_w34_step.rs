//! What becomes of a document column once its children are normalized.
//!
//! `verification/verus/w34_c05_steps` mounts this file and `rust/crates/columnar` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The children of a column after normalization.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Children<T> {
    /// One of them has no normalized form.
    Unreadable,
    /// They are the ones that the column holds, so the column stays as it is.
    Kept,
    Replaced(T),
}

/// `same` says that normalization gave back the arrays that it was given.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unreadable <==> normalized is None,
    out is Kept <==> (normalized is Some && same),
    out matches Children::Replaced(children) ==> normalized == Some(children),
))]
pub(super) fn children<T>(normalized: Option<T>, same: bool) -> Children<T> {
    match normalized {
        None => Children::Unreadable,
        Some(children) => if same { Children::Kept } else { Children::Replaced(children) },
    }
}

/// A column that Arrow does not take has no normalized form. That is an answer, and no failure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    built matches Ok(column) ==> out == Some(column),
    built is Err ==> out is None,
))]
pub(super) fn readable<T, E>(built: Result<T, E>) -> Option<T> {
    match built {
        Ok(column) => Some(column),
        Err(_) => None,
    }
}

/// Whether the values of a column of runs admit nulls once each run is written out: they did before, or a cell is null.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (declared || nulls > 0)))]
pub(super) fn expands_nullable(declared: bool, nulls: usize) -> bool {
    declared || nulls != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (null || scalar),
))]
pub(crate) fn document_leaf(null: bool, scalar: bool) -> bool {
    null || scalar
}
