//! Search stops at the end of the winning publication. A settled birth has already cleared its parent's cut.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn in_range(same_publication: Option<bool>) -> bool {
    same_publication != Some(false)
}

pub(super) open spec fn needs_cut(settled: bool, has_parent: bool) -> bool {
    has_parent && !settled
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == in_range(same_publication)))]
pub(super) fn keep_searching(same_publication: Option<bool>) -> bool {
    match same_publication {
        None => true,
        Some(same) => same,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> needs_cut(settled, parent is Some),
        !settled ==> out == parent,
))]
pub(super) fn pending_parent<T>(settled: bool, parent: Option<T>) -> Option<T> {
    if settled { None } else { parent }
}
