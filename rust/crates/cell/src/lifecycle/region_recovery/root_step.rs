//! Evidence needed to install a certified regional birth and recognize a retry.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn exact_cut(basis: bool, time: i64, certified: i64) -> bool {
    time == certified && basis
}

pub open spec fn whole_point(cut: bool, filtered: bool) -> bool {
    !filtered && cut
}

pub open spec fn admissible(source: bool, binding: bool, point: bool) -> bool {
    point && binding && source
}

pub open spec fn retry(matching: bool, empty: bool) -> bool {
    empty && matching
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (image == lost),
))]
pub(super) fn source_matches(image: u128, lost: u128) -> bool {
    image == lost
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (database && version == bound),
))]
pub(super) fn same_basis(database: bool, version: u64, bound: u64) -> bool {
    database && version == bound
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == exact_cut(basis, time, certified),
))]
pub(super) fn same_cut(basis: bool, time: i64, certified: i64) -> bool {
    basis && time == certified
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == whole_point(cut, filtered),
))]
pub(super) fn whole_image(cut: bool, filtered: bool) -> bool {
    cut && !filtered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admissible(source, binding, point),
))]
pub(super) fn accept_image(source: bool, binding: bool, point: bool) -> bool {
    source && binding && point
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == retry(matching, empty),
))]
pub(super) fn same_birth(matching: bool, empty: bool) -> bool {
    matching && empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (open != 0),
))]
pub(super) fn needs_marks(open: usize) -> bool {
    open > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !disposed,
))]
pub(super) fn may_inherit(disposed: bool) -> bool {
    !disposed
}
