//! Text array cardinality and binary array null admission.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn agrees(expected: Option<usize>, visited: usize) -> bool {
    expected == None || expected == Some(visited)
}

pub(super) open spec fn nullable_header(flags: i32) -> bool { flags == 1 }

pub(super) open spec fn admitted(nullable: bool, is_null: bool) -> bool {
    is_null ==> nullable
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == agrees(expected, visited),
))]
pub(super) fn count_matches(expected: Option<usize>, visited: usize) -> bool {
    match expected {
        None => true,
        Some(count) => count == visited,
    }
}

/// Called only after the binary header has accepted the flags word.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires flags == 0 || flags == 1,
    ensures out == nullable_header(flags), !out <==> flags == 0,
))]
pub(super) fn allows_nulls(flags: i32) -> bool {
    flags == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admitted(nullable, is_null),
))]
pub(super) fn accepts_element(nullable: bool, is_null: bool) -> bool {
    !is_null || nullable
}
