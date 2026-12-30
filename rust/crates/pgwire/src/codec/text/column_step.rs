//! PostgreSQL column layouts and list validity.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Scalar {
    Small,
    Integer,
    Big,
    Real,
    Double,
    Time,
    Duration,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ArrayKind {
    Integer,
    Big,
    Text,
    Real,
    Double,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Layout {
    Boolean,
    Scalar(Scalar),
    Array(ArrayKind),
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn erase_type(keep: bool, nulls: usize, len: usize) -> bool {
    nulls == len && !keep
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> erase_type(keep, nulls, len),
))]
pub(super) fn null_child(keep: bool, nulls: usize, len: usize) -> bool {
    !keep && nulls == len
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> nulls > 0,
))]
pub(super) fn child_nullable(nulls: usize) -> bool {
    nulls != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (exists|i: int| 0 <= i < present@.len() && !(#[trigger] present@[i])),
))]
pub(super) fn needs_validity(present: &[bool]) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= present@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] present@[j],
        decreases present@.len() - i,
    ))]
    while i < present.len() {
        if !present[i] { return true; }
        i += 1;
    }
    false
}
