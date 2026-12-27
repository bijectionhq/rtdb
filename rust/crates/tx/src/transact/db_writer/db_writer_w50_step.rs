#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn missing_signature_spec(owed: bool, before: usize, after: usize) -> bool {
    !(before != after || !owed)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == missing_signature_spec(owed, before, after),
))]
pub(super) fn missing_signature(owed: bool, before: usize, after: usize) -> bool {
    owed && after == before
}
