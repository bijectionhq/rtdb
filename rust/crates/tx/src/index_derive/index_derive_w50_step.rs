#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn joins_correction_spec(shared: bool, rows: bool, erased: bool) -> bool {
    (shared && erased) || (rows && erased)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == joins_correction_spec(shared, rows, erased),
))]
pub(super) fn joins_correction(shared: bool, rows: bool, erased: bool) -> bool {
    (shared || rows) && erased
}
