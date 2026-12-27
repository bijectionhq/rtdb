//! The evidence a hosted row event must carry before its receipt can count.
//!
//! Mounted by `verification/verus/w50_a02_steps` and checked in place in the adapter.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn complete(
    table: bool, erased: bool, identified: bool, transition: bool, replacement: bool, naming: bool,
) -> bool {
    table && (erased ==> identified) && transition && replacement && naming
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == complete(table, erased, identified, transition, replacement, naming),
))]
pub(super) fn event_evidence(
    table: bool, erased: bool, identified: bool, transition: bool, replacement: bool, naming: bool,
) -> bool {
    if !table || (erased && !identified) { return false; }
    transition && replacement && naming
}
