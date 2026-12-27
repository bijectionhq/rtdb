//! Which cuts, redemptions and resumed places an embedded read refuses before it reads.
//!
//! `verification/verus/w31_c06_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a read is admitted at the cut that it states: its evidence embeds that cut, and the database stamped it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> embedded && stamped))]
pub(super) fn admits_cut(embedded: bool, stamped: bool) -> bool {
    embedded && stamped
}

/// Whether a read asks for the contributors of a recorded count and declines the witness that names the record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> redeems && unwitnessed))]
pub(super) fn redeems_unwitnessed(unwitnessed: bool, redeems: bool) -> bool {
    unwitnessed && redeems
}

/// Whether a scan resumes at a place that its routes do not admit. `admitted` is absent where it starts anew.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> admitted == Some(false)))]
pub(super) fn resumes_outside(admitted: Option<bool>) -> bool {
    match admitted {
        Some(admitted) => !admitted,
        None => false,
    }
}
