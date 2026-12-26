//! Whether the control record behind a head names one move.
//!
//! `verification/verus/w27_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `control` is the record of the move `wanted`.
pub open spec fn names<B>(control: Option<(u128, B)>, wanted: u128) -> bool {
    control matches Some((id, _)) && id == wanted
}

}

/// Whether a head selects the move `wanted`. A head without a control record selects none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == names(control, wanted),
))]
pub(crate) fn names_move<B>(control: Option<(u128, B)>, wanted: u128) -> bool {
    match control {
        Some((id, _)) => id == wanted,
        None => false,
    }
}
