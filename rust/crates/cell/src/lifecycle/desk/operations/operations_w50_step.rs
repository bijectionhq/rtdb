//! Only the winner recorded for this exact move can resolve a failure to carry it.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn winner<T>(same_request: bool, outcome: Option<T>) -> Option<T> {
    if !same_request { None } else { outcome }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == winner(same_request, outcome)))]
pub(super) fn recorded_move<T>(same_request: bool, outcome: Option<T>) -> Option<T> {
    if same_request { outcome } else { None }
}
