//! An active incident must be the one selected by the drop envelope.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn covered(active_matches: Option<bool>) -> bool {
    active_matches != Some(false)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> covered(active_matches)))]
pub(super) fn covers_incident(active_matches: Option<bool>) -> bool {
    match active_matches {
        None => true,
        Some(selected) => selected,
    }
}
