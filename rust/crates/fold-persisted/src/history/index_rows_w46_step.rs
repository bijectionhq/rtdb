//! Only a recorded gap prevents an inherited row lookup.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: inherited_index = RTDB.Recovery.InheritedIndex.complete
pub(super) open spec fn covered(recorded: Option<bool>) -> bool {
    recorded != Some(false)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> covered(recorded)))]
pub(super) fn whole(recorded: Option<bool>) -> bool {
    match recorded {
        Some(whole) => whole,
        None => true,
    }
}
