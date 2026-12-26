//! Which enrollment a restored layout may name at the observed cut.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (id != 0 && generation > 0 && generation <= observed),
))]
// lean-link: keyed_wake = RTDB.Writer.KeyedWake.visibleLayout
pub(super) fn visible_layout(id: u128, generation: u64, observed: u64) -> bool {
    id != 0 && generation != 0 && generation <= observed
}
