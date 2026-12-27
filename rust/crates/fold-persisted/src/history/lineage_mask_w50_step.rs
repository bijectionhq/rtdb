//! A kept group must name a projection of this row exactly once and at this place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn admissible(projected: bool, repeated: bool, same_place: bool) -> bool {
    !repeated && projected && same_place
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admissible(projected, repeated, same_place)))]
pub(super) fn accept_group(projected: bool, repeated: bool, same_place: bool) -> bool {
    projected && !repeated && same_place
}
