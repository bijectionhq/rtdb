//! Distance bounds shared by geometry filters and join admission.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: spatial_distance = RTDB.Query.Binary64.finiteNonnegative
pub open spec fn valid_distance_spec(bits: u64) -> bool {
    bits < 9218868437227405312 || bits == 9223372036854775808
}
}

/// Every sign-clear finite binary64 value and the other encoding of zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == valid_distance_spec(bits)))]
pub(super) fn valid_distance(bits: u64) -> bool {
    bits < 0x7ff0_0000_0000_0000 || bits == 0x8000_0000_0000_0000
}
