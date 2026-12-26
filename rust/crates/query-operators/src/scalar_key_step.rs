//! Scalar reader eligibility, signed widening and stored hash representations.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn binds(same: bool, plain: bool) -> bool { same && plain }
pub open spec fn plain(extension: bool, valid: bool) -> bool { !extension && valid }
pub open spec fn boolean(value: bool) -> u32 { if value { 17 } else { 19 } }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (entries == 0),
))]
pub(crate) fn bare(entries: usize) -> bool {
    entries == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == binds(same, metadata),
))]
pub(crate) fn bindable(same: bool, metadata: bool) -> bool {
    same && metadata
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == plain(extension, valid),
))]
pub(crate) fn plain_metadata(extension: bool, valid: bool) -> bool {
    !extension && valid
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (physical && logical && nullable),
))]
pub(crate) fn null_column(physical: bool, logical: bool, nullable: bool) -> bool {
    physical && logical && nullable
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (keyed && stored),
))]
pub(crate) fn readable(keyed: bool, stored: bool) -> bool {
    keyed && stored
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == signed8,
))]
pub(crate) fn widen_i8(signed8: i8) -> i64 {
    signed8 as i64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == signed16,
))]
pub(crate) fn widen_i16(signed16: i16) -> i64 {
    signed16 as i64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == signed32,
))]
pub(crate) fn widen_i32(signed32: i32) -> i64 {
    signed32 as i64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == boolean(value),
))]
pub(crate) fn boolean_hash(value: bool) -> u32 {
    if value { 17 } else { 19 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (xx as i32, murmur as i32),
))]
pub(crate) fn bloom_pair(xx: u32, murmur: u32) -> (i32, i32) {
    (xx as i32, murmur as i32)
}
