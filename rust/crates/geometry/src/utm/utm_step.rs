//! Zones, hemispheres, signs and series terms of the UTM and UPS projections.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// Zone 1 lies around 177 degrees west, and each zone is six degrees wide.
pub open spec fn meridian(zone: int) -> int {
    6 * zone - 183
}

/// The positive side of the IEEE comparison includes positive infinity.
// lean-link: spatial_distance = RTDB.Query.Binary64.strictlyPositive
pub open spec fn is_north_spec(bits: u64) -> bool {
    0 < bits && bits <= 9218868437227405312
}

/// The bits of either zero.
// lean-link: spatial_distance = RTDB.Query.Binary64.numericZero
pub open spec fn is_pole_spec(bits: u64) -> bool {
    bits == 0 || bits == 9223372036854775808
}

/// The northing of a pole's grid falls along the meridian of Greenwich in the north and rises in the south.
pub open spec fn sense(north: bool) -> int {
    if north { -1 } else { 1 }
}
}

/// The central meridian of a zone in degrees.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == meridian(zone as int),
))]
pub(crate) fn meridian_degrees(zone: u8) -> i32 {
    6 * (zone as i32) - 183
}

/// The multiple of the angle in a term of a Krüger series, counted from zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        term < usize::MAX / 2 ==> out == 2 * (term + 1),
        term >= usize::MAX / 2 ==> out == usize::MAX,
))]
pub(crate) fn harmonic(term: usize) -> usize {
    if term < usize::MAX / 2 { 2 * (term + 1) } else { usize::MAX }
}

/// The false northing in metres, which keeps southern northings above zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        north ==> out == 0,
        !north ==> out == 10_000_000,
))]
pub(crate) fn false_northing(north: bool) -> u32 {
    if north { 0 } else { 10_000_000 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == -sense(north),
))]
pub(crate) fn latitude_sign(north: bool) -> i8 {
    if north { 1 } else { -1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == sense(north),
))]
pub(crate) fn northing_sign(north: bool) -> i8 {
    if north { -1 } else { 1 }
}

/// Whether the latitude with these bits is north of the equator, which belongs to the south.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> is_north_spec(bits),
))]
pub(crate) fn is_north(bits: u64) -> bool {
    bits > 0 && bits <= 0x7ff0_0000_0000_0000
}

/// Whether the distance with these bits is that of the pole itself, which has no longitude.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> is_pole_spec(bits),
))]
pub(crate) fn is_pole(bits: u64) -> bool {
    bits == 0 || bits == 0x8000_0000_0000_0000
}
