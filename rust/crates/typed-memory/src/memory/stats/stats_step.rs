//! The counts and estimates of table statistics, the one form of a key that equal values share, and who may learn them.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn raised(total: u64, by: u64) -> int {
    if total + by > u64::MAX { u64::MAX as int } else { total + by }
}

pub(crate) open spec fn lowered(total: u64, by: u64) -> int {
    if total < by { 0 } else { total - by }
}

/// An estimate of keys, of which there is one at least and one at most for each live row.
pub(crate) open spec fn bounded(estimate: u64, live_rows: u64) -> u64 {
    let some = if estimate < 1 { 1u64 } else { estimate };
    if some > live_rows { live_rows } else { some }
}

/// The ten thousandths of a table that one of `distinct` keys has, between one and all of them.
pub(crate) open spec fn share(distinct: int) -> int {
    let even = 10_000int / distinct;
    if even < 1 { 1 } else if even > 10_000 { 10_000 } else { even }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == raised(total, by)))]
pub(super) fn added(total: u64, by: u64) -> u64 {
    if by > u64::MAX - total { u64::MAX } else { total + by }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lowered(total, by)))]
pub(super) fn taken(total: u64, by: u64) -> u64 {
    if total < by { 0 } else { total - by }
}

/// Whether one more key takes a tracker beyond the keys that it counts one by one. A key that it already has never does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (count == 0 && keys >= most)))]
pub(super) fn spills(count: u64, keys: usize, most: usize) -> bool {
    count == 0 && keys >= most
}

/// What is left of a count when one goes, or nothing when that was the last.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> count > 1,
    out matches Some(left) ==> left + 1 == count,
))]
pub(super) fn left_after(count: u64) -> Option<u64> {
    if count > 1 { Some(count - 1) } else { None }
}

/// The keys that a sketch stands for. It says nothing after a deletion, nor where its estimate is no number.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> !stale && sound,
    out matches Some(keys) ==> keys == bounded(estimate, live_rows) && keys <= live_rows,
))]
pub(super) fn estimated(stale: bool, sound: bool, estimate: u64, live_rows: u64) -> Option<u64> {
    if stale || !sound {
        return None;
    }
    let some = if estimate < 1 { 1 } else { estimate };
    if some > live_rows { Some(live_rows) } else { Some(some) }
}

/// The word of a key that a sketch registers: its highest thirty-two bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == key as int / 0x1_0000_0000_0000_0000_0000_0000,
))]
pub(super) fn sketch_word(key: u128) -> u32 {
    (key / 0x1_0000_0000_0000_0000_0000_0000) as u32
}

/// Whether statistics are kept of a table: each of its rows is there for every reader and at every time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (valid_time || expires || governed)))]
pub(super) fn tracked(valid_time: bool, expires: bool, governed: bool) -> bool {
    !valid_time && !expires && !governed
}

/// Whether a reader may learn of a table as a whole.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!admitted || governed || !in_scope)))]
pub(super) fn disclosed(admitted: bool, governed: bool, in_scope: bool) -> bool {
    admitted && !governed && in_scope
}

/// The bits that stand for a float among keys: one form for each value that is no number, and one for both zeros.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if nan { quiet } else if zero { 0u64 } else { bits }),
))]
pub(super) fn canonical_float(nan: bool, zero: bool, bits: u64, quiet: u64) -> u64 {
    if nan {
        quiet
    } else if zero {
        0
    } else {
        bits
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> rows > 0,
    out matches Some(mean) ==> mean as int == bytes as int / rows as int,
))]
pub(super) fn mean_bytes(bytes: u64, rows: u64) -> Option<u64> {
    if rows > 0 { Some(bytes / rows) } else { None }
}

/// The part of a table that one key selects, in ten thousandths. No key selects anything of an empty one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> distinct > 0,
    out matches Some(part) ==> part as int == share(distinct as int),
))]
pub(super) fn selected(distinct: u64) -> Option<u16> {
    if distinct == 0 {
        return None;
    }
    let even = 10_000 / distinct;
    if even < 1 {
        Some(1)
    } else if even > 10_000 {
        Some(10_000)
    } else {
        Some(even as u16)
    }
}

/// The most rows that one id has, where there is a row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> rows > 0,
    out matches Some(most) ==> most == 1,
))]
pub(super) fn id_fanout(rows: u64) -> Option<u64> {
    if rows > 0 { Some(1) } else { None }
}

/// Whether an index has a key of more columns than one, whose prefixes are counted apart.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> columns > 1))]
pub(super) fn composite(columns: usize) -> bool {
    columns >= 2
}
