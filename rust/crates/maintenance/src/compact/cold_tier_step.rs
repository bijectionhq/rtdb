//! Cold file limits, promotion, profile selection and physical page sizes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn historical(level: u32, dated: bool) -> bool {
    level > 0 && dated
}

pub open spec fn promote(history: bool, level: u32, aged: bool) -> bool {
    history && level > 0 && aged
}

pub open spec fn archive(accelerated: bool, staged: bool, requested: bool) -> bool {
    requested && !accelerated && !staged
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (low <= bytes <= high),
))]
pub(crate) fn file_size(bytes: u64, low: u64, high: u64) -> bool {
    low <= bytes && bytes <= high
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bps <= denominator),
))]
pub(crate) fn patch_share(bps: u32, denominator: u64) -> bool {
    bps as u64 <= denominator
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (indexed > 0 && archive > 0),
))]
pub(crate) fn group_sizes(indexed: usize, archive: usize) -> bool {
    indexed != 0 && archive != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if micros <= i64::MAX { Some(micros as i64) } else { None },
))]
pub(crate) fn warm_micros(micros: u128) -> Option<i64> {
    if micros > i64::MAX as u128 { None } else { Some(micros as i64) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> promote(history, level, aged),
))]
pub(crate) fn cold_output(history: bool, level: u32, aged: bool) -> bool {
    history && level != 0 && aged
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if small { 64usize } else { rows },
))]
pub(crate) fn cold_rows(rows: usize, small: bool) -> usize {
    if small { 64 } else { rows }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if !small { rows } else if rows < 1 { 1usize }
        else if rows > 16 { 16usize } else { rows },
))]
pub(crate) fn warm_rows(rows: usize, small: bool) -> usize {
    if !small { rows } else if rows == 0 { 1 } else if rows > 16 { 16 } else { rows }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if 0 <= level <= u32::MAX { level as u32 } else { u32::MAX },
))]
pub(crate) fn trie_level(level: i64) -> u32 {
    if level < 0 || level > u32::MAX as i64 { u32::MAX } else { level as u32 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> historical(level, dated),
))]
pub(crate) fn historical_trie(level: u32, dated: bool) -> bool {
    dated && level != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if year >= 0 && i64::MIN <= day * 86400000000 <= i64::MAX {
        Some((day * 86400000000) as i64)
    } else { None },
))]
pub(crate) fn ceiling_micros(year: i32, day: i64) -> Option<i64> {
    if year < 0 { None } else { day.checked_mul(86_400_000_000) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> archive(accelerated, staged, requested),
))]
pub(crate) fn archive_profile(accelerated: bool, staged: bool, requested: bool) -> bool {
    !accelerated && !staged && requested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (used < capacity),
))]
pub(crate) fn manifest_room(used: usize, capacity: usize) -> bool {
    used < capacity
}
