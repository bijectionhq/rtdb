#![allow(unexpected_cfgs)]

//! Physical membership is independent of the frame's signed version offset.
//! A birth seals exactly the first record. A continuing frame may also be
//! first, for example after a writer change.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (0 < base <= previous + 1 && previous < last <= allowed
            && index < last - previous && (!birth || last == base)),
        out matches Some(at) ==> at as int == previous + 1 + index,
))]
pub(super) fn position(base: u64, allowed: u64, previous: u64, last: u64, index: u64, birth: bool) -> Option<u64> {
    if base == 0 || previous < base - 1 || previous >= last || last > allowed
        || index >= last - previous || (birth && last != base)
    {
        return None;
    }
    Some(previous + 1 + index)
}

/// Only a fresh creation has an initial writer epoch. A fork can have
/// a predecessor and must still name this segment's child database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (database == child && match created {
            Some(epoch) => empty && database != 0 && epoch != 0,
            None => true,
        }),
))]
pub(super) fn origin(database: u128, child: u128, created: Option<u64>, empty: bool) -> bool {
    if database != child { return false; }
    match created {
        Some(epoch) => empty && child != 0 && epoch != 0,
        None => true,
    }
}
