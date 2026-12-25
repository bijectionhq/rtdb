#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (time < previous_time || (time == previous_time && ordinal < previous_ordinal)),
))]
pub(crate) fn precedes(time: i64, ordinal: u64, previous_time: i64, previous_ordinal: u64) -> bool {
    time < previous_time || (time == previous_time && ordinal < previous_ordinal)
}

/// Whether an event at `(time, bucket, ordinal)` may follow the one at `previous` in the events of a row, which come newest
/// first. The bucket of a transaction decides before the ordinal within it, and no place comes twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (event.0 < previous.0 || (event.0 == previous.0
        && (event.1 < previous.1 || (event.1 == previous.1 && event.2 < previous.2)))),
))]
pub(crate) fn follows(event: (i64, u128, u64), previous: (i64, u128, u64)) -> bool {
    if event.0 == previous.0 && event.1 != previous.1 { return event.1 < previous.1; }
    precedes(event.0, event.2, previous.0, previous.2)
}
