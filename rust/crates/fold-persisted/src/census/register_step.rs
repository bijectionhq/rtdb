//! What a stored census register must state.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a stored birth starts.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum EntryStart {
    At { position: u64, time: i64 },
    NoPosition,
    NoTime,
}

/// The live totals of one stored table. A refusal names the first field that is absent.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum StoredTotals {
    Whole { live_keys: u64, key_bytes: u64, value_bytes: u64, index_bytes: u64 },
    NoLiveKeys,
    NoKeyBytes,
    NoValueBytes,
    NoIndexBytes,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn starts(position: Option<u64>, time: Option<i64>) -> EntryStart {
    match position {
        None => EntryStart::NoPosition,
        Some(position) => match time {
            None => EntryStart::NoTime,
            Some(time) => EntryStart::At { position, time },
        },
    }
}

pub(super) open spec fn totals_stated(
    live_keys: Option<u64>, key_bytes: Option<u64>, value_bytes: Option<u64>, index_bytes: Option<u64>,
) -> StoredTotals {
    if live_keys is None { StoredTotals::NoLiveKeys }
    else if key_bytes is None { StoredTotals::NoKeyBytes }
    else if value_bytes is None { StoredTotals::NoValueBytes }
    else if index_bytes is None { StoredTotals::NoIndexBytes }
    else {
        StoredTotals::Whole {
            live_keys: live_keys->Some_0, key_bytes: key_bytes->Some_0,
            value_bytes: value_bytes->Some_0, index_bytes: index_bytes->Some_0,
        }
    }
}

}

/// Where a stored entry starts. The position is asked first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == starts(position, time),
))]
pub(super) fn entry_start(position: Option<u64>, time: Option<i64>) -> EntryStart {
    match position {
        None => EntryStart::NoPosition,
        Some(position) => match time {
            None => EntryStart::NoTime,
            Some(time) => EntryStart::At { position, time },
        },
    }
}

/// The live totals of one stored table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == totals_stated(live_keys, key_bytes, value_bytes, index_bytes),
))]
pub(super) fn stored_totals(
    live_keys: Option<u64>, key_bytes: Option<u64>, value_bytes: Option<u64>, index_bytes: Option<u64>,
) -> StoredTotals {
    let Some(live_keys) = live_keys else { return StoredTotals::NoLiveKeys };
    let Some(key_bytes) = key_bytes else { return StoredTotals::NoKeyBytes };
    let Some(value_bytes) = value_bytes else { return StoredTotals::NoValueBytes };
    let Some(index_bytes) = index_bytes else { return StoredTotals::NoIndexBytes };
    StoredTotals::Whole { live_keys, key_bytes, value_bytes, index_bytes }
}
