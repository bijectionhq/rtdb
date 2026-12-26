//! What a stored census register must state, and which declaration may follow another.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a stored declaration or birth starts.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum EntryStart {
    At { position: u64, time: i64 },
    NoPosition,
    NoTime,
}

/// The live totals of one stored group. A refusal names the first field that is absent.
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

/// The total of one stored counter, with its moment as it is stored.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum StoredCounter<M> {
    Whole { value: i64, moment: M },
    NoValue,
    NoMoment,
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

pub(super) open spec fn counter_stated<M>(value: Option<i64>, moment: Option<M>) -> StoredCounter<M> {
    match value {
        None => StoredCounter::NoValue,
        Some(value) => match moment {
            None => StoredCounter::NoMoment,
            Some(moment) => StoredCounter::Whole { value, moment },
        },
    }
}

/// One total for each group and one for the rows of no group.
pub open spec fn totals_owed(groups: int) -> int { groups + 1 }

pub open spec fn follows(newest: u64, at: u64) -> bool { newest < at }

}

/// Whether an edit names the declaration that it replaces.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> previous == newest,
))]
pub(super) fn names_replaced(previous: u32, newest: u32) -> bool {
    previous == newest
}

/// Whether a declaration comes after the newest one of a stored history.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> follows(newest, at),
))]
pub(super) fn comes_after(newest: u64, at: u64) -> bool {
    newest < at
}

/// Whether a floor has passed the successor of at least one declaration.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> superseded > 0,
))]
pub(super) fn forgets_any(superseded: usize) -> bool {
    superseded > 0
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

/// The live totals of one stored group.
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

/// The total of one stored counter. The value is asked first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == counter_stated(value, moment),
))]
pub(super) fn stored_counter<M>(value: Option<i64>, moment: Option<M>) -> StoredCounter<M> {
    match value {
        None => StoredCounter::NoValue,
        Some(value) => match moment {
            None => StoredCounter::NoMoment,
            Some(moment) => StoredCounter::Whole { value, moment },
        },
    }
}

/// How many totals an aggregate with `groups` groups has. None past the memory that an address reaches.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(owed) => owed == totals_owed(groups as int), None => totals_owed(groups as int) > usize::MAX },
))]
pub(super) fn totals_due(groups: usize) -> Option<usize> {
    if groups == usize::MAX { None } else { Some(groups + 1) }
}

/// Whether an aggregate has the totals and the counters that its declaration asks for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (totals == totals_owed(groups as int) && counters == declared),
))]
pub(super) fn has_every_total(totals: usize, groups: usize, counters: usize, declared: usize) -> bool {
    match totals_due(groups) {
        Some(due) => totals == due && counters == declared,
        None => false,
    }
}
