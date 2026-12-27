//! Coverage and key binding for owed erases and inherited flags.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn possible(end: u64, observed: u64, required: usize, flagged: usize) -> bool {
    end == observed && required <= flagged
}

pub open spec fn hint(possible_cover: bool, required: usize) -> Option<bool> {
    if !possible_cover { Some(false) }
    else if required == 0 { Some(true) }
    else { None }
}

pub open spec fn same_key(expected: u128, stored: u128) -> bool {
    expected == stored
}

pub open spec fn inherited(reader: u128, member: u128) -> bool {
    reader != member
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == possible(end, observed, required, flagged),
))]
pub(crate) fn can_cover(end: u64, observed: u64, required: usize, flagged: usize) -> bool {
    end == observed && flagged >= required
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == hint(possible_cover, required),
))]
pub(crate) fn coverage_hint(possible_cover: bool, required: usize) -> Option<bool> {
    if !possible_cover { Some(false) } else if required == 0 { Some(true) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == same_key(expected, stored),
))]
pub(crate) fn record_matches(expected: u128, stored: u128) -> bool {
    stored == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if valid_key { Ok(record) } else { Err(()) },
))]
pub(crate) fn checked_record<T>(record: T, valid_key: bool) -> Result<T, ()> {
    if valid_key { Ok(record) } else { Err(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if inherited(reader, member) { Some(member) } else { None },
))]
pub(crate) fn incident_source(reader: u128, member: u128) -> Option<u128> {
    if member == reader { None } else { Some(member) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match read { Some(pair) => Some(pair.0), None => None },
))]
pub(crate) fn unversioned<T, V>(read: Option<(T, V)>) -> Option<T> {
    match read { Some((record, _)) => Some(record), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match record { None => None, Some(value) => Some((key, value)) },
))]
pub(crate) fn flag_entry<K, V>(key: K, record: Option<V>) -> Option<(K, V)> {
    match record { Some(value) => Some((key, value)), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match found { None => Ok(None), Some(Ok(value)) => Ok(Some(value)), Some(Err(_)) => Err(()) },
))]
pub(crate) fn record_value<T>(found: Option<Result<T, ()>>) -> Result<Option<T>, ()> {
    match found {
        None => Ok(None),
        Some(Ok(value)) => Ok(Some(value)),
        Some(Err(_)) => Err(()),
    }
}
