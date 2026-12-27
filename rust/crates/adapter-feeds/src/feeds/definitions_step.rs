//! Registration history, event positions and missing feed definitions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Position {
    Recorded(u64),
    ByTime,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn record<T>(at: u64, definition: T) -> (u64, Option<T>) { (at, Some(definition)) }

pub open spec fn absent_at<T>(definition: Option<T>, through: u64) -> Option<u64> {
    if definition is None { Some(through) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_table { Some(definition) } else { None },
))]
pub(super) fn builtin<T>(same_table: bool, definition: T) -> Option<T> {
    if same_table { Some(definition) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == record(0, definition),
))]
pub(super) fn genesis<T>(definition: T) -> (u64, Option<T>) {
    registered(0, definition)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == record(at, definition),
))]
pub(super) fn registered<T>(at: u64, definition: T) -> (u64, Option<T>) {
    (at, Some(definition))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (at, None::<T>),
))]
pub(super) fn removed<T>(at: u64) -> (u64, Option<T>) {
    (at, None)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match recorded { Some(at) => Position::Recorded(at), None => Position::ByTime },
))]
pub(super) fn position(recorded: Option<u64>) -> Position {
    match recorded {
        Some(at) => Position::Recorded(at),
        None => Position::ByTime,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(value) => entry.1 == Some(*value), None => entry.1 is None },
))]
pub(super) fn current<T>(entry: &(u64, Option<T>)) -> Option<&T> {
    entry.1.as_ref()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == absent_at(definition, through),
))]
pub(super) fn drop_lookup<T>(definition: Option<&T>, through: u64) -> Option<u64> {
    match definition { Some(_) => None, None => Some(through) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if known_drop { Ok(()) } else { Err(()) },
))]
pub(super) fn admit_absence(known_drop: bool) -> Result<(), ()> {
    if known_drop { Ok(()) } else { Err(()) }
}
