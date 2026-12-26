//! What the defaults and options of an admitted read may be, and what a statement puts in their place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the default valid time of a read asks for.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum InstantCheck<T> {
    /// A default range is set as well.
    Conflict,
    /// The instant still has to have a successor.
    Check(T),
    Unset,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn instant_asks<T>(instant: Option<T>, ranged: bool) -> InstantCheck<T> {
    match instant {
        Some(at) => if ranged { InstantCheck::Conflict } else { InstantCheck::Check(at) },
        None => InstantCheck::Unset,
    }
}

pub open spec fn exclusive(instant: bool, ranged: bool) -> bool { !(instant && ranged) }

/// The value of the statement where it has one, and that of the session otherwise.
pub open spec fn stated<T>(statement: Option<T>, held: T) -> T {
    match statement { Some(value) => value, None => held }
}

pub open spec fn kept<T>(held: Option<T>, keeps: bool) -> Option<T> { if keeps { held } else { None } }

pub open spec fn reversed(range: Option<(u128, u128)>) -> bool {
    match range { Some((start, end)) => start > end, None => false }
}

}

/// Whether batches and sorts have room for at least one row and one byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (batch_rows > 0 && list_batch_rows > 0 && sort_bytes > 0),
))]
pub(super) fn options_have_room(batch_rows: usize, list_batch_rows: usize, sort_bytes: usize) -> bool {
    batch_rows > 0 && list_batch_rows > 0 && sort_bytes > 0
}

/// What is still to be asked of a default valid time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == instant_asks(instant, ranged),
))]
pub(super) fn instant_check<T>(instant: Option<T>, ranged: bool) -> InstantCheck<T> {
    match instant {
        Some(at) => if ranged { InstantCheck::Conflict } else { InstantCheck::Check(at) },
        None => InstantCheck::Unset,
    }
}

/// Whether a read has at most one of the two default valid times.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> exclusive(instant, ranged),
))]
pub(super) fn defaults_agree(instant: bool, ranged: bool) -> bool {
    !instant || !ranged
}

/// Whether a range of row identities starts past its end. Each identity is read as a big-endian number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> reversed(range),
))]
pub(super) fn range_is_reversed(range: Option<(u128, u128)>) -> bool {
    match range {
        Some((start, end)) => start > end,
        None => false,
    }
}

/// The clock of a statement, and whether it is pinned.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stated(statement, held),
))]
pub(super) fn statement_clock<T>(held: T, statement: Option<T>) -> T {
    match statement {
        Some(clock) => clock,
        None => held,
    }
}

/// The trace parent of a read. No parent leaves the one that it has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if later is Some { later } else { held },
))]
pub(super) fn trace_parent<T>(held: Option<T>, later: Option<T>) -> Option<T> {
    match later {
        Some(parent) => Some(parent),
        None => held,
    }
}

/// The snapshot token of a statement that may clear it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == kept(held, !clears),
))]
pub(super) fn token_after<T>(held: Option<T>, clears: bool) -> Option<T> {
    if clears { None } else { held }
}

/// The tracer of a read, where it traces queries.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == kept(held, traces_queries),
))]
pub(super) fn query_tracer<T>(held: Option<T>, traces_queries: bool) -> Option<T> {
    if traces_queries { held } else { None }
}
