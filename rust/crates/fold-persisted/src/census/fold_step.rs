//! Order, grouping and change rules for the rows of a census fold.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn behind(at: i64, held: i64) -> bool {
    at < held
}

pub open spec fn latest(at: i64, held: i64) -> i64 {
    if at < held { held } else { at }
}
}

/// Whether a fold that stands at `held` was asked to go back to `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> behind(at, held),
))]
pub(super) fn regresses(at: i64, held: i64) -> bool {
    at < held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == latest(at, held), out >= at, out >= held,
))]
pub(super) fn later(at: i64, held: i64) -> i64 {
    if at < held { held } else { at }
}

/// Whether the next change of a row falls at `at` or before it. A row without one never changes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (change matches Some(time) && time <= at),
))]
pub(super) fn change_due(change: Option<i64>, at: i64) -> bool {
    match change { Some(time) => time <= at, None => false }
}

/// Whether a put may write a row: a new one, or one that is held in the same group.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (held is None || held == Some(bucket)),
))]
pub(super) fn admits_put(held: Option<usize>, bucket: usize) -> bool {
    match held { Some(held) => held == bucket, None => true }
}

/// Whether a counted version is of an earlier table of its name. Version zero names no transaction, so it does not tell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (version != 0 && predates),
))]
pub(super) fn earlier_table(version: u64, predates: bool) -> bool {
    version > 0 && predates
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!counted && rows == 0),
))]
pub(super) fn counts_any(counted: bool, rows: usize) -> bool {
    counted || rows > 0
}
