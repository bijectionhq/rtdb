//! Order and change rules for the rows of a census fold.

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

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Advance {
    CutRegressed,
    MomentRegressed,
    Allowed,
}

/// Cut order takes precedence when both clocks regress.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is CutRegressed <==> behind(at, held),
    out is MomentRegressed <==> !behind(at, held) && behind(moment, previous),
    out is Allowed <==> at >= held && moment >= previous,
))]
pub(super) fn check_clocks(at: i64, held: i64, moment: i64, previous: i64) -> Advance {
    if regresses(at, held) {
        Advance::CutRegressed
    } else if regresses(moment, previous) {
        Advance::MomentRegressed
    } else {
        Advance::Allowed
    }
}

/// Reschedule only a changed deadline and discard rows with neither present nor future counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <==> previous != next,
    out.1 <==> (!counted && next is None),
))]
pub(super) fn row_updates(previous: Option<i64>, next: Option<i64>, counted: bool) -> (bool, bool) {
    let reschedule = match (previous, next) {
        (Some(old), Some(new)) => old != new,
        (None, None) => false,
        (Some(_), None) | (None, Some(_)) => true,
    };
    (reschedule, !counted && next.is_none())
}
