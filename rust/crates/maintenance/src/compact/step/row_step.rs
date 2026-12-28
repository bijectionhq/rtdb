//! What a merge asks of one row, by its operation and the cohort of its time.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::time::EventOp;
use super::{cohort_step::Action, merge_step as merge, resolution_step::Cohort, visit_step as visit};
use crate::compact::same_time_step::stays_whole;
#[cfg(verus_keep_ghost)]
use super::cohort_step::route;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a row's turn in its cohort leaves to do.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Turn {
    /// An erase of its time covers it, and this is the answer about it.
    Hidden { behind: bool, whole: bool, parts: u64 },
    /// It is an erase, and one marker stays of it.
    Mark,
    /// The newer rows of its time decide which parts stay.
    Resolve,
}

/// One row's turn, the cohort after it, and whether the calculator starts a new time before it.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Plan {
    pub(crate) turn: Turn,
    pub(crate) next: Cohort,
    pub(crate) reset: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn turned(action: Action) -> Turn {
    match action {
        Action::Behind => Turn::Hidden { behind: true, whole: false, parts: 0 },
        Action::Erase => Turn::Mark,
        Action::Resolve => Turn::Resolve,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == turned(action),
))]
pub(crate) fn turn(action: Action) -> Turn {
    match action {
        Action::Behind => {
            let (behind, whole, parts) = merge::hidden();
            Turn::Hidden { behind, whole, parts }
        }
        Action::Erase => Turn::Mark,
        Action::Resolve => Turn::Resolve,
    }
}

/// The turn follows from the cohort before the row, so an erase never hides itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.turn == turned(route(held.erased, op is Erase)),
        out.next.time == if held.erased { held.time } else { Some(at) },
        out.next.erased == (held.erased || op is Erase),
        out.reset == merge::restart(held, at),
))]
pub(crate) fn plan(held: Cohort, op: EventOp, at: i64) -> Plan {
    let (action, next, reset) = merge::transition(held, op, at);
    Plan { turn: turn(action), next, reset }
}

/// Whether a row stays whole whatever the newer rows of its time cover.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (positioned || commit_position != 0 || op is Redacted),
))]
pub(crate) fn whole_row(positioned: bool, commit_position: u32, op: EventOp) -> bool {
    stays_whole(positioned, commit_position, merge::redacted(op))
}

/// Whether the cohort has to say if one of its rows erases.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(op is Erase),
))]
pub(crate) fn asks_cohort(op: EventOp) -> bool {
    visit::asks_cohort(merge::erases(op))
}

/// Whether the row stays with the current ones, as an erase or beside one of its time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> visit::marked(op is Erase, cohort_erases),
))]
pub(crate) fn cohort_marker(op: EventOp, cohort_erases: Option<bool>) -> bool {
    visit::marker(merge::erases(op), cohort_erases)
}

/// The answer about a row that an erase met before covers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == visit::told(op is Erase, None),
))]
pub(crate) fn covered(op: EventOp) -> (bool, bool, Option<i64>) {
    visit::merged(merge::erases(op), None)
}

/// The answer about a row that no erase covers, and that can be current until `until`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == visit::told(op is Erase, Some(until)),
))]
pub(crate) fn uncovered(op: EventOp, until: Option<i64>) -> (bool, bool, Option<i64>) {
    visit::merged(merge::erases(op), Some(until))
}
