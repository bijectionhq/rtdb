//! Whether a kept record tells the same end as the standing, whom the end is told, and in how many pools the log is looked for.
//!
//! `verification/verus/w20_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What both a standing and a kept record tell of an end.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct EndFacts {
    pub(super) head_version: u64,
    pub(super) position: u64,
    pub(super) unreadable_by: Option<i64>,
    pub(super) dropped_at: Option<i64>,
    /// Whether somebody ordered the drop.
    pub(super) ordered: Option<bool>,
}

/// What follows from one look for the log.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Look {
    /// The pool that was asked holds it.
    Settled,
    /// Look in the next pool, with so many looks left after that one.
    Again(u32),
    /// No pool that the records name holds it.
    Nowhere,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A fact that the record does not keep is no contradiction.
pub(super) open spec fn told_same<T>(kept: Option<T>, read: Option<T>) -> bool { kept is None || kept == read }

pub(super) open spec fn same_end(kept: EndFacts, read: EndFacts) -> bool {
    kept.head_version == read.head_version && kept.position == read.position
        && told_same(kept.unreadable_by, read.unreadable_by) && told_same(kept.dropped_at, read.dropped_at)
        && told_same(kept.ordered, read.ordered)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> told_same(kept, read)))]
fn time_agrees(kept: Option<i64>, read: Option<i64>) -> bool {
    match (kept, read) {
        (None, _) => true,
        (Some(kept), Some(read)) => kept == read,
        (Some(_), None) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> told_same(kept, read)))]
fn order_agrees(kept: Option<bool>, read: Option<bool>) -> bool {
    match (kept, read) {
        (None, _) => true,
        (Some(kept), Some(read)) => kept == read,
        (Some(_), None) => false,
    }
}

/// Whether the record tells the end that was read of the standing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_end(kept, read)))]
pub(super) fn end_agrees(kept: EndFacts, read: EndFacts) -> bool {
    kept.head_version == read.head_version && kept.position == read.position
        && time_agrees(kept.unreadable_by, read.unreadable_by) && time_agrees(kept.dropped_at, read.dropped_at)
        && order_agrees(kept.ordered, read.ordered)
}

/// Whether all that a record keeps agrees. `pool` and `end` are `None` in a record from before these were kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> pool == Some(false) || end == Some(false)))]
pub(super) fn facts_agree(pool: Option<bool>, end: Option<bool>) -> bool {
    let pool_agrees = match pool {
        Some(same) => same,
        None => true,
    };
    match end {
        Some(same) => pool_agrees && same,
        None => pool_agrees,
    }
}

/// Whether the record of a loss is of the successor that the standing names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> named == Some(recorded)))]
pub(super) fn names_heir(named: Option<u128>, recorded: u128) -> bool {
    match named {
        Some(named) => named == recorded,
        None => false,
    }
}

/// `holds` says that the log of the pool that was asked has the database. `left` counts the further looks.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Settled <==> holds,
        out is Nowhere <==> !holds && left == 0,
        out matches Look::Again(rest) ==> rest < left && rest + 1 == left,
))]
pub(super) fn after_look(holds: bool, left: u32) -> Look {
    if holds {
        Look::Settled
    } else if left == 0 {
        Look::Nowhere
    } else {
        Look::Again(left - 1)
    }
}

/// Whether the caller belongs to the audience of a database that is still bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !hidden && admits))]
pub(super) fn is_admitted(hidden: bool, admits: bool) -> bool {
    !hidden && admits
}

/// Whether the end is read for the caller. `unrouted`: its pool is known only after that read, so the grant is judged again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !covered && !unrouted))]
pub(super) fn may_look(covered: bool, unrouted: bool) -> bool {
    covered || unrouted
}

/// Whether the grant covers the pool that holds the database. `holder` is what it says of a pool that only a look at the logs found, and
/// takes the place of the first answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        holder matches Some(own) ==> out == own,
        holder is None ==> out == covered,
))]
pub(super) fn covers_holder(covered: bool, holder: Option<bool>) -> bool {
    match holder {
        Some(own) => own,
        None => covered,
    }
}
