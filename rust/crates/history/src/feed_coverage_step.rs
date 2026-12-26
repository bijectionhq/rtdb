//! Which routes a feed reader asks about, in what order, and what a positional reply tells of each.
//!
//! `verification/verus/w29_c02_steps` mounts this file and `rust/crates/history` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The place, among `count` members in order, of the one that is `step` places behind the first `passed`.
pub(super) open spec fn slot(passed: usize, step: usize, count: usize) -> int {
    if passed + step < count { passed + step } else { passed + step - count }
}

} // verus!

/// Whether a commit makes its database due for a second read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> owed && wanted))]
pub(super) fn rereads(owed: bool, wanted: bool) -> bool {
    owed && wanted
}

/// Whether a database only takes its turn in the sweep. Each other wanted database is asked about at every probe.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> wanted && settled))]
pub(super) fn takes_turns(wanted: bool, settled: bool) -> bool {
    wanted && settled
}

/// Whether a positional reply can be read at all. One of another length identifies no route.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> routes == databases))]
pub(super) fn reply_fits(routes: usize, databases: usize) -> bool {
    routes == databases
}

/// What the reply says of one database. A place that is absent and one that is unanswered say the same: nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (reply matches Some(route) && route is Some),
    out matches Some(serves) ==> reply == Some(Some(serves)),
))]
pub(super) fn told(reply: Option<Option<bool>>) -> Option<bool> {
    match reply {
        Some(route) => route,
        None => None,
    }
}

/// The least share of `count` members with which ten shares cover them all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int * 10 >= count as int,
    (out as int) * 10 < count as int + 10,
))]
pub(super) fn tenth(count: usize) -> usize {
    if count % 10 == 0 { count / 10 } else { count / 10 + 1 }
}

/// The member to ask as number `step` of a share that starts behind the first `passed` members and goes around.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        passed <= count,
        step < count,
    ensures
        out == slot(passed, step, count),
        out < count,
))]
pub(super) fn rotation_slot(passed: usize, step: usize, count: usize) -> usize {
    let ahead = count - passed;
    if step < ahead { passed + step } else { step - ahead }
}

/// Where the next share starts. A probe that swept nothing keeps the place of the one before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    swept is Some ==> out == swept,
    swept is None ==> out == held,
))]
pub(super) fn sweep_place<D>(swept: Option<D>, held: Option<D>) -> Option<D> {
    match swept {
        Some(last) => Some(last),
        None => held,
    }
}
