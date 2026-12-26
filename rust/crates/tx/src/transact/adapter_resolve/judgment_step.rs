//! Predecessor cuts, publication admission and counter evidence for typed judgments.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn prior(position: u64) -> u64 {
    if position == 0 { 0 } else { (position - 1) as u64 }
}

pub open spec fn moment(grant: Option<i64>, at: i64, floor: i64) -> i64 {
    match grant {
        Some(time) => time,
        None => if floor > at { floor } else { at },
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (manifest && !settlement),
))]
pub(crate) fn missing_settlement(manifest: bool, settlement: bool) -> bool {
    manifest && !settlement
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(incarnation && !publication),
))]
pub(crate) fn invalid_counter_context(publication: bool, incarnation: bool) -> bool {
    publication || !incarnation
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if validation { None } else { Some(prior(position)) },
))]
pub(crate) fn read_through(validation: bool, position: u64) -> Option<u64> {
    if validation { None } else if position == 0 { Some(0) } else { Some(position - 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match assigned { Some(time) => time, None => head },
))]
pub(crate) fn binding_clock(assigned: Option<i64>, head: i64) -> i64 {
    match assigned { Some(time) => time, None => head }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == moment(grant, at, floor),
))]
pub(crate) fn census_time(grant: Option<i64>, at: i64, floor: i64) -> i64 {
    match grant {
        Some(time) => time,
        None => if at < floor { floor } else { at },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> epoch > 0,
))]
pub(crate) fn valid_epoch(epoch: u64) -> bool {
    epoch != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rows > 0,
))]
pub(crate) fn record_debt(rows: usize) -> bool {
    rows != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> adds > 0,
))]
pub(crate) fn needs_actor(adds: usize) -> bool {
    adds != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !settlement,
))]
pub(crate) fn answer_validation(settlement: bool) -> bool {
    !settlement
}
