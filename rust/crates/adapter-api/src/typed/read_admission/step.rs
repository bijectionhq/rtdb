//! Mechanical rules after projection of a read and one answer.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same && (exact matches Some(at) ==> at == position)
        && (least matches Some(at) ==> at <= position)),
))]
pub(super) fn selector(same: bool, exact: Option<u64>, least: Option<u64>, position: u64) -> bool {
    same && match exact { Some(at) => at == position, None => true }
        && match least { Some(at) => at <= position, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (token == recipe && (token ==> eligible) && (eligible && !may_stop ==> token)),
))]
pub(super) fn record(eligible: bool, may_stop: bool, token: bool, recipe: bool) -> bool {
    token == recipe && (!token || eligible) && (!eligible || may_stop || token)
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum TimeFault {
    Opening,
    Interval,
}

/// A head opening may report a lower bound alone. A reported upper bound needs an ordered pair.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Err(TimeFault::Opening) <==> ((lo is Some || hi is Some) && !(head && tables == 0 && !joined && complete)),
    out == Err(TimeFault::Interval) <==> (head && tables == 0 && !joined && complete
        && (hi matches Some(end) && !(lo matches Some(start) && start <= end))),
    out is Ok <==> ((lo is None && hi is None) || (head && tables == 0 && !joined && complete
        && (hi matches Some(end) ==> (lo matches Some(start) && start <= end)))),
))]
pub(super) fn witnessed_time(
    head: bool, tables: usize, joined: bool, complete: bool, lo: Option<i64>, hi: Option<i64>,
) -> Result<(), TimeFault> {
    if lo.is_none() && hi.is_none() {
        return Ok(());
    }
    if !head || tables != 0 || joined || !complete {
        return Err(TimeFault::Opening);
    }
    match (lo, hi) {
        (_, None) => Ok(()),
        (Some(start), Some(end)) if start <= end => Ok(()),
        _ => Err(TimeFault::Interval),
    }
}
