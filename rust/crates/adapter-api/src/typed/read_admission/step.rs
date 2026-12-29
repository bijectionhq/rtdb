//! Mechanical rules after projection of a read and one answer.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same && (exact matches Some(at) ==> at == position)
        && (least matches Some(at) ==> at <= position)),
))]
// lean-link: adapter_read_page = RTDB.Read.WireEvidence.selected
pub(super) fn selector(same: bool, exact: Option<u64>, least: Option<u64>, position: u64) -> bool {
    same && match exact { Some(at) => at == position, None => true }
        && match least { Some(at) => at <= position, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (token == recipe && (token ==> eligible) && (eligible && !may_stop ==> token)),
))]
// lean-link: adapter_read_page = RTDB.Read.WireEvidence.recordPair
pub(super) fn record(eligible: bool, may_stop: bool, token: bool, recipe: bool) -> bool {
    token == recipe && (!token || eligible) && (!eligible || may_stop || token)
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: adapter_read_page
pub(super) enum TimeFault {
    Opening,
    Interval,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: adapter_read_page = RTDB.Read.AdapterPage.openingTime
pub(super) open spec fn witnessed_time_spec(
    head: bool, tables: usize, complete: bool, lo: Option<i64>, hi: Option<i64>,
) -> Result<(), TimeFault> {
    if lo == None && hi == None {
        Ok(())
    } else if !(head && tables == 0 && complete) {
        Err(TimeFault::Opening)
    } else {
        match hi {
            None => Ok(()),
            Some(upper) => match lo {
                Some(lower) => if lower <= upper { Ok(()) } else { Err(TimeFault::Interval) },
                None => Err(TimeFault::Interval),
            },
        }
    }
}

}

/// A head opening may report a lower bound alone. A reported upper bound needs an ordered pair.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == witnessed_time_spec(head, tables, complete, lo, hi),
    out == Err(TimeFault::Opening) <==> ((lo is Some || hi is Some) && !(head && tables == 0 && complete)),
    out == Err(TimeFault::Interval) <==> (head && tables == 0 && complete
        && (hi matches Some(end) && !(lo matches Some(start) && start <= end))),
    out is Ok <==> ((lo is None && hi is None) || (head && tables == 0 && complete
        && (hi matches Some(end) ==> (lo matches Some(start) && start <= end)))),
))]
pub(super) fn witnessed_time(
    head: bool, tables: usize, complete: bool, lo: Option<i64>, hi: Option<i64>,
) -> Result<(), TimeFault> {
    if lo.is_none() && hi.is_none() {
        return Ok(());
    }
    if !head || tables != 0 || !complete {
        return Err(TimeFault::Opening);
    }
    match (lo, hi) {
        (_, None) => Ok(()),
        (Some(start), Some(end)) if start <= end => Ok(()),
        _ => Err(TimeFault::Interval),
    }
}
