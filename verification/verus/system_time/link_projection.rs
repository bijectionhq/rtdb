use crate::production::{TimeRefusal, TimeReq, assign as assign_native};
use vstd::prelude::*;

verus! {

// lean-link: system_time = RTDB.Core.History.Time.assign
pub open spec fn assign(
    bounded: bool, allowance: nat, has_previous: bool, previous: int,
    kind: int, supplied: int, observed: int,
) -> (int, int) {
    let bound = if bounded { observed + allowance as int } else { 9223372036854775807 };
    let requested = if kind == 0 { observed }
        else if bound < supplied { bound }
        else { supplied };
    let assigned = if has_previous && requested <= previous { previous + 1 } else { requested };
    if assigned < -9223372036854775808 || 9223372036854775807 <= assigned { (3, 0) }
    else { (0, assigned) }
}

pub fn time_assignment_projects_to_the_link(
    lead: Option<u64>, previous: Option<i64>, kind: i64, supplied: i64, observed: i64,
) {
    let request = if kind == 0 { TimeReq::Observed(observed) }
        else { TimeReq::Hint { hint: supplied, observed } };
    let assigned = assign_native(lead, previous, request);
    let ghost outcome = match assigned {
        Ok(time) => (0int, time as int),
        Err(TimeRefusal::NotAfterPredecessor { predecessor }) => (1int, predecessor as int),
        Err(TimeRefusal::LeadsTooFar) => (2int, 0int),
        Err(TimeRefusal::Exhausted) => (3int, 0int),
    };
    let ghost allowance = match lead { Some(micros) => micros as nat, None => 0nat };
    let ghost last = match previous { Some(time) => time as int, None => 0int };
    assert(outcome == assign(lead.is_some(), allowance, previous.is_some(), last,
        kind as int, supplied as int, observed as int));
}

}
