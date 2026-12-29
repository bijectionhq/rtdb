#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Least admissible clock tick, with MAX representing exhaustion.
/// The last two predecessor values have identical future assignments.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match previous {
        Some(last) if last < i64::MAX => (last + 1) as i64,
        Some(_) => i64::MAX,
        None => i64::MIN,
    },
))]
pub fn earliest(previous: Option<i64>) -> i64 {
    match previous {
        Some(last) => last.checked_add(1).unwrap_or(i64::MAX),
        None => i64::MIN,
    }
}

/// Canonical predecessor of a clock bound. Exact for every bound
/// admitting an assignment. The exhausted bound represents MAX - 1.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bound == i64::MIN { None } else { Some((bound - 1) as i64) },
))]
pub fn predecessor(bound: i64) -> Option<i64> {
    bound.checked_sub(1)
}

/// Whether a head whose last commit has the time `last` holds every commit at or before `asked`, now and later. Each later
/// commit takes a time after `last` (`assign`), so nothing can be added at or before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !after(last, asked)))]
pub fn settled(last: Option<i64>, asked: i64) -> bool {
    match last {
        Some(last) => asked <= last,
        None => false,
    }
}

#[test]
fn a_time_is_settled_up_to_the_last_commit() {
    assert!(settled(Some(20), 20) && settled(Some(20), 19));
    assert!(!settled(Some(20), 21) && !settled(None, i64::MIN));
}

pub const DEFAULT_SYSTEM_TIME_LEAD_MICROS: u64 = 0;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TimeReq {
    Observed(i64),
    Hint { hint: i64, observed: i64 },
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: system_time
pub enum TimeRefusal {
    NotAfterPredecessor { predecessor: i64 },
    LeadsTooFar,
    Exhausted,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn time_bound(lead: Option<u64>, observed: i64) -> int {
        match lead {
            Some(micros) => observed as int + micros as int,
            None => i64::MAX as int,
        }
    }

    pub open spec fn clamped_hint(lead: Option<u64>, hint: i64, observed: i64) -> int {
        if hint as int <= time_bound(lead, observed) { hint as int }
        else { time_bound(lead, observed) }
    }

    pub open spec fn step_past(previous: Option<i64>, candidate: int) -> int {
        match previous {
            Some(predecessor) if candidate <= predecessor as int => predecessor as int + 1,
            _ => candidate,
        }
    }

    pub open spec fn addressable_time(time: int) -> Result<i64, TimeRefusal> {
        if i64::MIN as int <= time < i64::MAX as int { Ok(time as i64) } else { Err(TimeRefusal::Exhausted) }
    }

    pub open spec fn spec_assign(
        lead: Option<u64>, previous: Option<i64>, request: TimeReq,
    ) -> Result<i64, TimeRefusal> {
        match request {
            TimeReq::Observed(observed) => addressable_time(step_past(previous, observed as int)),
            TimeReq::Hint { hint, observed } =>
                addressable_time(step_past(previous, clamped_hint(lead, hint, observed))),
        }
    }

    pub open spec fn after(previous: Option<i64>, requested: i64) -> bool {
        match previous {
            Some(last) => last < requested,
            None => true,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == spec_assign(lead, previous, request),
        match out {
            Ok(t) => after(previous, t) && t < i64::MAX,
            Err(_) => true,
        },
))]
pub fn assign(
    lead: Option<u64>,
    previous: Option<i64>,
    request: TimeReq,
) -> Result<i64, TimeRefusal> {
    let candidate = match request {
        TimeReq::Observed(observed) => observed,
        TimeReq::Hint { hint, observed } => {
            let bound = supplied_bound(lead, observed);
            if hint < bound { hint } else { bound }
        }
    };
    finish_assignment(earliest(previous).max(candidate))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == if time_bound(lead, observed) < i64::MAX as int {
            time_bound(lead, observed)
        } else { i64::MAX as int },
))]
fn supplied_bound(lead: Option<u64>, observed: i64) -> i64 {
    match lead {
        Some(micros) => {
            let bound = observed as i128 + micros as i128;
            if bound < i64::MAX as i128 {
                bound as i64
            } else {
                i64::MAX
            }
        }
        None => i64::MAX,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == addressable_time(assigned as int),
))]
fn finish_assignment(assigned: i64) -> Result<i64, TimeRefusal> {
    if assigned == i64::MAX {
        Err(TimeRefusal::Exhausted)
    } else {
        Ok(assigned)
    }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub fn time_refusal(reason: TimeRefusal) -> rtdb_value::error::Anomaly {
    use rtdb_value::error::Anomaly;
    match reason {
        TimeRefusal::NotAfterPredecessor { predecessor } => Anomaly::from_code(
            crate::errors::INVALID_SYSTEM_TIME,
            "Specified system time must be later than the predecessor",
        ).with_context("predecessor-system-time-micros", predecessor.into()),
        TimeRefusal::LeadsTooFar => Anomaly::from_code(
            crate::errors::SYSTEM_TIME_LEAD,
            "Specified system time exceeds the configured lead",
        ),
        TimeRefusal::Exhausted => Anomaly::from_code(
            crate::errors::TIME_OVERFLOW,
            "System time has no addressable assignment",
        ),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[path = "system_time/trace_tests.rs"]
mod trace_tests;

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{TimeRefusal, TimeReq, assign};

    #[test]
    fn system_time_rejects_the_open_endpoint_and_exhaustion() {
        let open = i64::MAX;
        assert_eq!(
            assign(None, None, TimeReq::Observed(open)),
            Err(TimeRefusal::Exhausted)
        );
        assert_eq!(
            assign(None, Some(open - 1), TimeReq::Observed(0)),
            Err(TimeRefusal::Exhausted)
        );
        assert_eq!(
            assign(None, Some(open - 2), TimeReq::Observed(0)),
            Ok(open - 1)
        );
        assert_eq!(
            assign(None, None, TimeReq::Observed(i64::MIN)),
            Ok(i64::MIN)
        );
    }

    #[test]
    fn a_hint_s_lead_is_inclusive_and_never_relaxes_predecessor_order() {
        let hint = |hint| TimeReq::Hint {
            hint,
            observed: 100,
        };
        assert_eq!(assign(Some(10), Some(90), hint(200)), Ok(110));
        assert_eq!(assign(Some(10), Some(110), hint(200)), Ok(111));
    }
}
