//! Erase ledger masking, retirement deadlines, keeper witness bounds and puncture incidents.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An unmarked ledger needs masking even when its first entry is at position zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match newest_entry {
        None => false,
        Some(entry) => match masked_through {
            None => true,
            Some(mark) => mark < entry,
        },
    }),
))]
// lean-link: reclaim_kernel_step = RTDB.Erase.Receipts.needsMasking
pub fn needs_masking(newest_entry: Option<u64>, masked_through: Option<u64>) -> bool {
    match (newest_entry, masked_through) {
        (None, _) => false,
        (Some(_), None) => true,
        (Some(newest), Some(masked)) => newest > masked,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: reclaim_kernel_step
pub(super) enum FoldedDeadline {
    Passed,
    Due(i64),
    Unknown,
}

/// An elapsed deadline requires immediate retirement. Missing evidence supplies no time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match deadline {
        FoldedDeadline::Unknown => None,
        FoldedDeadline::Due(micros) => Some(micros),
        FoldedDeadline::Passed => Some(minimum),
    }),
))]
// lean-link: reclaim_kernel_step = RTDB.Erase.Receipts.retirementDeadline
pub(super) fn retirement_time(minimum: i64, deadline: FoldedDeadline) -> Option<i64> {
    match deadline {
        FoldedDeadline::Passed => Some(minimum),
        FoldedDeadline::Due(time) => Some(time),
        FoldedDeadline::Unknown => None,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Finding {
    OnTime,
    Unjudged,
    Late(i64, i64),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn judgment(by: i64, bounds: Option<(i64, i64)>) -> Finding {
    match bounds {
        None => Finding::Unjudged,
        Some((lower, upper)) => {
            if lower > by { Finding::Late(by, lower) }
            else if upper <= by { Finding::OnTime }
            else { Finding::Unjudged }
        },
    }
}

pub(super) open spec fn report<T>(finding: Finding, late: T, uncertain: T) -> Option<T> {
    match finding {
        Finding::OnTime => None,
        Finding::Unjudged => Some(uncertain),
        Finding::Late(_, _) => Some(late),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (by < lower),
))]
pub(super) fn past_deadline(by: i64, lower: i64) -> bool {
    lower > by
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (upper <= by),
))]
pub(super) fn met_deadline(by: i64, upper: i64) -> bool {
    upper <= by
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if by < lower { Some((by, lower)) } else { None },
))]
pub(super) fn late_evidence(by: i64, lower: i64) -> Option<(i64, i64)> {
    if past_deadline(by, lower) { Some((by, lower)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == judgment(by, Some((lower, upper))),
))]
pub(super) fn interval(by: i64, lower: i64, upper: i64) -> Finding {
    match late_evidence(by, lower) {
        Some((deadline, proof_at)) => Finding::Late(deadline, proof_at),
        None => if met_deadline(by, upper) { Finding::OnTime } else { Finding::Unjudged },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == judgment(by, bounds),
))]
pub(super) fn landing(by: i64, bounds: Option<(i64, i64)>) -> Finding {
    match bounds {
        None => Finding::Unjudged,
        Some((lower, upper)) => interval(by, lower, upper),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(finding is OnTime),
))]
pub(super) fn owes_incident(finding: Finding) -> bool {
    match finding {
        Finding::OnTime => false,
        Finding::Late(_, _) | Finding::Unjudged => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (finding is Late),
))]
pub(super) fn proven_late(finding: Finding) -> bool {
    match finding {
        Finding::Late(_, _) => true,
        Finding::OnTime | Finding::Unjudged => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == report(finding, late, uncertain),
))]
pub(super) fn incident<T>(finding: Finding, late: T, uncertain: T) -> Option<T> {
    if !owes_incident(finding) { return None; }
    if proven_late(finding) { Some(late) } else { Some(uncertain) }
}
