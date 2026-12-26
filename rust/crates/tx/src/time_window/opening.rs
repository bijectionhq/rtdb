//! When a window opens, judged on the keepers' witnessed lower bound.
//!
//! `verification/verus/window_opening` mounts this file; the link area `window_opening` proves `wait` and `crossed` equal
//! to Lean `RTDB.Writer.Window.checkNotBefore` and `Window.empty`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What is left until the window opens, or `None` once `lower` has reached it.
// lean-link: window_opening = RTDB.Writer.Window.checkNotBefore
pub open spec fn wait(not_before: Option<i64>, lower: i64) -> Option<int> {
    match not_before {
        Some(opens) => if lower < opens { Some(opens - lower) } else { None },
        None => None,
    }
}

/// The bounds cross, so no instant lies in the window.
// lean-link: window_opening = RTDB.Writer.Window.Window.empty
pub open spec fn crossed(not_before: Option<i64>, before: Option<i64>) -> bool {
    match not_before {
        Some(opens) => match before {
            Some(ends) => ends <= opens,
            None => false,
        },
        None => false,
    }
}

} // verus!

/// The microseconds from the witnessed `lower` bound until the window opens, or `None` where it is open.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> wait(not_before, lower) is None,
        out matches Some(delay) ==> delay > 0 && wait(not_before, lower) == Some(delay as int),
))]
pub fn opening_wait(not_before: Option<i64>, lower: i64) -> Option<u64> {
    match not_before {
        Some(opens) => if lower < opens { Some((opens as i128 - lower as i128) as u64) } else { None },
        None => None,
    }
}

/// Whether the window `[not_before, before)` holds no instant because its bounds cross.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == crossed(not_before, before)))]
pub fn bounds_cross(not_before: Option<i64>, before: Option<i64>) -> bool {
    match (not_before, before) {
        (Some(opens), Some(ends)) => ends <= opens,
        _ => false,
    }
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: erase_admission = RTDB.Writer.EraseAdmission.witnessed
pub open spec fn agrees_spec(decision: i64, ceiling: i64, assigned: i64, witnessed: i64) -> bool {
    decision == ceiling && assigned == ceiling && witnessed == ceiling
}

} // verus!

/// The erase carries exactly the decision time and the keeper ceiling that bounded it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == agrees_spec(decision, ceiling, assigned, witnessed),
))]
pub fn agrees(decision: i64, ceiling: i64, assigned: i64, witnessed: i64) -> bool {
    assigned == decision && witnessed == ceiling && decision == ceiling
}
