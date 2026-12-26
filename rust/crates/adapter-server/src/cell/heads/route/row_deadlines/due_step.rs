//! What the row deadline routes decide about positions, times and tokens.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn clamped(value: int) -> i64 {
    if value > i64::MAX as int {
        i64::MAX
    } else if value < i64::MIN as int {
        i64::MIN
    } else {
        value as i64
    }
}

/// Position zero lies before the first record.
pub open spec fn recorded(position: u64) -> bool {
    position > 0
}

}

/// The time of the cut at `position`. No record stands at position zero, so that cut has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    recorded(position) ==> out == Some(time),
    !recorded(position) ==> out is None,
))]
pub(super) fn cut_time(position: u64, time: i64) -> Option<i64> {
    if position > 0 { Some(time) } else { None }
}

/// Whether a page proves how the history opens through its cut. A cut that is not told, or lies before every record, has nothing to prove.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    position is None ==> !out,
    position matches Some(at) ==> out == recorded(at),
))]
pub(super) fn cut_opens(position: Option<u64>) -> bool {
    match position {
        Some(at) => at > 0,
        None => false,
    }
}

/// Whether a page seals a token, so that it needs an issuer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !continues && !marks,
))]
pub(super) fn issues_token(continues: bool, marks: bool) -> bool {
    continues || marks
}

/// The room for a tag of one byte and the body after it. It is a hint, so it stops at the largest count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    body < usize::MAX ==> out as int == body as int + 1,
    body == usize::MAX ==> out == body,
))]
pub(super) fn token_room(body: usize) -> usize {
    if body < usize::MAX { body + 1 } else { body }
}

/// Whether an armed timer is in the selection. `purpose` says whether it has the purpose that the request names, if it names one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> same_table,
    purpose is None ==> out == same_table,
    purpose matches Some(same) ==> out == (same_table && same),
))]
pub(super) fn timer_selected(same_table: bool, purpose: Option<bool>) -> bool {
    match purpose {
        Some(same) => same_table && same,
        None => same_table,
    }
}

/// Milliseconds as microseconds, or the nearest time that one can tell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == clamped(millis as int * 1000),
))]
pub(super) fn due_micros(millis: i64) -> i64 {
    if millis > i64::MAX / 1000 {
        return i64::MAX;
    }
    if millis < -(i64::MAX / 1000) {
        return i64::MIN;
    }
    millis * 1000
}
