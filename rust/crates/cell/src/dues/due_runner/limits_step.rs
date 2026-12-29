//! How the limits of an act lie to each other, which of its endings count as a step, and how long a step is said to be.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How an act under the limits ended.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Ending {
    /// It gave its result.
    Answered,
    /// Another act kept the turn of its database.
    Kept,
    /// It was dropped at its hard limit.
    Dropped,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The milliseconds that are kept of a step: at least one, and as many as fit.
pub open spec fn kept_ms(millis: int) -> int {
    if millis <= 0 { 1 } else if millis > u64::MAX { u64::MAX as int } else { millis }
}

}

/// Whether a wait for a turn ends before the act is asked to stop, and that before the act is dropped.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (turn < asked && asked < stopped),
))]
pub(crate) const fn are_ordered(turn: u64, asked: u64, stopped: u64) -> bool {
    turn < asked && asked < stopped
}

/// The milliseconds that a counter holds, which stops at its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if millis <= u64::MAX { millis } else { u64::MAX as u128 },
))]
pub(crate) fn whole_ms(millis: u128) -> u64 {
    if millis > u64::MAX as u128 { u64::MAX } else { millis as u64 }
}

/// What a step of `millis` milliseconds counts for. None counts for nothing, because zero says that no step was seen.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == kept_ms(millis as int),
))]
pub(crate) fn step_ms(millis: u128) -> u64 {
    let whole = whole_ms(millis);
    if whole == 0 { 1 } else { whole }
}

/// Whether a step of the kind was seen at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> longest == 0,
))]
pub(crate) fn is_seen(longest: u64) -> bool {
    longest > 0
}

/// Whether the act is still to be asked to stop. It is asked once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !asked,
))]
pub(crate) fn may_ask(asked: bool) -> bool {
    !asked
}

/// From when on the last step of an act is measured: from the request to stop, unless the act never had its turn.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if ending is Kept { None } else { asked },
))]
pub(crate) fn measured_from<T>(ending: &Ending, asked: Option<T>) -> Option<T> {
    match ending {
        Ending::Answered | Ending::Dropped => asked,
        Ending::Kept => None,
    }
}

/// Whether the act stopped short. Only one that answered can have done so.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ending is Answered && short),
))]
pub(crate) fn stopped_short(ending: &Ending, short: bool) -> bool {
    match ending {
        Ending::Answered => short,
        Ending::Kept | Ending::Dropped => false,
    }
}

/// The whole minutes of a limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures 60 * out <= seconds, seconds < 60 * out + 60,
))]
pub(crate) fn minutes(seconds: u64) -> u64 {
    seconds / 60
}
