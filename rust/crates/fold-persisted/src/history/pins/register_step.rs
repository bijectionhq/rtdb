//! How the pin register reads its witnesses, its fences and the receipts that settle it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the receipt of a transaction does to the register.
#[derive(Clone, Copy)]
pub(super) enum Receipt {
    /// It commits a request that a refusal settled before. No order of the log has both.
    Contradicts,
    /// No pin is armed on the request.
    Unchanged,
    /// The pins that are armed on the request are freed or recorded.
    Settles,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A witness reaches further than another one. Silence reaches nothing.
pub open spec fn further(folded: Option<i64>, fetched: Option<i64>) -> bool {
    fetched is Some && (folded is Some ==> folded->0 < fetched->0)
}

/// The earlier of the time found so far and one more.
pub open spec fn earliest(held: Option<i64>, time: i64) -> i64 {
    if held is Some && held->0 <= time { held->0 } else { time }
}

}

/// What to do with the receipt of a request: `refused` says that a refusal fenced it and the fence still holds, and `armed`
/// that a pin is armed on it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Contradicts <==> (committed && refused),
        out is Unchanged <==> (!(committed && refused) && !armed),
        out is Settles <==> (!(committed && refused) && armed),
))]
pub(super) fn receipt(committed: bool, refused: bool, armed: bool) -> Receipt {
    if committed && refused {
        Receipt::Contradicts
    } else if armed {
        Receipt::Settles
    } else {
        Receipt::Unchanged
    }
}

/// The lowest time of the pins read so far and one more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == earliest(held, time),
        out <= time,
        held is Some ==> out <= held->0,
))]
pub(super) fn oldest_time(held: Option<i64>, time: i64) -> i64 {
    match held {
        Some(held) => if held <= time { held } else { time },
        None => time,
    }
}

/// Whether an arming takes the place of the one with the earliest fence so far. Of two with one fence the first stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (earliest_fence is None || fence < earliest_fence->0),
))]
pub(super) fn is_earlier_fence(earliest_fence: Option<i64>, fence: i64) -> bool {
    match earliest_fence {
        Some(earliest_fence) => fence < earliest_fence,
        None => true,
    }
}

/// Whether the witness that a caller fetched reaches further than the folded one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> further(folded, fetched)))]
pub(super) fn is_further(folded: Option<i64>, fetched: Option<i64>) -> bool {
    match (folded, fetched) {
        (_, None) => false,
        (None, Some(_)) => true,
        (Some(folded), Some(fetched)) => folded < fetched,
    }
}

/// Whether a request is refused at a witness. `lapsed` judges its fence, and is none for a request without one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> lapsed == Some(false)))]
pub(super) fn stays_fenced(lapsed: Option<bool>) -> bool {
    match lapsed {
        Some(lapsed) => !lapsed,
        None => false,
    }
}

/// Whether a pin is armed as asked. `fits` judges its arming, and is none for a pin without one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> fits == Some(true)))]
pub(super) fn is_armed(fits: Option<bool>) -> bool {
    match fits {
        Some(fits) => fits,
        None => false,
    }
}

/// Whether a release closes the name against an acquire that comes late: no pin of that name was live. `live` is none for a
/// name without a pin.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> live != Some(true)))]
pub(super) fn closes_name(live: Option<bool>) -> bool {
    match live {
        Some(live) => !live,
        None => true,
    }
}

/// Whether a receipt can settle nothing: the register holds neither a pin nor the fence of a refused request.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> no_pins && no_fences,
))]
pub(super) fn settles_nothing(no_pins: bool, no_fences: bool) -> bool {
    no_pins && no_fences
}
