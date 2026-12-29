//! Pin placement and refusal priority after the keeper witness has been read.

#![allow(unexpected_cfgs)]

use super::placing_step;
use rtdb_history::history_pin::{HistoryPinState, SettlesOn, owns_hold};
use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use {rtdb_history::history_pin::owned, vstd::prelude::*};

/// What the register does with the record.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Placing {
    /// The refusal of this request is known. The pin takes no slot, and the fence of the request lasts as long as the pin would.
    Fenced([u8; 32]),
    /// The witness has passed the fence of this request, so it settles as refused first, and is then fenced.
    Settles([u8; 32]),
    /// The pin has ended, or another request owns it. Nothing changes.
    Nothing,
    /// The register judges the pin by its name, its account and its class.
    Judged,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The next step of the latest-expiry fold, including its initial placement.
// lean-link: pin_charge = RTDB.Core.PinSettlement.latest
pub open spec fn fenced_until_spec(standing: Option<i64>, requested: i64) -> i64 {
    match standing {
        Some(prior) => if requested < prior { prior } else { requested },
        None => requested,
    }
}

/// Silence leaves the pin live. A folded witness ends it at equality.
// lean-link: pin_charge = RTDB.Core.PinSettlement.Closed.holds
pub open spec fn still_live_spec(witnessed: Option<i64>, deadline: i64) -> bool {
    match witnessed {
        Some(lo) => lo < deadline,
        None => true,
    }
}

/// The refusal of the request that the pin is armed on frees it.
pub open spec fn freed_by_refusal(pin: HistoryPinState) -> bool {
    pin.settling matches Some(arm) && arm.on is Refusal
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == still_live_spec(witnessed, deadline)))]
fn still_live(witnessed: Option<i64>, deadline: i64) -> bool {
    match witnessed {
        Some(lo) => deadline > lo,
        None => true,
    }
}

/// Both deadlines use the same folded keeper witness.
/// A live renewal survives the fence check even when a fresh placement would settle.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if freed_by_refusal(pin) && refused {
        Placing::Fenced(pin.settling->Some_0.request)
    } else if held is None && !still_live_spec(witnessed, pin.expires.0) {
        Placing::Nothing
    } else if held is None && freed_by_refusal(pin) && !still_live_spec(witnessed, pin.settling->Some_0.fence.0) {
        Placing::Settles(pin.settling->Some_0.request)
    } else if pin.after is Some && !owned(held, pin.settling) {
        Placing::Nothing
    } else {
        Placing::Judged
    },
))]
pub(crate) fn judge(
    pin: HistoryPinState, held: Option<HistoryPinState>, refused: bool, witnessed: Option<i64>,
) -> Placing {
    let live = still_live(witnessed, pin.expires.0);
    if let Some(arm) = pin.settling {
        let evidence = placing_step::evidence(
            matches!(arm.on, SettlesOn::Refusal), refused, held.is_some(), live,
        );
        let refused = placing_step::known(&evidence);
        if refused { return Placing::Fenced(arm.request); }
        if placing_step::consult_witness(&evidence) && !still_live(witnessed, arm.fence.0) { return Placing::Settles(arm.request); }
    }
    if held.is_none() && !live { return Placing::Nothing; }
    if pin.after.is_some() && !owns_hold(held, pin.settling) { return Placing::Nothing; }
    Placing::Judged
}

/// Until when a request stays fenced: a second fence never shortens the first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == fenced_until_spec(match standing { Some(t) => Some(t.0), None => None }, until.0),
    until.0 <= out.0,
    standing matches Some(standing) ==> standing.0 <= out.0,
    out == until || Some(out) == standing,
))]
pub(crate) fn fenced_until(standing: Option<Timestamp>, until: Timestamp) -> Timestamp {
    match standing {
        Some(standing) => if until.0 < standing.0 { standing } else { until },
        None => until,
    }
}

/// The latest end among the placements that the refusal of `request` frees, with `pin` after those that gave `latest`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    freed_by_refusal(*pin) && pin.armed_on(request@) ==> out is Some && pin.expires.0 <= out->Some_0.0,
    latest matches Some(latest) ==> out is Some && latest.0 <= out->Some_0.0,
    out == latest || (freed_by_refusal(*pin) && pin.armed_on(request@) && out == Some(pin.expires)),
))]
pub(crate) fn latest_freed(latest: Option<Timestamp>, pin: &HistoryPinState, request: &[u8; 32]) -> Option<Timestamp> {
    let arm = match pin.settling {
        Some(arm) => Some((matches!(arm.on, SettlesOn::Refusal), arm.names(request))),
        None => None,
    };
    if placing_step::contributes(arm) { Some(fenced_until(latest, pin.expires)) } else { latest }
}
