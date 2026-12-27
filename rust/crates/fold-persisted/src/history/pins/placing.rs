//! What a record that places or renews a pin does to the register, and how long a refused request stays fenced.
//!
//! A pin keeps history from collection, so two mistakes count. A placement that its request's refusal freed must not come back:
//! nobody would release it. And a live pin that a record renews must not fall away in silence.

#![allow(unexpected_cfgs)]

use rtdb_history::history_pin::{HistoryPinState, SettlesOn, owns_hold, past_fence};
#[cfg(verus_keep_ghost)]
use rtdb_history::history_pin::owned;
use {rtdb_domain::lapse::WitnessedLower, rtdb_value::timestamp::Timestamp};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placing_step;

/// What the register does with the record.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Placing {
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

/// The refusal of the request that the pin is armed on frees it.
pub open spec fn freed_by_refusal(pin: HistoryPinState) -> bool {
    pin.settling matches Some(arm) && arm.on is Refusal
}

}

/// Judges the record of `pin`. `held` is the live pin of that name after the register expired at `witnessed_lo`, and `refused`
/// says that the pin's request is fenced as refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    // A placement that a refusal freed never takes a slot again, by whichever way the refusal is known.
    freed_by_refusal(pin) && refused ==> out == Placing::Fenced(pin.settling->Some_0.request),
    freed_by_refusal(pin) && held is None && WitnessedLower::passed(pin.settling->Some_0.fence, witnessed_lo) ==> !(out is Judged),
    // A new pin that has ended takes none either.
    held is None && WitnessedLower::passed(pin.expires, witnessed_lo) ==> !(out is Judged),
    // Every other record of an owner is judged. So the renewal of a live pin never falls away in silence.
    held is Some && !(freed_by_refusal(pin) && refused) && owned(held, pin.settling) ==> out is Judged,
    held is None && !freed_by_refusal(pin) && !WitnessedLower::passed(pin.expires, witnessed_lo) && owned(held, pin.settling) ==> out is Judged,
    // Only the request that the pin names is fenced, and only on evidence.
    out matches Placing::Fenced(request) ==> refused && freed_by_refusal(pin) && request == pin.settling->Some_0.request,
    out matches Placing::Settles(request) ==> freed_by_refusal(pin) && request == pin.settling->Some_0.request
        && WitnessedLower::passed(pin.settling->Some_0.fence, witnessed_lo),
    // A feed hold is judged only for its owner.
    out is Judged && pin.after is Some ==> owned(held, pin.settling),
))]
pub(super) fn judge(
    pin: HistoryPinState, held: Option<HistoryPinState>, refused: bool, witnessed_lo: Option<WitnessedLower>,
) -> Placing {
    if let Some(arm) = pin.settling {
        let evidence = placing_step::evidence(
            matches!(arm.on, SettlesOn::Refusal), refused, held.is_some(), pin.holds(witnessed_lo),
        );
        let refused = placing_step::known(&evidence);
        if refused { return Placing::Fenced(arm.request); }
        if placing_step::consult_witness(&evidence) && past_fence(arm, witnessed_lo) { return Placing::Settles(arm.request); }
    }
    if held.is_none() && !pin.holds(witnessed_lo) { return Placing::Nothing; }
    if pin.after.is_some() && !owns_hold(held, pin.settling) { return Placing::Nothing; }
    Placing::Judged
}

/// Until when a request stays fenced: a second fence never shortens the first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    until.0 <= out.0,
    standing matches Some(standing) ==> standing.0 <= out.0,
    out == until || Some(out) == standing,
))]
pub(super) fn fenced_until(standing: Option<Timestamp>, until: Timestamp) -> Timestamp {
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
pub(super) fn latest_freed(latest: Option<Timestamp>, pin: &HistoryPinState, request: &[u8; 32]) -> Option<Timestamp> {
    let arm = match pin.settling {
        Some(arm) => Some((matches!(arm.on, SettlesOn::Refusal), arm.names(request))),
        None => None,
    };
    if placing_step::contributes(arm) { Some(fenced_until(latest, pin.expires)) } else { latest }
}
