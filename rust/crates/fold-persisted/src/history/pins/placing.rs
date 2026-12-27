//! What a record that places or renews a pin does to the register, and how long a refused request stays fenced.
//!
//! A pin keeps history from collection, so two mistakes count. A placement that its request's refusal freed must not come back:
//! nobody would release it. And a live pin that a record renews must not fall away in silence.

#![allow(unexpected_cfgs)]

use rtdb_domain::lapse::WitnessedLower;
use rtdb_history::history_pin::{HistoryPinState, past_fence};
#[cfg(verus_keep_ghost)]
use {decision::freed_by_refusal, rtdb_history::history_pin::owned, vstd::prelude::*};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decision;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placing_step;

pub(super) use decision::{Placing, fenced_until, latest_freed};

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
    let passed = match pin.settling {
        Some(arm) => past_fence(arm, witnessed_lo),
        None => false,
    };
    decision::decide(pin, held, refused, pin.holds(witnessed_lo), passed)
}
