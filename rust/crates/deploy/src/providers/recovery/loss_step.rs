//! What a declared loss may be read with, when its reader ends, and what its history proves to be absent.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The last whole second at or before an instant in microseconds, also before 1970.
pub(super) open spec fn second_of(micros: int) -> int { micros / 1_000_000 }

/// Whether a period in seconds has a form in microseconds that is one.
pub(super) open spec fn is_period(seconds: int) -> bool { 0 < seconds && seconds * 1_000_000 <= u64::MAX }

}

/// A period of the recovery shipping in microseconds, or `None` for none and for one that is too long to count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(micros) => is_period(seconds as int) && micros == seconds * 1_000_000,
        None => !is_period(seconds as int),
    },
))]
pub(super) fn period_micros(seconds: u64) -> Option<u64> {
    if seconds == 0 || seconds > u64::MAX / 1_000_000 { None } else { Some(seconds * 1_000_000) }
}

/// The second in which the reader ends, never a later one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == second_of(micros as int)))]
pub(super) fn end_second(micros: i64) -> i64 {
    if micros >= 0 {
        (micros as u64 / 1_000_000) as i64
    } else {
        let before = (-(micros + 1)) as u64 / 1_000_000;
        -(before as i64) - 1
    }
}

/// Whether a cut is of the loss that the source was admitted for: its region, the partner of the loss, and the lost Cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!same_region || !same_partner || !same_cell),
))]
pub(super) fn is_admitted(same_region: bool, same_partner: bool, same_cell: bool) -> bool {
    same_region && same_partner && same_cell
}

/// Whether a reader stays where the material is and has a role of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!same_region || !dedicated)))]
pub(super) fn is_dedicated(same_region: bool, dedicated: bool) -> bool {
    same_region && dedicated
}

/// Whether a read proves that there is no object: the store named it as `missing`, or a listing after a denial does not show it.
/// `listed` is `None` where nothing was listed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (missing || listed == Some(false))))]
pub(super) fn is_absent(missing: bool, listed: Option<bool>) -> bool {
    match listed {
        Some(shown) => missing || !shown,
        None => missing,
    }
}

pub(super) enum ShippingPlan<T> {
    Holder,
    Designated(Option<T>),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if designated { ShippingPlan::Designated(partner) } else { ShippingPlan::Holder },
))]
pub(super) fn shipping_plan<T>(designated: bool, partner: Option<T>) -> ShippingPlan<T> {
    if designated { ShippingPlan::Designated(partner) } else { ShippingPlan::Holder }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match expiry { Ok(end) => Some(end), Err(_) => None },
))]
pub(super) fn reader_expiry<T, E>(expiry: Result<T, E>) -> Option<T> {
    match expiry {
        Ok(end) => Some(end),
        Err(_) => None,
    }
}
