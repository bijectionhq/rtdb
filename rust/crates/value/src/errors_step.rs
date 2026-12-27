//! Which answer belongs to which refusal of a number or a local time.
//!
//! `verification/verus/w28_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::coercion::Refusal;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn told<T>(refusal: Refusal, overflow: T, above_signed: T, outside_calendar: T) -> T {
    match refusal {
        Refusal::Overflow => overflow,
        Refusal::AboveSigned => above_signed,
        Refusal::OutsideCalendar => outside_calendar,
    }
}

}

/// The one of three answers that belongs to `refusal`. Its code and its text are both chosen here, so they cannot part.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == told(refusal, overflow, above_signed, outside_calendar),
))]
pub(crate) fn by_refusal<T>(refusal: Refusal, overflow: T, above_signed: T, outside_calendar: T) -> T {
    match refusal {
        Refusal::OutsideCalendar => outside_calendar,
        Refusal::AboveSigned => above_signed,
        Refusal::Overflow => overflow,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "Could not draw random bytes from the entropy source"@,
))]
pub(super) fn entropy_message() -> &'static str {
    "Could not draw random bytes from the entropy source"
}
