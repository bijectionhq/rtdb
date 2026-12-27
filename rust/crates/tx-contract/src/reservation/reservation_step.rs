//! The form of each reservation refusal.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Classification of reservation refusals into static-message vs dynamic-payload forms.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReservationRefusalForm {
    StaticCode,
    Restored,
    Succeeded,
}

/// Whether a reservation refusal tag belongs to a static-code refusal or a structured payload refusal.
///
/// Tag mapping:
/// - `0..=4`: Disabled / Footprint / SequenceExhausted / InvalidTicket / Expired -> `StaticCode`
/// - `5`: Restored -> `Restored`
/// - `_`: Succeeded -> `Succeeded`
#[cfg_attr(verus_keep_ghost, verus_spec(form =>
    ensures
        form is StaticCode <==> tag <= 4u8,
        form is Restored <==> tag == 5u8,
        form is Succeeded <==> tag > 5u8,
))]
pub fn reservation_refusal_form(tag: u8) -> ReservationRefusalForm {
    if tag <= 4 {
        ReservationRefusalForm::StaticCode
    } else if tag == 5 {
        ReservationRefusalForm::Restored
    } else {
        ReservationRefusalForm::Succeeded
    }
}

