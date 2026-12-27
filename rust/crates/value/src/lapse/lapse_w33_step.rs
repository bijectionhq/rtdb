//! When a fork and its attachment end: the units of their clocks, and which end a late attachment meets first.
//!
//! `verification/verus/w33_c05_steps` mounts this file and `rust/crates/value` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Only for a fresh attachment of a known hidden birth. A prior
/// attachment answers its own replay independently of both clocks.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AttachWindow {
    Open,
    BeforePreparation,
    KeyExpired,
    ReservationExpired,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The value, or the nearest one that a timestamp can hold.
pub open spec fn nearest(value: int) -> int {
    if value > i64::MAX { i64::MAX as int } else if value < i64::MIN { i64::MIN as int } else { value }
}

}

/// An issue stamp in microseconds, or `None` past the timestamp range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> issued_millis * 1000 <= i64::MAX,
        out matches Some(micros) ==> micros == issued_millis * 1000,
))]
pub(super) fn issued_micros(issued_millis: u64) -> Option<i64> {
    if issued_millis <= 9_223_372_036_854_775 { Some((issued_millis * 1000) as i64) } else { None }
}

/// The end of a reservation in microseconds, or the end of the timestamp range that it lies past.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == nearest(end_millis * 1000)))]
pub(super) fn reserved_micros(end_millis: i64) -> i64 {
    if end_millis > 9_223_372_036_854_775 {
        i64::MAX
    } else if end_millis < -9_223_372_036_854_775 {
        i64::MIN
    } else {
        end_millis * 1000
    }
}

/// Whether a witness at `micros` has not reached the millisecond in which the preparation began.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> micros < began_millis * 1000))]
pub(super) fn before_preparation(micros: i64, began_millis: i64) -> bool {
    (micros as i128) < (began_millis as i128) * 1000
}

/// What a fresh attachment meets. The end of the reservation is told before the end of the key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is BeforePreparation <==> early,
        out is ReservationExpired <==> !early && unreserved,
        out is Open <==> !early && !unreserved && !forgotten,
))]
pub(super) fn attach_window(early: bool, unreserved: bool, forgotten: bool) -> AttachWindow {
    if early {
        AttachWindow::BeforePreparation
    } else if unreserved {
        AttachWindow::ReservationExpired
    } else if forgotten {
        AttachWindow::KeyExpired
    } else {
        AttachWindow::Open
    }
}
