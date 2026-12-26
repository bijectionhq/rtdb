//! Which retained bodies can be compared and which requests can occupy their seat.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Seat { ForeignHistory, WrongKey, Matched }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn comparable_spec(adapter: bool, retirement: bool) -> bool {
    retirement || adapter
}

pub(crate) open spec fn seat_spec(history: bool, key: bool) -> Seat {
    if history && key { Seat::Matched }
    else if history { Seat::WrongKey }
    else { Seat::ForeignHistory }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == comparable_spec(framed, retired),
))]
pub(super) fn comparable(framed: bool, retired: bool) -> bool {
    framed || retired
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == seat_spec(same_history, same_key),
))]
pub(super) fn seat(same_history: bool, same_key: bool) -> Seat {
    if !same_history { Seat::ForeignHistory }
    else if !same_key { Seat::WrongKey }
    else { Seat::Matched }
}
