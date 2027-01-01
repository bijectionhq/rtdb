//! Rules by which one record of a pin follows another.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: pin_register = RTDB.Core.PinRegister.later
pub closed spec fn later_record(prior: Option<u64>, incoming: Option<u64>) -> bool {
    match incoming {
        None => false,
        Some(at) => match prior {
            None => true,
            Some(previous) => previous < at,
        },
    }
}

// lean-link: pin_register = RTDB.Core.PinRegister.original
pub closed spec fn original_record(prior: Option<u64>, incoming: Option<u64>) -> Option<u64> {
    match prior {
        Some(at) => Some(at),
        None => incoming,
    }
}

// lean-link: pin_register = RTDB.Core.PinRegister.freshRelease
pub closed spec fn fresh_release(pending: bool, requested: bool) -> bool {
    requested && !pending
}

// lean-link: pin_register = RTDB.Core.PinRegister.enrollment
pub closed spec fn enrollment_shape(started: bool, armed: bool, read: bool, cursor: u64, record: u64) -> bool {
    read && started && !armed && cursor < record
}
}

/// Whether an enrollment recorded at `new` follows the one recorded at `old`. One without a record follows none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == later_record(old, new),
        out <==> (new is Some && (old is Some ==> old->Some_0 < new->Some_0)),
))]
pub(super) fn enrolled_later(old: Option<u64>, new: Option<u64>) -> bool {
    match (old, new) {
        (Some(old), Some(new)) => old < new,
        (None, Some(_)) => true,
        (_, None) => false,
    }
}

/// The record that first set a hold: the one that it has, or the one that renews it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == original_record(held, new),
        held is Some ==> out == held, held is None ==> out == new,
))]
pub(super) fn first_record(held: Option<u64>, new: Option<u64>) -> Option<u64> {
    match held { Some(_) => held, None => new }
}

/// Whether a renewal that does not end later is recorded for the release that it arms. A hold keeps its first arming.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fresh_release(armed, arms), out <==> (!armed && arms),
))]
pub(super) fn records_release(armed: bool, arms: bool) -> bool {
    !armed && arms
}

/// Whether a pin has the form of a cursor enrollment: a read hold that no request settles, from a commit below its record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == enrollment_shape(started, armed, read, after, position),
        out <==> (started && !armed && read && after < position),
))]
pub(super) fn is_enrollment(started: bool, armed: bool, read: bool, after: u64, position: u64) -> bool {
    started && !armed && read && after < position
}
