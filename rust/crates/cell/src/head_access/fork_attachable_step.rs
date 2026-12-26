//! Which part of a fork's attach state a caller hears.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a caller hears of a fork whose head was read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Heard {
    Nothing,
    /// The database was not reserved for an attach.
    NotReserved,
    AttachState,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn looks(routed: Option<bool>) -> bool { routed != Some(false) }

pub(super) open spec fn disclosed<E>(covered: bool, failure: E) -> Option<E> {
    if covered { Some(failure) } else { None }
}

pub(super) open spec fn heard(covered: bool, reserved: bool) -> Heard {
    if !covered { Heard::Nothing } else if reserved { Heard::AttachState } else { Heard::NotReserved }
}
}

/// Whether the head may be read for the caller. `routed` says whether the grant covers the pool that the route names. Without
/// a route it is `None`, and the head has to say which pool holds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == looks(routed)))]
pub(super) fn may_look(routed: Option<bool>) -> bool {
    match routed {
        Some(covered) => covered,
        None => true,
    }
}

/// Only a caller whose grant covers the fork hears that its head could not be read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == disclosed(covered, failure)))]
pub(super) fn heard_failure<E>(covered: bool, failure: E) -> Option<E> {
    if covered { Some(failure) } else { None }
}

/// `covered` is of the pool that holds the head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == heard(covered, reserved)))]
pub(super) fn hears(covered: bool, reserved: bool) -> Heard {
    match (covered, reserved) {
        (false, _) => Heard::Nothing,
        (true, false) => Heard::NotReserved,
        (true, true) => Heard::AttachState,
    }
}
