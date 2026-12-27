//! What a refusal of the server says of its effect, its code and the request that it refuses.
//!
//! `verification/verus/w37_c06_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an invalid request is told beside its leaf.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Request {
    /// The server does not read a field, so the request was never judged and no remedy applies.
    Unread,
    Remedy,
    Plain,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn requested(unread: bool, remedy: bool) -> Request {
    if unread { Request::Unread } else if remedy { Request::Remedy } else { Request::Plain }
}

pub(super) open spec fn preferred<T>(leads: bool, leading: T, listed: Option<T>, rest: T) -> T {
    if leads { leading } else { match listed { Some(kind) => kind, None => rest } }
}

}

/// Only the stated effect that nothing was applied rules a prior use out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !not_applied))]
pub(super) fn may_have_applied(not_applied: bool) -> bool { !not_applied }

/// Whether a refusal under load names the code of its producer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (length != 0)))]
pub(super) fn states_code(length: usize) -> bool { length > 0 }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == requested(unread, remedy)))]
pub(super) fn request(unread: bool, remedy: bool) -> Request {
    if unread {
        Request::Unread
    } else if remedy {
        Request::Remedy
    } else {
        Request::Plain
    }
}

/// The kind of a code: the `leading` one, else the one that the list has, else `rest`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == preferred(leads, leading, listed, rest)))]
pub(super) fn chosen<T: Copy>(leads: bool, leading: T, listed: Option<T>, rest: T) -> T {
    if leads {
        return leading;
    }
    match listed {
        Some(kind) => kind,
        None => rest,
    }
}
