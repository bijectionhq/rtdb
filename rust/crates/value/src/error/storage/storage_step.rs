//! Which class a storage request ends in, given what is known of its effect and of its cause.
//!
//! `verification/verus/w37_c03_steps` mounts this file and `rust/crates/value` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn settled<C>(open: bool, unknown: C, unapplied: C) -> C {
    if open { unknown } else { unapplied }
}

pub(super) open spec fn stated<C>(own: Option<C>, otherwise: C) -> C {
    match own { Some(class) => class, None => otherwise }
}

}

/// The class of a request whose effect is `open` or not. A cause never settles an effect that is open.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == settled(open, unknown, unapplied)))]
pub(super) fn ended<C>(open: bool, unknown: C, unapplied: C) -> C {
    if open { unknown } else { unapplied }
}

/// The class that a reply states for itself, or else the one that holds without it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stated(own, otherwise)))]
pub(super) fn stated_or<C>(own: Option<C>, otherwise: C) -> C {
    match own {
        Some(class) => class,
        None => otherwise,
    }
}
