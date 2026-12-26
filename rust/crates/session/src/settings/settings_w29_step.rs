//! What a setting becomes when a client states a value for it, or none.
//!
//! `verification/verus/w29_c19_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn chosen<T>(given: Option<T>, stands: T) -> T {
    match given {
        Some(value) => value,
        None => stands,
    }
}

pub open spec fn chosen_or<T>(given: Option<T>, stands: Option<T>) -> Option<T> {
    match given {
        Some(value) => Some(value),
        None => stands,
    }
}

pub open spec fn default_of<T>(read_only: Option<bool>, on: T) -> Option<Option<T>> {
    match read_only {
        None => None,
        Some(asked) => Some(if asked { Some(on) } else { None }),
    }
}

}

/// The value that was given, or else the one that stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == chosen(given, stands)))]
pub(super) fn stated<T>(given: Option<T>, stands: T) -> T {
    match given {
        Some(value) => value,
        None => stands,
    }
}

/// The value that was given, or else the one that stands, if there is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == chosen_or(given, stands)))]
pub(super) fn stated_or<T>(given: Option<T>, stands: Option<T>) -> Option<T> {
    match given {
        Some(value) => Some(value),
        None => stands,
    }
}

/// The default access that a Boolean asks for, where `off` leaves it open. No answer where the text is no Boolean.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == default_of(read_only, on)))]
pub(super) fn read_only_default<T>(read_only: Option<bool>, on: T) -> Option<Option<T>> {
    match read_only {
        Some(true) => Some(Some(on)),
        Some(false) => Some(None),
        None => None,
    }
}

/// The default access that a typed message states. It names both.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if read_only { on } else { off }))]
pub(super) fn wire_access<T>(read_only: bool, on: T, off: T) -> T {
    if read_only { on } else { off }
}
