//! What a caller hears of an ended head whose end cannot be read.
//!
//! `verification/verus/w40_c04_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Damage is told before the end that it hides.
pub(super) open spec fn heard<E>(damage: Option<E>, end: E) -> E {
    match damage {
        Some(damage) => damage,
        None => end,
    }
}

}

/// `damage` is why the end was not read, and `end` the refusal that shows the head as ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == heard(damage, end)))]
pub(super) fn told_end<E>(damage: Option<E>, end: E) -> E {
    match damage {
        Some(damage) => damage,
        None => end,
    }
}
