//! Which duties a committed state owes, and the time of a duty that is owed twice.
//!
//! `verification/verus/w33_c04_steps` mounts this file and `rust/crates/fold-contract` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Of two times of one duty, the one that fires first.
pub open spec fn first_of(held: Option<i64>, due: i64) -> i64 {
    match held { Some(at) => if at <= due { at } else { due }, None => due }
}

}

/// The duty, where the state owes it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    open ==> out == Some(due),
    !open ==> out is None,
))]
pub(super) fn owed<T>(open: bool, due: T) -> Option<T> {
    if open { Some(due) } else { None }
}

/// The time of a duty that was found again at `due`. It is never put off.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == first_of(held, due)))]
pub(super) fn sooner(held: Option<i64>, due: i64) -> i64 {
    match held {
        Some(at) => if at <= due { at } else { due },
        None => due,
    }
}
