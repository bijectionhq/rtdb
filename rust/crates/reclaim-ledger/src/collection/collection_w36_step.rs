//! Which of two failures a pass over the ledger tells.
//!
//! `verification/verus/w36_c07_steps` mounts this file and `rust/crates/reclaim-ledger` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The earlier failure stands unless it alone may pass on a retry.
pub open spec fn first_stands(first_final: bool, next_final: bool) -> bool { first_final || !next_final }

/// The same where there may be no earlier failure, which then cannot stand.
pub open spec fn held_stands(held_final: Option<bool>, next_final: bool) -> bool {
    match held_final {
        Some(first_final) => first_stands(first_final, next_final),
        None => false,
    }
}

/// The failure that is told.
pub open spec fn told<T>(held: Option<T>, next: T, keeps: bool) -> T {
    match held {
        Some(first) => if keeps { first } else { next },
        None => next,
    }
}

}

/// Whether the first of two failures is told. No retry can pass a final one, and a transient sibling never hides it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> first_stands(first_final, next_final)))]
pub(crate) fn keeps_first(first_final: bool, next_final: bool) -> bool {
    first_final || !next_final
}

/// Whether the failure that a pass holds, if any, is told before the next one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held_stands(held_final, next_final)))]
pub(crate) fn keeps_held(held_final: Option<bool>, next_final: bool) -> bool {
    match held_final {
        Some(first_final) => keeps_first(first_final, next_final),
        None => false,
    }
}

/// The one of the two failures that `keeps` chose. A pass that holds none tells the next one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == told(held, next, keeps)))]
pub(crate) fn chosen<T>(held: Option<T>, next: T, keeps: bool) -> T {
    match held {
        Some(first) => if keeps { first } else { next },
        None => next,
    }
}
