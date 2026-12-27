//! Which cut a wake names, and how far several selections are known together.
//!
//! `verification/verus/w39_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn later(held: u64, told: u64) -> u64 {
    if told > held { told } else { held }
}

pub(super) open spec fn earliest(held: Option<u64>, next: u64) -> u64 {
    match held {
        Some(least) => if next < least { next } else { least },
        None => next,
    }
}

}

/// Whether a wake moves to the cut that was told. It never moves back, so a read there shows all that it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> told > held,
    later(held, told) == if out { told } else { held },
))]
pub(super) fn moves_cut(held: u64, told: u64) -> bool {
    told > held
}

/// The version up to which every selection so far is known, with one more selection that is known up to `next`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == earliest(held, next),
    out <= next,
    held matches Some(least) ==> out <= least,
))]
pub(super) fn least_known(held: Option<u64>, next: u64) -> u64 {
    match held {
        Some(least) => if next < least { next } else { least },
        None => next,
    }
}
