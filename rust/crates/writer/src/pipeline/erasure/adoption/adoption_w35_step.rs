//! Which operations bind a unit, and how far the retirements and the shared history of an adoption reach.
//!
//! `verification/verus/w35_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an operation makes its write read the retirement heads: it puts a bound row, or it names a binding.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!puts_bound && !names_binding)))]
pub(super) fn is_binding(puts_bound: bool, names_binding: bool) -> bool {
    puts_bound || names_binding
}

/// The later of two retirements, where an issuer that retired nothing has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match (held, seen) {
    (Some(first), Some(second)) => out == Some(if first < second { second } else { first }),
    (Some(_), None) => out == held,
    (None, _) => out == seen,
}))]
pub(super) fn later_retirement(held: Option<i64>, seen: Option<i64>) -> Option<i64> {
    match (held, seen) {
        (Some(first), Some(second)) => if first >= second { Some(first) } else { Some(second) },
        (Some(first), None) => Some(first),
        (None, second) => second,
    }
}

/// The later of the shared cuts seen so far and the next one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some,
    out->Some_0 >= next,
    held matches Some(cut) ==> out->Some_0 >= cut,
    out == Some(next) || out == held,
))]
pub(super) fn later_cut(held: Option<u64>, next: u64) -> Option<u64> {
    match held {
        Some(cut) => if cut < next { Some(next) } else { Some(cut) },
        None => Some(next),
    }
}
