//! Which forks an order may ask for, and which plan a repeated order follows.
//!
//! `verification/verus/w41_c04_steps` mounts this file, and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The plan on the receipt stands, also where it names no database.
pub(super) open spec fn standing<D>(held: Option<Option<D>>, first: Option<D>) -> Option<D> {
    match held {
        Some(planned) => planned,
        None => first,
    }
}

}

/// The database that the work of an order takes: what the receipt that was found planned, else what this order plans.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == standing(held, first)))]
pub(super) fn standing_plan<D>(held: Option<Option<D>>, first: Option<D>) -> Option<D> {
    match held {
        Some(planned) => planned,
        None => first,
    }
}
