//! Which forks an order may ask for, and which plan a repeated order follows.
//!
//! `verification/verus/w41_c04_steps` mounts this file, and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an order of a fork asks for.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ForkShape {
    /// The child would be its own parent.
    Itself,
    /// The child would take the place of its parent and hold only a part of its rows.
    PartOfTheParent,
    Admissible,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn shaped(same: bool, filtered: bool, continues: bool) -> ForkShape {
    if same {
        ForkShape::Itself
    } else if filtered && continues {
        ForkShape::PartOfTheParent
    } else {
        ForkShape::Admissible
    }
}

/// The plan on the receipt stands, also where it names no database.
pub(super) open spec fn standing<D>(held: Option<Option<D>>, first: Option<D>) -> Option<D> {
    match held {
        Some(planned) => planned,
        None => first,
    }
}

}

/// `same` says that parent and child are one database, and `continues` that the child takes the parent's duties.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == shaped(same, filtered, continues)))]
pub(super) fn fork_shape(same: bool, filtered: bool, continues: bool) -> ForkShape {
    match (same, filtered, continues) {
        (true, _, _) => ForkShape::Itself,
        (false, true, true) => ForkShape::PartOfTheParent,
        (false, false, _) | (false, true, false) => ForkShape::Admissible,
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
