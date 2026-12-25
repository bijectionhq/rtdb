//! How far a request reaches where it may also reach everything: the end of a feed, a bound of a window, the places of an
//! enrollment.
//!
//! "Everything" is said, and never assumed from a field that was left out: a removal whose bound was lost would take the
//! whole history of a row, and a write whose window was lost could still land after its sender gave it up.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::needed::{present, Refused};

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Reach<T> {
    Everything,
    To(T),
}

#[cfg(verus_keep_ghost)]
verus! {

/// What the sender said, where no limit is also something that is said.
pub open spec fn says<T>(told: Option<Reach<T>>, limit: Option<T>) -> bool {
    match told {
        None => false,
        Some(Reach::Everything) => limit is None,
        Some(Reach::To(end)) => limit == Some(end),
    }
}

/// A sender says one limit at most.
pub proof fn one_limit<T>(told: Option<Reach<T>>, one: Option<T>, other: Option<T>)
    requires says(told, one), says(told, other),
    ensures one == other,
{
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures says(Some(out), limit)))]
pub fn reach<T>(limit: Option<T>) -> Reach<T> {
    match limit {
        None => Reach::Everything,
        Some(end) => Reach::To(end),
    }
}

/// The limit that a sender said, or none where they said that there is none. Silence is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(limit) ==> says(told, limit),
    out matches Err(refused) ==> told is None && refused.field == field,
))]
pub fn limit_of<T>(field: &'static str, told: Option<Reach<T>>) -> Result<Option<T>, Refused> {
    match present(field, told)? {
        Reach::Everything => Ok(None),
        Reach::To(end) => Ok(Some(end)),
    }
}
