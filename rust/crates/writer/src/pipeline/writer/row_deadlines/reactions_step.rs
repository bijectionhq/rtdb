//! Which enrollments a frame or a mask reaches, and whether it tells them anything.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// An enrollment observes its own version and each later one.
pub open spec fn enrolled(enrolled_at: u64, at: u64) -> bool { enrolled_at <= at }

pub open spec fn reported<T>(empty: bool, value: T) -> Option<T> { if empty { None } else { Some(value) } }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> enrolled(enrolled_at, at)))]
pub(super) fn is_enrolled(enrolled_at: u64, at: u64) -> bool {
    enrolled_at <= at
}

/// Whether an interest takes a place. `admitted` is the answer of its selector, and an interest without one takes them all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> admitted != Some(false)))]
pub(super) fn takes_place(admitted: Option<bool>) -> bool {
    match admitted { Some(admits) => admits, None => true }
}

/// Whether a mask takes nothing from this database: no row, no series, and no table that lost something without a name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (no_rows && no_series && no_unnamed)))]
pub(super) fn takes_nothing(no_rows: bool, no_series: bool, no_unnamed: bool) -> bool {
    no_rows && no_series && no_unnamed
}

/// The observations, where there are any.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reported(empty, value)))]
pub(super) fn observed<T>(empty: bool, value: T) -> Option<T> {
    if empty { None } else { Some(value) }
}
