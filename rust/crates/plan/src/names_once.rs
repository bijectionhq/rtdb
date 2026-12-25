//! The names of a statement are looked up once, before any of its argument rows is applied.
//!
//! `verification/verus/names_once` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a name reaches for an argument row: what stands there `now`, unless the name was `missing` when the statement began.
/// An earlier row of the statement can have made that table, and this row must not read or write it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    missing ==> out is None,
    !missing ==> out == now,
))]
pub(crate) fn reaches<T>(missing: bool, now: Option<T>) -> Option<T> {
    if missing { None } else { now }
}

/// Whether a name that reaches nothing is kept as missing for the rows that follow. Only the lookups from before the first row
/// tell what the statement began with.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !applied && !found))]
pub(crate) fn stays_missing(applied: bool, found: bool) -> bool { !applied && !found }

#[cfg(test)]
#[test]
fn a_table_that_an_earlier_row_made_is_not_reached() {
    assert_eq!(reaches(true, Some("app.docs")), None);
    assert_eq!(reaches(false, Some("public.docs")), Some("public.docs"));
    assert!(stays_missing(false, false));
    for (applied, found) in [(true, false), (false, true), (true, true)] { assert!(!stays_missing(applied, found)); }
}
