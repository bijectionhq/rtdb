//! Which entry the ledger owes for what an erase removed and closed, and which tables the erase taints.
//!
//! `verification/verus/w24_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The entry that `owed` goes on in.
pub open spec fn entry<T>(owed: Option<T>, empty: T) -> T {
    match owed { Some(held) => held, None => empty }
}

pub open spec fn owing<T>(subjects: usize, rows: T) -> Option<T> {
    if subjects > 0 { Some(rows) } else { None }
}

}

/// Whether an erase found nothing more to owe, so that what it owed before stands as it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> found == 0))]
pub(crate) fn adds_nothing(found: usize) -> bool { found == 0 }

/// The entry that takes what an erase found. One entry is owed for an erase, so an owed one goes on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == entry(owed, empty)))]
pub(crate) fn entry_over<T>(owed: Option<T>, empty: T) -> T {
    match owed {
        Some(held) => held,
        None => empty,
    }
}

/// What an erase of `subjects` owes. One that removed no subject owes nothing for `rows`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == owing(subjects, rows)))]
pub(crate) fn owed_where<T>(subjects: usize, rows: T) -> Option<T> {
    if subjects > 0 { Some(rows) } else { None }
}

/// Whether an erase still has to taint a table. A second taint at one position would say nothing new.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !tainted))]
pub(crate) fn taints_anew(tainted: bool) -> bool { !tainted }

/// Whether a new notice leaves rows to later records. It names all of its rows until its writer splits it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out))]
pub(crate) fn leaves_rows_at_first() -> bool { false }
