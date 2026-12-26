//! What a search index declares, which claims it offers a query, and which versions a search read takes.
//!
//! `verification/verus/w17_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a predicate leaves for a search read to look at.
#[derive(Clone, Copy)]
pub(super) enum Narrowing {
    /// No row satisfies it.
    Nothing,
    /// The postings say nothing, so every document is a candidate.
    Documents,
    /// The versions that hold each required term.
    Postings,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The most columns that one search index holds.
pub(super) open spec fn most_columns() -> int { 16 }

/// The charge of one version of a read, which is no larger than its count can tell.
pub(super) open spec fn charge(state: int) -> int {
    if state + 96 <= u64::MAX { state + 96 } else { u64::MAX as int }
}

}

/// Whether a claim's payload is of the one format that is read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> format < 2 || format > 2))]
pub(super) fn knows_payload(format: u8) -> bool { format == 2 }

/// Whether a payload ends where its last field does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> rest > 0))]
pub(super) fn ends_here(rest: usize) -> bool { rest == 0 }

/// Whether an index can hold `columns` columns, of which `distinct` have different names and none is `refused` by its name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> 1 <= columns <= most_columns() && distinct == columns && !refused,
))]
pub(super) fn columns_fit(columns: usize, distinct: usize, refused: bool) -> bool {
    1 <= columns && columns <= 16 && distinct == columns && !refused
}

/// Whether the postings of an index answer a call: it is of the function that they serve, on a column that the index holds,
/// and reads its text as the index does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !serves || !indexed || !analyzed))]
pub(super) fn answers_call(serves: bool, indexed: bool, analyzed: bool) -> bool { serves && indexed && analyzed }

/// Whether an index bounds an order: by falling scores that its postings answer, with or without an analyzer named.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> descending && answered && 2 <= arguments <= 3,
))]
pub(super) fn bounds_order(descending: bool, answered: bool, arguments: usize) -> bool {
    descending && answered && 2 <= arguments && arguments <= 3
}

/// What is left to look at for a query that is `null`, or of which some terms are `required` of each match.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> null,
        out is Postings <==> !null && required,
))]
pub(super) fn narrowing(null: bool, required: bool) -> Narrowing {
    if null { Narrowing::Nothing } else if required { Narrowing::Postings } else { Narrowing::Documents }
}

/// Whether a text holds a term as often as the query needs it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> frequency < least))]
pub(super) fn often_enough(frequency: u32, least: u32) -> bool { frequency >= least }

/// Whether a version that has `met` some terms has met all of `terms`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> met < terms || met > terms))]
pub(super) fn met_all(met: usize, terms: usize) -> bool { met == terms }

/// What a read is charged for the score of one version, of which `total` bytes of `state` are charged elsewhere.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charge(if state >= total { state - total } else { 0 }),
))]
pub(super) fn version_charge(state: u64, total: u64) -> u64 {
    let own = if state >= total { state - total } else { 0 };
    if own <= u64::MAX - 96 { own + 96 } else { u64::MAX }
}

/// Whether a document is bounded as null: a text without a term may have a null score, which such an order puts first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> length == 0 && nulls_first))]
pub(super) fn bounds_as_null(length: i64, nulls_first: bool) -> bool { length == 0 && nulls_first }
