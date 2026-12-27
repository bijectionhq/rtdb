//! What a relational read decides about its pages, its views, its plan and the tuples that it joins.
//!
//! `verification/verus/w32_c03_steps` mounts this file and `rust/crates/typed-memory` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a read does behind a page.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Continuation {
    /// The page was the last one.
    Done,
    /// The page names the place where it began itself.
    Stalled,
    Next,
}

/// How a tuple is made of the two sides of its last join.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Pairing {
    /// The plan joins nothing.
    Alone,
    Joined,
    /// One side expects a partner that the other one does not have.
    Missing,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn least(left: int, most: int) -> int { if left <= most { left } else { most } }

pub(super) open spec fn follows(resumes: bool, repeats: bool) -> Continuation {
    if !resumes { Continuation::Done } else if repeats { Continuation::Stalled } else { Continuation::Next }
}

/// Each key joins one more input to the first one, and only a single input has an order that a prefix can cut.
pub open spec fn driven(scans: int, keys: int, prefix: bool) -> bool {
    scans == keys + 1 && (prefix ==> keys == 0)
}

pub(super) open spec fn paired(joins: bool, partner: bool) -> Pairing {
    if joins && partner { Pairing::Joined } else if !joins && !partner { Pairing::Alone } else { Pairing::Missing }
}

}

/// How many rows the next page may have. `most` is the limit of one page, which the protocol counts in 32 bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= left, out <= most,
        most <= u32::MAX ==> out == least(left as int, most as int),
))]
pub(super) fn page_limit(left: usize, most: usize) -> u32 {
    let limit = if left <= most { left } else { most };
    if limit <= u32::MAX as usize { limit as u32 } else { u32::MAX }
}

/// What is left of the read behind a page, or `None` where the page had more rows than it was asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> taken > left,
        out matches Some(rest) ==> rest + taken == left,
))]
pub(super) fn rows_left(left: usize, taken: usize) -> Option<usize> {
    if taken <= left { Some(left - taken) } else { None }
}

/// The bytes that one page may scan: what the account has left, as far as this machine counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == least(available as int, usize::MAX as int),
))]
pub(super) fn scan_budget(available: u64) -> usize {
    if available <= usize::MAX as u64 { available as usize } else { usize::MAX }
}

/// The most rows of the first input. Without a prefix it is read whole.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures prefix matches Some(rows) ==> out == rows, prefix is None ==> out == usize::MAX,
))]
pub(super) fn row_bound(prefix: Option<usize>) -> usize {
    match prefix {
        Some(rows) => rows,
        None => usize::MAX,
    }
}

/// Whether a read goes on. `resumes` says that the page names a next place, and `repeats` that it is the place it began at.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == follows(resumes, repeats),
))]
pub(super) fn continuation(resumes: bool, repeats: bool) -> Continuation {
    if !resumes {
        Continuation::Done
    } else if repeats {
        Continuation::Stalled
    } else {
        Continuation::Next
    }
}

/// Whether no erasure was admitted since the statement began at `epoch`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> observed == epoch))]
pub(super) fn is_current(observed: usize, epoch: usize) -> bool {
    observed == epoch
}

/// Whether a detail view stands for the rows that its reader would read now.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_cut && same_epoch && same_places && same_family),
))]
pub(super) fn view_stands(same_cut: bool, same_epoch: bool, same_places: bool, same_family: bool) -> bool {
    same_cut && same_epoch && same_places && same_family
}

/// Whether a window has all the rows that it may have, so that it is handed on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> rows >= most))]
pub(super) fn window_full(rows: usize, most: usize) -> bool {
    rows >= most
}

/// Whether the inputs fit the plan.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> driven(scans as int, keys as int, prefix),
))]
pub(super) fn drives(scans: usize, keys: usize, prefix: bool) -> bool {
    scans > 0 && scans - 1 == keys && (!prefix || keys == 0)
}

/// Whether both inputs of a join carry the column that it compares.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (left && right)))]
pub(super) fn keys_carried(left: bool, right: bool) -> bool {
    left && right
}

/// `joins` says that the plan has a last join, and `partner` that the traversal gave a row for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == paired(joins, partner),
))]
pub(super) fn pairing(joins: bool, partner: bool) -> Pairing {
    match (joins, partner) {
        (true, true) => Pairing::Joined,
        (false, false) => Pairing::Alone,
        _ => Pairing::Missing,
    }
}

/// Whether a statement takes a predicate: it has none yet, and this one says true or false.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!held && truth)))]
pub(super) fn takes_residual(held: bool, truth: bool) -> bool {
    !held && truth
}

/// Whether a prefix of the input is also one of the answer. A predicate that comes later could still drop its rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (prefix ==> !residual)))]
pub(super) fn prefix_stands(residual: bool, prefix: bool) -> bool {
    !prefix || !residual
}

/// Whether a row is counted into its group where it lies, without a tuple of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (paired(joins, partner) is Alone && groups),
))]
pub(super) fn folds_in_place(joins: bool, partner: bool, groups: bool) -> bool {
    groups && !joins && !partner
}

/// Whether an ordering column that has given `keys` values may give another one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> keys < rows))]
pub(super) fn has_room(keys: usize, rows: usize) -> bool {
    keys < rows
}

/// Whether an ordering column gave one value for each row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> keys == rows))]
pub(super) fn is_whole(keys: usize, rows: usize) -> bool {
    keys == rows
}
