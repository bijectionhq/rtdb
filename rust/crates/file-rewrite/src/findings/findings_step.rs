//! Which units a report names and what it says the rewrite does with them.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which rewrite read the rows.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EvidenceRewrite {
    /// A merge reads every row, leaves out what an erase on record closes, and writes new evidence.
    Merge,
    /// The patch of an erase reads the pages that the erase reached, compares the filter alone, and keeps the evidence.
    Erase,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures rewrite is Merge ==> out == merge, rewrite is Erase ==> out == erase,
))]
pub(super) fn rewrite_text<T>(rewrite: EvidenceRewrite, merge: T, erase: T) -> T {
    match rewrite { EvidenceRewrite::Merge => merge, EvidenceRewrite::Erase => erase }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (closed > 0, open > 0),
))]
pub(super) fn unit_details(closed: usize, open: usize) -> (bool, bool) {
    (closed != 0, open != 0)
}
