//! A complete read classifies the file. A pending read keeps the write gate but cannot settle a search.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::Evidence;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn finished(damaged: bool) -> Evidence {
    if damaged { Evidence::Aside } else { Evidence::Judged }
}

pub open spec fn resolution(answer: Option<bool>) -> bool { answer == Some(true) }
pub open spec fn blocks(answer: Option<bool>) -> bool { answer != Some(false) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Judged,
))]
pub(crate) const fn clean_file() -> Evidence {
    Evidence::Judged
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Aside,
))]
pub(crate) const fn damaged_file() -> Evidence {
    Evidence::Aside
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == finished(damaged),
))]
pub(crate) const fn completed_read(damaged: bool) -> Evidence {
    if damaged { damaged_file() } else { clean_file() }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> evidence is Again,
))]
pub(crate) const fn pending(evidence: Evidence) -> bool {
    matches!(evidence, Evidence::Again)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if evidence is Again { None } else { Some(decision) },
))]
pub(crate) const fn answered(evidence: Evidence, decision: bool) -> Option<bool> {
    if pending(evidence) { None } else { Some(decision) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == resolution(answer),
))]
pub(crate) const fn settles_search(answer: Option<bool>) -> bool {
    matches!(answer, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == blocks(answer),
))]
pub(crate) const fn blocks_writes(answer: Option<bool>) -> bool {
    !matches!(answer, Some(false))
}

/// A completed scan reports no damage or the number of damaged rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == finished(damage is Some), !(out is Again),
))]
pub(crate) const fn rows_read(damage: Option<usize>) -> Evidence {
    completed_read(damage.is_some())
}
